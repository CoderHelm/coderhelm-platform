//! Chat understands a question before it answers: what it names
//! (`chat_hints`: a ticket, a pull request, "what needs me") and what the
//! person wants (`common::chat_intent`: an orientation, a status, a how-to,
//! a judgement, a correction of Chat itself, small talk, ...), with the
//! earlier answer in the thread. From that reading, and only from it:
//!
//! - the tools are ordered (the one that holds the answer first);
//! - the model is told how the question reads and how to size the answer;
//! - "what needs me" comes back in its list's shape only when that is the
//!   question (`chat_work::Ctx::needs_shape`);
//! - an orientation looks the team's setup up, and a correction checks the
//!   disputed point again, before either may answer ([`Understood::must_look`]);
//! - an uncited reply is kept only for small talk;
//! - the answer's budget fits the question ([`Understood::limits`]), and a
//!   diagnosis (an alert, an error, an incident) gets its live evidence
//!   first: the live tools go first, the note says which evidence decides
//!   it, an answer that never read it goes back, and code reads wait for it
//!   past a small allowance ([`Understood::evidence_first`]);
//! - a question whose answer may be in the code (a fact, a how-to or a
//!   verdict that names no piece of the team's work) reaches for the app map
//!   first (`common::app_map`), then the code for exact lines, and an answer
//!   that read the code without opening the map is sent back to it; with no
//!   map built, the answer says so in one line and reads the code.
//!
//! The same reading runs in production (`brain::answer`) and in the evals
//! (`chat_eval`), so what is measured is what ships.

use common::app_map as am;
use common::chat_intent::{self, Intent, Reading, Signals};
use serde_json::Value;

use super::brain::Message;
use super::chat_agent::{EvidenceFirst, Limits, MustLook};
use super::chat_hints::{self, Hints};
use super::chat_setup::SETUP;

/// A question as read.
#[derive(Debug, Clone, PartialEq)]
pub struct Understood {
    pub hints: Hints,
    pub reading: Reading,
    /// Asked from the App map page: the map's lookups go first.
    pub from_map: bool,
}

/// The note for a question that may be about the code when the team's map
/// is built.
pub const MAP_FIRST: &str = "when the answer is in the team's code or in how its product is built or behaves (what a repository is or how it is put together, how something works, where something lives, what a change would touch), start from the app map (map_find or map_overview, then map_part, map_screen or map_file) and answer from it in plain words, as numbered steps in the order things happen when it asks how something happens, citing the map. When it asks what a change would reach or break (shared code, an endpoint), call map_impact on the file, the endpoint (METHOD /path) or the part. Then read the code with your code tools only for the exact lines a step needs. When the answer lives somewhere else (the knowledge bases, the logs, CoderHelm's setup), look there.";

/// The note for a question that may be about the code when the team has
/// no map yet.
pub const NO_MAP: &str = "the team has no app map yet. When the answer is in the code, say so in one line first (it can be built on the App map page, /app-map), then answer from the code with your code tools.";

/// The note for a question about journeys through the app: the map's
/// search is exact, so a journey is looked for broadly, never from one try.
pub const JOURNEY_FIRST: &str = "it asks about journeys through the app, so answer from the app map's journeys and search it broadly: map_find needs every word of a query to match, so a long query (a vendor, an area and the word journey together) comes back empty even when the journey is there. Read map_overview's list of journeys first; then call map_find with one distinctive word at a time (the vendor or service name alone, then each everyday name for the area: payment, checkout, billing, membership, booking) and open each close journey with map_flow, together in one turn. A journey is found by its own title and description, not by the calls inside it: for the journeys that go through a call, an endpoint or a file, find that endpoint or file with map_find, then call map_impact on it, which lists the journeys and screens that reach it. Name every repository on the journeys you find. Never say no such journey exists unless those searches came back empty, and then name the words you searched.";

/// The note for a diagnosis when live tools are offered (`{live}`: their names).
pub const EVIDENCE_FIRST: &str = "the live evidence decides it, so get it before you read code, calling the independent lookups together in one turn: (1) the metric behind the alarm or error, its statistic (such as p99) a few minutes either side of when it fired, per target group or per path as well as for the whole load balancer, and the traffic on the same target (request count); (2) the service's logs for that window, in the service's own log group (an ECS service's is under /ecs/); (3) the service's resource metrics (CPU, memory). Use {live}. For latency or errors, break the metric down by path (route or downstream call) and line it up with request volume, over the alarm's window and the same hours on a normal day: a percentile over little traffic is set by a handful of slow calls, so a path slow all day can fire the alarm only when traffic is low. Compare like with like (a rate with a rate, never a count with a busier hour's count). Read the alarm's definition or the code only to find the names those lookups need, and afterwards to explain what the evidence shows. A result marked as cut off is narrowed (a shorter window, a filter) and read, never answered from in part.";

/// The note for a diagnosis when no live tool is offered.
pub const NO_LIVE: &str = "no live metrics or logs are connected for this question. Say so in one line, then answer from the alerts CoderHelm recorded, the code and the configuration, and say which live reading would settle it.";

/// Map lookups a journey question makes before an answer may say none exists:
/// the overview and at least two searches or journeys opened.
pub const JOURNEY_MIN_LOOKS: usize = 3;

/// Words that put a disputed point on CoderHelm's own setup.
const SETUP_WORDS: &[&str] = &[
    "connect",
    "integration",
    "installed",
    "set up",
    "setup",
    "access",
    "jira",
    "github",
    "atlassian",
    "confluence",
    "slack",
    "linked",
    "sign in",
    "signed in",
    "permission",
];

/// Reads a question with the thread before it.
pub fn read(question: &str, history: &[Message]) -> Understood {
    let hints = chat_hints::read(question);
    let last = history
        .iter()
        .rev()
        .find(|m| m.role == "assistant")
        .map(|m| m.content.as_str());
    read_with(question, last, hints)
}

/// [`read`] from the last answer's text.
pub fn read_with(question: &str, last_answer: Option<&str>, hints: Hints) -> Understood {
    let signals = Signals {
        needs_me: hints.needs_me,
        status: hints.status,
        names_work: !hints.tickets.is_empty()
            || !hints.prs.is_empty()
            || !hints.quoted.is_empty()
            || !hints.advisories.is_empty(),
        findings: hints.findings,
    };
    Understood {
        reading: chat_intent::read(question, last_answer, signals),
        hints,
        from_map: false,
    }
}

impl Understood {
    pub fn intent(&self) -> Intent {
        self.reading.intent
    }

    /// "What needs me" is written in its list's shape.
    pub fn needs_shape(&self) -> bool {
        self.intent().fixed_shape()
    }

    pub fn uncited_ok(&self) -> bool {
        self.intent().uncited_ok()
    }

    /// The disputed point is about CoderHelm's own setup (a connection,
    /// an integration, access).
    fn disputes_setup(&self, question: &str) -> bool {
        let text = format!("{question} {}", self.reading.disputed.join(" ")).to_lowercase();
        SETUP_WORDS.iter().any(|w| text.contains(w))
    }

    /// Its answer may be in the code (or it was asked from the App map).
    pub fn about_code(&self) -> bool {
        self.reading.about_code || self.from_map
    }

    /// How far the answer may go: a diagnosis's evidence takes more turns.
    pub fn limits(&self) -> Limits {
        super::chat_agent::limits_for(self.intent())
    }

    /// For a diagnosis: the live tools to read before the code.
    pub fn evidence_first(&self, offered: &[&str]) -> Option<EvidenceFirst> {
        if !self.intent().evidence_first() {
            return None;
        }
        EvidenceFirst::over(live_of(offered))
    }

    /// Puts the tool that holds the answer first.
    pub fn order(&self, tools: &mut [Value], question: &str) {
        super::chat_work::put_first(tools, &self.hints);
        if self.intent().evidence_first() {
            tools.sort_by_key(|t| {
                usize::from(!super::brain::is_live_tool(
                    t["name"].as_str().unwrap_or(""),
                ))
            });
        }
        if self.about_code() {
            tools.sort_by_key(|t| usize::from(!am::is_tool(t["name"].as_str().unwrap_or(""))));
        }
        let setup_first = match self.intent() {
            Intent::Orientation | Intent::Capability => true,
            Intent::Correction => self.disputes_setup(question),
            _ => false,
        };
        if setup_first {
            tools.sort_by_key(|t| usize::from(t["name"] != SETUP));
        }
    }

    /// The notes before the question: where the work lives (when it names
    /// work), then how the question reads and how to answer it.
    pub fn notes(&self, offered: &[&str]) -> String {
        let mut out = super::chat_work::hint_note(&self.hints, offered);
        out.push_str(&self.reading.note());
        out.push_str(&self.map_note(offered));
        if self.hints.journey && offered.iter().any(|t| am::is_tool(t)) {
            out.push_str(&format!("- It is a journey question: {JOURNEY_FIRST}\n"));
        }
        out.push_str(&self.evidence_note(offered));
        out
    }

    /// For a diagnosis: the evidence that decides it, and where to read it.
    pub fn evidence_note(&self, offered: &[&str]) -> String {
        if !self.intent().evidence_first() {
            return String::new();
        }
        let live = live_of(offered);
        if live.is_empty() {
            return format!("- It is a diagnosis, and {NO_LIVE}\n");
        }
        format!(
            "- It is a diagnosis: {}\n",
            EVIDENCE_FIRST.replace("{live}", &live.join(", "))
        )
    }

    /// For a question that may be about the code: the app map first, or,
    /// when the team has none, a one-line note and the code.
    pub fn map_note(&self, offered: &[&str]) -> String {
        if !self.about_code() {
            return String::new();
        }
        if offered.iter().any(|t| am::is_tool(t)) {
            return format!("- The team's app map is built: {MAP_FIRST}\n");
        }
        if offered.iter().any(|t| super::chat_code::is_code_tool(t)) {
            return format!("- About the code: {NO_MAP}\n");
        }
        String::new()
    }

    /// Where the answer must look before it may be given.
    pub fn must_look(&self, offered: &[&str], question: &str) -> Option<MustLook> {
        let has = |t: &str| offered.contains(&t);
        // A journey is looked for broadly in the map before any answer that
        // says there is none.
        if self.hints.journey {
            let map: Vec<String> = offered
                .iter()
                .filter(|t| am::is_tool(t))
                .map(|t| t.to_string())
                .collect();
            if !map.is_empty() {
                return Some(MustLook {
                    tools: map,
                    what: "the app map's journeys: its overview, a search on each distinctive word, and the closest journeys opened".into(),
                    always: true,
                    if_called: Vec::new(),
                    min_looks: JOURNEY_MIN_LOOKS,
                });
            }
        }
        match self.intent() {
            Intent::Orientation if has(SETUP) => Some(MustLook {
                tools: vec![SETUP.to_string()],
                what: "what CoderHelm is set up to do for this team, checked now".into(),
                always: true,
                if_called: Vec::new(),
                min_looks: 0,
            }),
            Intent::Correction => {
                let tools: Vec<String> = if has(SETUP) && self.disputes_setup(question) {
                    vec![SETUP.to_string()]
                } else {
                    offered
                        .iter()
                        .filter(|t| **t != super::chat_policy::SIGN_IN_TOOL)
                        .map(|t| t.to_string())
                        .collect()
                };
                (!tools.is_empty()).then(|| MustLook {
                    tools,
                    what: "the point they question, checked again in this answer (never from the earlier answer's words)".into(),
                    always: true,
                    if_called: Vec::new(),
                    min_looks: 0,
                })
            }
            // A diagnosis that never read the live evidence goes back once.
            Intent::Diagnosis if !live_of(offered).is_empty() => Some(MustLook {
                tools: live_of(offered),
                what: "the live evidence: the alarm's metric and its traffic, the service's logs for that window, its resource metrics".into(),
                always: true,
                if_called: Vec::new(),
                min_looks: 0,
            }),
            _ => super::chat_work::must_look(&self.hints, offered).or_else(|| {
                // A question that may be about the code looks at the map
                // before an answer read from the code (or one that says it
                // found nothing) is given.
                let named = |f: fn(&str) -> bool| -> Vec<String> {
                    offered
                        .iter()
                        .filter(|t| f(t))
                        .map(|t| t.to_string())
                        .collect()
                };
                let map = named(am::is_tool);
                (self.about_code() && !map.is_empty()).then(|| MustLook {
                    tools: map,
                    what: "the app map (its parts, screens and the lines between them), before the code".into(),
                    always: false,
                    if_called: named(super::chat_code::is_code_tool),
                    min_looks: 0,
                })
            }),
        }
    }
}

/// The live tools among those offered (metrics, logs, connected apps).
fn live_of(offered: &[&str]) -> Vec<String> {
    offered
        .iter()
        .filter(|t| super::brain::is_live_tool(t))
        .map(|t| t.to_string())
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::routes::chat_work::{self as work, NEEDS_ME, RUNS, TICKETS};
    use serde_json::json;

    fn msg(role: &str, content: &str) -> Message {
        Message {
            role: role.into(),
            content: content.into(),
            ..Default::default()
        }
    }

    const OFFERED: &[&str] = &[SETUP, NEEDS_ME, TICKETS, work::PULL_REQUESTS, RUNS];

    /// A senior leader new to CoderHelm: an orientation, never the list.
    #[test]
    fn a_newcomer_gets_an_orientation_from_the_setup_not_the_to_do_list() {
        let q = "first time using coderhelm, and i'm the cto here. what could be useful to me?";
        let u = read(q, &[]);
        assert_eq!(u.intent(), Intent::Orientation);
        assert!(!u.needs_shape());
        let m = u.must_look(OFFERED, q).unwrap();
        assert!(m.always && m.tools == [SETUP], "{m:?}");
        let notes = u.notes(OFFERED);
        assert!(notes.contains("an orientation"), "{notes}");
        assert!(notes.contains("the cto"), "{notes}");
        assert!(!notes.contains("Call work_needs_me first"), "{notes}");
        let mut tools = vec![
            json!({"name": NEEDS_ME}),
            json!({"name": RUNS}),
            json!({"name": SETUP}),
        ];
        u.order(&mut tools, q);
        assert_eq!(tools[0]["name"], SETUP);
    }

    /// The second: a correction about a connection checks the setup again.
    #[test]
    fn a_correction_about_a_connection_must_check_the_setup_again() {
        let history = vec![
            msg("user", "first time here, what can you do for me?"),
            msg("assistant", "Welcome. 24 items need you. Jira isn't connected to CoderHelm, so your Jira tickets aren't in this list."),
        ];
        let q = "what do you mean that jira isn't connected? i see atlassian in the integrations";
        let u = read(q, &history);
        assert_eq!(u.intent(), Intent::Correction);
        let m = u.must_look(OFFERED, q).unwrap();
        assert!(m.always && m.tools == [SETUP], "{m:?}");
        let mut tools = vec![json!({"name": TICKETS}), json!({"name": SETUP})];
        u.order(&mut tools, q);
        assert_eq!(tools[0]["name"], SETUP);
        // A correction about anything else must look somewhere, anywhere.
        let history = vec![msg("assistant", "The refund window is 24 hours [S1].")];
        let q = "that's wrong, the refund window is 48 hours";
        let u = read(q, &history);
        assert_eq!(u.intent(), Intent::Correction);
        let m = u.must_look(&[TICKETS, "github__search_code"], q).unwrap();
        assert!(m.always && m.tools.len() == 2, "{m:?}");
    }

    #[test]
    fn what_needs_me_keeps_its_list_and_its_tool() {
        let u = read("What needs my answer?", &[]);
        assert_eq!(u.intent(), Intent::NeedsMe);
        assert!(u.needs_shape());
        let m = u.must_look(OFFERED, "What needs my answer?").unwrap();
        assert!(m.always && m.tools == [NEEDS_ME]);
        assert!(u.notes(OFFERED).contains("Call work_needs_me first"));
    }

    /// A question whose answer may be in the code reaches for the map
    /// first, however it is worded, and an answer read from the code alone
    /// goes back to the map; with no map, a one-line note and the code.
    #[test]
    fn a_question_about_the_code_reaches_for_the_map_first() {
        let with_map = ["map_overview", "map_find", "github__search_code", TICKETS];
        for q in [
            "How is acme-web put together?",
            "walk me through the checkout service",
            "what's the architecture of billing",
            "where does signup live",
            "What happens when someone reserves a product?",
        ] {
            let u = read(q, &[]);
            assert!(u.about_code(), "{q}");
            let mut tools = vec![
                json!({"name": "github__search_code"}),
                json!({"name": TICKETS}),
                json!({"name": "map_overview"}),
                json!({"name": "map_find"}),
            ];
            u.order(&mut tools, q);
            let names: Vec<&str> = tools.iter().filter_map(|t| t["name"].as_str()).collect();
            assert_eq!(
                names,
                ["map_overview", "map_find", "github__search_code", TICKETS],
                "{q}"
            );
            let notes = u.notes(&with_map);
            assert!(notes.contains(MAP_FIRST), "{q}: {notes}");
            assert!(!notes.contains(NO_MAP));
            let m = u.must_look(&with_map, q).unwrap();
            assert!(
                !m.always
                    && m.tools == ["map_overview", "map_find"]
                    && m.if_called == ["github__search_code"],
                "{q}: {m:?}"
            );
            // Read from the code alone: sent back to the map.
            let calls = ["github__search_code".to_string()];
            let defs: Vec<Value> = with_map.iter().map(|n| json!({"name": n})).collect();
            let back = super::super::chat_agent::checked_in_code(
                "It has a web app and an API [S1].",
                Some(&m),
                &calls,
                &defs,
            )
            .unwrap_or_default();
            assert!(back.contains("map_overview, map_find"), "{q}: {back}");
            // From the map, then the code: it stands.
            let calls = ["map_find".to_string(), "github__search_code".to_string()];
            assert!(super::super::chat_agent::checked_in_code(
                "It has a web app and an API [S1].",
                Some(&m),
                &calls,
                &defs
            )
            .is_none());
            // No map built: say so in one line, then the code.
            let notes = u.notes(&["github__search_code"]);
            assert!(notes.contains(NO_MAP), "{notes}");
            assert!(u.must_look(&["github__search_code"], q).is_none());
        }
        // A piece of work, the person's list and small talk are left as
        // they were.
        for q in [
            "What's the status of ABC-12?",
            "who is assigned to ABC-12?",
            "What needs my answer?",
            "thanks!",
        ] {
            let u = read(q, &[]);
            assert!(!u.about_code(), "{q}");
            assert!(!u.notes(&with_map).contains("app map"), "{q}");
            let mut tools = vec![json!({"name": TICKETS}), json!({"name": "map_find"})];
            u.order(&mut tools, q);
            assert_eq!(tools[0]["name"], TICKETS, "{q}");
            assert!(
                u.must_look(&with_map, q)
                    .is_none_or(|m| !m.tools.iter().any(|t| t.starts_with("map_"))),
                "{q}"
            );
        }
        // Asked from the App map page: the map goes first whatever it asks.
        let mut from_map = read("thanks!", &[]);
        assert!(!from_map.about_code());
        from_map.from_map = true;
        assert!(from_map.about_code());
        assert!(from_map.notes(&with_map).contains(MAP_FIRST));
    }

    #[test]
    fn small_talk_may_go_uncited_and_nothing_else_may() {
        assert!(read("thanks!", &[]).uncited_ok());
        for q in [
            "what can you do?",
            "How can I cancel a reservation?",
            "is this comment accurate https://github.com/acme/web/pull/3#issuecomment-9",
            "what caused the disk full error?",
        ] {
            assert!(!read(q, &[]).uncited_ok(), "{q}");
        }
    }

    #[test]
    fn a_linked_pull_request_comment_is_looked_up_by_number_and_repository() {
        let q = "is this comment accurate https://github.com/acme/web/pull/14#issuecomment-1001";
        let u = read(q, &[]);
        assert_eq!(u.intent(), Intent::Judgement);
        let notes = u.notes(OFFERED);
        assert!(
            notes.contains("work_pull_requests with number 14 and repo \"acme/web\""),
            "{notes}"
        );
        assert!(notes.contains("not its comments"), "{notes}");
        assert!(notes.contains("verdict first"), "{notes}");
        let m = u.must_look(OFFERED, q).unwrap();
        assert!(!m.always && m.tools.contains(&work::PULL_REQUESTS.to_string()));
    }

    /// A journey question must look at the map at least three times before
    /// an answer may say none exists, and is told how to search it.
    #[test]
    fn a_journey_question_must_search_the_map_broadly() {
        let q = "which journeys go through the Stripe payment calls, and which repo?";
        let u = read_with(q, None, chat_hints::read(q));
        let offered = [
            "map_overview",
            "map_find",
            "map_flow",
            "github__search_code",
        ];
        let m = u.must_look(&offered, q).unwrap();
        assert_eq!(m.min_looks, JOURNEY_MIN_LOOKS);
        assert!(m.always && m.tools.iter().all(|t| t.starts_with("map_")));
        assert!(u.notes(&offered).contains("one distinctive word at a time"));
        // One narrow search, then "no such journey": back it goes.
        let calls = vec!["map_find".to_string()];
        let defs: Vec<Value> = offered
            .iter()
            .map(|n| serde_json::json!({"name": n}))
            .collect();
        let note = super::super::chat_agent::checked_in_code(
            "The app map shows no such journey.",
            Some(&m),
            &calls,
            &defs,
        )
        .unwrap();
        assert!(
            note.contains("needs every word of a query to match"),
            "{note}"
        );
        // After the broad search the answer stands.
        let broad: Vec<String> = ["map_overview", "map_find", "map_find"]
            .map(String::from)
            .to_vec();
        assert!(super::super::chat_agent::checked_in_code(
            "No journey reaches it.",
            Some(&m),
            &broad,
            &defs
        )
        .is_none());
    }
}
