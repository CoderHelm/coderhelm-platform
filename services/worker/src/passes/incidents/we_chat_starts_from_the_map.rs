//! we. A person asked Chat how one of the team's repositories is put
//! together. The team's app map was built and its lookups were offered, but
//! Chat answered by looking the repository over, reading a few files and
//! searching the code, and never opened the map. The map went first only for
//! questions that matched a fixed list of phrases ("fit together", "what
//! calls", "how does X work"), and "put together" was not on it; even a
//! question that matched could be answered from file reads alone.
//!
//! Guarantee: whether an answer may be in the code is read from the kind of
//! question and what it names, never from its wording
//! (`common::chat_intent::Reading::about_code`): a fact, a how-to or a
//! verdict that names no piece of the team's work. For such a question, with
//! the map built, the map's lookups are offered first, the model is told to
//! start from the map and read the code only for exact lines, and an answer
//! that read the code without opening the map is sent back to it once
//! (`MustLook::if_called`). A ticket, a status, the person's list and small
//! talk are read as before. Production and the evals prepare the question
//! with the same code.

use common::chat_intent::{read, Intent, Signals};

const UNDERSTAND: &str = include_str!("../../../../gateway/src/routes/chat_understand.rs");
const AGENT: &str = include_str!("../../../../gateway/src/routes/chat_agent.rs");
const INTENT: &str = include_str!("../../../../common/src/chat_intent.rs");
const REPLAY: &str = include_str!("../../../../gateway/src/routes/chat_eval_replay.rs");
const BRAIN: &str = include_str!("../../../../gateway/src/routes/brain.rs");

#[test]
fn every_wording_of_a_question_about_the_code_reads_the_same_way() {
    for q in [
        "How is acme-web put together?",
        "walk me through the checkout service",
        "what's the architecture of billing",
        "where does signup live",
        "tell me about acme-api",
        "is it safe to change the invoice endpoint?",
    ] {
        let r = read(q, None, Signals::default());
        assert!(r.about_code, "{q}");
    }
    // Work, the list and small talk are not.
    let ticket = Signals {
        names_work: true,
        status: true,
        ..Default::default()
    };
    assert!(!read("what's the status of ABC-12?", None, ticket).about_code);
    let thanks = read("thanks!", None, Signals::default());
    assert_eq!(thanks.intent, Intent::SmallTalk);
    assert!(!thanks.about_code);
    // No phrase list decides it.
    assert!(!INTENT.contains("const ABOUT_APP"));
    assert!(!INTENT.contains("fn how_it_works"));
}

#[test]
fn an_answer_read_from_the_code_alone_goes_back_to_the_map() {
    // The map is owed once a code tool is called.
    assert!(AGENT.contains("self.always || calls.iter().any(|c| self.if_called.contains(c))"));
    assert!(AGENT.contains("m.owed(calls)"));
    assert!(UNDERSTAND.contains("if_called: named(super::chat_code::is_code_tool)"));
    // And the note says to start there, whatever the question's words.
    assert!(UNDERSTAND.contains("how it is put together"));
    // Production and the replay evals prepare a question the same way.
    for src in [BRAIN, REPLAY] {
        assert!(src.contains("understood.must_look(&offered, question)"));
        assert!(src.contains("understood.notes(&offered)"));
    }
}
