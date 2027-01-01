//! A round's Claude session takes messages while it works.
//!
//! The session reads Claude Code's stream-json input: the round's prompt is
//! the first user turn, and stdin stays open so a message a person sends
//! the run (`runner_api::steer`) goes in as one more user turn. Claude Code
//! takes a turn sent while it works at its next step (after the tool call it
//! is in), echoes it back (`--replay-user-messages`), and changes course.
//! Checked with Claude Code 2.1.347: a turn sent during a `sleep 4` Bash
//! call came back as a replay right after that call's result, and the next
//! call followed it.
//!
//! [`Turns`] follows the stream: how many sent turns are not echoed yet,
//! which messages wait for their reply, and when the session may end. Stdin
//! is closed at a `result` once every sent turn was echoed, so the session
//! ends as a one-shot `claude -p` does.

/// What a stream line means for the turns sent.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Heard {
    Nothing,
    /// The turn ended and nothing sent waits: close stdin.
    Close,
    /// Claude used a tool with the messages `ids` in front of it: it read
    /// them, and its words are still to come.
    Read(Vec<String>),
    /// Claude's first words after the messages `ids`, and those of them it
    /// is only now known to have read.
    Reply(Vec<String>, String, Vec<String>),
    /// The person's interrupt ended the turn: the session waits for them,
    /// its stdin open and its conversation whole.
    Interrupted,
}

/// The turns sent to the session.
#[derive(Debug, Default)]
pub struct Turns {
    /// Sent turns not echoed yet, oldest first: the prompt is `None`.
    sent: std::collections::VecDeque<Vec<String>>,
    /// Messages echoed, waiting for Claude's next words.
    awaiting: Vec<String>,
    /// Those of them told as read ([`Heard::Read`]).
    read: Vec<String>,
    /// Stdin is closed: nothing more can be sent.
    pub closed: bool,
    /// An interrupt was sent and its turn hasn't ended.
    pub interrupting: bool,
    /// A message to be read at once was sent, and the turn it cuts short
    /// hasn't ended.
    pub cutting: bool,
    /// The turn was interrupted: nothing goes on until a turn is sent.
    pub waiting: bool,
    /// The last turn came to its end and Claude did nothing since: a session
    /// that ends here ended with that turn's result.
    pub over: bool,
}

impl Turns {
    /// The prompt was sent.
    pub fn prompt(&mut self) {
        self.sent.push_back(Vec::new());
    }

    /// Messages `ids` were sent as one turn.
    pub fn sent(&mut self, ids: Vec<String>) {
        self.sent.push_back(ids);
        self.waiting = false;
    }

    /// One stream line.
    pub fn on_line(&mut self, line: &str) -> Heard {
        if !line.starts_with('{') {
            return Heard::Nothing;
        }
        let Ok(v) = serde_json::from_str::<serde_json::Value>(line) else {
            return Heard::Nothing;
        };
        match v["type"].as_str() {
            Some("result") => {
                self.over = !((self.interrupting || self.cutting) && aborted(&v));
            }
            Some("assistant" | "user") => self.over = false,
            _ => {}
        }
        match v["type"].as_str() {
            Some("user") if v["isReplay"].as_bool() == Some(true) => {
                if let Some(ids) = self.sent.pop_front() {
                    self.awaiting.extend(ids);
                }
                Heard::Nothing
            }
            Some("assistant") if !self.awaiting.is_empty() => {
                let text: String = v["message"]["content"]
                    .as_array()
                    .map(|a| {
                        a.iter()
                            .filter(|b| b["type"] == "text")
                            .filter_map(|b| b["text"].as_str())
                            .collect::<Vec<_>>()
                            .join("\n")
                    })
                    .unwrap_or_default();
                let mut new = self.awaiting.clone();
                new.retain(|id| !self.read.contains(id));
                if text.trim().is_empty() {
                    // Its thinking alone proves nothing.
                    let works = v["message"]["content"]
                        .as_array()
                        .is_some_and(|a| a.iter().any(|b| b["type"] == "tool_use"));
                    if new.is_empty() || !works {
                        return Heard::Nothing;
                    }
                    self.read.extend(new.iter().cloned());
                    return Heard::Read(new);
                }
                self.read.clear();
                Heard::Reply(
                    std::mem::take(&mut self.awaiting),
                    runner_api::steer::reply_line(&text),
                    new,
                )
            }
            // A turn cut short, by an interrupt or by a message that was to
            // be read at once, says so. It never ends the session: what the
            // person sent, or sends next, does the next turn.
            Some("result") if (self.interrupting || self.cutting) && aborted(&v) => {
                self.cutting = false;
                let ours = std::mem::take(&mut self.interrupting);
                if ours && self.sent.is_empty() && !self.closed {
                    self.waiting = true;
                    return Heard::Interrupted;
                }
                Heard::Nothing
            }
            // The turn was over before the interrupt reached it.
            Some("result") if self.sent.is_empty() && !self.closed => {
                self.interrupting = false;
                self.cutting = false;
                self.closed = true;
                Heard::Close
            }
            _ => Heard::Nothing,
        }
    }
}

fn aborted(result: &serde_json::Value) -> bool {
    result["terminal_reason"]
        .as_str()
        .is_some_and(|r| r.starts_with("aborted"))
        || result["subtype"] == "error_during_execution"
}

/// The line that interrupts the session's turn (Claude Code's own control
/// request; checked with 2.1.354: answered within 0.1 s, the running
/// command ends, and the next user turn goes on in the same conversation).
pub fn interrupt_line(id: &str) -> String {
    serde_json::json!({
        "type": "control_request",
        "request_id": id,
        "request": { "subtype": "interrupt" },
    })
    .to_string()
}

/// A user turn read at once, not after the tool that runs: a running
/// command goes on in the background.
pub fn at_once(line: &str) -> String {
    let Ok(mut v) = serde_json::from_str::<serde_json::Value>(line) else {
        return line.to_string();
    };
    let r: [u8; 16] = rand::random();
    let hex: String = r.iter().map(|b| format!("{b:02x}")).collect();
    v["uuid"] = format!(
        "{}-{}-4{}-a{}-{}",
        &hex[..8],
        &hex[8..12],
        &hex[13..16],
        &hex[17..20],
        &hex[20..]
    )
    .into();
    v["priority"] = "now".into();
    v["origin"] = serde_json::json!({ "kind": "human" });
    v.to_string()
}

/// The turn that goes on after an interrupt, without a message.
pub const GO_ON: &str =
    "[FROM THE RUNNER] You were interrupted by the person this run is for. Nothing \
of your work was undone. Go on with the plan from where you stopped.";

/// `claude` reads its input as stream-json and echoes each turn: the
/// prompt line argument goes into the first turn instead.
pub fn args(args: Vec<String>) -> (Vec<String>, String) {
    let mut out = Vec::with_capacity(args.len() + 3);
    let mut line = String::new();
    let mut i = 0;
    while i < args.len() {
        if args[i] == "-p" {
            out.push("-p".to_string());
            if let Some(next) = args.get(i + 1).filter(|n| !n.starts_with("--")) {
                line.clone_from(next);
                i += 1;
            }
            out.extend(
                ["--input-format", "stream-json", "--replay-user-messages"].map(String::from),
            );
        } else {
            out.push(args[i].clone());
        }
        i += 1;
    }
    (out, line)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn replay() -> &'static str {
        r#"{"type":"user","isReplay":true,"message":{"role":"user","content":"x"}}"#
    }

    #[test]
    fn a_turn_is_over_until_claude_goes_on() {
        let end = r#"{"type":"result","subtype":"success"}"#;
        let says = r#"{"type":"assistant","message":{"content":[]}}"#;
        // An older Claude Code that echoes nothing: its result still counts.
        let mut t = Turns::default();
        t.prompt();
        t.on_line(says);
        assert!(!t.over);
        assert_eq!(t.on_line(end), Heard::Nothing);
        assert!(t.over && !t.closed);
        // It goes on with a message: the earlier result isn't the end.
        t.on_line(replay());
        assert!(!t.over);
        t.on_line(end);
        t.on_line(says);
        assert!(!t.over);
        // A turn cut short isn't over.
        t.interrupting = true;
        t.on_line(r#"{"type":"result","subtype":"error_during_execution"}"#);
        assert!(!t.over);
    }

    #[test]
    fn a_message_is_echoed_then_answered_and_the_session_ends_after() {
        let mut t = Turns::default();
        t.prompt();
        assert_eq!(t.on_line(replay()), Heard::Nothing);
        t.sent(vec!["m1".into()]);
        // The first turn's result comes before the message was read: the
        // session goes on.
        assert_eq!(
            t.on_line(r#"{"type":"result","subtype":"success"}"#),
            Heard::Nothing
        );
        assert_eq!(t.on_line(replay()), Heard::Nothing);
        let a = r#"{"type":"assistant","message":{"content":[{"type":"text","text":"I'll keep the migration. Then the form."},{"type":"tool_use","id":"t","name":"Edit","input":{}}]}}"#;
        assert_eq!(
            t.on_line(a),
            Heard::Reply(
                vec!["m1".into()],
                "I'll keep the migration.".into(),
                vec!["m1".into()]
            )
        );
        assert_eq!(t.on_line(a), Heard::Nothing, "one reply");
        assert_eq!(
            t.on_line(r#"{"type":"result","subtype":"success"}"#),
            Heard::Close
        );
        assert!(t.closed);
    }

    /// Read once it works on with it, and told so once.
    #[test]
    fn a_message_is_read_when_claude_works_on_with_it() {
        let says =
            |block: &str| format!(r#"{{"type":"assistant","message":{{"content":[{block}]}}}}"#);
        let tool = says(r#"{"type":"tool_use","id":"t","name":"Edit","input":{}}"#);
        let thinks = says(r#"{"type":"thinking","thinking":"..."}"#);
        let mut t = Turns::default();
        t.prompt();
        t.on_line(replay());
        t.sent(vec!["m1".into()]);
        // Sent, but Claude doesn't have it yet.
        assert_eq!(t.on_line(&tool), Heard::Nothing);
        t.on_line(replay());
        assert_eq!(t.on_line(&thinks), Heard::Nothing);
        assert_eq!(t.on_line(&tool), Heard::Read(vec!["m1".into()]));
        assert_eq!(t.on_line(&tool), Heard::Nothing);
        assert_eq!(
            t.on_line(&says(r#"{"type":"text","text":"Done."}"#)),
            Heard::Reply(vec!["m1".into()], "Done.".into(), vec![])
        );
    }

    const CUT: &str = r#"{"type":"result","subtype":"error_during_execution","is_error":true,"terminal_reason":"aborted_tools"}"#;
    const DONE: &str = r#"{"type":"result","subtype":"success"}"#;

    #[test]
    fn an_interrupted_session_waits_and_goes_on() {
        let mut t = Turns::default();
        t.prompt();
        t.on_line(replay());
        t.interrupting = true;
        assert_eq!(t.on_line(CUT), Heard::Interrupted);
        assert!(t.waiting && !t.closed);
        t.sent(vec!["m1".into()]);
        assert!(!t.waiting);
        t.on_line(replay());
        assert_eq!(t.on_line(DONE), Heard::Close);
    }

    #[test]
    fn a_message_already_sent_goes_on_after_an_interrupt() {
        let mut t = Turns::default();
        t.prompt();
        t.on_line(replay());
        t.sent(vec!["m1".into()]);
        t.interrupting = true;
        assert_eq!(t.on_line(CUT), Heard::Nothing);
        assert!(!t.waiting && !t.interrupting);
        t.on_line(replay());
        assert_eq!(t.on_line(DONE), Heard::Close);
    }

    #[test]
    fn a_message_read_at_once_is_not_the_end() {
        // The turn it cut says "success" with nothing in it, before or
        // after the message is echoed.
        let cut = r#"{"type":"result","subtype":"success","result":"","terminal_reason":"aborted_tools"}"#;
        let mut t = Turns::default();
        t.prompt();
        t.on_line(replay());
        t.sent(vec!["m1".into()]);
        t.cutting = true;
        t.on_line(replay());
        assert_eq!(t.on_line(cut), Heard::Nothing);
        assert!(!t.closed);
        assert_eq!(t.on_line(DONE), Heard::Close);
    }

    #[test]
    fn an_error_nobody_asked_for_ends_the_session() {
        let mut t = Turns::default();
        t.prompt();
        t.on_line(replay());
        assert_eq!(t.on_line(CUT), Heard::Close);
    }

    #[test]
    fn a_turn_that_ended_first_is_no_interrupt() {
        let mut t = Turns::default();
        t.prompt();
        t.on_line(replay());
        t.interrupting = true;
        assert_eq!(t.on_line(DONE), Heard::Close);
        assert!(!t.waiting);
    }

    #[test]
    fn the_prompt_line_moves_into_the_input() {
        let (a, line) = args(vec![
            "-p".into(),
            "Work the run.".into(),
            "--output-format".into(),
            "stream-json".into(),
        ]);
        assert_eq!(line, "Work the run.");
        assert_eq!(
            a,
            vec![
                "-p",
                "--input-format",
                "stream-json",
                "--replay-user-messages",
                "--output-format",
                "stream-json"
            ]
        );
    }
}
