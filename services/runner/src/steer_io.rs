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
    /// Claude's first words after the messages `ids`.
    Reply(Vec<String>, String),
}

/// The turns sent to the session.
#[derive(Debug, Default)]
pub struct Turns {
    /// Sent turns not echoed yet, oldest first: the prompt is `None`.
    sent: std::collections::VecDeque<Vec<String>>,
    /// Messages echoed, waiting for Claude's next words.
    awaiting: Vec<String>,
    /// Stdin is closed: nothing more can be sent.
    pub closed: bool,
}

impl Turns {
    /// The prompt was sent.
    pub fn prompt(&mut self) {
        self.sent.push_back(Vec::new());
    }

    /// Messages `ids` were sent as one turn.
    pub fn sent(&mut self, ids: Vec<String>) {
        self.sent.push_back(ids);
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
                if text.trim().is_empty() {
                    return Heard::Nothing;
                }
                Heard::Reply(
                    std::mem::take(&mut self.awaiting),
                    runner_api::steer::reply_line(&text),
                )
            }
            Some("result") if self.sent.is_empty() && !self.closed => {
                self.closed = true;
                Heard::Close
            }
            _ => Heard::Nothing,
        }
    }
}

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
            Heard::Reply(vec!["m1".into()], "I'll keep the migration.".into())
        );
        assert_eq!(t.on_line(a), Heard::Nothing, "one reply");
        assert_eq!(
            t.on_line(r#"{"type":"result","subtype":"success"}"#),
            Heard::Close
        );
        assert!(t.closed);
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
