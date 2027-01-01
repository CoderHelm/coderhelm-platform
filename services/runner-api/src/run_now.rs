//! What a run does now, for a program that follows runs: the same answer
//! for a run in CoderHelm's cloud and for one on a person's machine.
//!
//! What isn't known is left out, so a reader never takes a guess or a zero
//! for a fact. States are words, not a closed list: a newer server may add
//! one, and an older runner must still read the rest of the answer.

use serde::{Deserialize, Serialize};

/// The states of a step and of a task.
pub const DONE: &str = "done";
pub const NOW: &str = "now";
pub const NEXT: &str = "next";
pub const STUCK: &str = "stuck";

/// What the person may do with a run now ([`RunNow::can`]): the commands of
/// the same names.
pub const SAY: &str = "say";
pub const ANSWER: &str = "answer";
pub const RETRY: &str = "retry";
pub const CANCEL: &str = "cancel";
/// Only on the machine that works on the run.
pub const INTERRUPT: &str = "interrupt";
pub const CONTINUE: &str = "continue";
/// Claude waits there for a yes or a no to a permission.
pub const ALLOW: &str = "allow";

/// Tokens the agent that works now holds in its context.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct ContextUse {
    /// In use now.
    #[cfg_attr(feature = "openapi", schema(example = 84200))]
    pub used: u64,
    /// The most it can hold. Left out when it isn't known.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "openapi", schema(example = 1000000))]
    pub limit: Option<u64>,
}

/// What a run does now. A field that isn't known is left out.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct RunNow {
    /// Whether something works on it at this moment. False while it waits
    /// for a person, its checks, a machine or its turn.
    #[cfg_attr(feature = "openapi", schema(example = true))]
    pub working: bool,
    /// Whether it waits for the person who asks.
    #[cfg_attr(feature = "openapi", schema(example = false))]
    pub needs_you: bool,
    /// What it does, waits for or came to, in one sentence.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    #[cfg_attr(
        feature = "openapi",
        schema(example = "Editing src/address/postcode.ts")
    )]
    pub now: String,
    /// Since when `now` is so (RFC 3339).
    #[serde(default, skip_serializing_if = "String::is_empty")]
    #[cfg_attr(feature = "openapi", schema(example = "2026-12-18T15:04:09Z"))]
    pub now_since: String,
    /// When it was last heard of (RFC 3339).
    #[serde(default, skip_serializing_if = "String::is_empty")]
    #[cfg_attr(feature = "openapi", schema(example = "2026-12-18T15:04:21Z"))]
    pub last_sign_of_life: String,
    /// When the run started (RFC 3339).
    #[serde(default, skip_serializing_if = "String::is_empty")]
    #[cfg_attr(feature = "openapi", schema(example = "2026-12-18T14:41:02Z"))]
    pub started_at: String,
    /// When the step it is in started (RFC 3339).
    #[serde(default, skip_serializing_if = "String::is_empty")]
    #[cfg_attr(feature = "openapi", schema(example = "2026-12-18T14:52:40Z"))]
    pub phase_since: String,
    /// The model that works on it now, by its name.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    #[cfg_attr(feature = "openapi", schema(example = "Opus 5.6"))]
    pub model: String,
    /// How hard that model thinks: `low`, `medium`, `high`...
    #[serde(default, skip_serializing_if = "String::is_empty")]
    #[cfg_attr(feature = "openapi", schema(example = "high"))]
    pub effort: String,
    /// The context of the agent that works on it now.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub context: Option<ContextUse>,
    /// How many tasks of its plan are done.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "openapi", schema(example = 3))]
    pub tasks_done: Option<u32>,
    /// How many tasks its plan has.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "openapi", schema(example = 7))]
    pub tasks_total: Option<u32>,
    /// What the person who asks may do with it now: `say`, `answer`,
    /// `retry`, `cancel`. What isn't here would be refused. A machine's own
    /// runs also have `interrupt`, `continue` and `allow` in its commands.
    #[cfg_attr(feature = "openapi", schema(example = json!(["say", "cancel"])))]
    pub can: Vec<String>,
}

/// A step of a run.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct RunStep {
    /// What the step is, in a sentence.
    pub title: String,
    /// `done`, `now` or `next`.
    pub state: String,
    /// When it started (RFC 3339). Left out for one that comes next, and
    /// when it isn't known.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub at: String,
    /// The command it ran. Only for a run on the machine that asks.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub command: String,
    /// The files it read or changed. Only for a run on the machine that asks.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub files: Vec<String>,
}

/// A task of a run's plan, in the plan's order.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct RunTask {
    pub id: String,
    pub title: String,
    /// `done`, `now`, `next` or `stuck`. Left out when it isn't known.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub state: String,
    /// RFC 3339.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub started_at: String,
    /// RFC 3339.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub done_at: String,
}

/// The plan a run works from.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct RunSpec {
    pub title: String,
    /// Where a person reads it.
    pub link: String,
    /// The plan as it was written, in Markdown.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub text: String,
}

/// How many of a pull request's checks are in each state.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct PullChecks {
    pub passed: u32,
    pub failed: u32,
    pub running: u32,
    pub queued: u32,
    /// Held for an approval in GitHub.
    pub waiting: u32,
    pub skipped: u32,
}

/// A pull request of a run.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct RunPull {
    pub url: String,
    pub number: u64,
    pub repo: String,
    /// `open`, `draft`, `merged` or `closed`.
    pub state: String,
    /// `passed`, `failed` or `running`. Left out when it isn't known.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub checks: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub check_counts: Option<PullChecks>,
    /// `approved`, `changes_requested` or `waiting` (for a person). Left out
    /// when there is no review and none is asked for.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub review: String,
}

/// `GET /api/runner/runs/{run_id}/now`: one run in full.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct RunView {
    pub live: RunNow,
    /// What it did, does and does next, oldest first.
    #[serde(default)]
    pub steps: Vec<RunStep>,
    #[serde(default)]
    pub tasks: Vec<RunTask>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub spec: Option<RunSpec>,
    /// Its own repository's pull request first.
    #[serde(default)]
    pub pull_requests: Vec<RunPull>,
    /// When it is expected to end (RFC 3339), and what that is based on.
    /// Both are left out when nothing says it.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub expected_end: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub expected_from: String,
}

/// A model id as people say it: `claude-sonnet-5-6` is "Sonnet 5.6",
/// `claude-haiku-4-5-20251001` is "Haiku 4.5". An id of another shape is
/// shown as it is.
pub fn model_name(id: &str) -> String {
    // Claude Code adds "[1m]" for the long context.
    let id = id.split('[').next().unwrap_or(id);
    let Some(rest) = id.strip_prefix("claude-") else {
        return id.to_string();
    };
    let mut parts = rest.split('-');
    let family = parts.next().unwrap_or_default();
    let nums: Vec<&str> = parts
        .take_while(|p| p.len() <= 2 && p.chars().all(|c| c.is_ascii_digit()))
        .collect();
    let mut c = family.chars();
    match c.next() {
        Some(f) if !nums.is_empty() => {
            format!(
                "{}{} {}",
                f.to_ascii_uppercase(),
                c.as_str(),
                nums.join(".")
            )
        }
        _ => id.to_string(),
    }
}

/// A step or a note a run in the cloud wrote, as a sentence: "Tool: read_file
/// — path: src/a.ts" is "Reading src/a.ts". `None` for a tool without words
/// here: the step it is in says more than the tool's name.
pub fn note_words(note: &str) -> Option<String> {
    let note = note.lines().next().unwrap_or_default().trim();
    let Some(told) = note.strip_prefix("Tool: ") else {
        return (!note.is_empty()).then(|| note.to_string());
    };
    let (tool, with) = told.split_once(" — ").unwrap_or((told, ""));
    let path = with
        .strip_prefix("path: ")
        .map(|p| p.split(", ").next().unwrap_or(p).trim())
        .filter(|p| !p.is_empty());
    let on = |doing: &str, other: &str| match path {
        Some(p) => format!("{doing} {p}"),
        None => format!("{doing} {other}"),
    };
    Some(match tool {
        "read_file" | "read_file_lines" => on("Reading", "a file"),
        "edit_file" => on("Editing", "a file"),
        "write_file" => on("Writing", "a file"),
        "batch_write" => "Writing several files".into(),
        "restore_file" => on("Putting back", "a file"),
        "read_tree" | "list_directory" => on("Looking through", "the files"),
        "search_code" | "code_search" | "code_symbol" => "Searching the code".into(),
        "get_diff" => "Reading what changed so far".into(),
        "run_checks" => "Running the checks".into(),
        "github_history" => "Reading the history on GitHub".into(),
        "check_url" => "Opening a page".into(),
        "bash" => "Running a command".into(),
        _ => return None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_model_goes_by_its_name() {
        for (id, name) in [
            ("claude-opus-5-6", "Opus 5.6"),
            ("claude-opus-5-6[1m]", "Opus 5.6"),
            ("claude-haiku-4-5-20251001", "Haiku 4.5"),
            ("another-model", "another-model"),
            ("claude-next", "claude-next"),
            ("", ""),
        ] {
            assert_eq!(model_name(id), name);
        }
    }

    #[test]
    fn a_note_is_a_sentence_and_never_a_tools_name() {
        for (note, words) in [
            ("Tool: read_file — path: src/a.ts", Some("Reading src/a.ts")),
            (
                "Tool: read_file_lines — path: src/a.ts, start_line: 4",
                Some("Reading src/a.ts"),
            ),
            ("Tool: bash — command: npm test", Some("Running a command")),
            ("Tool: get_diff", Some("Reading what changed so far")),
            ("Tool: some_new_thing — query: x", None),
            (
                "Opened the pull request\nmore",
                Some("Opened the pull request"),
            ),
            ("", None),
        ] {
            assert_eq!(note_words(note).as_deref(), words, "{note}");
        }
    }

    /// What isn't known isn't there, and an answer with less is still read.
    #[test]
    fn what_is_not_known_is_left_out() {
        let bare = serde_json::to_value(RunNow::default()).unwrap();
        let mut keys: Vec<&String> = bare.as_object().unwrap().keys().collect();
        keys.sort();
        assert_eq!(keys, ["can", "needs_you", "working"]);
        let view: RunView = serde_json::from_str(
            r#"{"live":{"working":true,"needs_you":false,"can":["say"],"later":1},
                "tasks":[{"id":"t1","title":"Add it","state":"a new word"}]}"#,
        )
        .unwrap();
        assert!(view.live.working && view.live.context.is_none());
        assert_eq!(view.tasks[0].state, "a new word");
    }
}
