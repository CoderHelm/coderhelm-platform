//! "Work on it in Claude Code" on the run page: Claude opens in a window on
//! the person's own machine, with nothing typed.
//!
//! - The page takes the run over for the person (`crate::handed`) and asks
//!   the machine that has the run's copy to open it: the poll's `open`
//!   ([`OpenAsk`]), which names the run and nothing else. The runner looks
//!   the run up in its own record of copies, checks it is that person's and
//!   on this machine, and builds the rest itself.
//! - The machine says how each copy it keeps is doing ([`CopyHere`]) in its
//!   poll, so the page shows whether Claude is open, or why no window came.
//! - Only a runner whose poll named [`CAN_OPEN_CLAUDE`] is asked. An older
//!   one keeps "Take over on my machine".

use serde::{Deserialize, Serialize};

/// The word a runner puts in the poll's `can` when it opens Claude for a
/// run the person took over on the page.
pub const CAN_OPEN_CLAUDE: &str = "open_claude";

/// The word a runner puts in the poll's `can` when it gives work back by
/// the run's branch ([`crate::handed::HandedPost`]).
pub const CAN_GIVE_BACK_BY_BRANCH: &str = "give_back_by_branch";

/// The word a runner puts in the poll's `can` when it can be asked to open a
/// run of the person's it named no copy of: it looks on its disk, and gets
/// the code from the run's branch when there is none.
pub const CAN_OPEN_WITHOUT_COPY: &str = "open_without_copy";

/// How long after the press a window may still open. A machine that wakes
/// later is told, and opens nothing by itself.
pub const OPEN_WITHIN_SECS: i64 = 180;

/// A machine that says nothing for this long after "Give it back" was
/// pressed didn't answer.
pub const ANSWERS_WITHIN_SECS: i64 = 180;

/// A machine not heard from for this long is offline to the page.
pub const OFFLINE_SECS: i64 = 120;

/// One press of the button, for the machine that has the copy.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct OpenAsk {
    pub run_id: String,
    /// The press is older than [`OPEN_WITHIN_SECS`]: say it, open nothing.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub late: bool,
    /// Names this press. A machine that finds no copy says it back
    /// ([`CopyHere::no_copy`]).
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub ask: String,
    /// "Give it back" was pressed for a run the machine named no copy of:
    /// only look for it and say what was found; open nothing.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub look: bool,
}

/// How a copy the person has is doing on its machine.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum CopyStep {
    /// The round is stopping, and its copy isn't kept yet. Said by the
    /// server only.
    Stopping,
    /// A window is on its way.
    Opening,
    /// Claude is open.
    Open,
    /// Claude was left, and that window asks what to do with the work.
    Asking,
    /// The work is going to the run's branch.
    Sending,
    /// The button was pressed and no window came ([`CopyHere::why`]).
    NotOpened,
    /// "Give it back" was pressed on the page, and the machine hasn't said
    /// anything since. Said by the server only.
    BackPressed,
    /// The same, for longer than [`ANSWERS_WITHIN_SECS`].
    NoAnswer,
    /// The copy is there and nothing is open; also a step this side doesn't
    /// know.
    #[default]
    #[serde(other)]
    Kept,
}

/// Why no window came.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum NoWindow {
    /// The screen was locked, or nobody was at it.
    Locked,
    /// "Open Claude on this Mac from a run's page" is off.
    TurnedOff,
    /// This machine opens no windows (Linux).
    NoWindows,
    /// The machine heard of the press too late.
    Late,
    /// The terminal was asked to open and Claude never started in it.
    #[default]
    #[serde(other)]
    Failed,
}

/// One copy the machine keeps for the person.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct CopyHere {
    pub run_id: String,
    #[serde(default)]
    pub step: CopyStep,
    /// With `not_opened`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub why: Option<NoWindow>,
    /// With `not_opened`, for a run with no copy on the machine: why it
    /// couldn't get one, in words for the person.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub failed: String,
    /// The last press ([`OpenAsk::ask`]), while nothing of the run is on this
    /// machine's disk and nothing of it is on its way there.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub no_copy: String,
    /// "Give it back" was pressed on the page while Claude was open: the
    /// answer is waited for in that window.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub back_asked: bool,
    /// Why the last "Give it back" from the page didn't go through, in words
    /// for the person. The run and its work are still theirs.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub back_failed: String,
    /// Trying that again can help.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub back_again: bool,
}

/// Why the page can't open Claude on the machine now.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum CantOpen {
    /// The machine wasn't heard from lately.
    Offline,
    /// Its CoderHelm is too old to be asked.
    OldRunner,
    /// No copy of the run is on a machine of the person.
    NoCopy,
}

/// How "Give it back" goes for this run.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum GiveBackWay {
    /// The work goes on the run's branch, and the run goes on from it.
    Branch,
    /// An older runner: as it did before.
    Older,
    /// It can't be taken back for now; the work stays on the machine.
    Not,
}

/// The run page's "in Claude Code" part, for the run's own person only.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct ClaudeHere {
    /// The person's machine that has the run, or will keep its copy.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub machine: String,
    /// The button works now; otherwise `cant_open` says why.
    pub can_open: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cant_open: Option<CantOpen>,
    /// How the copy is doing, once the run is with the person.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub step: Option<CopyStep>,
    /// With `not_opened`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub why: Option<NoWindow>,
    /// With `not_opened`: the machine has no copy, and why it couldn't get
    /// one, in words for the person.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub failed: String,
    /// The machine looked and has nothing of the run: it can go back right
    /// away, from its branch as it is.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub no_copy: bool,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub back_asked: bool,
    /// Why the last "Give it back" from the page didn't go through, in words
    /// for the person. The run and its work are still theirs.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub back_failed: String,
    /// Trying that again can help.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub back_again: bool,
    pub give_back: GiveBackWay,
    /// It has no plan yet. The page asks before it takes such a run over, and
    /// says there when changes can't go back (`no_push`).
    #[serde(default)]
    pub planning: bool,
    /// Why it can't go back by its branch, when the server can say.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub no_push: Option<crate::handed::NoPush>,
    /// Somebody wrote to the run since; it takes that up once it goes on.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub waiting: bool,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_step_or_reason_of_a_newer_runner_reads_as_the_plain_one() {
        let c: CopyHere = serde_json::from_value(serde_json::json!({
            "run_id": "run_1", "step": "dancing", "why": "eclipse"
        }))
        .unwrap();
        assert_eq!(c.step, CopyStep::Kept);
        assert_eq!(c.why, Some(NoWindow::Failed));
        assert_eq!(
            serde_json::to_value(CopyStep::NotOpened).unwrap(),
            "not_opened"
        );
    }

    #[test]
    fn a_press_names_the_run_and_nothing_else() {
        let a = OpenAsk {
            run_id: "run_1".into(),
            late: false,
            ask: String::new(),
            look: false,
        };
        assert_eq!(
            serde_json::to_value(&a).unwrap(),
            serde_json::json!({"run_id": "run_1"})
        );
    }
}
