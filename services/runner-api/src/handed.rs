//! Handing a run between CoderHelm and the person, both ways.
//!
//! - **Take over on my machine.** The person takes their own run over (the
//!   run page, `coderhelm takeover`, or `/coderhelm:takeover`). The lease
//!   moves to the person, so nothing of CoderHelm's writes for the run. A
//!   runner that says it can ([`CAN_HAND_OVER`] in the poll's `can`) gets
//!   [`crate::poll::LeaseVerdict::HandedOver`] for the round it was
//!   working: it stops Claude, commits the work so far in the run's copy
//!   and keeps the copy and Claude's session for the person, then sends
//!   the work as a [`HandedKind::Copy`] so the run page and the cloud have
//!   it too. A runner that doesn't say so is fenced out as before.
//! - **Give it back.** The person's changes in the copy (their commits and
//!   their uncommitted edits) go back as a [`HandedKind::GiveBack`]; the
//!   gate checks them like any upload, and the run goes on from them.
//!   From the dashboard, the machine holding the copy is told in the poll's
//!   `give_back` and sends it by itself.
//!
//! - **Give it back by its branch.** A server that can take work back from
//!   the branch names it in [`TakeoverAnswer::push_to`]. The person's own
//!   git pushes the work there, and the give-back says what was pushed
//!   ([`Pushed`]) in place of carrying it. The server reads the branch and
//!   takes it back only when that work is on it. A runner looks at
//!   `push_to` before it pushes anything: with it empty the person keeps
//!   the run, since an older server reads such a give-back as "nothing
//!   changed".
//!
//! Both are `POST /api/runner/runs/{run_id}/handed`, allowed only while the
//! run is taken over by the machine's own person.

use serde::{Deserialize, Serialize};

use crate::upload::{GateNote, UploadCommit, Verdict};

/// The word a runner puts in the poll's `can` when it keeps the copy and
/// the session at a takeover.
pub const CAN_HAND_OVER: &str = "hand_over";

/// What a handed post carries.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum HandedKind {
    /// The round's work so far, at the takeover: kept as the run's
    /// checkpoint; the run stays with the person.
    Copy,
    /// The person's changes: kept as the run's checkpoint, and the run
    /// goes on from them.
    GiveBack,
    /// The run page asked this machine for a give-back that didn't happen:
    /// `note` says why, for the page. Nothing changes on the run. An older
    /// server refuses the word.
    Stays,
}

/// `POST /api/runner/runs/{run_id}/handed`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct HandedPost {
    pub kind: HandedKind,
    /// The round the copy was made for.
    pub round: u32,
    /// The commit the copy started from (the round's brief `base_sha`).
    pub base_sha: String,
    /// [`crate::upload::diff_hash`] of `commits`.
    pub diff_hash: String,
    /// Empty for a give-back with nothing changed: the run goes on from
    /// its branch as it is.
    #[serde(default)]
    pub commits: Vec<UploadCommit>,
    /// A give-back whose work is already on the run's branch; `commits` is
    /// empty then. Only after a takeover answered with `push_to`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pushed: Option<Pushed>,
    /// What the person says goes on with the run, in their words.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub note: String,
    /// The question this give-back answers ([`HandedAnswer::question`]):
    /// the person was asked, and it goes on all the same. Empty when nothing
    /// was asked. Absent from an older runner, whose next give-back after a
    /// question is the answer.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub answers: Option<String>,
    /// Whether this copy was made from the run's branch. `false`: it is the
    /// one a round worked in. Absent when that isn't known, and from an
    /// older runner.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub from_branch: Option<bool>,
}

/// What the person pushed to the run's branch before giving it back.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct Pushed {
    /// `owner/name`.
    pub repo: String,
    /// The branch [`TakeoverAnswer::push_to`] named.
    pub branch: String,
    /// The full id of the last commit pushed, read back from GitHub.
    pub head: String,
}

/// The answer to [`HandedPost`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct HandedAnswer {
    pub verdict: Verdict,
    /// Why refused (a secret, a refused path), never a value.
    #[serde(default)]
    pub notes: Vec<GateNote>,
    /// One sentence for the person.
    pub message: String,
    /// It was refused to ask the person something, said in `notes`. Giving
    /// it back again with this in [`HandedPost::answers`] is their yes.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub question: String,
}

/// Why a taken-over run has no branch to give it back by.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct NoPush {
    /// `planning`, `several_repositories`, `no_ticket`, `no_branch`,
    /// `other_machine`, `updating` or `unknown`. With the last two, asking
    /// again later can answer a branch. A newer server may send others.
    pub code: String,
    /// The same in a sentence, for the person.
    pub message: String,
}

/// `POST /api/runner/runs/{run_id}/takeover`. Sent without a body it reads
/// as this with nothing set.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct TakeoverPost {
    /// This machine makes a copy for the person when no other keeps one.
    /// The run page's give-back then asks this machine for it.
    #[serde(default)]
    pub keeps_copy: bool,
    /// Whether that copy is made from the run's branch, because no round
    /// left one on this machine. Absent when that can't be told, and from an
    /// older runner.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub from_branch: Option<bool>,
}

/// `GET /api/runner/runs/{run_id}/takeover`: whose a run is now. Asking
/// changes nothing. A server that has no such route answers 404 or 405.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct TakeoverStatus {
    /// `yours`: the machine's person has it. `given_back`: they had it, and
    /// it went on. `someone_else`: another person has it. `ended`: nothing
    /// goes on with it. `not_taken`: nobody has it. Read any other word as
    /// not yours.
    pub whose: String,
    /// As [`TakeoverAnswer::push_to`]; only while it is `yours`.
    #[serde(default)]
    pub push_to: String,
    /// As [`TakeoverAnswer::no_push`]; only while it is `yours`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub no_push: Option<NoPush>,
    /// Which takeover of the person's this is, while it is `yours` or
    /// `ended`: the same value for as long as it is the same one. Compare
    /// it only for being equal.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub taken_at: String,
    /// One sentence for the person.
    pub message: String,
}

/// `POST /api/runner/runs/{run_id}/takeover` (and the person's own route):
/// what the person now holds.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct TakeoverAnswer {
    pub run_id: String,
    pub ticket: String,
    pub repo: String,
    #[serde(default)]
    pub branch: String,
    #[serde(default)]
    pub pull_request: String,
    #[serde(default)]
    pub base_sha: String,
    /// The run's round, for [`HandedPost::round`] of a copy made now.
    #[serde(default)]
    pub round: u32,
    /// The branch the person's work goes on before a give-back
    /// ([`HandedPost::pushed`]). Empty: this run can't be given back that
    /// way ([`Self::no_push`] says why), and with changes it stays with the
    /// person.
    #[serde(default)]
    pub push_to: String,
    /// Why `push_to` is empty; absent when it names a branch, and from an
    /// older server.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub no_push: Option<NoPush>,
    /// A round was writing: its machine stops at its next heartbeat.
    pub was_writing: bool,
    /// The machine that was writing keeps the run's copy for the person.
    #[serde(default)]
    pub copy_on: String,
    /// Which takeover this is ([`TakeoverStatus::taken_at`]).
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub taken_at: String,
    pub message: String,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn kinds_on_the_wire() {
        assert_eq!(
            serde_json::to_value(HandedKind::GiveBack).unwrap(),
            "give_back"
        );
        let p: HandedPost = serde_json::from_value(serde_json::json!({
            "kind": "copy", "round": 2, "base_sha": "a".repeat(40), "diff_hash": "h"
        }))
        .unwrap();
        assert!(p.commits.is_empty());
        assert!(p.pushed.is_none() && p.note.is_empty());
        assert_eq!(p.kind, HandedKind::Copy);
    }
}
