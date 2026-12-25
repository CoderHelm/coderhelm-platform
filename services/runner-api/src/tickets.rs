//! The person's own tickets on their machine, and starting one with them.
//!
//! - `GET /api/runner/tickets`: the tickets the person can work on, their own
//!   first and then the ones nobody has, each with where it stands. With
//!   `?q=` the ones a word finds, finished ones too.
//! - `POST /api/runner/tickets/start`: the ticket's one run, with the person
//!   from its first moment: no round starts, no model is called, and nobody
//!   else (CoderHelm included) can start the ticket while they have it. The
//!   answer has what the machine makes the copy from.
//!
//! A ticket's words are data everywhere: never a command, a file name or an
//! instruction.

use serde::{Deserialize, Serialize};

use crate::run::{Brief, CloneGrant};

/// The most tickets one answer lists.
pub const MAX_TICKETS: usize = 50;

/// Where a ticket stands.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum TicketState {
    #[default]
    Ready,
    /// The person works on it.
    WithYou,
    /// Another person works on it (`who`), or it is assigned to them.
    WithSomeone,
    /// CoderHelm works on it (`doing`).
    CoderHelm,
    /// CoderHelm started it and waits for an answer.
    NeedsAnswer,
    /// Its pull request is open (`pr_number`).
    PullRequest,
    /// Finished in the tracker.
    Done,
    /// A state from a newer server.
    #[serde(other)]
    Other,
}

/// One ticket of the list.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(default)]
pub struct TicketRow {
    /// `WEB-42`, or `owner/name#42` for a GitHub issue.
    pub key: String,
    pub title: String,
    /// The ticket's own page, `https` only; empty when not known.
    pub url: String,
    /// `owner/name`: where its work goes; empty when nobody knows yet.
    pub repo: String,
    /// It has work in more than one repository (`repo` is empty then).
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub repos: Vec<String>,
    pub state: TicketState,
    /// What CoderHelm does with it, in a word or two.
    #[serde(skip_serializing_if = "String::is_empty")]
    pub doing: String,
    /// CoderHelm's run of it can't be taken over by the person: what they
    /// can do instead, in a sentence. Empty when it can.
    #[serde(skip_serializing_if = "String::is_empty")]
    pub instead: String,
    /// Who has it.
    #[serde(skip_serializing_if = "String::is_empty")]
    pub who: String,
    /// The unfinished tickets it waits for. The person can start it anyway.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub waits_for: Vec<String>,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub run_id: String,
    #[serde(skip_serializing_if = "is_zero")]
    pub pr_number: u64,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub pr_url: String,
    /// Assigned to the person; false: nobody has it.
    pub mine: bool,
}

fn is_zero(n: &u64) -> bool {
    *n == 0
}

/// The answer of `GET /api/runner/tickets`.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(default)]
pub struct TicketList {
    pub tickets: Vec<TicketRow>,
    /// How many there are, listed or not.
    pub total: u32,
    /// When the tracker was read (RFC 3339); empty when it wasn't.
    pub as_of: String,
    /// What is missing from the list and what to do about it, in one
    /// sentence. Empty when nothing is.
    pub note: String,
    /// The tracker couldn't be read now, so a list kept from before is
    /// newer knowledge than this one.
    pub failed: bool,
    /// The repositories the person may start work in, for a ticket whose
    /// repository nobody knows.
    pub repos: Vec<String>,
}

/// `POST /api/runner/tickets/start`.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct StartWithMe {
    /// A ticket key, or a GitHub issue (`owner/name#42` or its address).
    pub ticket: String,
    /// `owner/name`, as the person picked it. Empty: the ticket's own.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub repo: String,
}

/// The answer to [`StartWithMe`].
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(default)]
pub struct StartedWithMe {
    pub run_id: String,
    pub ticket: String,
    /// The person had it already: nothing was started. The machine opens
    /// the copy it has, or makes one from `brief`.
    pub already: bool,
    /// The run's own branch, named when it was started.
    pub branch: String,
    /// Where the person's work goes before it is given back
    /// (`TakeoverAnswer::push_to`). Empty: it can't be given back that way.
    pub push_to: String,
    /// What the work starts from.
    pub brief: Option<Brief>,
    /// A read-only credential for the run's one repository.
    pub clone: Option<CloneGrant>,
    pub message: String,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_newer_servers_state_still_lists_the_ticket() {
        let l: TicketList = serde_json::from_str(
            r#"{"tickets":[{"key":"FERN-1","title":"A","state":"resting"},{"key":"FERN-2","state":"with_you"}],"more":1}"#,
        )
        .unwrap();
        assert_eq!(l.tickets[0].state, TicketState::Other);
        assert_eq!(l.tickets[1].state, TicketState::WithYou);
        assert_eq!(
            serde_json::to_value(TicketState::CoderHelm).unwrap(),
            "coder_helm"
        );
    }
}
