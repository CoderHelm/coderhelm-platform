//! A run in the person's own Claude Code, from taking it over to what they
//! chose after leaving Claude.
//!
//! [`open`] is the one way in: `coderhelm takeover`, the run list, a window
//! the background service opened, and a ticket the person works on
//! themselves all call it.

/// Where the person came from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum From {
    /// `coderhelm takeover <run>` in a terminal, also in a window the
    /// background service opened.
    Command,
    /// A key in the run list, which put the terminal back first.
    Screen,
    /// A ticket the person works on themselves; its run is theirs already.
    Ticket,
}

/// How it ended.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Outcome {
    /// CoderHelm goes on from the person's work.
    GivenBack,
    /// The run stays theirs, with its copy.
    Kept,
    /// It couldn't be taken over or opened; the reason, already shown.
    NotOpened(String),
}

impl Outcome {
    /// The exit code of a command that ends with this.
    pub fn code(&self) -> i32 {
        match self {
            Outcome::GivenBack | Outcome::Kept => 0,
            Outcome::NotOpened(_) => 1,
        }
    }
}

/// Takes the run over when it isn't the person's yet, opens Claude in its
/// copy in this terminal, and asks what to do with the work afterwards.
pub fn open(run_id: &str, _from: From) -> Outcome {
    match crate::handover::cmd_takeover(&[run_id.to_string()]) {
        0 => Outcome::Kept,
        _ => Outcome::NotOpened("The run wasn't taken over.".into()),
    }
}
