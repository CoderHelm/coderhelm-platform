//! What a criterion's proof came to, and what it takes to say "fails".
//!
//! "Fails" is said of the change, so it needs evidence, and a [`Failure`]
//! can't be built without it: its fields are this module's own, and
//! [`Failure::of`] is the only thing that makes one. It asks that
//!
//! - the page opened ([`Leg::opened`]);
//! - everything the page draws with was reached ([`Leg::unreached`]);
//! - the app's own server had answered ([`Leg::waiting`]), and no answer of
//!   it said that it broke, unless the same one is well without the change
//!   ([`Leg::broke`]);
//! - the check looks for something real: a name or a text the code or the
//!   page holds ([`Held`]).
//!
//! Without all of it the criterion couldn't be checked, and says why.
//!
//! ```compile_fail,E0451
//! use common::ui_proof::{Failure, Held};
//! let made_up = Failure { says: "x".into(), error: "y".into(), held: Held::Code };
//! ```

use serde::{Deserialize, Serialize};

use super::{CriterionProof, Leg};

/// A request the app's own server answered with an error of its own (500 and
/// up). A server the sandbox doesn't have, asked through the app, answers
/// the same way, so it is the change's doing only when the other side's app
/// answered the same request well at the same step.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct Broke {
    /// `GET /api/cart`.
    pub asked: String,
    pub status: u16,
    pub other: Other,
}

/// What the other side's app answered to the same request at the same step.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Other {
    /// Not known: it wasn't asked there, or that side wasn't run.
    #[default]
    Unknown,
    /// An error too.
    Same,
    /// It answered well.
    Fine,
}

/// Where what a check looks for was found, whether the check passed or not.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Held {
    /// Nowhere: the check may look for something that was never there.
    #[default]
    Nowhere,
    /// In the code of the side it ran on ([`super::scenario::ground`]).
    Code,
    /// On the page itself, when the check ran; for the base, on the pull
    /// request's page too: what was seen there is real, and its absence
    /// before the change is what the base is run for.
    Page,
}

/// A check that failed on a page that opened with all it needs, looking for
/// something real. Made by [`Failure::of`] only.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Failure {
    says: String,
    error: String,
    held: Held,
}

impl Failure {
    /// The failure a side's run proves; why it proves none, when a check
    /// didn't pass but the evidence isn't there; `None` when none failed.
    pub fn of(leg: &Leg) -> Option<Result<Failure, String>> {
        let a = leg.failed()?;
        let short = if !leg.opened {
            "the page wasn't seen to open".to_string()
        } else if !leg.unreached.is_empty() {
            format!(
                "the page asks {}, which the sandbox couldn't reach; add it to the hosts the sandbox may reach",
                super::listed(&leg.unreached)
            )
        } else if let Some(asked) = leg.waiting.first() {
            format!("the app had not answered `{asked}` yet, so it was still building the page")
        } else if let Some(b) = leg.broke.iter().find(|b| b.other != Other::Fine) {
            format!(
                "the app's own server answered {} to `{}`{}",
                b.status,
                b.asked,
                match b.other {
                    Other::Same => " on both sides, so the change isn't what broke it",
                    _ => ", and nothing shows whether it did so before the change",
                }
            )
        } else if a.held == Held::Nowhere {
            "what it looks for is neither in the code nor on the page".to_string()
        } else {
            return Some(Ok(Failure {
                says: a.says.clone(),
                error: crate::truncate_str(a.error.trim(), 200).to_string(),
                held: a.held,
            }));
        };
        Some(Err(short))
    }

    pub fn held(&self) -> Held {
        self.held
    }

    /// "\"The total shows\" failed: it is still visible".
    pub fn words(&self) -> String {
        if self.error.is_empty() {
            format!("\"{}\" failed", self.says)
        } else {
            format!("\"{}\" failed: {}", self.says, self.error)
        }
    }
}

/// Turns a check marked failed without the evidence for it into one that
/// couldn't be made, so that it reads the same everywhere it is shown.
pub(super) fn only_proven(leg: &mut Leg) {
    let Some(Err(why)) = Failure::of(leg) else {
        return;
    };
    for a in &mut leg.assertions {
        if a.passed == Some(false) {
            a.passed = None;
            a.error.clone_from(&why);
        }
        if a.passed.is_none() && a.phone_passed == Some(false) {
            a.phone_passed = None;
        }
    }
    if leg.why.is_empty() {
        leg.why = why;
    }
}

/// What one criterion's proof came to.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Verdict {
    /// Passes on the head and failed on the base: the change shows.
    Shown,
    /// Passes on the head and on the base: true before the change too.
    AlreadyTrue,
    /// Passes on the head; the base was left out on purpose.
    Works,
    /// Passes on the head; the base couldn't be run (why).
    HeadOnly(String),
    /// Fails on the head: the change doesn't do it yet.
    Fails(Failure),
    /// The head couldn't be run, or not all of it, or what it found proves
    /// nothing (why).
    Unverified(String),
}

impl Verdict {
    /// Counts as passing for a repository that requires the proof.
    pub fn passes(&self) -> bool {
        matches!(
            self,
            Verdict::Shown | Verdict::AlreadyTrue | Verdict::Works | Verdict::HeadOnly(_)
        )
    }

    /// Its name for the run page.
    pub(super) fn name(&self) -> &'static str {
        match self {
            Verdict::Shown => "shown",
            Verdict::AlreadyTrue => "already_true",
            Verdict::Works | Verdict::HeadOnly(_) => "head_only",
            Verdict::Fails(_) => "fails",
            Verdict::Unverified(_) => "unverified",
        }
    }
}

impl CriterionProof {
    pub(in crate::ui_proof) fn verdict(&self) -> Verdict {
        if !self.why.is_empty() {
            return Verdict::Unverified(self.why.clone());
        }
        if !self.head.ran {
            return Verdict::Unverified(if self.head.why.is_empty() {
                "the scenario didn't run on the head".into()
            } else {
                self.head.why.clone()
            });
        }
        match Failure::of(&self.head) {
            Some(Ok(f)) => return Verdict::Fails(f),
            Some(Err(why)) => return Verdict::Unverified(why),
            None => {}
        }
        if let Some(a) = self.head.not_run() {
            let why = if a.error.is_empty() {
                self.head.why.as_str()
            } else {
                a.error.as_str()
            };
            return Verdict::Unverified(format!("\"{}\" wasn't run: {why}", a.says));
        }
        if self.head.assertions.is_empty() {
            return Verdict::Unverified("the scenario asserts nothing".into());
        }
        if self.base.skipped {
            return Verdict::Works;
        }
        if !self.base.ran {
            return Verdict::HeadOnly(if self.base.why.is_empty() {
                "the base wasn't run".into()
            } else {
                self.base.why.clone()
            });
        }
        // "Broken before" is said of the base with the same evidence.
        match Failure::of(&self.base) {
            Some(Ok(_)) => Verdict::Shown,
            Some(Err(why)) => Verdict::HeadOnly(why),
            None if self.base.passed() => Verdict::AlreadyTrue,
            None => Verdict::HeadOnly(
                self.base
                    .not_run()
                    .map(|a| format!("\"{}\" wasn't run on the base: {}", a.says, a.error))
                    .unwrap_or_else(|| "the base run asserted nothing".into()),
            ),
        }
    }
}
