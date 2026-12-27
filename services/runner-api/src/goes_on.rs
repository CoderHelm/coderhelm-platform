//! A round that starts again on a machine goes on from the work a machine
//! sent of it before. CoderHelm keeps the last checkpoint; the claim's
//! answer says that there is one ([`crate::run::Claimed::sent`]), and the
//! machine gets it with `POST /api/runner/runs/{run_id}/sent`.
//!
//! A runner whose poll doesn't name [`CAN_GO_ON`] would begin from nothing,
//! so it is offered such a round only when its person chose that.

use serde::{Deserialize, Serialize};

use crate::upload::UploadCommit;

/// The word a runner puts in the poll's `can` when it goes on from the work
/// sent before.
pub const CAN_GO_ON: &str = "go_on_from_sent";

/// The work sent before clashes with what the round starts from now.
pub const CLASHES: &str = "R-SENT-CLASHES";
/// The work sent before couldn't be got or put into the copy.
pub const NOT_GOT: &str = "R-SENT-NOT-GOT";
/// The changes kept on the machine, which its person picked over the work
/// sent before, clash with what the round starts from now.
pub const KEPT_CLASHES: &str = "R-KEPT-CLASHES";

/// Which work it is, in words for a person.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct SentBefore {
    /// When it was sent (RFC 3339); empty when an older server took it.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub at: String,
    /// The name of the machine that sent it.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub machine: String,
    /// It is the machine that asks.
    #[serde(default)]
    pub here: bool,
}

/// `POST /api/runner/runs/{run_id}/sent`: the round as it was claimed.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct SentPost {
    pub round: u32,
    pub epoch: u64,
}

/// The work itself: `commits` on top of `base_sha`, as they were accepted.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct SentWork {
    pub base_sha: String,
    pub commits: Vec<UploadCommit>,
}
