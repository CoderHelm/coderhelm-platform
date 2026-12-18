//! The worker's side of `common::aws_access`: re-checking an account's
//! access for runs that wait on it, and the target the account's reads go
//! through (its own role, or the hand-made role the team adopted).

use common::aws_access::{reader, Access, Need};
use common::live::aws::{assume, AwsTarget, TeamSession};
use common::live::aws_account::{self, AwsAccount};
use tracing::warn;

use crate::WorkerState;

/// The AWS targets of the team's data sources (the hand-made roles they
/// read through).
pub async fn source_targets(state: &WorkerState, team_id: &str) -> Vec<(String, AwsTarget)> {
    common::live::store::list_sources(&state.dynamo, &state.config.settings_table_name, team_id)
        .await
        .unwrap_or_default()
        .into_iter()
        .filter_map(|s| s.aws.clone().map(|t| (s.name.clone(), t)))
        .collect()
}

/// What a re-check of one account found.
pub struct Recheck {
    session: Option<TeamSession>,
    role_arn: String,
    /// What the account's access stack holds, when it finished.
    applied: Option<Access>,
}

/// A stack status that means its policies are in place.
pub fn complete(status: &str) -> bool {
    matches!(
        status,
        "CREATE_COMPLETE" | "UPDATE_COMPLETE" | "UPDATE_ROLLBACK_COMPLETE"
    )
}

impl Recheck {
    /// The role may take what `need` asks for now: the stack holds it, or
    /// IAM's simulator on the role says so.
    pub async fn granted(&self, need: &Need) -> bool {
        if self
            .applied
            .as_ref()
            .is_some_and(|a| common::aws_access::covers(a, need))
        {
            return true;
        }
        match &self.session {
            Some(s) => reader::granted(s, &self.role_arn, need).await == Some(true),
            None => false,
        }
    }
}

/// Reads `account`'s access stack as the team's role, keeps what it holds
/// on the account, and returns what a run's needs are checked against.
/// `None` when the account isn't connected.
pub async fn recheck(state: &WorkerState, team_id: &str, account: &str) -> Option<Recheck> {
    let table = &state.config.aws_insights_table_name;
    let a: AwsAccount = aws_account::list(&state.dynamo, table, team_id)
        .await
        .ok()?
        .into_iter()
        .find(|a| a.account == account)?;
    let sources: Vec<AwsTarget> = source_targets(state, team_id)
        .await
        .into_iter()
        .map(|(_, t)| t)
        .collect();
    let target = common::aws_access::target_for(&a, &sources);
    let session = match assume(&state.sts, &target, "access-recheck").await {
        Ok(s) => s,
        Err(e) => {
            warn!(team_id, account, error = %e.message, "Could not take on the team's role to re-check its AWS access");
            return Some(Recheck {
                session: None,
                role_arn: target.role_arn,
                applied: None,
            });
        }
    };
    let role = a.access_role();
    let applied = match reader::stack(&session, &a.region, &role).await {
        Ok(found) => {
            let now = chrono::Utc::now().to_rfc3339();
            let (held, status) = match &found {
                Some((held, status)) => (Some(held), status.as_str()),
                None => (None, ""),
            };
            if let Err(e) = aws_account::save_access_applied(
                &state.dynamo,
                table,
                team_id,
                account,
                held,
                status,
                &now,
            )
            .await
            {
                warn!(team_id, account, error = %e, "Could not keep what the access stack holds");
            }
            found.filter(|(_, st)| complete(st)).map(|(held, _)| held)
        }
        Err(e) => {
            warn!(team_id, account, error = %e, "Could not read the account's access stack");
            None
        }
    };
    Some(Recheck {
        session: Some(session),
        role_arn: target.role_arn,
        applied,
    })
}
