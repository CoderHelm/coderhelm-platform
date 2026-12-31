//! The GitHub installations a team has: one per account it connected.
//!
//! The first is on the team's own record (teams table, `META`), as it always
//! was. Each further one is a row beside it, `GHINST#<installation id>`, with
//! the account's login in `github_org`. Both carry
//! `github_installation_id`, so `github-installation-index` finds the team
//! from either.
//!
//! Work on a repository goes through the installation of that repository's
//! owner ([`for_owner`]). It is never guessed: with several, an owner none of
//! them is for has none.

use aws_sdk_dynamodb::types::AttributeValue;
use aws_sdk_dynamodb::Client;

/// The sort key of a further installation's row, before its id.
pub const PREFIX: &str = "GHINST#";

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Installation {
    pub id: u64,
    /// The account's login. Empty on old records that never kept it.
    pub account: String,
}

/// Every installation of the team, the one on its own record first. A read
/// that fails is an error, never a shorter list.
pub async fn all(
    dynamo: &Client,
    teams_table: &str,
    team_id: &str,
) -> Result<Vec<Installation>, String> {
    let mut out: Vec<Installation> = first(dynamo, teams_table, team_id)
        .await?
        .into_iter()
        .collect();
    let rows = dynamo
        .query()
        .table_name(teams_table)
        .key_condition_expression("team_id = :t AND begins_with(sk, :p)")
        .expression_attribute_values(":t", AttributeValue::S(team_id.to_string()))
        .expression_attribute_values(":p", AttributeValue::S(PREFIX.to_string()))
        .consistent_read(true)
        .into_paginator()
        .items()
        .send()
        .collect::<Result<Vec<_>, _>>()
        .await
        .map_err(|e| crate::run_fail::error_text(&e))?;
    for i in rows.iter().filter_map(read) {
        if !out.iter().any(|o| o.id == i.id) {
            out.push(i);
        }
    }
    Ok(out)
}

/// The installation on the team's own record.
pub async fn first(
    dynamo: &Client,
    teams_table: &str,
    team_id: &str,
) -> Result<Option<Installation>, String> {
    let r = dynamo
        .get_item()
        .table_name(teams_table)
        .key("team_id", AttributeValue::S(team_id.to_string()))
        .key("sk", AttributeValue::S("META".to_string()))
        .projection_expression("github_installation_id, github_org")
        .consistent_read(true)
        .send()
        .await
        .map_err(|e| crate::run_fail::error_text(&e))?;
    Ok(r.item().and_then(read))
}

fn read(row: &std::collections::HashMap<String, AttributeValue>) -> Option<Installation> {
    let id = row.get("github_installation_id")?.as_n().ok()?;
    Some(Installation {
        id: id.parse().ok().filter(|id| *id > 0)?,
        account: row
            .get("github_org")
            .and_then(|v| v.as_s().ok())
            .cloned()
            .unwrap_or_default(),
    })
}

/// The one of `team`'s installations that is for `owner`'s repositories
/// (GitHub logins don't tell upper and lower case apart). A team with a
/// single one uses it for everything, as it always did: GitHub refuses what
/// it can't reach. With several, an owner that matches none has none.
pub fn for_owner<'a>(team: &'a [Installation], owner: &str) -> Option<&'a Installation> {
    match team {
        [only] => Some(only),
        many => many
            .iter()
            .find(|i| !i.account.is_empty() && i.account.eq_ignore_ascii_case(owner)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn inst(id: u64, account: &str) -> Installation {
        Installation {
            id,
            account: account.into(),
        }
    }

    #[test]
    fn a_repository_goes_through_its_owners_installation() {
        let two = [inst(7, "acme"), inst(9, "Side-Co")];
        assert_eq!(for_owner(&two, "ACME").map(|i| i.id), Some(7));
        assert_eq!(for_owner(&two, "side-co").map(|i| i.id), Some(9));
        assert_eq!(for_owner(&two, "other"), None, "never a guess");
        let unnamed = [inst(7, ""), inst(9, "side-co")];
        assert_eq!(for_owner(&unnamed, ""), None);
        assert_eq!(for_owner(&unnamed, "acme"), None);
        assert_eq!(for_owner(&[inst(7, "")], "acme").map(|i| i.id), Some(7));
        assert_eq!(for_owner(&[], "acme"), None);
    }
}
