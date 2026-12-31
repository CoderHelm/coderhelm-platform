//! Which team owns a GitHub installation that several teams carry.
//!
//! Older sign-ins created a team per person, and each one linked the org's
//! installation, so one installation can sit on several team records. Only
//! one of them may receive its events. The rule (see
//! [`super::github_webhook::pick_installation_owner`]) picks the first team
//! to link it, or for records from before link times the team with the most
//! members. Member counts change, so that answer could move from one team
//! to another between two webhooks; it also cost a query per team on every
//! event. The owner is now kept as a record of its own (settings table,
//! `INSTALLATION#<id>` / `OWNER`), written once when the choice is first
//! made, and every later resolution reads it.
//!
//! The other teams' links are stale. Linking already refuses an
//! installation another team owns (auth::github_callback), so no new stale
//! link is made; the old ones are shown to platform admins (the Teams page)
//! and to the stale team's own admins (installation status), and either can
//! release them. Releasing removes only the stale team's link, never the
//! owner's, and only while that team still carries this installation.

use std::collections::HashMap;

use aws_sdk_dynamodb::types::{AttributeValue, Put};
use tracing::{info, warn};

use crate::AppState;

const SK: &str = "OWNER";

fn pk(installation_id: u64) -> String {
    format!("INSTALLATION#{installation_id}")
}

fn s(v: &str) -> AttributeValue {
    AttributeValue::S(v.to_string())
}

/// The owner to route to: the recorded one while it still carries the
/// installation, else `picked` (the rule's choice from the same records).
pub fn choose(
    team_ids: &[String],
    recorded: Option<&str>,
    picked: Option<String>,
) -> Option<String> {
    match recorded {
        Some(r) if team_ids.iter().any(|t| t == r) => Some(r.to_string()),
        _ => picked,
    }
}

/// The teams that carry the installation but don't own it.
pub fn stale_teams(team_ids: &[String], owner: Option<&str>) -> Vec<String> {
    let mut out: Vec<String> = team_ids
        .iter()
        .filter(|t| Some(t.as_str()) != owner)
        .cloned()
        .collect();
    out.sort();
    out.dedup();
    out
}

/// The team that has the installation, for anyone about to link it: the one
/// its records name, or the recorded owner while that team still carries it
/// (the index can lag a link just made; the record doesn't).
pub async fn holder(state: &AppState, installation_id: u64) -> Result<Option<String>, String> {
    if let Some(t) = super::github_webhook::installation_owner_of(state, installation_id).await? {
        return Ok(Some(t));
    }
    let Some(t) = read_recorded(state, installation_id).await? else {
        return Ok(None);
    };
    Ok(carries(state, &t, installation_id).await?.then_some(t))
}

/// Whether `team` has the installation, from its own record as it is now.
async fn carries(state: &AppState, team: &str, installation_id: u64) -> Result<bool, String> {
    Ok(super::installation_link::current(state, team)
        .await?
        .is_some_and(|(id, _)| id == installation_id))
}

/// The write that makes `team_id` the owner of an installation no team has
/// ([`holder`]). It holds only while the record is as it was read here, so of
/// two teams linking it at once one is refused. A team that got it since
/// [`holder`] was asked keeps it.
pub async fn claim(
    state: &AppState,
    installation_id: u64,
    team_id: &str,
    rule: &str,
) -> Result<Put, String> {
    let put = Put::builder()
        .table_name(&state.config.settings_table_name)
        .item("pk", s(&pk(installation_id)))
        .item("sk", s(SK))
        .item("team_id", s(team_id))
        .item("rule", s(rule))
        .item("decided_at", s(&chrono::Utc::now().to_rfc3339()));
    let recorded = read_record(state, installation_id).await?;
    if let Some((old, _)) = recorded.as_ref().filter(|(o, _)| o != team_id) {
        if carries(state, old, installation_id).await? {
            return Err("another team has the installation".into());
        }
    }
    // When it was decided counts too: the same team may claim it again
    // between this read and the write.
    match recorded {
        Some((old, Some(at))) => put
            .condition_expression("team_id = :old AND decided_at = :at")
            .expression_attribute_values(":old", s(&old))
            .expression_attribute_values(":at", s(&at)),
        Some((old, None)) => put
            .condition_expression("team_id = :old AND attribute_not_exists(decided_at)")
            .expression_attribute_values(":old", s(&old)),
        None => put.condition_expression("attribute_not_exists(pk)"),
    }
    .build()
    .map_err(|e| e.to_string())
}

/// The recorded owner, if any. A failed read is none (the rule decides).
pub async fn recorded(state: &AppState, installation_id: u64) -> Option<String> {
    read_recorded(state, installation_id).await.ok().flatten()
}

async fn read_recorded(state: &AppState, installation_id: u64) -> Result<Option<String>, String> {
    Ok(read_record(state, installation_id).await?.map(|(t, _)| t))
}

/// The recorded owner and when it was decided.
async fn read_record(
    state: &AppState,
    installation_id: u64,
) -> Result<Option<(String, Option<String>)>, String> {
    let r = state
        .dynamo
        .get_item()
        .table_name(&state.config.settings_table_name)
        .key("pk", s(&pk(installation_id)))
        .key("sk", s(SK))
        .consistent_read(true)
        .send()
        .await
        .map_err(|e| common::run_fail::error_text(&e))?;
    let field = |k: &str| r.item()?.get(k)?.as_s().ok().cloned();
    Ok(field("team_id").map(|t| (t, field("decided_at"))))
}

/// Records `team_id` as the owner unless one is recorded that still carries
/// the installation; returns the owner that stands.
pub async fn record(
    state: &AppState,
    installation_id: u64,
    team_id: &str,
    team_ids: &[String],
    rule: &str,
) -> String {
    let current = recorded(state, installation_id).await;
    if let Some(c) = current
        .as_deref()
        .filter(|c| team_ids.iter().any(|t| t == c))
    {
        return c.to_string();
    }
    let mut put = state
        .dynamo
        .put_item()
        .table_name(&state.config.settings_table_name)
        .item("pk", s(&pk(installation_id)))
        .item("sk", s(SK))
        .item("team_id", s(team_id))
        .item("rule", s(rule))
        .item("decided_at", s(&chrono::Utc::now().to_rfc3339()));
    // Replace only what was read: two webhooks deciding at once agree on one.
    put = match &current {
        Some(c) => put
            .condition_expression("team_id = :old")
            .expression_attribute_values(":old", s(c)),
        None => put.condition_expression("attribute_not_exists(pk)"),
    };
    match put.send().await {
        Ok(_) => team_id.to_string(),
        Err(e) => {
            if !common::run_fail::is_condition_failed(&e) {
                warn!(installation_id, error = %aws_sdk_dynamodb::error::DisplayErrorContext(&e), "Could not record the installation's owner");
                return team_id.to_string();
            }
            recorded(state, installation_id)
                .await
                .unwrap_or_else(|| team_id.to_string())
        }
    }
}

/// Removes `team_id`'s link to `installation_id` (both tables), only while
/// the team still carries that installation and isn't its owner. Returns
/// whether a link was removed.
pub async fn release_stale(
    state: &AppState,
    team_id: &str,
    installation_id: u64,
) -> Result<bool, String> {
    let owner = super::github_webhook::resolve_team_by_installation(state, installation_id).await;
    if owner.as_deref() == Some(team_id) || owner.is_none() {
        return Ok(false);
    }
    unlink(state, team_id, installation_id, false).await
}

/// An installation has one team: releases every link but `owner`'s. `owner`
/// is the one recorded and still carrying the installation, never a guess:
/// a wrong one would cut off the team that is at work. Hosted only: a
/// self-hosted install is one organization. A released team keeps which
/// installation it was (`installation_released`).
pub(super) async fn release_others(
    state: &AppState,
    installation_id: u64,
    owner: &str,
    team_ids: &[String],
) {
    if super::setup_checks::self_hosted() {
        return;
    }
    for team in stale_teams(team_ids, Some(owner)) {
        match unlink(state, &team, installation_id, false).await {
            Ok(true) => {
                info!(installation_id, team_id = %team, owner, "Released a stale installation link")
            }
            Ok(false) => {}
            Err(e) => {
                warn!(installation_id, team_id = %team, error = %e, "A stale installation link stayed; tried again at the next event")
            }
        }
    }
}

/// Takes `installation_id` off `team_id` (both tables), only while the team
/// still carries it. The caller decides that it may. `uninstalled`: GitHub said
/// the app is off the account, which stays the team's to come back to.
pub(super) async fn unlink(
    state: &AppState,
    team_id: &str,
    installation_id: u64,
    uninstalled: bool,
) -> Result<bool, String> {
    let now = chrono::Utc::now().to_rfc3339();
    // The worker's copy first: while it stays, so does the team's own link,
    // and the next try finds both.
    let copy = state
        .dynamo
        .update_item()
        .table_name(&state.config.table_name)
        .key("pk", s(team_id))
        .key("sk", s("META"))
        .update_expression("REMOVE github_install_id, github_org SET updated_at = :t")
        .condition_expression("github_install_id = :iid")
        .expression_attribute_values(":iid", AttributeValue::N(installation_id.to_string()))
        .expression_attribute_values(":t", s(&now))
        .send()
        .await;
    match copy {
        Err(e) if !common::run_fail::is_condition_failed(&e) => {
            return Err(common::run_fail::error_text(&e));
        }
        _ => {}
    }
    // An uninstall only: a team that let another team have the account isn't
    // where the account goes back to.
    let left = if uninstalled {
        "SET updated_at = :t, installation_released_at = :t, installation_released = :iid, \
         installation_released_org = if_not_exists(github_org, :none) \
         REMOVE github_installation_id, github_org, installation_linked_at"
    } else {
        "SET updated_at = :t, installation_released_at = :t, installation_released = :iid \
         REMOVE github_installation_id, github_org, installation_linked_at, \
         installation_released_org"
    };
    let own = state
        .dynamo
        .update_item()
        .table_name(&state.config.teams_table_name)
        .key("team_id", s(team_id))
        .key("sk", s("META"))
        .update_expression(left)
        .condition_expression("github_installation_id = :iid")
        .expression_attribute_values(":iid", AttributeValue::N(installation_id.to_string()))
        .expression_attribute_values(":t", s(&now));
    let own = if uninstalled {
        own.expression_attribute_values(":none", s(""))
    } else {
        own
    };
    match own.send().await {
        Ok(_) => Ok(true),
        Err(e) if common::run_fail::is_condition_failed(&e) => Ok(false),
        Err(e) => Err(common::run_fail::error_text(&e)),
    }
}

/// Installations several teams carry, from the teams' records: id to team
/// ids. For the admin page.
pub fn shared(links: &[(String, u64)]) -> HashMap<u64, Vec<String>> {
    let mut by: HashMap<u64, Vec<String>> = HashMap::new();
    for (team, iid) in links {
        if *iid > 0 {
            by.entry(*iid).or_default().push(team.clone());
        }
    }
    by.retain(|_, teams| {
        teams.sort();
        teams.dedup();
        teams.len() > 1
    });
    by
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ids(v: &[&str]) -> Vec<String> {
        v.iter().map(|s| s.to_string()).collect()
    }

    /// The recorded owner stands while it carries the installation; the
    /// rule's pick (member counts can change) never moves it.
    #[test]
    fn the_recorded_owner_stands_while_it_holds_the_installation() {
        let teams = ids(&["TEAM#a", "TEAM#b", "TEAM#c"]);
        assert_eq!(
            choose(&teams, Some("TEAM#b"), Some("TEAM#c".into())).as_deref(),
            Some("TEAM#b")
        );
        // Released or gone: the rule decides again.
        assert_eq!(
            choose(&teams, Some("TEAM#z"), Some("TEAM#c".into())).as_deref(),
            Some("TEAM#c")
        );
        assert_eq!(
            choose(&teams, None, Some("TEAM#a".into())).as_deref(),
            Some("TEAM#a")
        );
    }

    #[test]
    fn every_team_but_the_owner_holds_a_stale_link() {
        let teams = ids(&["TEAM#c", "TEAM#a", "TEAM#b", "TEAM#a"]);
        assert_eq!(
            stale_teams(&teams, Some("TEAM#a")),
            ids(&["TEAM#b", "TEAM#c"])
        );
        assert_eq!(
            stale_teams(&ids(&["TEAM#a"]), Some("TEAM#a")),
            Vec::<String>::new()
        );
    }

    #[test]
    fn shared_installations_are_found_from_the_team_records() {
        let links = vec![
            ("TEAM#a".to_string(), 7),
            ("TEAM#b".to_string(), 7),
            ("TEAM#c".to_string(), 9),
            ("TEAM#d".to_string(), 0),
            ("TEAM#e".to_string(), 0),
        ];
        let s = shared(&links);
        assert_eq!(s.len(), 1);
        assert_eq!(s[&7], ids(&["TEAM#a", "TEAM#b"]));
    }
}
