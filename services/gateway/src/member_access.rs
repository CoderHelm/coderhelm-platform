//! A removed member's own credentials end with them.
//!
//! Their app connections (MCP grants), the API keys they made and the
//! knowledge keys they made are revoked when an admin removes them, so each
//! stops at once and shows as revoked, not only refused because its member
//! record is gone. A grant or key that outlives the member record would
//! work again if a record with the same id came back (the person invited
//! again, or a GitHub sign-in that recreates it).

use crate::{api_keys, knowledge_keys, mcp_oauth};

/// What was revoked.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Ended {
    pub connections: usize,
    pub api_keys: usize,
    pub knowledge_keys: usize,
    /// Lists or revokes that failed, in words (the rest still went on).
    pub errors: Vec<String>,
}

/// Revokes every live credential of `user_id` (the member's `USER#...`
/// key) in `team_id`. `by` is who removed them, kept on each record.
#[allow(clippy::too_many_arguments)]
pub async fn end_for_member(
    oauth: &impl mcp_oauth::OAuthStore,
    api: &impl api_keys::KeyStore,
    kb: &impl knowledge_keys::KeyStore,
    team_id: &str,
    user_id: &str,
    by: &str,
    at: &str,
) -> Ended {
    let mut ended = Ended::default();
    match oauth.list_grants(team_id).await {
        Ok(grants) => {
            for g in grants
                .iter()
                .filter(|g| g.user_id == user_id && g.revoked_at.is_none())
            {
                match oauth.revoke_grant(team_id, &g.id, by, at).await {
                    Ok(true) => ended.connections += 1,
                    Ok(false) => {}
                    Err(e) => ended.errors.push(format!("app connection {}: {e}", g.id)),
                }
            }
        }
        Err(e) => ended.errors.push(format!("app connections not read: {e}")),
    }
    match api.list(team_id).await {
        Ok(keys) => {
            for k in keys
                .iter()
                .filter(|k| k.created_by == user_id && k.revoked_at.is_none())
            {
                match api.revoke(team_id, &k.id, by, at).await {
                    Ok(true) => ended.api_keys += 1,
                    Ok(false) => {}
                    Err(e) => ended.errors.push(format!("API key {}: {e}", k.id)),
                }
            }
        }
        Err(e) => ended.errors.push(format!("API keys not read: {e}")),
    }
    match kb.list(team_id).await {
        Ok(keys) => {
            for k in keys
                .iter()
                .filter(|k| k.created_by == user_id && k.revoked_at.is_none())
            {
                match kb.revoke(team_id, &k.id, by, at).await {
                    Ok(true) => ended.knowledge_keys += 1,
                    Ok(false) => {}
                    Err(e) => ended.errors.push(format!("knowledge key {}: {e}", k.id)),
                }
            }
        }
        Err(e) => ended.errors.push(format!("knowledge keys not read: {e}")),
    }
    ended
}

/// A removed member's machines (local runs): every one of their devices
/// is removed with reason `member_removed`, which moves their runs to the
/// cloud, ends their run tokens with the lease, and wipes each machine at
/// its next contact.
pub async fn end_runners(state: &crate::AppState, team_id: &str, user_id: &str, by: &str) {
    crate::routes::local_runs::runner::remove_person_devices(state, team_id, user_id, by).await;
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::api_keys::tests as api;
    use crate::knowledge_keys::testing as kb;
    use crate::mcp_oauth::tests as oauth;
    use crate::mcp_oauth::OAuthStore;

    const AT: &str = "2026-12-14T12:00:00Z";

    #[tokio::test]
    async fn removing_a_member_revokes_their_connections_and_keys_only() {
        let grants = oauth::Mem::default();
        oauth::connect(&grants, "team-1", "USER#leaver", true).await;
        oauth::connect(&grants, "team-1", "USER#leaver", false).await;
        oauth::connect(&grants, "team-1", "USER#stays", true).await;
        oauth::connect(&grants, "team-2", "USER#leaver", true).await;

        let keys = api::Mem::default();
        api::make_key(&keys, "team-1", "USER#leaver", &["view"], 60);
        api::make_key(&keys, "team-1", "USER#stays", &["view"], 60);

        let kbs = kb::MemKeys::default();
        let (mut mine, _) = kb::make(&kbs, "team-1", &["base-1"]);
        mine.created_by = "USER#leaver".into();
        kbs.0.lock().unwrap().insert(mine.id.clone(), mine.clone());
        let (theirs, _) = kb::make(&kbs, "team-1", &["base-1"]);

        let ended = end_for_member(
            &grants,
            &keys,
            &kbs,
            "team-1",
            "USER#leaver",
            "admin@example.org",
            AT,
        )
        .await;
        assert_eq!(
            ended,
            Ended {
                connections: 2,
                api_keys: 1,
                knowledge_keys: 1,
                errors: vec![],
            }
        );

        let live = |team: &str, user: &str| {
            let g = grants.grants.lock().unwrap();
            g.values()
                .filter(|g| g.team_id == team && g.user_id == user && g.revoked_at.is_none())
                .count()
        };
        assert_eq!(live("team-1", "USER#leaver"), 0);
        assert_eq!(live("team-1", "USER#stays"), 1);
        // Another team's connection of the same person isn't this team's to end.
        assert_eq!(live("team-2", "USER#leaver"), 1);
        let revoked_by: Vec<Option<String>> = grants
            .list_grants("team-1")
            .await
            .unwrap()
            .into_iter()
            .filter(|g| g.user_id == "USER#leaver")
            .map(|g| g.revoked_by)
            .collect();
        assert!(revoked_by
            .iter()
            .all(|b| b.as_deref() == Some("admin@example.org")));

        let api_left: Vec<(String, bool)> = keys
            .keys
            .lock()
            .unwrap()
            .values()
            .map(|k| (k.created_by.clone(), k.revoked_at.is_some()))
            .collect();
        assert!(api_left.contains(&("USER#leaver".into(), true)));
        assert!(api_left.contains(&("USER#stays".into(), false)));

        let kb_left = kbs.0.lock().unwrap();
        assert!(kb_left[&mine.id].revoked_at.is_some());
        assert!(kb_left[&theirs.id].revoked_at.is_none());
    }

    #[tokio::test]
    async fn removing_again_revokes_nothing_more() {
        let grants = oauth::Mem::default();
        oauth::connect(&grants, "team-1", "USER#leaver", true).await;
        let keys = api::Mem::default();
        let kbs = kb::MemKeys::default();
        let first = end_for_member(&grants, &keys, &kbs, "team-1", "USER#leaver", "a", AT).await;
        assert_eq!(first.connections, 1);
        let again = end_for_member(&grants, &keys, &kbs, "team-1", "USER#leaver", "a", AT).await;
        assert_eq!(again, Ended::default());
    }
}
