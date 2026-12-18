//! The gateway's door to `common::identity`, the one answer to who a
//! person is in Jira and whether that is enough to act (see there for the
//! rule). This adds what needs the gateway: the repair write (through
//! `routes::foryou_link`, the only writer), the sprint shown for a match,
//! and the words of a refused give.
//!
//! Nothing outside `common::identity`, this file and `routes::foryou_link`
//! reads the link rows or decides from `LinkMethod`. The test at the end of
//! this file fails the build when any other file does.

use common::identity as core;
pub use common::identity::{JiraIdentity, JiraState, Proof, Why};
use serde_json::{json, Value};
use tracing::info;

use crate::AppState;

fn reader(state: &AppState) -> core::Reader<'_> {
    core::Reader {
        dynamo: &state.dynamo,
        settings: &state.config.settings_table_name,
        users: &state.config.users_table_name,
    }
}

/// The person's standing, with the one repair that writes: a link whose
/// account row lost its holder is claimed back (`foryou_link::reclaim`).
pub async fn jira_proof(state: &AppState, team: &str, user: &str) -> Proof {
    let r = reader(state);
    let (p, reclaim) = core::proof(&r, team, user).await;
    if !reclaim {
        return p;
    }
    let user = user.strip_prefix("USER#").unwrap_or(user);
    let (Some(account), Some((_, method))) = (p.account(), core::link_of(&r, team, user).await)
    else {
        return p;
    };
    if crate::routes::foryou_link::reclaim(state, team, account, user, method).await {
        info!(team_id = %team, "Jira link: a link's account row was claimed back");
        p
    } else {
        Proof::Held(account.to_string())
    }
}

/// THE answer: who this person is in Jira and whether it is enough to act.
pub async fn jira(state: &AppState, team: &str, user: &str) -> JiraIdentity {
    jira_proof(state, team, user).await.identity()
}

/// The account only when it is enough to act (Linked).
pub async fn proven_jira(state: &AppState, team: &str, user: &str) -> Option<String> {
    jira_proof(state, team, user)
        .await
        .proven()
        .map(str::to_string)
}

/// The Jira account this user is linked to by any method: enough to show
/// their sprint, never to act (see [`jira`]).
pub async fn linked_jira(state: &AppState, team: &str, user: &str) -> Option<String> {
    core::linked_jira(&reader(state), team, user).await
}

/// The person's link row: the account and how it was made, for the writer.
pub(crate) async fn link_of(
    state: &AppState,
    team: &str,
    user: &str,
) -> Option<(String, common::foryou::LinkMethod)> {
    core::link_of(&reader(state), team, user).await
}

/// The member whose identity is Linked to this Jira account (`USER#<id>`):
/// whose machine a run for a ticket assigned to it goes to, and who may
/// take it over.
pub async fn member_of_jira_account(state: &AppState, team: &str, account: &str) -> Option<String> {
    core::member_of_jira_account(&reader(state), team, account).await
}

/// Whose a ticket's Jira assignee is: the member Linked to the account, or
/// why the link that names it doesn't settle it (contested, or another
/// name), for the run's route reason.
pub async fn assignee_of_jira_account(
    state: &AppState,
    team: &str,
    account: &str,
) -> common::foryou::AssigneeStanding {
    core::assignee_of_account(&reader(state), team, account).await
}

/// The account a person's sprint is shown for: their link, or the match
/// For you makes on its own. Never enough to act on; see [`jira`].
pub async fn shown_jira(
    state: &AppState,
    claims: &crate::models::Claims,
    user: &str,
) -> Option<String> {
    crate::routes::foryou_link::linked_or_matched(state, claims, user)
        .await
        .0
}

/// The answer to a give that needs the person's proven Jira link: what the
/// dashboard shows inline, with the one action that fixes it there.
pub fn needs_proof(proof: &Proof, name: Option<&str>, atlassian: bool) -> Value {
    let name = name.map(str::trim).filter(|n| !n.is_empty());
    let who = name.unwrap_or("that Jira account");
    let error = match proof {
        Proof::Unproven { why: Why::Unconfirmed, .. } => format!(
            "CoderHelm matched you to {who} in Jira, but you haven't confirmed it's you. Confirm it with a code from Jira and the ticket is given."
        ),
        Proof::Unproven { why: Why::Contested, .. } => format!(
            "Another member of your team also fits {who} in Jira, so your pick alone can't say it's you. Confirm it with a code from Jira and the ticket is given."
        ),
        Proof::Unproven { why: Why::NamesDiffer, .. } => format!(
            "{who} in Jira doesn't have your name, so your pick alone can't say it's you. Confirm it with a code from Jira and the ticket is given."
        ),
        Proof::Unproven { why: Why::Flagged, .. } => format!(
            "An admin asked for your link to {who} to be confirmed. Confirm it with a code from Jira and the ticket is given."
        ),
        Proof::Held(_) => "Your Jira account is now linked to another CoderHelm user. Link yours again and the ticket is given.".to_string(),
        _ => "CoderHelm doesn't know which Jira account is yours yet. Link it once and the ticket is given.".to_string(),
    };
    json!({
        "error": error,
        "needs": "jira_proof",
        "jira": {
            "state": proof.state(),
            "name": name,
            "method": match proof { Proof::Unproven { method, .. } => Some(method.as_str()), _ => None },
            "why": match proof { Proof::Unproven { why, .. } => Some(why.as_str()), _ => None },
        },
        // One click when this install has Atlassian sign-in; else the code.
        "atlassian": atlassian,
    })
}

/// [`needs_proof`] for this person, read from the store.
pub async fn needs_proof_for(state: &AppState, team: &str, proof: &Proof) -> Value {
    let name = match proof.account() {
        Some(a) => crate::routes::foryou_link::seen_jira_users(state, team)
            .await
            .into_iter()
            .find(|u| u.account_id == a)
            .map(|u| u.name),
        None => None,
    };
    let atlassian = crate::routes::atlassian_link::available(state, team).await;
    needs_proof(proof, name.as_deref(), atlassian)
}

#[cfg(test)]
mod tests {
    /// No second definition of "connected": only `common::identity` (and
    /// this wrapper) reads the link rows or decides from `LinkMethod`, and
    /// only `routes::foryou_link` writes them.
    #[test]
    fn only_the_identity_module_reads_who_is_linked() {
        let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("..");
        let allowed = [
            "common/src/identity.rs",
            "gateway/src/identity.rs",
            "gateway/src/routes/foryou_link.rs",
            "common/src/foryou.rs",
        ];
        let forbidden = [
            "LinkMethod",
            "is_proof(",
            "foryou::jira_link_sk(",
            "JIRA_LINK_PREFIX",
            "FIELD_LINKED_USER",
            "\"linked_user\"",
            "\"FORYOU#JIRA",
            "identity::link_of(",
            "identity::linked_jira(",
            "jira_method",
        ];
        let mut bad = Vec::new();
        for dir in ["gateway/src", "worker/src", "common/src"] {
            let mut stack = vec![root.join(dir)];
            while let Some(d) = stack.pop() {
                let Ok(rd) = std::fs::read_dir(&d) else {
                    continue;
                };
                for e in rd.flatten() {
                    let p = e.path();
                    if p.is_dir() {
                        stack.push(p);
                        continue;
                    }
                    if p.extension().and_then(|x| x.to_str()) != Some("rs") {
                        continue;
                    }
                    let rel = p
                        .strip_prefix(&root)
                        .unwrap()
                        .to_string_lossy()
                        .replace('\\', "/");
                    // Tests set rows up; they decide nothing.
                    let test_file = rel.contains("/incidents/")
                        || rel.ends_with("_flows.rs")
                        || rel.ends_with("tests.rs")
                        || rel.contains("/tests/");
                    if allowed.contains(&rel.as_str()) || test_file {
                        continue;
                    }
                    let src = std::fs::read_to_string(&p).unwrap_or_default();
                    // A file's own unit tests may set rows up too.
                    let src = src.split("#[cfg(test)]").next().unwrap_or("");
                    for f in forbidden {
                        if src.contains(f) {
                            bad.push(format!("{rel}: {f}"));
                        }
                    }
                }
            }
        }
        assert!(
            bad.is_empty(),
            "Only crate::identity answers who is linked in Jira. Go through it: {bad:#?}"
        );
    }
}
