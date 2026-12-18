//! Who a person is in Jira, how sure CoderHelm is, and whether that is
//! enough to act. The one place that answers it.
//!
//! [`jira`] gives one state ([`JiraState`]) and the account:
//!
//! - **Linked**: enough to give the tickets assigned to that account, route
//!   their runs to the person's machine, take them over, count their runs
//!   and questions as the person's, and say "Linked as …". A code from Jira
//!   or Atlassian sign-in, or the person's own confirmation ("Yes, that's
//!   me", a pick from the team's Jira people) when no other member links or
//!   fits the account, the Jira name is the person's (or an admin confirmed
//!   it) and no admin flagged it ([`pick_holds`]).
//! - **Unconfirmed**: a match CoderHelm made that the person never confirmed.
//! - **Contested**: another member links or fits the same account, an admin
//!   flagged it, or the account is now another person's.
//! - **NameMismatch**: the person's pick, but the Jira name isn't theirs.
//! - **NotLinked**: nothing.
//!
//! Anything but Linked shows the person's sprint at most and asks for the
//! code (or Atlassian sign-in), with the reason ([`needs_proof`]).
//!
//! Nothing outside this module reads the link rows (`FORYOU#JIRA#<user>`,
//! the `linked_user` of `JIRAUSER#<id>`) or decides from `LinkMethod`;
//! `routes::foryou_link` writes them. The test at the end of this file fails
//! the build when any other file does.

use aws_sdk_dynamodb::types::AttributeValue;
use common::foryou;
use serde_json::{json, Value};
use tracing::info;

use crate::AppState;

fn s(v: &str) -> AttributeValue {
    AttributeValue::S(v.to_string())
}

fn get_s(item: &std::collections::HashMap<String, AttributeValue>, k: &str) -> String {
    item.get(k)
        .and_then(|v| v.as_s().ok())
        .cloned()
        .unwrap_or_default()
}

/// The one state of a person's Jira identity.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum JiraState {
    Linked,
    Unconfirmed,
    Contested,
    NameMismatch,
    #[default]
    NotLinked,
}

impl JiraState {
    /// The word the dashboard reads (`accounts.jira.identity`).
    pub fn as_str(self) -> &'static str {
        match self {
            JiraState::Linked => "linked",
            JiraState::Unconfirmed => "unconfirmed",
            JiraState::Contested => "contested",
            JiraState::NameMismatch => "name_mismatch",
            JiraState::NotLinked => "not_linked",
        }
    }
}

/// A person's Jira identity: the state, and the account it is about.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JiraIdentity {
    pub state: JiraState,
    pub account: Option<String>,
}

impl JiraIdentity {
    /// The account, only when it is enough to act.
    pub fn acting(&self) -> Option<&str> {
        (self.state == JiraState::Linked)
            .then_some(self.account.as_deref())
            .flatten()
    }
}

impl Proof {
    /// The one state this proof is.
    pub fn identity(&self) -> JiraIdentity {
        let state = match self {
            Proof::Proven(_) => JiraState::Linked,
            Proof::Unproven {
                why: Why::Unconfirmed,
                ..
            } => JiraState::Unconfirmed,
            Proof::Unproven {
                why: Why::NamesDiffer,
                ..
            } => JiraState::NameMismatch,
            Proof::Unproven { .. } | Proof::Held(_) => JiraState::Contested,
            Proof::None => JiraState::NotLinked,
        };
        JiraIdentity {
            state,
            account: self.account().map(str::to_string),
        }
    }
}

/// THE answer: who this person is in Jira and whether it is enough to act.
pub async fn jira(state: &AppState, team: &str, user: &str) -> JiraIdentity {
    jira_proof(state, team, user).await.identity()
}

/// The member whose identity is Linked to this Jira account, as
/// `USER#<id>`: whose machine a run for a ticket assigned to it goes to,
/// and who may take it over.
pub async fn member_of_jira_account(state: &AppState, team: &str, account: &str) -> Option<String> {
    if account.is_empty() {
        return None;
    }
    let mut start = None;
    for _ in 0..10 {
        let r = state
            .dynamo
            .query()
            .table_name(&state.config.settings_table_name)
            .key_condition_expression("pk = :p AND begins_with(sk, :s)")
            .expression_attribute_values(":p", s(team))
            .expression_attribute_values(":s", s(foryou::JIRA_LINK_PREFIX))
            .set_exclusive_start_key(start.take())
            .send()
            .await
            .ok()?;
        for i in r.items() {
            if get_s(i, "account_id") != account {
                continue;
            }
            let user = get_s(i, "sk");
            let user = user.trim_start_matches(foryou::JIRA_LINK_PREFIX);
            let user = user.strip_prefix("USER#").unwrap_or(user);
            if jira(state, team, user).await.acting() == Some(account) {
                return Some(format!("USER#{user}"));
            }
        }
        match r.last_evaluated_key() {
            Some(k) if !k.is_empty() => start = Some(k.clone()),
            _ => break,
        }
    }
    None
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

/// The Jira account this user is linked to, if any, by any method: enough to
/// show their sprint, never to act (see [`proven_jira`]).
pub async fn linked_jira(state: &AppState, team: &str, user: &str) -> Option<String> {
    link_of(state, team, user).await.map(|(a, _)| a)
}

/// The Jira account this user proved is theirs with the signed code or
/// Atlassian sign-in. Only this one opens actions (starting runs, the needs
/// list); a match or a pick is enough to show a sprint and nothing more.
/// Goes through [`jira_proof`], so a proof that lost its account row is
/// repaired on the way.
pub async fn proven_jira(state: &AppState, team: &str, user: &str) -> Option<String> {
    jira_proof(state, team, user)
        .await
        .proven()
        .map(str::to_string)
}

/// Where a person stands for acting on Jira tickets as themselves.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Proof {
    /// Proven with a code from Jira or Atlassian sign-in.
    Proven(String),
    /// Linked, but not enough to act on: a match the person never
    /// confirmed, or their own pick that is contested (see [`Why`]).
    Unproven {
        account: String,
        method: foryou::LinkMethod,
        why: Why,
    },
    /// Their proven account is now held by another person (a stale link).
    Held(String),
    /// No link at all.
    None,
}

impl Proof {
    pub fn proven(&self) -> Option<&str> {
        match self {
            Proof::Proven(a) => Some(a),
            _ => None,
        }
    }

    /// The word the dashboard reads (`jira.state` of a needs-proof answer).
    pub fn state(&self) -> &'static str {
        match self {
            Proof::Proven(_) => "proven",
            Proof::Unproven { .. } => "unproven",
            Proof::Held(_) => "held",
            Proof::None => "not_linked",
        }
    }

    pub fn account(&self) -> Option<&str> {
        match self {
            Proof::Proven(a) | Proof::Held(a) => Some(a),
            Proof::Unproven { account, .. } => Some(account),
            Proof::None => None,
        }
    }
}

/// Why a link isn't enough to give and route tickets.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Why {
    /// A match CoderHelm made that the person never confirmed.
    Unconfirmed,
    /// Another member links, or fits, the same Jira account.
    Contested,
    /// The Jira name isn't the person's name, and no admin confirmed it.
    NamesDiffer,
    /// An admin flagged the link.
    Flagged,
}

impl Why {
    pub fn as_str(self) -> &'static str {
        match self {
            Why::Unconfirmed => "unconfirmed",
            Why::Contested => "contested",
            Why::NamesDiffer => "names_differ",
            Why::Flagged => "flagged",
        }
    }
}

/// Pure: whether the person's own confirmation ("Yes, that's me", a pick
/// from the team's Jira people) is enough to give and route the tickets
/// assigned to that account. It is when an admin hasn't flagged it, no
/// other member links or fits the same account, and the Jira name is the
/// person's (or an admin confirmed it). Anything else asks for the code.
pub fn pick_holds(
    flagged: bool,
    admin_confirmed: bool,
    contested: bool,
    names_match: bool,
) -> Result<(), Why> {
    if flagged {
        Err(Why::Flagged)
    } else if contested {
        Err(Why::Contested)
    } else if !(names_match || admin_confirmed) {
        Err(Why::NamesDiffer)
    } else {
        Ok(())
    }
}

/// What to do with a person's own link, given who the account's row names.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum OwnLink {
    /// The account row names this person: proven.
    Proven,
    /// The account row names nobody: claim it back for this person.
    Reclaim,
    /// The account row names someone else: the link is stale.
    Held,
}

/// Pure: a proven link row checked against its account row's holder.
pub(crate) fn check_own(user: &str, holder: &str) -> OwnLink {
    let holder = holder.trim().trim_start_matches("USER#");
    if holder.is_empty() {
        OwnLink::Reclaim
    } else if holder == user.trim_start_matches("USER#") {
        OwnLink::Proven
    } else {
        OwnLink::Held
    }
}

/// The person's standing for acting on Jira tickets, with repairs:
///
/// - a proven link whose account row names nobody is claimed back (the row
///   was released by a write that failed half way);
/// - a proven link whose account row names another person is stale: it
///   proves nothing ([`Proof::Held`]);
/// - a link is never carried from one CoderHelm user to another: an email
///   alone never links an identity, so another sign-in proves again.
pub async fn jira_proof(state: &AppState, team: &str, user: &str) -> Proof {
    let user = user.strip_prefix("USER#").unwrap_or(user);
    let own = link_of(state, team, user).await;
    let mut why = Why::Unconfirmed;
    if let Some((account, method)) = &own {
        let counts = method.is_proof() || *method == foryou::LinkMethod::Manual;
        if counts {
            let row = account_row(state, team, account).await;
            let holder = row.as_ref().map(|r| {
                r.as_ref()
                    .map(|i| get_s(i, foryou::FIELD_LINKED_USER))
                    .unwrap_or_default()
            });
            match holder.as_deref().map(|h| check_own(user, h)) {
                // Unreadable: the user row alone decides, as before.
                None | Some(OwnLink::Proven) => {}
                Some(OwnLink::Reclaim) => {
                    if crate::routes::foryou_link::reclaim(state, team, account, user, *method)
                        .await
                    {
                        info!(team_id = %team, "Jira link: a link's account row was claimed back");
                    } else {
                        return Proof::Held(account.clone());
                    }
                }
                Some(OwnLink::Held) => {
                    info!(team_id = %team, "Jira link: a link is stale, its account is another person's");
                    return Proof::Held(account.clone());
                }
            }
            if method.is_proof() {
                return Proof::Proven(account.clone());
            }
            let row = row.flatten().unwrap_or_default();
            match confirmed_pick(state, team, user, account, &row).await {
                Ok(()) => return Proof::Proven(account.clone()),
                Err(w) => why = w,
            }
        }
    }
    match own {
        Some((account, method)) => Proof::Unproven {
            account,
            method,
            why,
        },
        None => Proof::None,
    }
}

/// Whether the person's own pick of `account` holds ([`pick_holds`]),
/// read from the account's row, the team's other links and its members.
async fn confirmed_pick(
    state: &AppState,
    team: &str,
    user: &str,
    account: &str,
    row: &std::collections::HashMap<String, AttributeValue>,
) -> Result<(), Why> {
    let jira_name = get_s(row, "name");
    let flagged = row
        .get("admin_flagged")
        .and_then(|v| v.as_bool().ok())
        .copied()
        .unwrap_or(false);
    let admin_confirmed = !get_s(row, "admin_confirmed_by").trim().is_empty();
    let mut contested = other_link_to(state, team, user, account).await;
    let mut mine = (String::new(), String::new());
    for (id, email, name, status) in members(state, team).await {
        if id == user {
            mine = (name, email);
        } else if status != "invited" && foryou::names_match(&jira_name, &name, &email) {
            contested = true;
        }
    }
    let names = foryou::names_match(&jira_name, &mine.0, &mine.1);
    pick_holds(flagged, admin_confirmed, contested, names)
}

/// Whether another member's own link row names this account.
async fn other_link_to(state: &AppState, team: &str, user: &str, account: &str) -> bool {
    let mut start = None;
    for _ in 0..5 {
        let Ok(r) = state
            .dynamo
            .query()
            .table_name(&state.config.settings_table_name)
            .key_condition_expression("pk = :p AND begins_with(sk, :s)")
            .expression_attribute_values(":p", s(team))
            .expression_attribute_values(":s", s(foryou::JIRA_LINK_PREFIX))
            .set_exclusive_start_key(start.take())
            .send()
            .await
        else {
            // Unread: counted as contested, so the code is asked for.
            return true;
        };
        for i in r.items() {
            let who = get_s(i, "sk");
            let who = who.trim_start_matches(foryou::JIRA_LINK_PREFIX);
            if who != user && get_s(i, "account_id") == account {
                return true;
            }
        }
        match r.last_evaluated_key() {
            Some(k) if !k.is_empty() => start = Some(k.clone()),
            _ => break,
        }
    }
    false
}

/// The team's members: id (without `USER#`), email, name and status.
async fn members(state: &AppState, team: &str) -> Vec<(String, String, String, String)> {
    let mut out = Vec::new();
    let mut start = None;
    for _ in 0..5 {
        let Ok(r) = state
            .dynamo
            .query()
            .table_name(&state.config.users_table_name)
            .key_condition_expression("pk = :p AND begins_with(sk, :u)")
            .expression_attribute_values(":p", s(team))
            .expression_attribute_values(":u", s("USER#"))
            .set_exclusive_start_key(start.take())
            .send()
            .await
        else {
            break;
        };
        for i in r.items() {
            out.push((
                get_s(i, "sk").trim_start_matches("USER#").to_string(),
                get_s(i, "email"),
                get_s(i, "name"),
                get_s(i, "status"),
            ));
        }
        match r.last_evaluated_key() {
            Some(k) if !k.is_empty() => start = Some(k.clone()),
            _ => break,
        }
    }
    out
}

/// The account's own row: `Some(None)` when there is none, `None` unread.
async fn account_row(
    state: &AppState,
    team: &str,
    account: &str,
) -> Option<Option<std::collections::HashMap<String, AttributeValue>>> {
    let r = state
        .dynamo
        .get_item()
        .table_name(&state.config.settings_table_name)
        .key("pk", s(team))
        .key("sk", s(&common::requester::jira_user_sk(account)))
        .consistent_read(true)
        .send()
        .await
        .ok()?;
    Some(r.item().cloned())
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

/// The Jira account this user is linked to and how it was linked.
pub async fn link_of(
    state: &AppState,
    team: &str,
    user: &str,
) -> Option<(String, foryou::LinkMethod)> {
    let user = user.strip_prefix("USER#").unwrap_or(user);
    let item = state
        .dynamo
        .get_item()
        .table_name(&state.config.settings_table_name)
        .key("pk", s(team))
        .key("sk", s(&foryou::jira_link_sk(user)))
        .consistent_read(true)
        .send()
        .await
        .ok()?
        .item?;
    let account = Some(get_s(&item, "account_id")).filter(|a| foryou::valid_account_id(a))?;
    Some((account, foryou::LinkMethod::parse(&get_s(&item, "method"))))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// No second definition of "connected": only this module reads the link
    /// rows or decides from `LinkMethod`, and only `routes::foryou_link`
    /// (and the Atlassian sign-in through it) writes them.
    #[test]
    fn only_the_identity_module_reads_who_is_linked() {
        let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("..");
        let allowed = [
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

    #[test]
    fn one_state_one_meaning() {
        let p = Proof::Proven("557058:a1".into());
        assert_eq!(p.identity().state, JiraState::Linked);
        assert_eq!(p.identity().acting(), Some("557058:a1"));
        for (why, st) in [
            (Why::Unconfirmed, JiraState::Unconfirmed),
            (Why::Contested, JiraState::Contested),
            (Why::Flagged, JiraState::Contested),
            (Why::NamesDiffer, JiraState::NameMismatch),
        ] {
            let p = Proof::Unproven {
                account: "557058:a1".into(),
                method: foryou::LinkMethod::Manual,
                why,
            };
            assert_eq!(p.identity().state, st);
            assert_eq!(p.identity().acting(), None, "{why:?} never acts");
        }
        assert_eq!(
            Proof::Held("557058:a1".into()).identity().state,
            JiraState::Contested
        );
        assert_eq!(Proof::None.identity().state, JiraState::NotLinked);
    }
}
