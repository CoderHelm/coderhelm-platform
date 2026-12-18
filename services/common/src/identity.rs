//! Who a person is in Jira, how sure CoderHelm is, and whether that is
//! enough to act: the one rule, shared by the gateway (`gateway::identity`)
//! and the worker (local runs' hand-off, through `local_runs::store`).
//!
//! [`jira`] gives one state ([`JiraState`]) and the account. Only Linked
//! acts: a code from Jira or Atlassian sign-in, or the person's own
//! confirmation (a pick) when no other member links or fits the account,
//! the Jira name is theirs (or an admin confirmed it) and no admin flagged
//! it ([`pick_holds`]). An email never links an identity, and a link is
//! never carried from one CoderHelm user to another.
//!
//! Nothing else reads the link rows (`FORYOU#JIRA#<user>`, the
//! `linked_user` of `JIRAUSER#<id>`) or decides from `LinkMethod`; the
//! gateway's `routes::foryou_link` writes them. `gateway::identity`'s test
//! fails the build when any other file does.

use aws_sdk_dynamodb::types::AttributeValue;
use aws_sdk_dynamodb::Client;
use tracing::info;

fn s(v: &str) -> AttributeValue {
    AttributeValue::S(v.to_string())
}

fn get_s(item: &std::collections::HashMap<String, AttributeValue>, k: &str) -> String {
    item.get(k)
        .and_then(|v| v.as_s().ok())
        .cloned()
        .unwrap_or_default()
}

/// Where the identity is read from.
pub struct Reader<'a> {
    pub dynamo: &'a Client,
    /// The settings table: the link rows and the Jira users' rows.
    pub settings: &'a str,
    /// The users table: the team's members, for the name and contest checks.
    pub users: &'a str,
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
pub async fn jira(r: &Reader<'_>, team: &str, user: &str) -> JiraIdentity {
    proof(r, team, user).await.0.identity()
}

/// The Jira account this user is linked to, if any, by any method: enough
/// to show their sprint, never to act (see [`jira`]).
pub async fn linked_jira(r: &Reader<'_>, team: &str, user: &str) -> Option<String> {
    link_of(r, team, user).await.map(|(a, _)| a)
}

/// The member linked to `account` and whether that link is Linked (enough
/// to act); a Linked one goes first. `None` when nobody links it.
pub async fn link_of_account(r: &Reader<'_>, team: &str, account: &str) -> Option<(String, bool)> {
    if account.is_empty() {
        return None;
    }
    let mut found: Option<(String, bool)> = None;
    let mut start = None;
    for _ in 0..10 {
        let q = r
            .dynamo
            .query()
            .table_name(r.settings)
            .key_condition_expression("pk = :p AND begins_with(sk, :s)")
            .expression_attribute_values(":p", s(team))
            .expression_attribute_values(":s", s(crate::foryou::JIRA_LINK_PREFIX))
            .set_exclusive_start_key(start.take())
            .send()
            .await
            .ok()?;
        for i in q.items() {
            if get_s(i, "account_id") != account {
                continue;
            }
            let user = get_s(i, "sk");
            let user = user.trim_start_matches(crate::foryou::JIRA_LINK_PREFIX);
            let user = user.strip_prefix("USER#").unwrap_or(user).to_string();
            if jira(r, team, &user).await.acting() == Some(account) {
                return Some((format!("USER#{user}"), true));
            }
            found.get_or_insert((format!("USER#{user}"), false));
        }
        match q.last_evaluated_key() {
            Some(k) if !k.is_empty() => start = Some(k.clone()),
            _ => break,
        }
    }
    found
}

/// The member whose identity is Linked to this Jira account, as
/// `USER#<id>`: whose machine a run for a ticket assigned to it goes to,
/// and who may take it over.
pub async fn member_of_jira_account(r: &Reader<'_>, team: &str, account: &str) -> Option<String> {
    link_of_account(r, team, account)
        .await
        .filter(|(_, linked)| *linked)
        .map(|(user, _)| user)
}

/// Whose a ticket's Jira assignee is: the member Linked to `account`, or,
/// when the one link that names it isn't enough, why (contested, or the
/// Jira name isn't theirs), so the run can say what settles it. A match
/// nobody confirmed is nobody's, as no link at all.
pub async fn assignee_of_account(
    r: &Reader<'_>,
    team: &str,
    account: &str,
) -> crate::foryou::AssigneeStanding {
    use crate::foryou::AssigneeStanding as A;
    match link_of_account(r, team, account).await {
        Some((user, true)) => A::Member(user),
        Some((user, false)) => match jira(r, team, &user).await.state {
            JiraState::Contested => A::Contested,
            JiraState::NameMismatch => A::NameMismatch,
            _ => A::Nobody,
        },
        None => A::Nobody,
    }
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
        method: crate::foryou::LinkMethod,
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
/// - a link whose account row names nobody still stands, and the answer
///   says so (`true`) for the caller that writes to claim it back;
/// - a proven link whose account row names another person is stale: it
///   proves nothing ([`Proof::Held`]);
/// - a link is never carried from one CoderHelm user to another: an email
///   alone never links an identity, so another sign-in proves again.
pub async fn proof(r: &Reader<'_>, team: &str, user: &str) -> (Proof, bool) {
    let user = user.strip_prefix("USER#").unwrap_or(user);
    let own = link_of(r, team, user).await;
    let mut why = Why::Unconfirmed;
    let mut reclaim = false;
    if let Some((account, method)) = &own {
        let counts = method.is_proof() || *method == crate::foryou::LinkMethod::Manual;
        if counts {
            let row = account_row(r, team, account).await;
            let holder = row.as_ref().map(|r| {
                r.as_ref()
                    .map(|i| get_s(i, crate::foryou::FIELD_LINKED_USER))
                    .unwrap_or_default()
            });
            match holder.as_deref().map(|h| check_own(user, h)) {
                // Unreadable: the user row alone decides, as before.
                None | Some(OwnLink::Proven) => {}
                // The row lost its holder: the link stands, and the caller
                // that may write claims it back (`reclaim`).
                Some(OwnLink::Reclaim) => reclaim = true,
                Some(OwnLink::Held) => {
                    info!(team_id = %team, "Jira link: a link is stale, its account is another person's");
                    return (Proof::Held(account.clone()), false);
                }
            }
            if method.is_proof() {
                return (Proof::Proven(account.clone()), reclaim);
            }
            let row = row.flatten().unwrap_or_default();
            match confirmed_pick(r, team, user, account, &row).await {
                Ok(()) => return (Proof::Proven(account.clone()), reclaim),
                Err(w) => why = w,
            }
        }
    }
    let p = match own {
        Some((account, method)) => Proof::Unproven {
            account,
            method,
            why,
        },
        None => Proof::None,
    };
    (p, false)
}

/// Whether the person's own pick of `account` holds ([`pick_holds`]),
/// read from the account's row, the team's other links and its members.
async fn confirmed_pick(
    r: &Reader<'_>,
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
    let mut contested = other_link_to(r, team, user, account).await;
    let mut mine = (String::new(), String::new());
    for (id, email, name, status) in members(r, team).await {
        if id == user {
            mine = (name, email);
        } else if status != "invited" && crate::foryou::names_match(&jira_name, &name, &email) {
            contested = true;
        }
    }
    let names = crate::foryou::names_match(&jira_name, &mine.0, &mine.1);
    pick_holds(flagged, admin_confirmed, contested, names)
}

/// Whether another member's own link row names this account.
async fn other_link_to(r: &Reader<'_>, team: &str, user: &str, account: &str) -> bool {
    let mut start = None;
    for _ in 0..5 {
        let Ok(r) = r
            .dynamo
            .query()
            .table_name(r.settings)
            .key_condition_expression("pk = :p AND begins_with(sk, :s)")
            .expression_attribute_values(":p", s(team))
            .expression_attribute_values(":s", s(crate::foryou::JIRA_LINK_PREFIX))
            .set_exclusive_start_key(start.take())
            .send()
            .await
        else {
            // Unread: counted as contested, so the code is asked for.
            return true;
        };
        for i in r.items() {
            let who = get_s(i, "sk");
            let who = who.trim_start_matches(crate::foryou::JIRA_LINK_PREFIX);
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
async fn members(r: &Reader<'_>, team: &str) -> Vec<(String, String, String, String)> {
    let mut out = Vec::new();
    let mut start = None;
    for _ in 0..5 {
        let Ok(r) = r
            .dynamo
            .query()
            .table_name(r.users)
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
    r: &Reader<'_>,
    team: &str,
    account: &str,
) -> Option<Option<std::collections::HashMap<String, AttributeValue>>> {
    let r = r
        .dynamo
        .get_item()
        .table_name(r.settings)
        .key("pk", s(team))
        .key("sk", s(&crate::requester::jira_user_sk(account)))
        .consistent_read(true)
        .send()
        .await
        .ok()?;
    Some(r.item().cloned())
}

/// The Jira account this user is linked to and how it was linked.
pub async fn link_of(
    r: &Reader<'_>,
    team: &str,
    user: &str,
) -> Option<(String, crate::foryou::LinkMethod)> {
    let user = user.strip_prefix("USER#").unwrap_or(user);
    let item = r
        .dynamo
        .get_item()
        .table_name(r.settings)
        .key("pk", s(team))
        .key("sk", s(&crate::foryou::jira_link_sk(user)))
        .consistent_read(true)
        .send()
        .await
        .ok()?
        .item?;
    let account =
        Some(get_s(&item, "account_id")).filter(|a| crate::foryou::valid_account_id(a))?;
    Some((
        account,
        crate::foryou::LinkMethod::parse(&get_s(&item, "method")),
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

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
                method: crate::foryou::LinkMethod::Manual,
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

    #[test]
    fn a_pick_holds_only_uncontested_unflagged_and_with_the_persons_name() {
        assert_eq!(pick_holds(false, false, false, true), Ok(()));
        assert_eq!(pick_holds(false, true, false, false), Ok(()));
        assert_eq!(pick_holds(true, true, false, true), Err(Why::Flagged));
        assert_eq!(pick_holds(false, true, true, true), Err(Why::Contested));
        assert_eq!(
            pick_holds(false, false, false, false),
            Err(Why::NamesDiffer)
        );
        assert_eq!(check_own("dana", "dana"), OwnLink::Proven);
        assert_eq!(check_own("USER#dana", "dana"), OwnLink::Proven);
        assert_eq!(check_own("dana", ""), OwnLink::Reclaim);
        assert_eq!(check_own("dana", "mara"), OwnLink::Held);
    }
}
