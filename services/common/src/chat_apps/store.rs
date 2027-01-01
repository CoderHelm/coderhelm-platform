//! What CoderHelm keeps about a team's chat apps, in the settings table.
//!
//! | Key (under the team) | What |
//! |---|---|
//! | `CHATAPP#<platform>` | the connection: the app, the workspace, its sealed secrets, its channels |
//! | `CHATUSER#<platform>#<workspace>#<user>` | which member a chat account is |
//! | `CHATLINK#<member>#<platform>` | the same, from the member's side |
//! | `CHATTHREAD#<platform>#<workspace>#<conversation>#<root>` | a thread and its run |
//! | `CHATTICKET#<ticket>` | the thread of a ticket's runs |
//! | `CHATSEEN#...` | an event already taken (kept two days) |
//!
//! A workspace is found from an incoming event through the chat index
//! (`plugins::flag::claim_chat`): one app in one workspace belongs to one
//! CoderHelm team, no other team can claim, replace or remove it, and the
//! index is only a pointer that the owning team's own record must agree with.

use std::collections::{BTreeMap, HashMap};

use aws_sdk_dynamodb::types::AttributeValue;
use base64::Engine;
use serde::{Deserialize, Serialize};

use super::Platform;
use crate::mcp_credentials::Cipher;
use crate::plugins::flag;
use crate::plugins::kv::{get_as, put_as, Expect, Kv, KvError};
use crate::plugins::Refusal;

/// Whose app the connection uses.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AppSource {
    /// The team made its own app from the manifest on the setup page.
    #[default]
    Own,
    /// The app this deployment has registered.
    Install,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Status {
    /// The app's keys are saved; it isn't in a workspace yet.
    #[default]
    Setup,
    Connected,
    /// The workspace removed the app or ended its access.
    Removed,
}

/// A channel CoderHelm is in.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Channel {
    #[serde(default)]
    pub name: String,
    /// An admin's own choice; none follows [`Conn::channel_on`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub on: Option<bool>,
    /// Work asked for here starts in this repository unless the words say
    /// another (`owner/name`).
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub repo: String,
    /// Shared with another company.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub external: bool,
}

/// A Microsoft Teams team the app is in.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Group {
    pub name: String,
    /// Its Microsoft Entra group id, for reading a thread.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub group_id: String,
    pub service_url: String,
}

/// The secrets of a connection, sealed together.
#[derive(Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Secrets {
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub client_secret: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub signing_secret: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub token: String,
    /// Set when the app rotates its tokens.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub refresh_token: String,
    #[serde(default)]
    pub expires_at: i64,
}

impl std::fmt::Debug for Secrets {
    // Never prints a value.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Secrets(..)")
    }
}

/// A team's connection to one platform.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Conn {
    #[serde(default)]
    pub source: AppSource,
    #[serde(default)]
    pub status: Status,
    #[serde(default)]
    pub app_id: String,
    #[serde(default)]
    pub client_id: String,
    /// The Slack workspace or the Teams tenant.
    #[serde(default)]
    pub workspace: String,
    #[serde(default)]
    pub workspace_name: String,
    /// CoderHelm's own account there.
    #[serde(default)]
    pub bot_user: String,
    /// [`Secrets`], sealed for the team.
    #[serde(default)]
    pub sealed: String,
    #[serde(default)]
    pub channels: BTreeMap<String, Channel>,
    /// Teams: the teams the app was added to, by Teams' own id.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub groups: BTreeMap<String, Group>,
    #[serde(default)]
    pub connected_by: String,
    #[serde(default)]
    pub connected_at: String,
}

impl Conn {
    /// Whether CoderHelm works in a channel: an admin's choice, else yes,
    /// except in one shared with another company.
    pub fn channel_on(&self, id: &str, external: bool) -> bool {
        match self.channels.get(id) {
            Some(c) => c.on.unwrap_or(!(c.external || external)),
            None => !external,
        }
    }

    pub fn repo_for(&self, channel: &str) -> &str {
        self.channels.get(channel).map_or("", |c| c.repo.as_str())
    }

    /// When it was connected, in seconds.
    pub fn made_at(&self) -> Option<i64> {
        chrono::DateTime::parse_from_rfc3339(&self.connected_at)
            .ok()
            .map(|t| t.timestamp())
    }

    fn index_key(&self, platform: Platform) -> Option<String> {
        (!self.app_id.is_empty() && !self.workspace.is_empty())
            .then(|| index_key(platform, &self.app_id, &self.workspace))
    }
}

/// A member's chat account. How they were signed in when they linked it is
/// kept, so everything they do from the chat meets the checks a session of
/// theirs would.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Person {
    pub platform: String,
    pub workspace: String,
    /// The chat account's id.
    pub user: String,
    /// The CoderHelm member (`USER#...`).
    pub member: String,
    #[serde(default)]
    pub email: String,
    /// Seconds: a session ended after this ends the link too.
    pub linked_at: u64,
    #[serde(default)]
    pub mfa: bool,
    #[serde(default)]
    pub via: Option<String>,
    #[serde(default)]
    pub okta_sub: Option<String>,
    #[serde(default)]
    pub entra: Option<String>,
    #[serde(default)]
    pub auth_time: Option<u64>,
}

/// Where a thread's work is.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Stage {
    /// Asked for, not started yet.
    #[default]
    Asked,
    /// Waiting for the person to choose a repository.
    Choosing,
    Started,
}

/// One thread and its work.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Thread {
    pub platform: String,
    pub workspace: String,
    /// The channel.
    pub conversation: String,
    /// The message the thread hangs from.
    pub root: String,
    /// The message that asked for the work: with the thread, what makes a
    /// start happen once.
    pub asked_in: String,
    /// CoderHelm's own message in the thread, edited as the work moves.
    #[serde(default)]
    pub message: String,
    #[serde(default)]
    pub stage: Stage,
    /// A first message is being posted: the next try looks for it before
    /// posting another.
    #[serde(default)]
    pub posting: bool,
    /// The channel is shared with another company.
    #[serde(default)]
    pub external: bool,
    /// Who asked: their chat account and the member it is.
    pub user: String,
    pub member: String,
    /// What they asked for.
    pub text: String,
    /// The thread before it, as background.
    #[serde(default)]
    pub context: Vec<super::Said>,
    #[serde(default)]
    pub repo: String,
    /// Repositories offered while [`Stage::Choosing`], and after a start for
    /// changing it.
    #[serde(default)]
    pub offered: Vec<String>,
    /// Why that repository.
    #[serde(default)]
    pub note: String,
    /// Counts the repositories tried, so a change of repository is a new
    /// start and a repeated delivery isn't.
    #[serde(default)]
    pub tries: u32,
    /// The press or message that last chose the repository, and the run it
    /// leaves.
    #[serde(default)]
    pub switched_by: String,
    #[serde(default)]
    pub leaving: String,
    #[serde(default)]
    pub run: String,
    #[serde(default)]
    pub ticket: String,
    /// The hash of what the message shows now.
    #[serde(default)]
    pub shown: String,
    /// Teams: where its messages are sent, the team it is in, and the name
    /// of who asked.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub service_url: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub group: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub user_name: String,
}

impl Thread {
    pub fn key(&self) -> String {
        thread_sk(
            &self.platform,
            &self.workspace,
            &self.conversation,
            &self.root,
        )
    }

    /// What a start is known by: the message that asked, and which
    /// repository choice this is.
    pub fn start_key(&self) -> String {
        format!(
            "{}:{}:{}:{}:{}",
            self.platform, self.workspace, self.conversation, self.asked_in, self.tries
        )
    }
}

pub fn conn_sk(p: Platform) -> String {
    format!("CHATAPP#{}", p.key())
}

fn user_sk(p: Platform, workspace: &str, user: &str) -> String {
    format!("CHATUSER#{}#{workspace}#{user}", p.key())
}

fn link_sk(member: &str, p: Platform) -> String {
    format!("CHATLINK#{member}#{}", p.key())
}

pub fn thread_sk(platform: &str, workspace: &str, conversation: &str, root: &str) -> String {
    format!("CHATTHREAD#{platform}#{workspace}#{conversation}#{root}")
}

fn ticket_sk(ticket: &str) -> String {
    format!("CHATTICKET#{ticket}")
}

/// The chat index key of one app in one workspace.
pub fn index_key(p: Platform, app: &str, workspace: &str) -> String {
    format!("{INDEX_PREFIX}{}|{app}|{workspace}", p.key())
}

/// What a chat app's keys in the index start with (a plugin's Slack
/// workspace or Teams webhook starts otherwise).
pub const INDEX_PREFIX: &str = "app|";

/// Whether `team`'s own connection names `key` (`flag::still_names`).
pub async fn names(kv: &dyn Kv, team: &str, key: &str) -> Result<bool, String> {
    for p in [Platform::Slack, Platform::Teams] {
        if let Some((c, _)) = get_as::<Conn>(kv, team, &conn_sk(p)).await? {
            if c.index_key(p).as_deref() == Some(key) {
                return Ok(true);
            }
        }
    }
    Ok(false)
}

pub async fn conn(kv: &dyn Kv, team: &str, p: Platform) -> Result<Option<(Conn, u64)>, String> {
    get_as(kv, team, &conn_sk(p)).await
}

/// The team an event of `app` in `workspace` is for, with its connection.
pub async fn conn_for(
    kv: &dyn Kv,
    p: Platform,
    app: &str,
    workspace: &str,
) -> Option<(String, Conn, u64)> {
    let key = index_key(p, app, workspace);
    let team = flag::chat_team(kv, &key).await?;
    let (c, rev) = conn(kv, &team, p).await.ok().flatten()?;
    Some((team, c, rev))
}

/// Saves the team's connection. The workspace is claimed first, so a team can
/// never take one another team holds (`CONFLICT`), and one it no longer names
/// is let go. `STALE_VERSION` when the connection changed since `rev`.
pub async fn save_conn(
    kv: &dyn Kv,
    team: &str,
    p: Platform,
    c: &Conn,
    rev: Option<u64>,
) -> Result<(), Refusal> {
    let before = conn(kv, team, p).await.map_err(crate::plugins::store_err)?;
    let new = c.index_key(p);
    if let Some(k) = &new {
        flag::claim_chat(kv, team, k).await?;
    }
    let expect = rev.map_or(Expect::Absent, Expect::Rev);
    put_as(kv, team, &conn_sk(p), c, expect)
        .await
        .map_err(|e| match e {
            KvError::Conflict => Refusal::new(
                crate::plugins::code::STALE_VERSION,
                "Someone changed this connection meanwhile. Refresh and try again.",
            ),
            e => crate::plugins::store_err(e),
        })?;
    // Two teams connecting at the same moment: the one the index points at
    // keeps it.
    if let Some(k) = &new {
        if let Err(e) = flag::claim_chat(kv, team, k).await {
            kv.delete(team, &conn_sk(p))
                .await
                .map_err(crate::plugins::store_err)?;
            return Err(e);
        }
    }
    if let Some(old) = before.and_then(|(b, _)| b.index_key(p)) {
        if Some(&old) != new.as_ref() {
            flag::release_chat(kv, team, &old).await?;
        }
    }
    Ok(())
}

/// Removes the team's connection, its people and its workspace claim. Only
/// this team's records are touched.
pub async fn remove_conn(kv: &dyn Kv, team: &str, p: Platform) -> Result<Option<Conn>, Refusal> {
    let err = crate::plugins::store_err;
    let Some((c, _)) = conn(kv, team, p).await.map_err(err)? else {
        return Ok(None);
    };
    let people: Vec<Person> =
        crate::plugins::kv::query_as(kv, team, &format!("CHATUSER#{}#", p.key()))
            .await
            .map_err(err)?;
    for person in people {
        unlink(kv, team, p, &person.member).await.map_err(err)?;
    }
    kv.delete(team, &conn_sk(p)).await.map_err(err)?;
    if let Some(k) = c.index_key(p) {
        flag::release_chat(kv, team, &k).await?;
    }
    Ok(Some(c))
}

// ── Secrets ─────────────────────────────────────────────────────────────────

fn seal_context(team: &str, p: Platform) -> HashMap<String, String> {
    HashMap::from([
        ("team".to_string(), team.to_string()),
        ("purpose".to_string(), format!("chat-app-{}", p.key())),
    ])
}

pub async fn seal(
    cipher: &dyn Cipher,
    team: &str,
    p: Platform,
    s: &Secrets,
) -> Result<String, String> {
    let text = serde_json::to_vec(s).map_err(|e| e.to_string())?;
    if text.len() > crate::envelope::KMS_DIRECT_MAX {
        return Err("Those keys are too long to store.".into());
    }
    let blob = cipher.encrypt(seal_context(team, p), &text).await?;
    Ok(base64::engine::general_purpose::STANDARD.encode(blob))
}

pub async fn open(
    cipher: &dyn Cipher,
    team: &str,
    p: Platform,
    sealed: &str,
) -> Result<Secrets, String> {
    let blob = base64::engine::general_purpose::STANDARD
        .decode(sealed)
        .map_err(|_| "the stored keys are not valid".to_string())?;
    let text = cipher.decrypt(seal_context(team, p), &blob).await?;
    serde_json::from_slice(&text).map_err(|_| "the stored keys are not valid".to_string())
}

// ── People ──────────────────────────────────────────────────────────────────

pub async fn person(
    kv: &dyn Kv,
    team: &str,
    p: Platform,
    workspace: &str,
    user: &str,
) -> Result<Option<Person>, String> {
    Ok(get_as(kv, team, &user_sk(p, workspace, user))
        .await?
        .map(|(x, _)| x))
}

pub async fn link_of(
    kv: &dyn Kv,
    team: &str,
    p: Platform,
    member: &str,
) -> Result<Option<Person>, String> {
    let Some(r) = kv.get(team, &link_sk(member, p)).await? else {
        return Ok(None);
    };
    let g = |k: &str| r.data[k].as_str().unwrap_or("").to_string();
    Ok(person(kv, team, p, &g("workspace"), &g("user"))
        .await?
        .filter(|x| x.member == member))
}

/// Why a chat account wasn't linked.
#[derive(Debug, PartialEq, Eq)]
pub enum LinkError {
    /// Another member proved this account is theirs.
    Taken,
    Store(String),
}

/// Links the chat account to the member who just proved it is theirs. One
/// account is one member, and a member has one account on each platform.
pub async fn link(kv: &dyn Kv, team: &str, p: Platform, who: &Person) -> Result<(), LinkError> {
    let sk = user_sk(p, &who.workspace, &who.user);
    let was = get_as::<Person>(kv, team, &sk)
        .await
        .map_err(LinkError::Store)?;
    let expect = match &was {
        None => Expect::Absent,
        Some((x, _)) if x.member != who.member => return Err(LinkError::Taken),
        Some((_, rev)) => Expect::Rev(*rev),
    };
    let old = link_of(kv, team, p, &who.member)
        .await
        .map_err(LinkError::Store)?;
    put_as(kv, team, &sk, who, expect)
        .await
        .map_err(|e| match e {
            KvError::Conflict => LinkError::Taken,
            e => LinkError::Store(e.to_string()),
        })?;
    let back = serde_json::json!({ "workspace": who.workspace, "user": who.user });
    kv.put(team, &link_sk(&who.member, p), &back, Expect::Any)
        .await
        .map_err(|e| LinkError::Store(e.to_string()))?;
    if let Some(o) = old.filter(|o| o.user != who.user || o.workspace != who.workspace) {
        kv.delete(team, &user_sk(p, &o.workspace, &o.user))
            .await
            .map_err(LinkError::Store)?;
    }
    Ok(())
}

pub async fn unlink(kv: &dyn Kv, team: &str, p: Platform, member: &str) -> Result<bool, String> {
    let had = link_of(kv, team, p, member).await?;
    if let Some(x) = &had {
        kv.delete(team, &user_sk(p, &x.workspace, &x.user)).await?;
    }
    kv.delete(team, &link_sk(member, p)).await?;
    Ok(had.is_some())
}

// ── Threads ─────────────────────────────────────────────────────────────────

pub async fn thread(kv: &dyn Kv, team: &str, sk: &str) -> Result<Option<(Thread, u64)>, String> {
    get_as(kv, team, sk).await
}

pub async fn save_thread(
    kv: &dyn Kv,
    team: &str,
    t: &Thread,
    rev: Option<u64>,
) -> Result<u64, KvError> {
    put_as(
        kv,
        team,
        &t.key(),
        t,
        rev.map_or(Expect::Absent, Expect::Rev),
    )
    .await
}

/// Points a ticket at the thread its runs are told in.
pub async fn set_ticket(kv: &dyn Kv, team: &str, ticket: &str, t: &Thread) -> Result<(), String> {
    kv.put(
        team,
        &ticket_sk(ticket),
        &serde_json::json!({ "thread": t.key() }),
        Expect::Any,
    )
    .await
    .map(|_| ())
    .map_err(|e| e.to_string())
}

/// The thread a ticket's runs are told in, when it was asked for in a chat.
pub async fn thread_of_ticket(
    kv: &dyn Kv,
    team: &str,
    ticket: &str,
) -> Result<Option<(Thread, u64)>, String> {
    if ticket.is_empty() {
        return Ok(None);
    }
    let Some(r) = kv.get(team, &ticket_sk(ticket)).await? else {
        return Ok(None);
    };
    let sk = r.data["thread"].as_str().unwrap_or("");
    Ok(thread(kv, team, sk)
        .await?
        .filter(|(t, _)| t.ticket == ticket))
}

// ── Events ──────────────────────────────────────────────────────────────────

/// How long an event's id is remembered. Slack retries for an hour at most
/// (a day with delayed events).
const SEEN_SECS: i64 = 2 * 24 * 3600;

fn seen_sk(p: Platform, workspace: &str, event: &str) -> String {
    format!("CHATSEEN#{}#{workspace}#{event}", p.key())
}

/// Takes an event once: false when it was taken already.
pub async fn claim_event(
    dynamo: &aws_sdk_dynamodb::Client,
    table: &str,
    team: &str,
    p: Platform,
    workspace: &str,
    event: &str,
) -> Result<bool, String> {
    let ttl = chrono::Utc::now().timestamp() + SEEN_SECS;
    let r = dynamo
        .put_item()
        .table_name(table)
        .item("pk", AttributeValue::S(team.to_string()))
        .item("sk", AttributeValue::S(seen_sk(p, workspace, event)))
        .item("ttl", AttributeValue::N(ttl.to_string()))
        .condition_expression("attribute_not_exists(sk)")
        .send()
        .await;
    match r {
        Ok(_) => Ok(true),
        Err(e)
            if e.as_service_error()
                .is_some_and(|x| x.is_conditional_check_failed_exception()) =>
        {
            Ok(false)
        }
        Err(e) => Err(aws_sdk_dynamodb::error::DisplayErrorContext(&e).to_string()),
    }
}

/// Gives an event back when it couldn't be queued, so the platform's next
/// try is taken.
pub async fn release_event(
    dynamo: &aws_sdk_dynamodb::Client,
    table: &str,
    team: &str,
    p: Platform,
    workspace: &str,
    event: &str,
) {
    if let Err(e) = dynamo
        .delete_item()
        .table_name(table)
        .key("pk", AttributeValue::S(team.to_string()))
        .key("sk", AttributeValue::S(seen_sk(p, workspace, event)))
        .send()
        .await
    {
        tracing::warn!(error = %aws_sdk_dynamodb::error::DisplayErrorContext(&e), "Chat event not given back");
    }
}

/// The run the message `key` was first sent to, if it was.
pub async fn sent_to(
    dynamo: &aws_sdk_dynamodb::Client,
    table: &str,
    team: &str,
    p: Platform,
    workspace: &str,
    key: &str,
) -> Result<Option<String>, String> {
    let r = dynamo
        .get_item()
        .table_name(table)
        .key("pk", AttributeValue::S(team.to_string()))
        .key("sk", AttributeValue::S(sent_sk(p, workspace, key)))
        .consistent_read(true)
        .send()
        .await
        .map_err(|e| aws_sdk_dynamodb::error::DisplayErrorContext(&e).to_string())?;
    let run = r.item().and_then(|i| i.get("run")?.as_s().ok()).cloned();
    Ok(run)
}

fn sent_sk(p: Platform, workspace: &str, key: &str) -> String {
    seen_sk(p, workspace, &format!("sent:{key}"))
}

/// Keeps that the message `key` goes to `run`, before it is sent: every
/// later try goes to the same run, wherever the thread is by then. The run
/// it goes to, which is another one when an earlier try named one.
pub async fn send_to(
    dynamo: &aws_sdk_dynamodb::Client,
    table: &str,
    team: &str,
    p: Platform,
    workspace: &str,
    key: &str,
    run: &str,
) -> Result<String, String> {
    let ttl = chrono::Utc::now().timestamp() + SEEN_SECS;
    let r = dynamo
        .put_item()
        .table_name(table)
        .item("pk", AttributeValue::S(team.to_string()))
        .item("sk", AttributeValue::S(sent_sk(p, workspace, key)))
        .item("run", AttributeValue::S(run.to_string()))
        .item("ttl", AttributeValue::N(ttl.to_string()))
        .condition_expression("attribute_not_exists(sk)")
        .send()
        .await;
    match r {
        Ok(_) => Ok(run.to_string()),
        Err(e)
            if e.as_service_error()
                .is_some_and(|x| x.is_conditional_check_failed_exception()) =>
        {
            let first = sent_to(dynamo, table, team, p, workspace, key).await?;
            Ok(first.unwrap_or_else(|| run.to_string()))
        }
        Err(e) => Err(aws_sdk_dynamodb::error::DisplayErrorContext(&e).to_string()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::plugins::kv::Memory;

    const S: Platform = Platform::Slack;

    fn connected(app: &str, ws: &str) -> Conn {
        Conn {
            status: Status::Connected,
            app_id: app.into(),
            workspace: ws.into(),
            ..Default::default()
        }
    }

    fn dana() -> Person {
        Person {
            platform: "slack".into(),
            workspace: "T1".into(),
            user: "U1".into(),
            member: "USER#dana".into(),
            linked_at: 10,
            ..Default::default()
        }
    }

    /// Another CoderHelm team can't claim, replace or remove a workspace.
    #[tokio::test]
    async fn a_workspace_belongs_to_the_team_that_connected_it() {
        let kv = Memory::new();
        save_conn(&kv, "TEAM#a", S, &connected("A1", "T1"), None)
            .await
            .unwrap();
        // Claiming it.
        assert!(save_conn(&kv, "TEAM#b", S, &connected("A1", "T1"), None)
            .await
            .is_err());
        assert!(conn(&kv, "TEAM#b", S).await.unwrap().is_none());
        // Replacing: b's own workspace is changed to a's.
        save_conn(&kv, "TEAM#b", S, &connected("A1", "T2"), None)
            .await
            .unwrap();
        assert!(save_conn(&kv, "TEAM#b", S, &connected("A1", "T1"), Some(1))
            .await
            .is_err());
        // Removing b's leaves a's.
        remove_conn(&kv, "TEAM#b", S).await.unwrap();
        let (team, _, _) = conn_for(&kv, S, "A1", "T1").await.unwrap();
        assert_eq!(team, "TEAM#a");
        assert!(conn_for(&kv, S, "A1", "T2").await.is_none());
        // Once a lets go, b may connect it.
        remove_conn(&kv, "TEAM#a", S).await.unwrap();
        assert!(conn_for(&kv, S, "A1", "T1").await.is_none());
        save_conn(&kv, "TEAM#b", S, &connected("A1", "T1"), None)
            .await
            .unwrap();
        assert_eq!(conn_for(&kv, S, "A1", "T1").await.unwrap().0, "TEAM#b");
    }

    /// A pointer in the index is worth nothing without the team's own record.
    #[tokio::test]
    async fn a_forged_pointer_reaches_nobody() {
        let kv = Memory::new();
        let k = index_key(S, "A1", "T1");
        flag::claim_chat(&kv, "TEAM#b", &k).await.unwrap();
        assert!(conn_for(&kv, S, "A1", "T1").await.is_none());
    }

    #[tokio::test]
    async fn one_account_is_one_member() {
        let kv = Memory::new();
        link(&kv, "TEAM#a", S, &dana()).await.unwrap();
        let mara = Person {
            member: "USER#mara".into(),
            ..dana()
        };
        assert_eq!(link(&kv, "TEAM#a", S, &mara).await, Err(LinkError::Taken));
        // Dana moves to another account: the first is free again.
        let moved = Person {
            user: "U2".into(),
            ..dana()
        };
        link(&kv, "TEAM#a", S, &moved).await.unwrap();
        assert!(person(&kv, "TEAM#a", S, "T1", "U1")
            .await
            .unwrap()
            .is_none());
        link(&kv, "TEAM#a", S, &mara).await.unwrap();
        // Another team or workspace knows none of them.
        assert!(person(&kv, "TEAM#b", S, "T1", "U1")
            .await
            .unwrap()
            .is_none());
        assert!(person(&kv, "TEAM#a", S, "T2", "U1")
            .await
            .unwrap()
            .is_none());
        assert!(unlink(&kv, "TEAM#a", S, "USER#dana").await.unwrap());
        assert!(link_of(&kv, "TEAM#a", S, "USER#dana")
            .await
            .unwrap()
            .is_none());
        assert!(link_of(&kv, "TEAM#a", S, "USER#mara")
            .await
            .unwrap()
            .is_some());
    }

    #[test]
    fn a_channel_shared_outside_is_off_until_an_admin_turns_it_on() {
        let mut c = connected("A1", "T1");
        assert!(c.channel_on("C1", false));
        assert!(!c.channel_on("C1", true));
        c.channels.insert(
            "C1".into(),
            Channel {
                external: true,
                ..Default::default()
            },
        );
        assert!(!c.channel_on("C1", false), "known as shared");
        c.channels.get_mut("C1").unwrap().on = Some(true);
        assert!(c.channel_on("C1", true));
        c.channels.get_mut("C1").unwrap().on = Some(false);
        assert!(!c.channel_on("C1", false));
    }

    #[tokio::test]
    async fn a_ticket_finds_its_own_teams_thread() {
        let kv = Memory::new();
        save_conn(&kv, "TEAM#a", S, &connected("A1", "T1"), None)
            .await
            .unwrap();
        let t = Thread {
            platform: "slack".into(),
            workspace: "T1".into(),
            conversation: "C1".into(),
            root: "1.0".into(),
            message: "2.0".into(),
            ticket: "start-1".into(),
            ..Default::default()
        };
        save_thread(&kv, "TEAM#a", &t, None).await.unwrap();
        set_ticket(&kv, "TEAM#a", "start-1", &t).await.unwrap();
        let found = |team: &'static str, ticket: &'static str| {
            let kv = &kv;
            async move { thread_of_ticket(kv, team, ticket).await.unwrap().is_some() }
        };
        assert!(found("TEAM#a", "start-1").await);
        assert!(!found("TEAM#b", "start-1").await);
        assert!(!found("TEAM#a", "WEB-1").await);
        assert!(!found("TEAM#a", "").await);
    }

    #[test]
    fn a_new_repository_is_a_new_start_and_a_retry_is_not() {
        let mut t = Thread {
            platform: "slack".into(),
            workspace: "T1".into(),
            conversation: "C1".into(),
            asked_in: "9.1".into(),
            ..Default::default()
        };
        let k = t.start_key();
        assert_eq!(k, t.clone().start_key());
        t.tries = 1;
        assert_ne!(k, t.start_key());
    }

    #[test]
    fn debug_never_prints_a_secret() {
        let s = Secrets {
            token: "xoxb-secret".into(),
            ..Default::default()
        };
        assert!(!format!("{s:?}").contains("xoxb"));
    }
}
