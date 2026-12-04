//! A person's command to CoderHelm is acknowledged the moment it is
//! accepted, and the acknowledgement follows it to its answer.
//!
//! The gateway puts 👀 on the comment before it queues the work and records
//! the ask as waiting. When a review posts its verdict, every re-review ask
//! waiting on that commit is answered by it: its 👀 becomes 🚀. A second
//! ask that came while an identical review was running is answered by that
//! review and doesn't start one of its own (two quick asks, one review),
//! and an ask the running review didn't answer (it failed, or it reviewed
//! another commit) runs its own review: never zero. A command that is
//! refused gets one short reply saying why.

use aws_sdk_dynamodb::types::AttributeValue;
use aws_sdk_dynamodb::Client as DynamoClient;
use serde::{Deserialize, Serialize};

/// Seen: the command was accepted and its work is queued or running.
pub const SEEN: &str = "eyes";
/// Answered: the review (or the answer) is posted.
pub const ANSWERED: &str = "rocket";

/// How long a waiting ask is kept: well past the longest wait of an ask.
pub const TTL_SECS: u64 = 3 * 24 * 3600;
/// A refusal is said once per comment.
pub const REFUSAL_TTL_SECS: u64 = 30 * 24 * 3600;

const WAITING: &str = "waiting";
const DONE: &str = "answered";

/// The comment that asked, and CoderHelm's reaction on it.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct Ack {
    pub comment_id: u64,
    /// A review (line) comment; otherwise a conversation comment.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub line: bool,
    /// The 👀 reaction CoderHelm put on the comment, when GitHub said its id.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reaction_id: Option<u64>,
    /// The ask is the re-review command, so any verdict on its commit
    /// answers it. A question is answered only by its own job.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub rereview: bool,
}

impl Ack {
    pub fn new(comment_id: u64, line: bool, rereview: bool) -> Self {
        Ack {
            comment_id,
            line,
            reaction_id: None,
            rereview,
        }
    }

    /// The comment's reactions, under the repository's API path.
    pub fn reactions_path(&self, owner: &str, repo: &str) -> String {
        let kind = if self.line { "pulls" } else { "issues" };
        format!(
            "/repos/{owner}/{repo}/{kind}/comments/{}/reactions",
            self.comment_id
        )
    }

    fn same_comment(&self, other: &Ack) -> bool {
        self.comment_id == other.comment_id && self.line == other.line
    }
}

/// Every waiting ask of a pull request starts with this key.
pub fn pr_prefix(owner: &str, name: &str, pr: u64) -> String {
    format!("REVIEWACK#{owner}/{name}#{pr:06}#")
}

/// The record of one ask.
pub fn ack_sk(owner: &str, name: &str, pr: u64, ack: &Ack) -> String {
    format!(
        "{}{}{}",
        pr_prefix(owner, name, pr),
        if ack.line { 'l' } else { 'c' },
        ack.comment_id
    )
}

/// An ask on record.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Waiting {
    pub sk: String,
    pub ack: Ack,
    /// The commit the pull request was on when the person asked (empty when
    /// it couldn't be read).
    pub head: String,
    pub answered: bool,
}

/// The asks a stored review answers. Its own ask, always (whatever it
/// posted is the answer to it). Other re-review asks waiting on the same
/// commit, when it posted a verdict: the person asked for another look at
/// that commit and the review gave one. A question is never answered by
/// someone else's review. An ask whose record is missing (the gateway
/// couldn't write it) is still answered when it is the job's own.
pub fn to_settle(
    owner: &str,
    name: &str,
    pr: u64,
    waiting: &[Waiting],
    own: Option<&Ack>,
    head: &str,
    posted_verdict: bool,
) -> Vec<Waiting> {
    let mut out: Vec<Waiting> = waiting
        .iter()
        .filter(|w| !w.answered)
        .filter(|w| {
            own.is_some_and(|o| o.same_comment(&w.ack))
                || (posted_verdict
                    && w.ack.rereview
                    && (w.head.is_empty() || head.is_empty() || w.head == head))
        })
        .cloned()
        .collect();
    if let Some(o) = own {
        let on_record = waiting.iter().any(|w| w.ack.same_comment(o));
        if !on_record {
            out.push(Waiting {
                sk: ack_sk(owner, name, pr, o),
                ack: o.clone(),
                head: head.to_string(),
                answered: false,
            });
        }
    }
    out
}

/// A re-review ask whose record says another review already answered it:
/// it doesn't run a review of its own.
pub fn collapsed(own: &Ack, record: Option<&Waiting>) -> bool {
    own.rereview && record.is_some_and(|w| w.answered)
}

/// The reaction calls, so the same steps run against GitHub and in tests.
pub trait Reactions: Sync {
    /// Add `content` to the comment; the reaction's id.
    fn add(
        &self,
        owner: &str,
        repo: &str,
        ack: &Ack,
        content: &str,
    ) -> impl std::future::Future<Output = Option<u64>> + Send;
    /// Remove reaction `id` from the comment.
    fn remove(
        &self,
        owner: &str,
        repo: &str,
        ack: &Ack,
        id: u64,
    ) -> impl std::future::Future<Output = bool> + Send;
}

/// 👀 on the comment; the ack carries the reaction's id.
pub async fn see<R: Reactions + ?Sized>(r: &R, owner: &str, repo: &str, ack: &mut Ack) {
    ack.reaction_id = r.add(owner, repo, ack, SEEN).await;
}

/// 👀 becomes 🚀: the answer is posted.
pub async fn swap<R: Reactions + ?Sized>(r: &R, owner: &str, repo: &str, ack: &Ack) {
    if let Some(id) = ack.reaction_id {
        r.remove(owner, repo, ack, id).await;
    }
    r.add(owner, repo, ack, ANSWERED).await;
}

/// The reaction calls with an installation token.
pub struct TokenReactions<'a> {
    pub http: &'a reqwest::Client,
    pub token: String,
}

const API: &str = "https://api.github.com";

impl Reactions for TokenReactions<'_> {
    async fn add(&self, owner: &str, repo: &str, ack: &Ack, content: &str) -> Option<u64> {
        let url = format!("{API}{}", ack.reactions_path(owner, repo));
        let resp = self
            .http
            .post(url)
            .header("Authorization", format!("Bearer {}", self.token))
            .header("Accept", "application/vnd.github+json")
            .header("User-Agent", "Coderhelm-bot")
            .timeout(std::time::Duration::from_secs(5))
            .json(&serde_json::json!({ "content": content }))
            .send()
            .await
            .ok()?;
        if !resp.status().is_success() {
            tracing::warn!(
                owner,
                repo,
                comment = ack.comment_id,
                status = resp.status().as_u16(),
                "GitHub refused a reaction"
            );
            return None;
        }
        resp.json::<serde_json::Value>().await.ok()?["id"].as_u64()
    }

    async fn remove(&self, owner: &str, repo: &str, ack: &Ack, id: u64) -> bool {
        let url = format!("{API}{}/{id}", ack.reactions_path(owner, repo));
        self.http
            .delete(url)
            .header("Authorization", format!("Bearer {}", self.token))
            .header("Accept", "application/vnd.github+json")
            .header("User-Agent", "Coderhelm-bot")
            .timeout(std::time::Duration::from_secs(5))
            .send()
            .await
            .is_ok_and(|r| r.status().is_success())
    }
}

/// Why a person's command was refused.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Refusal {
    /// The author has no write access to the repository and isn't on the
    /// team that installed CoderHelm.
    NoStanding,
    /// The reviewer is off for the repository, and the command needs it.
    ReviewerOff,
}

/// The one short reply to a refused command.
pub fn refusal_line(r: Refusal) -> &'static str {
    match r {
        Refusal::NoStanding => {
            "I can't act on this comment: only people with write access to this repository, \
             or on the CoderHelm team that installed it, can ask me for work here."
        }
        Refusal::ReviewerOff => {
            "I can't review here: the CoderHelm reviewer is off for this repository. Someone \
             on the team can turn it on in CoderHelm, then ask again."
        }
    }
}

/// Said once per comment: a repeat delivery or an edit doesn't say it again.
pub fn refusal_sk(owner: &str, name: &str, ack: &Ack) -> String {
    format!(
        "ASKREFUSED#{owner}/{name}#{}{}",
        if ack.line { 'l' } else { 'c' },
        ack.comment_id
    )
}

fn now() -> i64 {
    chrono::Utc::now().timestamp()
}

/// Records the ask as waiting. A repeat delivery keeps the first record (an
/// answered ask is never made waiting again).
#[allow(clippy::too_many_arguments)]
pub async fn register(
    dynamo: &DynamoClient,
    table: &str,
    team_id: &str,
    owner: &str,
    name: &str,
    pr: u64,
    ack: &Ack,
    head: &str,
) {
    let mut req = dynamo
        .put_item()
        .table_name(table)
        .item("pk", AttributeValue::S(team_id.to_string()))
        .item("sk", AttributeValue::S(ack_sk(owner, name, pr, ack)))
        .item("comment_id", AttributeValue::N(ack.comment_id.to_string()))
        .item("line", AttributeValue::Bool(ack.line))
        .item("rereview", AttributeValue::Bool(ack.rereview))
        .item("head", AttributeValue::S(head.to_string()))
        .item("ack_state", AttributeValue::S(WAITING.into()))
        .item("asked_at", AttributeValue::N(now().to_string()))
        .item(
            "ttl",
            AttributeValue::N((now() as u64 + TTL_SECS).to_string()),
        )
        .condition_expression("attribute_not_exists(sk)");
    if let Some(id) = ack.reaction_id {
        req = req.item("reaction_id", AttributeValue::N(id.to_string()));
    }
    if let Err(e) = req.send().await {
        let repeat = e
            .as_service_error()
            .is_some_and(|se| se.is_conditional_check_failed_exception());
        if !repeat {
            tracing::warn!(owner, name, pr, error = %e, "Could not record the ask as waiting");
        }
    }
}

fn from_item(item: &std::collections::HashMap<String, AttributeValue>) -> Option<Waiting> {
    let s = |k: &str| item.get(k).and_then(|v| v.as_s().ok()).cloned();
    let n = |k: &str| {
        item.get(k)
            .and_then(|v| v.as_n().ok())
            .and_then(|v| v.parse::<u64>().ok())
    };
    let b = |k: &str| item.get(k).and_then(|v| v.as_bool().ok()).copied();
    Some(Waiting {
        sk: s("sk")?,
        ack: Ack {
            comment_id: n("comment_id")?,
            line: b("line").unwrap_or(false),
            reaction_id: n("reaction_id"),
            rereview: b("rereview").unwrap_or(false),
        },
        head: s("head").unwrap_or_default(),
        answered: s("ack_state").as_deref() == Some(DONE),
    })
}

/// The asks on record for a pull request.
pub async fn on_pr(
    dynamo: &DynamoClient,
    table: &str,
    team_id: &str,
    owner: &str,
    name: &str,
    pr: u64,
) -> Vec<Waiting> {
    match dynamo
        .query()
        .table_name(table)
        .key_condition_expression("pk = :pk AND begins_with(sk, :p)")
        .expression_attribute_values(":pk", AttributeValue::S(team_id.to_string()))
        .expression_attribute_values(":p", AttributeValue::S(pr_prefix(owner, name, pr)))
        .send()
        .await
    {
        Ok(out) => out.items().iter().filter_map(from_item).collect(),
        Err(e) => {
            tracing::warn!(owner, name, pr, error = %e, "Could not read the asks waiting on the PR");
            Vec::new()
        }
    }
}

/// The record of one ask.
pub async fn get(dynamo: &DynamoClient, table: &str, team_id: &str, sk: &str) -> Option<Waiting> {
    let out = dynamo
        .get_item()
        .table_name(table)
        .key("pk", AttributeValue::S(team_id.to_string()))
        .key("sk", AttributeValue::S(sk.to_string()))
        .send()
        .await
        .ok()?;
    out.item().and_then(from_item)
}

/// Marks the ask answered. True for the one caller that did it, so two
/// reviews finishing together swap the reaction once.
pub async fn mark_answered(dynamo: &DynamoClient, table: &str, team_id: &str, w: &Waiting) -> bool {
    let req = dynamo
        .update_item()
        .table_name(table)
        .key("pk", AttributeValue::S(team_id.to_string()))
        .key("sk", AttributeValue::S(w.sk.clone()))
        .update_expression(
            "SET ack_state = :done, comment_id = :c, line = :l, rereview = :r, #ttl = :ttl",
        )
        .condition_expression("attribute_not_exists(ack_state) OR ack_state = :waiting")
        .expression_attribute_names("#ttl", "ttl")
        .expression_attribute_values(":done", AttributeValue::S(DONE.into()))
        .expression_attribute_values(":waiting", AttributeValue::S(WAITING.into()))
        .expression_attribute_values(":c", AttributeValue::N(w.ack.comment_id.to_string()))
        .expression_attribute_values(":l", AttributeValue::Bool(w.ack.line))
        .expression_attribute_values(":r", AttributeValue::Bool(w.ack.rereview))
        .expression_attribute_values(
            ":ttl",
            AttributeValue::N((now() as u64 + TTL_SECS).to_string()),
        );
    match req.send().await {
        Ok(_) => true,
        Err(e) => {
            let taken = e
                .as_service_error()
                .is_some_and(|se| se.is_conditional_check_failed_exception());
            if !taken {
                // Unknown: swap anyway. A second 🚀 is GitHub's no-op; a
                // lost one leaves the person without an answer.
                tracing::warn!(sk = %w.sk, error = %e, "Could not mark the ask answered");
                return true;
            }
            false
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Mutex;

    #[derive(Default)]
    struct Fake {
        calls: Mutex<Vec<String>>,
    }

    impl Reactions for Fake {
        async fn add(&self, _o: &str, _r: &str, ack: &Ack, content: &str) -> Option<u64> {
            let mut c = self.calls.lock().unwrap();
            c.push(format!("add {content} on {}", ack.comment_id));
            Some(100 + c.len() as u64)
        }
        async fn remove(&self, _o: &str, _r: &str, ack: &Ack, id: u64) -> bool {
            self.calls
                .lock()
                .unwrap()
                .push(format!("remove {id} on {}", ack.comment_id));
            true
        }
    }

    fn waiting(id: u64, head: &str, rereview: bool, answered: bool) -> Waiting {
        let ack = Ack::new(id, false, rereview);
        Waiting {
            sk: ack_sk("acme", "shop", 7, &ack),
            ack,
            head: head.into(),
            answered,
        }
    }

    #[tokio::test]
    async fn seen_then_answered_swaps_the_reaction() {
        let fake = Fake::default();
        let mut ack = Ack::new(41, false, true);
        see(&fake, "acme", "shop", &mut ack).await;
        assert_eq!(ack.reaction_id, Some(101));
        swap(&fake, "acme", "shop", &ack).await;
        assert_eq!(
            *fake.calls.lock().unwrap(),
            vec!["add eyes on 41", "remove 101 on 41", "add rocket on 41"]
        );
    }

    #[test]
    fn a_verdict_answers_every_rereview_waiting_on_its_commit() {
        let w = vec![
            waiting(1, "h1", true, false),
            waiting(2, "h1", false, false),
            waiting(3, "h2", true, false),
            waiting(4, "", true, false),
            waiting(5, "h1", true, true),
        ];
        let got: Vec<u64> = to_settle("acme", "shop", 7, &w, None, "h1", true)
            .iter()
            .map(|w| w.ack.comment_id)
            .collect();
        assert_eq!(got, vec![1, 4]);
        // Nothing posted: only the job's own ask.
        let own = Ack::new(2, false, false);
        let got: Vec<u64> = to_settle("acme", "shop", 7, &w, Some(&own), "h1", false)
            .iter()
            .map(|w| w.ack.comment_id)
            .collect();
        assert_eq!(got, vec![2]);
    }

    #[test]
    fn the_jobs_own_ask_is_answered_without_a_record() {
        let own = Ack::new(9, true, true);
        let got = to_settle("acme", "shop", 7, &[], Some(&own), "h1", false);
        assert_eq!(got.len(), 1);
        assert_eq!(got[0].sk, ack_sk("acme", "shop", 7, &own));
    }

    #[test]
    fn only_an_answered_rereview_collapses() {
        let own = Ack::new(1, false, true);
        assert!(collapsed(&own, Some(&waiting(1, "h1", true, true))));
        assert!(!collapsed(&own, Some(&waiting(1, "h1", true, false))));
        assert!(!collapsed(&own, None));
        let question = Ack::new(1, false, false);
        assert!(!collapsed(&question, Some(&waiting(1, "h1", false, true))));
    }

    #[test]
    fn keys_tell_comment_kinds_apart() {
        let c = Ack::new(5, false, true);
        let l = Ack::new(5, true, true);
        assert_ne!(ack_sk("o", "r", 1, &c), ack_sk("o", "r", 1, &l));
        assert!(ack_sk("o", "r", 1, &c).starts_with(&pr_prefix("o", "r", 1)));
        assert_ne!(refusal_sk("o", "r", &c), refusal_sk("o", "r", &l));
        assert_eq!(
            c.reactions_path("o", "r"),
            "/repos/o/r/issues/comments/5/reactions"
        );
        assert_eq!(
            l.reactions_path("o", "r"),
            "/repos/o/r/pulls/comments/5/reactions"
        );
    }

    #[test]
    fn a_refusal_is_one_short_line() {
        for r in [Refusal::NoStanding, Refusal::ReviewerOff] {
            let line = refusal_line(r);
            assert!(!line.contains('\n') && line.len() < 200, "{line}");
        }
    }
}
