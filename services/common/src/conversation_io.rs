//! Where [`crate::conversation`] reads and writes: the shared Jira channel (the
//! team's Jira app, with a ledger of what CoderHelm said, since a Jira
//! comment can't carry a hidden marker) and GitHub's conversation as read
//! from its comments (a hidden marker on each of CoderHelm's).
//!
//! These, and the worker's channel over its GitHub client, are the only
//! places that call the trackers' comment endpoints (a source scan checks
//! it: `worker/src/passes/conversation.rs`).

use crate::conversation::{self, Channel, Heard, How, Meta, Place, Said, View};
use aws_sdk_dynamodb::types::AttributeValue;
use serde_json::{json, Value};

fn ms_of(rfc3339: &str) -> i64 {
    chrono::DateTime::parse_from_rfc3339(rfc3339)
        .map(|t| t.timestamp_millis())
        .unwrap_or(0)
}

fn now_ms() -> i64 {
    chrono::Utc::now().timestamp_millis()
}

/// The thread as GitHub lists its comments: CoderHelm's own (a bot's,
/// carrying the marker) and people's (not bots).
pub fn view_from_github(comments: &[Value]) -> View {
    let mut view = View::default();
    for c in comments {
        let body = c["body"].as_str().unwrap_or("");
        let id = match &c["id"] {
            Value::Number(n) => n.to_string(),
            Value::String(s) => s.clone(),
            _ => continue,
        };
        let bot = c["user"]["type"].as_str() == Some("Bot")
            || c["user"]["login"]
                .as_str()
                .is_some_and(|l| l.ends_with("[bot]"));
        if bot {
            if let Some(meta) = conversation::read_marker(body) {
                let at = c["updated_at"]
                    .as_str()
                    .or(c["created_at"].as_str())
                    .map(ms_of)
                    .unwrap_or(0);
                view.said.push(Said {
                    id,
                    at_ms: at,
                    meta,
                    body: conversation::strip_marker(body),
                    node_id: c["node_id"].as_str().unwrap_or("").to_string(),
                });
            }
            continue;
        }
        view.heard.push(Heard {
            id,
            author: c["user"]["login"].as_str().unwrap_or("").to_string(),
            text: body.to_string(),
            at_ms: c["created_at"].as_str().map(ms_of).unwrap_or(0),
            url: c["html_url"].as_str().unwrap_or("").to_string(),
            // A review comment (a line of the diff) carries its path.
            line: c.get("path").is_some_and(|p| p.is_string()),
            ..Default::default()
        });
    }
    view
}

// ── Jira ──────────────────────────────────────────────────────────────

/// The ledger's sort key for a thread.
pub fn ledger_sk(place: &Place) -> String {
    format!("{}{}", conversation::SK_PREFIX, place.key())
}

/// A Jira ticket, written through the team's Jira app (`add_comment_url`).
/// What CoderHelm said is kept in the settings table; what people said
/// comes from the ticket's kept comments (`ticket_comments`).
pub struct JiraChannel<'a> {
    pub http: &'a reqwest::Client,
    pub dynamo: &'a aws_sdk_dynamodb::Client,
    pub settings_table: &'a str,
    pub team_id: &'a str,
    pub url: String,
    pub ticket: String,
    /// The Jira app's panel (`error`, `success`, `info`, ...) and its
    /// title.
    pub comment_type: String,
    pub title: String,
}

/// What CoderHelm said on a Jira ticket, from its ledger.
pub async fn jira_said(
    dynamo: &aws_sdk_dynamodb::Client,
    settings_table: &str,
    team_id: &str,
    ticket: &str,
) -> Result<Vec<Said>, String> {
    let item = dynamo
        .get_item()
        .table_name(settings_table)
        .key("pk", AttributeValue::S(team_id.to_string()))
        .key("sk", AttributeValue::S(ledger_sk(&Place::jira(ticket))))
        .consistent_read(true)
        .send()
        .await
        .map_err(|e| format!("{e:?}").chars().take(300).collect::<String>())?
        .item;
    Ok(item
        .as_ref()
        .and_then(|i| i.get("doc"))
        .and_then(|v| v.as_s().ok())
        .and_then(|d| serde_json::from_str(d).ok())
        .unwrap_or_default())
}

/// The Jira app's `replyTo` for a reply to `h`: the comment, its author (a
/// mention) and, when known, the comment it replies to (the reply goes
/// under that one, since Jira's threads are one level deep).
pub fn jira_reply_to(h: &Heard) -> Value {
    let mut v = json!({
        "commentId": h.id,
        "accountId": h.author_id,
        "author": h.author,
    });
    if !h.parent_id.is_empty() {
        v["parentId"] = json!(h.parent_id);
    }
    v
}

impl JiraChannel<'_> {
    async fn said(&self) -> Result<Vec<Said>, String> {
        jira_said(self.dynamo, self.settings_table, self.team_id, &self.ticket).await
    }

    async fn keep(&self, id: &str, replaced: Option<&str>, meta: &Meta, body: &str) {
        let mut said = self.said().await.unwrap_or_default();
        said.retain(|s| s.id != id && Some(s.id.as_str()) != replaced);
        said.push(Said {
            id: id.to_string(),
            at_ms: now_ms(),
            meta: meta.clone(),
            // Kept short: enough to rewrite a question as answered.
            body: crate::truncate_str(&crate::left_out::without_secrets(body), 4_000).to_string(),
            node_id: String::new(),
        });
        let drop = said.len().saturating_sub(conversation::MAX_SAID);
        said.drain(..drop);
        let ttl = chrono::Utc::now().timestamp() + 90 * 86_400;
        if let Err(e) = self
            .dynamo
            .put_item()
            .table_name(self.settings_table)
            .item("pk", AttributeValue::S(self.team_id.to_string()))
            .item("sk", AttributeValue::S(ledger_sk(&self.place())))
            .item(
                "doc",
                AttributeValue::S(serde_json::to_string(&said).unwrap_or_default()),
            )
            .item("ttl", AttributeValue::N(ttl.to_string()))
            .send()
            .await
        {
            tracing::warn!(ticket = %self.ticket, error = ?e, "Could not keep what CoderHelm said on the ticket");
        }
    }

    async fn send(
        &self,
        body: &str,
        edit: Option<&str>,
        reply_to: Option<&Heard>,
    ) -> Result<(String, bool), String> {
        let mut payload = json!({
            "issueKey": self.ticket,
            "comment": body,
            "commentType": conversation::jira_panel(&self.comment_type),
            "title": if conversation::jira_panel(&self.comment_type).is_empty() {
                ""
            } else {
                self.title.as_str()
            },
        });
        if let Some(id) = edit {
            payload["commentId"] = json!(id);
        }
        // The Jira app turns the person's name that opens the reply into a
        // mention, and quotes their comment (an older app shows the name). A
        // newer app posts it under their comment in Jira's thread where the
        // site takes it.
        if let Some(h) = reply_to {
            payload["replyTo"] = jira_reply_to(h);
        }
        let resp = self
            .http
            .post(&self.url)
            .header("Content-Type", "application/json")
            .body(crate::left_out::clean(&payload).to_string())
            .send()
            .await
            .map_err(|e| e.to_string())?;
        if !resp.status().is_success() {
            let status = resp.status().as_u16();
            let text = resp.text().await.unwrap_or_default();
            return Err(format!(
                "Jira comment failed ({status}): {}",
                crate::truncate_str(&text, 300)
            ));
        }
        let v: Value = resp.json().await.unwrap_or(Value::Null);
        let id = match &v["id"] {
            Value::String(s) => s.clone(),
            Value::Number(n) => n.to_string(),
            _ => String::new(),
        };
        if let Some(h) = reply_to {
            tracing::info!(
                ticket = %self.ticket,
                to = %h.id,
                threaded = v["threaded"].as_bool().unwrap_or(false),
                "Replied to a person's comment on the ticket"
            );
        }
        Ok((id, v["edited"].as_bool().unwrap_or(false)))
    }
}

/// The Jira account id behind a comment: its author id, or the author
/// field when an older app put the id there.
pub fn jira_id_of(h: &Heard) -> String {
    let id = h.author_id.trim();
    if !id.is_empty() {
        return id.to_string();
    }
    let a = h.author.trim();
    if crate::requester::is_jira_account_id(a) {
        a.to_string()
    } else {
        String::new()
    }
}

impl JiraChannel<'_> {
    /// The display name kept for a Jira account (the gateway keeps every
    /// named user a webhook shows), when there is one.
    async fn jira_user_name(&self, account_id: &str) -> Option<String> {
        let out = self
            .dynamo
            .get_item()
            .table_name(self.settings_table)
            .key(
                "pk",
                aws_sdk_dynamodb::types::AttributeValue::S(self.team_id.to_string()),
            )
            .key(
                "sk",
                aws_sdk_dynamodb::types::AttributeValue::S(crate::requester::jira_user_sk(
                    account_id,
                )),
            )
            .send()
            .await
            .ok()?;
        let name = out.item()?.get("name")?.as_s().ok()?.trim().to_string();
        (!name.is_empty() && !crate::requester::is_jira_account_id(&name)).then_some(name)
    }
}

#[async_trait::async_trait]
impl Channel for JiraChannel<'_> {
    fn place(&self) -> Place {
        Place::jira(&self.ticket)
    }

    async fn read(&self) -> Result<View, String> {
        let said = self.said().await?;
        let store = crate::ticket_comments::Dynamo {
            client: self.dynamo,
            table: self.settings_table,
        };
        let mut heard: Vec<Heard> =
            crate::ticket_comments::Store::of_ticket(&store, self.team_id, &self.ticket)
                .await
                .unwrap_or_default()
                .into_iter()
                .map(|c| Heard {
                    id: c.comment_id,
                    author: c.author,
                    author_id: c.author_id,
                    parent_id: c.parent_id,
                    text: c.text,
                    at_ms: ms_of(&c.at),
                    ..Default::default()
                })
                .collect();
        // An older Jira app sends the account id where the name belongs: the
        // name CoderHelm has seen for that account is shown instead.
        for h in heard.iter_mut() {
            let id = jira_id_of(h);
            if crate::conversation::shown_name(&h.author).is_empty() && !id.is_empty() {
                if let Some(name) = self.jira_user_name(&id).await {
                    h.author = name;
                }
            }
        }
        Ok(View { said, heard })
    }

    async fn create(&self, body: &str, meta: &Meta) -> Result<String, String> {
        let (id, _) = self.send(body, None, None).await?;
        if !id.is_empty() {
            self.keep(&id, None, meta, body).await;
        }
        Ok(id)
    }

    async fn edit(&self, id: &str, body: &str, meta: &Meta) -> Result<String, String> {
        let (written, edited) = self.send(body, Some(id), None).await?;
        // A Jira app older than editing posts a new comment instead: that
        // one is the live comment from now on.
        let written = if edited || written.is_empty() {
            id.to_string()
        } else {
            written
        };
        self.keep(&written, Some(id), meta, body).await;
        Ok(written)
    }

    async fn reply(
        &self,
        to: &Heard,
        _how: How,
        body: &str,
        meta: &Meta,
    ) -> Result<String, String> {
        let (id, _) = self.send(body, None, Some(to)).await?;
        if !id.is_empty() {
            self.keep(&id, None, meta, body).await;
        }
        Ok(id)
    }
}

// ── GitHub, with a token (the gateway) ────────────────────────────────

/// An issue or pull request conversation, with an installation token. The
/// worker uses its own client (which counts requests against the
/// installation's budget); the gateway answers people from webhooks with
/// this.
pub struct GithubRest<'a> {
    pub http: &'a reqwest::Client,
    pub token: String,
    pub owner: String,
    pub repo: String,
    pub number: u64,
}

impl GithubRest<'_> {
    fn api(&self) -> String {
        format!("https://api.github.com/repos/{}/{}", self.owner, self.repo)
    }

    async fn call(&self, req: reqwest::RequestBuilder) -> Result<Value, String> {
        let resp = req
            .header("Authorization", format!("Bearer {}", self.token))
            .header("Accept", "application/vnd.github+json")
            .header("User-Agent", "Coderhelm-bot")
            .send()
            .await
            .map_err(|e| e.to_string())?;
        let status = resp.status();
        let v: Value = resp.json().await.unwrap_or(Value::Null);
        if !status.is_success() {
            return Err(format!(
                "GitHub answered {}: {}",
                status.as_u16(),
                v["message"].as_str().unwrap_or("")
            ));
        }
        Ok(v)
    }
}

/// GitHub's GraphQL request that hides a comment as outdated
/// (`minimizeComment`, classifier OUTDATED) or shows it again
/// (`unminimizeComment`). Only CoderHelm's own comments are ever passed.
pub fn hide_request(node_id: &str, hidden: bool) -> Value {
    if hidden {
        json!({
            "query": "mutation($id: ID!) { minimizeComment(input: {subjectId: $id, classifier: OUTDATED}) { minimizedComment { isMinimized } } }",
            "variables": { "id": node_id },
        })
    } else {
        json!({
            "query": "mutation($id: ID!) { unminimizeComment(input: {subjectId: $id}) { unminimizedComment { isMinimized } } }",
            "variables": { "id": node_id },
        })
    }
}

/// GitHub's GraphQL read of a pull request's reviews and whether each is
/// hidden. A review is `Minimizable` like a comment: [`hide_request`] takes
/// its node id the same way.
pub const REVIEWS_MINIMIZED_QUERY: &str = "query($owner:String!,$name:String!,$pr:Int!,$after:String){ repository(owner:$owner,name:$name){ pullRequest(number:$pr){ reviews(first:100, after:$after){ pageInfo{ hasNextPage endCursor } nodes{ databaseId isMinimized } } } } }";

/// The error in a GraphQL answer, when it has one.
pub fn graphql_error(v: &Value) -> Option<String> {
    v["errors"]
        .as_array()
        .filter(|e| !e.is_empty())
        .map(|errs| {
            errs.iter()
                .filter_map(|e| e["message"].as_str())
                .collect::<Vec<_>>()
                .join("; ")
        })
}

fn id_of(v: &Value) -> String {
    match &v["id"] {
        Value::Number(n) => n.to_string(),
        Value::String(s) => s.clone(),
        _ => String::new(),
    }
}

#[async_trait::async_trait]
impl Channel for GithubRest<'_> {
    fn place(&self) -> Place {
        Place::github(&self.owner, &self.repo, self.number)
    }

    async fn read(&self) -> Result<View, String> {
        let mut all = Vec::new();
        for page in 1..=3u32 {
            let url = format!(
                "{}/issues/{}/comments?per_page=100&page={page}",
                self.api(),
                self.number
            );
            let v = self.call(self.http.get(url)).await?;
            let batch = v.as_array().cloned().unwrap_or_default();
            let done = batch.len() < 100;
            all.extend(batch);
            if done {
                break;
            }
        }
        Ok(view_from_github(&all))
    }

    async fn create(&self, body: &str, meta: &Meta) -> Result<String, String> {
        let url = format!("{}/issues/{}/comments", self.api(), self.number);
        let v = self
            .call(
                self.http
                    .post(url)
                    .json(&crate::outbound_text::scrub_payload(
                        &json!({ "body": conversation::with_marker(body, meta) }),
                    )),
            )
            .await?;
        Ok(id_of(&v))
    }

    async fn react(&self, to: &Heard, content: &str) -> Result<(), String> {
        let kind = if to.line { "pulls" } else { "issues" };
        let url = format!("{}/{kind}/comments/{}/reactions", self.api(), to.id);
        self.call(self.http.post(url).json(&json!({ "content": content })))
            .await
            .map(|_| ())
    }

    async fn reply(&self, to: &Heard, how: How, body: &str, meta: &Meta) -> Result<String, String> {
        if how == How::Thread {
            let url = format!(
                "{}/pulls/{}/comments/{}/replies",
                self.api(),
                self.number,
                to.id
            );
            let v = self
                .call(
                    self.http
                        .post(url)
                        .json(&crate::outbound_text::scrub_payload(
                            &json!({ "body": body }),
                        )),
                )
                .await?;
            return Ok(id_of(&v));
        }
        self.create(body, meta).await
    }

    async fn edit(&self, id: &str, body: &str, meta: &Meta) -> Result<String, String> {
        let url = format!("{}/issues/comments/{id}", self.api());
        self.call(
            self.http
                .patch(url)
                .json(&crate::outbound_text::scrub_payload(
                    &json!({ "body": conversation::with_marker(body, meta) }),
                )),
        )
        .await?;
        Ok(id.to_string())
    }

    async fn hide(&self, said: &Said, hidden: bool) -> Result<(), String> {
        if said.node_id.is_empty() {
            return Err("no node id for the comment".into());
        }
        let v = self
            .call(
                self.http
                    .post("https://api.github.com/graphql")
                    .json(&hide_request(&said.node_id, hidden)),
            )
            .await?;
        graphql_error(&v).map_or(Ok(()), Err)
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn a_jira_reply_names_the_comment_and_its_thread() {
        let h = Heard {
            id: "10005".into(),
            author: "Pat Doe".into(),
            author_id: "acc-1".into(),
            ..Default::default()
        };
        let v = jira_reply_to(&h);
        assert_eq!(v["commentId"], "10005");
        assert_eq!(v["accountId"], "acc-1");
        assert!(v.get("parentId").is_none());
        let reply = Heard {
            parent_id: "10001".into(),
            ..h
        };
        assert_eq!(jira_reply_to(&reply)["parentId"], "10001");
    }

    use super::*;

    #[test]
    fn github_comments_split_into_coderhelms_and_peoples() {
        let meta = Meta {
            slot: "run".into(),
            fp: "f1".into(),
            ..Default::default()
        };
        let comments = vec![
            json!({"id": 1, "user": {"login": "coderhelm[bot]", "type": "Bot"}, "body": conversation::with_marker("Opened #5.", &meta), "created_at": "2026-11-01T10:00:00Z", "updated_at": "2026-11-01T10:05:00Z"}),
            json!({"id": 2, "user": {"login": "sam", "type": "User"}, "body": "Thanks, but use the other endpoint.", "created_at": "2026-11-01T10:10:00Z"}),
            json!({"id": 3, "user": {"login": "ci-bot[bot]", "type": "Bot"}, "body": "Coverage 80%", "created_at": "2026-11-01T10:11:00Z"}),
        ];
        let v = view_from_github(&comments);
        assert_eq!(v.said.len(), 1);
        assert_eq!(v.said[0].meta, meta);
        assert_eq!(v.said[0].at_ms, ms_of("2026-11-01T10:05:00Z"));
        assert_eq!(v.heard.len(), 1);
        assert_eq!(v.heard[0].author, "sam");
        assert_eq!(v.unheard().len(), 1);
    }
}
