//! The calls CoderHelm makes to Slack, with a workspace's own token. A
//! token, a secret or a message's words are never logged.

use std::time::Duration;

use serde_json::{json, Value};

pub const HOST: &str = "https://slack.com";

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Fail {
    /// The platform said no, with its own word (`channel_not_found`).
    Refused(String),
    /// No answer, a server error or too many calls: trying again is right.
    Later(String),
}

impl Fail {
    /// The workspace ended the app's access.
    pub fn gone(&self) -> bool {
        matches!(self, Fail::Refused(e) if matches!(
            e.as_str(),
            "account_inactive"
                | "invalid_auth"
                | "token_revoked"
                | "not_authed"
                | "team_access_not_granted"
                | "invalid_refresh_token"
                // Microsoft: the app or its secret ended.
                | "invalid_client"
                | "unauthorized_client"
        ))
    }

    pub fn word(&self) -> &str {
        match self {
            Fail::Refused(w) | Fail::Later(w) => w,
        }
    }
}

pub struct Slack<'a> {
    pub http: &'a reqwest::Client,
    pub host: &'a str,
    pub token: String,
}

/// One call: `body` as JSON, or as a form for the methods that read.
async fn call(
    http: &reqwest::Client,
    host: &str,
    method: &str,
    token: Option<&str>,
    body: Body<'_>,
) -> Result<Value, Fail> {
    let later = |w: &str| Fail::Later(w.to_string());
    let mut waited = false;
    loop {
        let mut r = http
            .post(format!("{host}/api/{method}"))
            .timeout(Duration::from_secs(8));
        if let Some(t) = token {
            r = r.bearer_auth(t);
        }
        let r = match &body {
            Body::Json(v) => r.json(v),
            Body::Form(f) => r.form(f),
        };
        let r = r.send().await.map_err(|_| later("no_answer"))?;
        if r.status().as_u16() == 429 {
            let secs = r
                .headers()
                .get("retry-after")
                .and_then(|v| v.to_str().ok())
                .and_then(|v| v.parse::<u64>().ok())
                .unwrap_or(5);
            if waited || secs > 3 {
                return Err(later("ratelimited"));
            }
            waited = true;
            tokio::time::sleep(Duration::from_secs(secs)).await;
            continue;
        }
        if r.status().is_server_error() {
            return Err(later("server_error"));
        }
        let v: Value = r.json().await.map_err(|_| later("bad_answer"))?;
        if v["ok"].as_bool() == Some(true) {
            return Ok(v);
        }
        let word = v["error"].as_str().unwrap_or("unknown_error").to_string();
        return Err(match word.as_str() {
            "ratelimited"
            | "internal_error"
            | "fatal_error"
            | "service_unavailable"
            | "request_timeout" => Fail::Later(word),
            _ => Fail::Refused(word),
        });
    }
}

enum Body<'a> {
    Json(&'a Value),
    Form(&'a [(&'a str, String)]),
}

/// A person as Slack has them now.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SlackUser {
    pub name: String,
    /// A full member of this workspace: not a guest, not from another
    /// company, not a bot, not deactivated.
    pub member: bool,
}

pub fn user_of(v: &Value, workspace: &str) -> SlackUser {
    let u = &v["user"];
    let yes = |k: &str| u[k].as_bool().unwrap_or(false);
    let named = |v: &Value| v.as_str().map(str::trim).unwrap_or("").to_string();
    let name = [
        named(&u["profile"]["display_name"]),
        named(&u["profile"]["real_name"]),
        named(&u["real_name"]),
        named(&u["name"]),
    ]
    .into_iter()
    .find(|n| !n.is_empty())
    .unwrap_or_else(|| "Someone".into());
    let here = u["team_id"].as_str() == Some(workspace)
        || u["enterprise_user"]["teams"]
            .as_array()
            .is_some_and(|t| t.iter().any(|x| x.as_str() == Some(workspace)));
    SlackUser {
        name,
        member: here
            && ![
                "deleted",
                "is_bot",
                "is_workflow_bot",
                "is_restricted",
                "is_ultra_restricted",
                "is_stranger",
                "is_external",
            ]
            .iter()
            .any(|k| yes(k)),
    }
}

/// A channel the app is in.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct InChannel {
    pub id: String,
    pub name: String,
    pub private: bool,
    pub external: bool,
}

impl Slack<'_> {
    async fn write(&self, method: &str, body: Value) -> Result<Value, Fail> {
        call(
            self.http,
            self.host,
            method,
            Some(&self.token),
            Body::Json(&body),
        )
        .await
    }

    async fn read(&self, method: &str, form: &[(&str, String)]) -> Result<Value, Fail> {
        call(
            self.http,
            self.host,
            method,
            Some(&self.token),
            Body::Form(form),
        )
        .await
    }

    pub async fn user(&self, id: &str, workspace: &str) -> Result<SlackUser, Fail> {
        match self.read("users.info", &[("user", id.to_string())]).await {
            Ok(v) => Ok(user_of(&v, workspace)),
            // Someone the workspace can't see isn't one of its members.
            Err(Fail::Refused(w)) if w == "user_not_found" || w == "user_not_visible" => {
                Ok(SlackUser {
                    name: "Someone".into(),
                    member: false,
                })
            }
            Err(e) => Err(e),
        }
    }

    /// The thread's messages up to `before`, oldest first: the newest page.
    pub async fn replies(
        &self,
        channel: &str,
        root: &str,
        before: Option<&str>,
    ) -> Result<Vec<Value>, Fail> {
        let mut form = vec![
            ("channel", channel.to_string()),
            ("ts", root.to_string()),
            ("limit", "100".to_string()),
        ];
        if let Some(b) = before {
            form.push(("latest", b.to_string()));
        }
        let mut out: Vec<Value> = Vec::new();
        // Oldest pages come first: a long thread is walked to its end.
        for _ in 0..5 {
            let v = self.read("conversations.replies", &form).await?;
            out.extend(v["messages"].as_array().cloned().unwrap_or_default());
            let next = v["response_metadata"]["next_cursor"].as_str().unwrap_or("");
            if next.is_empty() {
                break;
            }
            form.retain(|(k, _)| *k != "cursor");
            form.push(("cursor", next.to_string()));
        }
        Ok(out)
    }

    pub async fn post(&self, channel: &str, root: &str, message: &Value) -> Result<String, Fail> {
        let mut b = message.clone();
        b["channel"] = json!(channel);
        b["thread_ts"] = json!(root);
        let v = self.write("chat.postMessage", b).await?;
        Ok(v["ts"].as_str().unwrap_or("").to_string())
    }

    pub async fn update(&self, channel: &str, ts: &str, message: &Value) -> Result<(), Fail> {
        let mut b = message.clone();
        b["channel"] = json!(channel);
        b["ts"] = json!(ts);
        self.write("chat.update", b).await.map(|_| ())
    }

    /// A message only `user` sees.
    pub async fn whisper(
        &self,
        channel: &str,
        root: &str,
        user: &str,
        text: &str,
        link: Option<(&str, &str)>,
    ) -> Result<(), Fail> {
        let words = common::notify::slack::mrkdwn(text);
        let mut blocks = vec![json!({
            "type": "section",
            "text": { "type": "mrkdwn", "text": words },
        })];
        if let Some((label, url)) = link {
            blocks.push(json!({
                "type": "actions",
                "elements": [{
                    "type": "button",
                    "style": "primary",
                    "text": { "type": "plain_text", "text": label },
                    "action_id": "open_link",
                    "url": url,
                }],
            }));
        }
        let mut b = json!({ "channel": channel, "user": user, "text": words, "blocks": blocks });
        if !root.is_empty() {
            b["thread_ts"] = json!(root);
        }
        self.write("chat.postEphemeral", b).await.map(|_| ())
    }

    /// Eyes on a message: it was read. Already there is fine.
    pub async fn seen(&self, channel: &str, ts: &str) {
        let b = json!({ "channel": channel, "timestamp": ts, "name": "eyes" });
        if let Err(e) = self.write("reactions.add", b).await {
            if e.word() != "already_reacted" {
                tracing::info!(error = e.word(), "Slack: reaction not added");
            }
        }
    }

    pub async fn channels(&self) -> Result<Vec<InChannel>, Fail> {
        let mut out = Vec::new();
        let mut form = vec![
            ("types", "public_channel,private_channel".to_string()),
            ("exclude_archived", "true".to_string()),
            ("limit", "200".to_string()),
        ];
        for _ in 0..10 {
            let v = self.read("users.conversations", &form).await?;
            for c in v["channels"].as_array().into_iter().flatten() {
                out.push(InChannel {
                    id: c["id"].as_str().unwrap_or("").into(),
                    name: c["name"].as_str().unwrap_or("").into(),
                    private: c["is_private"].as_bool().unwrap_or(false),
                    external: c["is_ext_shared"].as_bool().unwrap_or(false),
                });
            }
            let next = v["response_metadata"]["next_cursor"].as_str().unwrap_or("");
            if next.is_empty() {
                break;
            }
            form.retain(|(k, _)| *k != "cursor");
            form.push(("cursor", next.to_string()));
        }
        out.retain(|c| !c.id.is_empty());
        out.sort_by(|a, b| a.name.cmp(&b.name));
        Ok(out)
    }

    /// Takes the app out of the workspace.
    pub async fn uninstall(&self, id: &str, secret: &str) -> Result<(), Fail> {
        let form = [
            ("client_id", id.to_string()),
            ("client_secret", secret.to_string()),
        ];
        self.read("apps.uninstall", &form).await.map(|_| ())
    }
}

/// `oauth.v2.access`: a code (adding the app) or a refresh token for a bot
/// token.
pub async fn token(
    http: &reqwest::Client,
    host: &str,
    app: (&str, &str),
    grant: &[(&str, String)],
) -> Result<Value, Fail> {
    exchange(http, host, "oauth.v2.access", app, grant).await
}

/// `openid.connect.token`: a code for the id token that says who signed in.
pub async fn openid(
    http: &reqwest::Client,
    host: &str,
    app: (&str, &str),
    grant: &[(&str, String)],
) -> Result<Value, Fail> {
    exchange(http, host, "openid.connect.token", app, grant).await
}

async fn exchange(
    http: &reqwest::Client,
    host: &str,
    method: &str,
    app: (&str, &str),
    grant: &[(&str, String)],
) -> Result<Value, Fail> {
    let mut form = vec![
        ("client_id", app.0.to_string()),
        ("client_secret", app.1.to_string()),
    ];
    form.extend(grant.iter().cloned());
    call(http, host, method, None, Body::Form(&form)).await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_a_full_member_of_the_workspace_counts() {
        let base =
            json!({"user": {"team_id": "T1", "name": "dana", "profile": {"display_name": "Dana"}}});
        let u = user_of(&base, "T1");
        assert!(u.member && u.name == "Dana");
        assert!(!user_of(&base, "T2").member);
        for k in [
            "deleted",
            "is_bot",
            "is_restricted",
            "is_ultra_restricted",
            "is_stranger",
        ] {
            let mut v = base.clone();
            v["user"][k] = json!(true);
            assert!(!user_of(&v, "T1").member, "{k}");
        }
        // An organization's person who is in this workspace too.
        let mut v = base.clone();
        v["user"]["enterprise_user"] = json!({"teams": ["T2"]});
        assert!(user_of(&v, "T2").member);
        assert!(!user_of(&json!({}), "T1").member);
    }
}
