//! One team's chat, whichever it is: what a turn needs of it, the same way
//! for Slack and Microsoft Teams.

use std::collections::BTreeMap;

use common::chat_apps::card::Card;
use common::chat_apps::store::{Conn, Thread};
use common::chat_apps::turn::From;
use common::chat_apps::{fitting, slack, teams, Platform, Said};
use common::steer::Source;
use serde_json::Value;
use tracing::info;

use super::slack_api::{Fail, InChannel, Slack};
use super::teams_api::Teams;

/// Someone in the chat, as the chat has them now.
#[derive(Debug, Clone, Default)]
pub struct Human {
    pub name: String,
    /// A full member of the workspace the team connected.
    pub member: bool,
    /// What their link to a CoderHelm member is kept under.
    pub account: String,
}

pub enum Chat<'a> {
    Slack(Slack<'a>),
    Teams(Teams<'a>),
}

pub struct Place<'a> {
    pub conn: &'a Conn,
    pub chat: Chat<'a>,
}

/// A thread's address in the Bot Framework.
fn teams_thread(channel: &str, root: &str) -> String {
    format!("{channel};messageid={root}")
}

impl Place<'_> {
    pub fn platform(&self) -> Platform {
        match self.chat {
            Chat::Slack(_) => Platform::Slack,
            Chat::Teams(_) => Platform::Teams,
        }
    }

    pub fn source(&self) -> Source {
        match self.chat {
            Chat::Slack(_) => Source::Slack,
            Chat::Teams(_) => Source::Teams,
        }
    }

    pub async fn human(&self, f: &From) -> Result<Human, Fail> {
        match &self.chat {
            Chat::Slack(s) => {
                let u = s.user(&f.user, &self.conn.workspace).await?;
                // Slack Enterprise names the person's home workspace;
                // `member` has already said they belong to this one too.
                let other = !f.user_workspace.is_empty() && f.user_workspace != self.conn.workspace;
                Ok(Human {
                    name: u.name,
                    member: u.member && !(other && f.external),
                    account: f.user.clone(),
                })
            }
            Chat::Teams(t) => {
                let m = t.member(&f.service_url, &f.conversation, &f.user).await?;
                Ok(Human {
                    name: m.name,
                    member: m.member,
                    account: m.oid,
                })
            }
        }
    }

    /// Whether the channel is shared with another company.
    pub async fn external(&self, f: &From) -> Result<bool, Fail> {
        match &self.chat {
            Chat::Slack(_) => Ok(f.external),
            Chat::Teams(t) => {
                if f.external || f.group.is_empty() {
                    return Ok(f.external);
                }
                let list = t.channels(&f.service_url, &f.group, "").await?;
                // One that isn't on the list isn't known to be ours.
                Ok(list
                    .iter()
                    .find(|c| c.id == f.conversation)
                    .is_none_or(|c| c.external))
            }
        }
    }

    /// Says something to one person alone.
    pub async fn whisper(
        &self,
        f: &From,
        text: &str,
        link: Option<(&str, &str)>,
    ) -> Result<(), Fail> {
        match &self.chat {
            Chat::Slack(s) => {
                s.whisper(&f.conversation, &f.root, &f.user, text, link)
                    .await
            }
            Chat::Teams(t) => {
                let to = teams_thread(&f.conversation, &f.root);
                t.whisper(&f.service_url, &to, &f.user, &teams::note(text, link))
                    .await
            }
        }
    }

    /// Shows the person their message was read. Slack has a reaction for
    /// it; in Teams the thread's message says so for new work, and a reply
    /// gets a private word.
    pub async fn seen(&self, f: &From, message: &str, reply: bool) {
        match &self.chat {
            Chat::Slack(s) => s.seen(&f.conversation, message).await,
            Chat::Teams(_) if reply => {
                if let Err(e) = self.whisper(f, "Passed on to the run.", None).await {
                    info!(error = e.word(), "Teams: a private note wasn't shown");
                }
            }
            Chat::Teams(_) => {}
        }
    }

    /// A reply's words.
    pub fn readable(&self, text: &str) -> String {
        match &self.chat {
            Chat::Slack(_) => slack::readable(text, &self.conn.bot_user, &BTreeMap::new()),
            // Read when the activity came.
            Chat::Teams(_) => text.trim().to_string(),
        }
    }

    /// New work's words, with the people it mentions by name.
    pub async fn words(&self, text: &str) -> String {
        match &self.chat {
            Chat::Slack(s) => {
                let mut names = BTreeMap::new();
                for id in mentions(text) {
                    if id != self.conn.bot_user && names.len() < 10 {
                        if let Ok(u) = s.user(&id, &self.conn.workspace).await {
                            names.insert(id, u.name);
                        }
                    }
                }
                slack::readable(text, &self.conn.bot_user, &names)
            }
            Chat::Teams(_) => self.readable(text),
        }
    }

    /// The thread's messages before `message`, as background.
    pub async fn before(&self, f: &From, message: &str) -> Result<Vec<Said>, Fail> {
        match &self.chat {
            Chat::Slack(s) => {
                let all = s.replies(&f.conversation, &f.root, Some(message)).await?;
                let mut names: BTreeMap<String, String> = BTreeMap::new();
                let mut out = Vec::new();
                for m in all.iter().filter(|m| m["ts"].as_str() != Some(message)) {
                    let user = m["user"].as_str().unwrap_or("").to_string();
                    if user == self.conn.bot_user {
                        continue;
                    }
                    if !user.is_empty() && !names.contains_key(&user) && names.len() < 25 {
                        let u = s.user(&user, &self.conn.workspace).await?;
                        names.insert(user.clone(), u.name);
                    }
                    let name = names
                        .get(&user)
                        .cloned()
                        .or_else(|| m["username"].as_str().map(str::to_string))
                        .unwrap_or_else(|| "Someone".into());
                    out.push(Said {
                        name,
                        text: slack::readable(
                            m["text"].as_str().unwrap_or(""),
                            &self.conn.bot_user,
                            &names,
                        ),
                    });
                }
                Ok(fitting(out))
            }
            Chat::Teams(t) => {
                let group = self.group_id(t, &f.service_url, &f.group).await?;
                let all = t.thread(&group, &f.conversation, &f.root).await?;
                Ok(fitting(
                    all.iter()
                        .filter(|m| m["id"].as_str().is_some_and(|id| id < message))
                        .filter(|m| !self.ours(m))
                        .filter_map(teams::graph_said)
                        .collect(),
                ))
            }
        }
    }

    async fn group_id(&self, t: &Teams<'_>, service: &str, group: &str) -> Result<String, Fail> {
        match self.conn.groups.get(group).map(|g| g.group_id.clone()) {
            Some(g) if !g.is_empty() => Ok(g),
            _ => t.group_id(service, group).await,
        }
    }

    /// A Microsoft Graph message the bot itself wrote.
    fn ours(&self, m: &Value) -> bool {
        m["from"]["application"]["id"]
            .as_str()
            .is_some_and(|id| id.eq_ignore_ascii_case(&self.conn.app_id))
    }

    fn draw(&self, t: &Thread, c: &Card) -> Value {
        match &self.chat {
            Chat::Slack(_) => slack::render(c, &t.user),
            Chat::Teams(_) => teams::render(c, &t.user_name),
        }
    }

    pub async fn post(&self, t: &Thread, c: &Card) -> Result<String, Fail> {
        let m = self.draw(t, c);
        match &self.chat {
            Chat::Slack(s) => s.post(&t.conversation, &t.root, &m).await,
            Chat::Teams(x) => {
                let to = teams_thread(&t.conversation, &t.root);
                x.post(&t.service_url, &to, &m).await
            }
        }
    }

    /// `false` when the message isn't there any more.
    pub async fn update(&self, t: &Thread, c: &Card) -> Result<bool, Fail> {
        let m = self.draw(t, c);
        let done = match &self.chat {
            Chat::Slack(s) => s.update(&t.conversation, &t.message, &m).await,
            Chat::Teams(x) => {
                let to = teams_thread(&t.conversation, &t.root);
                x.update(&t.service_url, &to, &t.message, &m).await
            }
        };
        match done {
            Ok(()) => Ok(true),
            Err(Fail::Refused(w)) if w == "message_not_found" || w == "not_found" => Ok(false),
            Err(e) => Err(e),
        }
    }

    /// CoderHelm's message in the thread, when an earlier try posted it and
    /// stopped before keeping its id.
    pub async fn own_message(&self, t: &Thread) -> Result<Option<String>, Fail> {
        let (all, id) = match &self.chat {
            Chat::Slack(s) => (s.replies(&t.conversation, &t.root, None).await?, "ts"),
            Chat::Teams(x) => {
                let g = self.group_id(x, &t.service_url, &t.group).await?;
                (x.thread(&g, &t.conversation, &t.root).await?, "id")
            }
        };
        Ok(all
            .iter()
            .filter(|m| match &self.chat {
                Chat::Slack(_) => m["user"].as_str() == Some(&self.conn.bot_user),
                Chat::Teams(_) => self.ours(m),
            })
            .filter_map(|m| m[id].as_str())
            .find(|x| *x > t.asked_in.as_str())
            .map(str::to_string))
    }

    /// Where the thread is, for the run's page.
    pub fn link(&self, t: &Thread) -> String {
        match &self.chat {
            Chat::Slack(_) => format!(
                "https://app.slack.com/client/{}/{}/thread/{}-{}",
                t.workspace, t.conversation, t.conversation, t.root
            ),
            Chat::Teams(_) => format!(
                "https://teams.microsoft.com/l/message/{}/{}?tenantId={}",
                urlencoding::encode(&t.conversation),
                urlencoding::encode(&t.root),
                urlencoding::encode(&t.workspace)
            ),
        }
    }

    /// The channels CoderHelm was added to.
    pub async fn channels(&self) -> Result<Vec<InChannel>, Fail> {
        match &self.chat {
            Chat::Slack(s) => s.channels().await,
            Chat::Teams(t) => {
                let mut out = Vec::new();
                for (id, g) in &self.conn.groups {
                    match t.channels(&g.service_url, id, &g.name).await {
                        Ok(c) => out.extend(c),
                        // Taken out of that team since.
                        Err(Fail::Refused(w)) => info!(error = w, "Teams: a team wasn't read"),
                        Err(e) => return Err(e),
                    }
                }
                Ok(out)
            }
        }
    }
}

/// The people a Slack message mentions, by id.
fn mentions(text: &str) -> Vec<String> {
    text.split("<@")
        .skip(1)
        .filter_map(|p| p.split(['>', '|']).next())
        .map(str::to_string)
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn mentions_are_found() {
        assert_eq!(mentions("<@U1> and <@U2|dana> hi"), ["U1", "U2"]);
    }
}
