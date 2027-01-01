//! Slack's side: the app's manifest, what its events and button presses say,
//! and the thread's message as Block Kit.

use std::collections::BTreeMap;

use serde::Deserialize;
use serde_json::{json, Value};

use super::card::{clip, Card, Press};
use super::turn::{From, What};
use super::{answer_field, Platform};
use crate::notify::slack::mrkdwn;

/// What the app may do in a workspace. Reading channel history is for the
/// thread it was mentioned in and replies in its own threads.
pub const SCOPES: &[&str] = &[
    "app_mentions:read",
    "channels:history",
    "channels:read",
    "chat:write",
    "groups:history",
    "groups:read",
    "reactions:write",
    "users:read",
];

pub const EVENTS: &[&str] = &[
    "app_mention",
    "app_uninstalled",
    "message.channels",
    "message.groups",
    "tokens_revoked",
];

pub const EVENTS_PATH: &str = "/webhooks/slack/events";
pub const ACTIONS_PATH: &str = "/webhooks/slack/actions";
/// Where Slack sends an admin back after adding the app.
pub const INSTALL_CALLBACK: &str = "/auth/chat/slack/installed";
/// Where Slack sends a person back after proving their account.
pub const LINK_CALLBACK: &str = "/auth/chat/slack/linked";

/// The manifest a team makes its own app from. `api` is this deployment's
/// API address.
pub fn manifest(api: &str) -> Value {
    json!({
        "display_information": {
            "name": "CoderHelm",
            "description": "Give CoderHelm work, answer its questions and follow its pull requests.",
            "background_color": "#111827",
        },
        "features": {
            "app_home": {
                "home_tab_enabled": false,
                "messages_tab_enabled": false,
                "messages_tab_read_only_enabled": false,
            },
            "bot_user": { "display_name": "CoderHelm", "always_online": true },
        },
        "oauth_config": {
            "redirect_urls": [
                format!("{api}{INSTALL_CALLBACK}"),
                format!("{api}{LINK_CALLBACK}"),
            ],
            "scopes": { "bot": SCOPES, "user": ["openid"] },
        },
        "settings": {
            "event_subscriptions": {
                "request_url": format!("{api}{EVENTS_PATH}"),
                "bot_events": EVENTS,
            },
            "interactivity": {
                "is_enabled": true,
                "request_url": format!("{api}{ACTIONS_PATH}"),
            },
            "org_deploy_enabled": false,
            "socket_mode_enabled": false,
            "token_rotation_enabled": false,
        },
    })
}

/// Slack's "create an app" page with the manifest filled in.
pub fn create_app_url(api: &str) -> String {
    format!(
        "https://api.slack.com/apps?new_app=1&manifest_json={}",
        urlencoding::encode(&manifest(api).to_string())
    )
}

fn st(v: &Value, k: &str) -> String {
    v[k].as_str().unwrap_or("").to_string()
}

/// The two ids that say whose secret signed a request, and Slack's check of
/// the address. Every team can have its own app, so these alone are read
/// before the signature is checked, and trusted for nothing else.
#[derive(Debug, Default, Deserialize)]
pub struct Named {
    #[serde(default, rename = "type")]
    pub kind: String,
    #[serde(default)]
    pub challenge: String,
    #[serde(default, rename = "api_app_id")]
    pub app: String,
    #[serde(default)]
    team_id: Option<String>,
    #[serde(default)]
    team: Option<NamedTeam>,
}

#[derive(Debug, Default, Deserialize)]
struct NamedTeam {
    #[serde(default)]
    id: String,
}

impl Named {
    pub fn workspace(&self) -> &str {
        match (&self.team_id, &self.team) {
            (Some(t), _) => t,
            (None, Some(t)) => &t.id,
            (None, None) => "",
        }
    }
}

fn named(v: &Value) -> (String, String) {
    let ws = match v["team_id"].as_str() {
        Some(t) => t.to_string(),
        None => st(&v["team"], "id"),
    };
    (st(v, "api_app_id"), ws)
}

/// What an event says, when it can be for us: a mention, a message in a
/// thread (whether it is one of ours is looked up after), or the app being
/// removed. Bots (ourselves too), edits, joins and other channel notes are
/// nothing.
pub fn event(v: &Value, bot_user: &str) -> Option<What> {
    let (app, workspace) = named(v);
    let e = &v["event"];
    let kind = e["type"].as_str()?;
    if kind == "app_uninstalled" {
        return Some(What::Gone {
            platform: Platform::Slack,
            app,
            workspace,
            at: v["event_time"].as_i64(),
        });
    }
    if kind == "tokens_revoked" {
        let bots = e["tokens"]["bot"].as_array().is_some_and(|b| !b.is_empty());
        return bots.then_some(What::Gone {
            platform: Platform::Slack,
            app,
            workspace,
            at: v["event_time"].as_i64(),
        });
    }
    if !e["bot_id"].is_null() || !e["edited"].is_null() {
        return None;
    }
    let user = st(e, "user");
    if user.is_empty() || user == bot_user {
        return None;
    }
    let text = st(e, "text");
    let ts = st(e, "ts");
    let thread = st(e, "thread_ts");
    let mentions = !bot_user.is_empty() && text.contains(&format!("<@{bot_user}"));
    let mentioned = match kind {
        "app_mention" => true,
        // A plain reply in a thread; a mention comes as its own event.
        "message"
            if !mentions
                && !thread.is_empty()
                && matches!(
                    e["subtype"].as_str(),
                    None | Some("file_share") | Some("thread_broadcast")
                ) =>
        {
            false
        }
        _ => return None,
    };
    if !mentioned && for_someone_else(&text) {
        return None;
    }
    let user_workspace = ["user_team", "source_team"]
        .iter()
        .map(|k| st(e, k))
        .find(|t| !t.is_empty())
        .unwrap_or_default();
    Some(What::Said {
        platform: Platform::Slack,
        from: From {
            app,
            workspace,
            conversation: st(e, "channel"),
            root: if thread.is_empty() {
                ts.clone()
            } else {
                thread
            },
            user,
            user_workspace,
            external: v["is_ext_shared_channel"].as_bool().unwrap_or(false),
            event: st(v, "event_id"),
            ..Default::default()
        },
        message: ts,
        text,
        mentioned,
    })
}

/// A reply that opens by mentioning another person is for them.
fn for_someone_else(text: &str) -> bool {
    text.trim_start().starts_with("<@")
}

/// What a button press or a pick says.
pub fn press(v: &Value) -> Option<What> {
    if v["type"].as_str() != Some("block_actions") {
        return None;
    }
    let (app, workspace) = named(v);
    let a = v["actions"].as_array()?.first()?;
    let press = st(a, "action_id");
    Press::parse(&press)?;
    let mut fields = BTreeMap::new();
    for actions in v["state"]["values"]
        .as_object()
        .into_iter()
        .flat_map(|o| o.values())
    {
        for (id, f) in actions.as_object().into_iter().flatten() {
            let value = f["selected_option"]["value"]
                .as_str()
                .or_else(|| f["value"].as_str());
            if let Some(x) = value {
                fields.insert(id.clone(), x.to_string());
            }
        }
    }
    if let Some(x) = a["selected_option"]["value"].as_str() {
        fields.insert(press.clone(), x.to_string());
    }
    let message = st(&v["container"], "message_ts");
    let root = Some(st(&v["message"], "thread_ts"))
        .filter(|t| !t.is_empty())
        .unwrap_or_else(|| message.clone());
    // A pick has no value of its own: its block carries the run.
    let run = match a["value"].as_str() {
        Some(r) => r.to_string(),
        None => st(a, "block_id")
            .strip_prefix("run:")
            .unwrap_or("")
            .to_string(),
    };
    Some(What::Pressed {
        platform: Platform::Slack,
        from: From {
            app,
            workspace,
            conversation: st(&v["channel"], "id"),
            root,
            user: st(&v["user"], "id"),
            user_workspace: st(&v["user"], "team_id"),
            event: format!("{}:{}", st(a, "action_ts"), st(&v["user"], "id")),
            ..Default::default()
        },
        message,
        press,
        run,
        fields,
    })
}

/// Slack's text as a person reads it: the bot's own mention gone, links and
/// channels in words, other people as `names` has them.
pub fn readable(text: &str, bot_user: &str, names: &BTreeMap<String, String>) -> String {
    let mut out = String::with_capacity(text.len());
    let mut rest = text;
    while let Some(i) = rest.find('<') {
        out.push_str(&rest[..i]);
        let Some(j) = rest[i..].find('>') else {
            rest = &rest[i..];
            break;
        };
        let inner = &rest[i + 1..i + j];
        let (target, label) = match inner.split_once('|') {
            Some((t, l)) => (t, Some(l)),
            None => (inner, None),
        };
        if let Some(u) = target.strip_prefix('@') {
            if u != bot_user {
                let name = names.get(u).map(String::as_str).or(label);
                out.push('@');
                out.push_str(name.unwrap_or("someone"));
            }
        } else if target.starts_with('#') {
            out.push('#');
            out.push_str(label.filter(|l| !l.is_empty()).unwrap_or("a channel"));
        } else if let Some(special) = target.strip_prefix('!') {
            out.push('@');
            out.push_str(label.unwrap_or(special).trim_start_matches('@'));
        } else {
            match label {
                Some(l) if !target.contains(l) => {
                    out.push_str(l);
                    out.push_str(" (");
                    out.push_str(target);
                    out.push(')');
                }
                _ => out.push_str(target.trim_start_matches("mailto:")),
            }
        }
        rest = &rest[i + j + 1..];
    }
    out.push_str(rest);
    out.replace("&lt;", "<")
        .replace("&gt;", ">")
        .replace("&amp;", "&")
        .trim()
        .to_string()
}

const MAX_BUTTON: usize = 75;
const MAX_SECTION: usize = 2_900;

fn section(text: String) -> Value {
    json!({ "type": "section", "text": { "type": "mrkdwn", "text": clip(&text, MAX_SECTION) } })
}

fn button(text: &str, press: Press, run: &str) -> Value {
    json!({
        "type": "button",
        "text": { "type": "plain_text", "text": clip(text, MAX_BUTTON), "emoji": false },
        "action_id": press.id(),
        "value": run,
    })
}

fn select(placeholder: &str, id: &str, options: Vec<(String, String)>) -> Value {
    json!({
        "type": "static_select",
        "placeholder": { "type": "plain_text", "text": placeholder, "emoji": false },
        "action_id": id,
        "options": options.iter().map(|(text, value)| json!({
            "text": { "type": "plain_text", "text": clip(text, MAX_BUTTON), "emoji": false },
            "value": value,
        })).collect::<Vec<_>>(),
    })
}

/// The thread's message: `{text, blocks}`.
pub fn render(c: &Card, asked_by: &str) -> Value {
    let mut b: Vec<Value> = Vec::new();
    let title = if c.url.is_empty() {
        format!("*{}*", mrkdwn(&c.title))
    } else {
        format!("*<{}|{}>*", c.url, mrkdwn(&c.title).replace('|', " "))
    };
    b.push(section(title));
    let mut facts = vec![mrkdwn(&c.state)];
    if !c.repo.is_empty() {
        facts.push(mrkdwn(&c.repo));
    }
    if !asked_by.is_empty() {
        facts.push(format!("asked by <@{asked_by}>"));
    }
    b.push(json!({
        "type": "context",
        "elements": [{ "type": "mrkdwn", "text": facts.join("  |  ") }],
    }));
    if !c.detail.is_empty() {
        b.push(section(mrkdwn(&c.detail)));
    }
    if !c.steps.is_empty() {
        let mut lines = vec!["*Plan*".to_string()];
        for (i, (text, done)) in c.steps.iter().enumerate() {
            let t = mrkdwn(text);
            lines.push(if *done {
                format!("{}. ~{}~", i + 1, t.replace('~', ""))
            } else {
                format!("{}. {t}", i + 1)
            });
        }
        if c.more_steps > 0 {
            lines.push(format!("and {} more on the run's page", c.more_steps));
        }
        b.push(section(lines.join("\n")));
    }
    if c.approve {
        b.push(json!({
            "type": "context",
            "elements": [{ "type": "mrkdwn", "text": "To change the plan, say how in this thread." }],
        }));
    }
    questions(&mut b, c);
    if let Some(pr) = &c.pr {
        b.push(section(format!(
            "<{}|{}>",
            pr.url,
            mrkdwn(&pr.text).replace('|', " ")
        )));
    }
    let mut act: Vec<Value> = Vec::new();
    if c.approve {
        let mut x = button("Approve plan", Press::Approve, &c.run);
        x["style"] = json!("primary");
        act.push(x);
    }
    if !c.repos.is_empty() {
        let options = c.repos.iter().take(100);
        act.push(select(
            if c.choosing {
                "Start in..."
            } else {
                "Change repository"
            },
            &Press::Repo.id(),
            options.map(|r| (r.clone(), r.clone())).collect(),
        ));
    }
    if c.can_stop {
        let mut x = button("Stop", Press::Stop, &c.run);
        x["confirm"] = json!({
            "title": { "type": "plain_text", "text": "Stop this run?" },
            "text": { "type": "plain_text", "text": "Work it hasn't finished is dropped. A pull request it opened stays open." },
            "confirm": { "type": "plain_text", "text": "Stop" },
            "deny": { "type": "plain_text", "text": "Keep going" },
        });
        act.push(x);
    }
    if !act.is_empty() {
        b.push(json!({ "type": "actions", "block_id": format!("run:{}", c.run), "elements": act }));
    }
    json!({ "text": mrkdwn(&c.line()), "blocks": b, "unfurl_links": false, "unfurl_media": false })
}

fn questions(b: &mut Vec<Value>, c: &Card) {
    let one = c.questions.len() == 1;
    for (n, q) in c.questions.iter().enumerate() {
        let mut lines = vec![if one {
            format!("*{}*", mrkdwn(&q.question))
        } else {
            format!("*{}. {}*", n + 1, mrkdwn(&q.question))
        }];
        if !q.why.is_empty() {
            lines.push(mrkdwn(&q.why));
        }
        // A button holds 75 characters: longer choices are read here.
        let long = q.suggestions.iter().any(|s| s.chars().count() > MAX_BUTTON);
        if long {
            for (i, s) in q.suggestions.iter().enumerate() {
                lines.push(format!("Option {}: {}", i + 1, mrkdwn(s)));
            }
        }
        let label = |i: usize, s: &str| {
            if long {
                format!("Option {}", i + 1)
            } else {
                s.to_string()
            }
        };
        let mut sec = section(lines.join("\n"));
        if one {
            b.push(sec);
            if !q.suggestions.is_empty() {
                b.push(json!({
                    "type": "actions",
                    "elements": q.suggestions.iter().enumerate().map(|(i, s)| button(
                        &label(i, s),
                        Press::Suggest { question: q.id.clone(), choice: i },
                        &c.run,
                    )).collect::<Vec<_>>(),
                }));
            }
        } else if q.suggestions.is_empty() {
            b.push(sec);
            b.push(json!({
                "type": "input",
                "block_id": format!("in:{}:{}", c.run, q.id),
                "optional": true,
                "label": { "type": "plain_text", "text": "Your answer", "emoji": false },
                "element": { "type": "plain_text_input", "action_id": answer_field(&q.id) },
            }));
        } else {
            let options = q.suggestions.iter().enumerate();
            sec["accessory"] = select(
                "Choose",
                &answer_field(&q.id),
                options.map(|(i, s)| (label(i, s), i.to_string())).collect(),
            );
            sec["block_id"] = json!(format!("in:{}:{}", c.run, q.id));
            b.push(sec);
        }
    }
    if c.questions.is_empty() {
        return;
    }
    if !one {
        let mut x = button("Send answers", Press::Answers, &c.run);
        x["style"] = json!("primary");
        b.push(json!({ "type": "actions", "elements": [x] }));
    }
    let how = if one {
        "Or answer in your own words in this thread."
    } else {
        "Or answer in this thread, each on its own line with its number."
    };
    b.push(json!({ "type": "context", "elements": [{ "type": "mrkdwn", "text": how }] }));
}

#[cfg(test)]
mod tests {
    use super::super::answer_of;
    use super::*;
    use crate::run_questions::Question;

    fn envelope(event: Value) -> Value {
        json!({ "api_app_id": "A1", "team_id": "T1", "event_id": "Ev1", "event": event })
    }

    fn said(e: Value) -> Option<(String, String, bool)> {
        match event(&envelope(e), "UBOT")? {
            What::Said {
                from,
                message,
                mentioned,
                ..
            } => Some((from.root, message, mentioned)),
            _ => None,
        }
    }

    #[test]
    fn only_mentions_and_plain_replies_are_heard() {
        let m = json!({"type":"app_mention","user":"U1","text":"<@UBOT> fix it","ts":"1.0","channel":"C1"});
        assert_eq!(said(m), Some(("1.0".into(), "1.0".into(), true)));
        let r = json!({"type":"message","user":"U1","text":"use the helper","ts":"2.0","thread_ts":"1.0","channel":"C1"});
        assert_eq!(said(r.clone()), Some(("1.0".into(), "2.0".into(), false)));
        for (k, v) in [
            ("bot_id", json!("B1")),
            ("user", json!("UBOT")),
            ("subtype", json!("message_changed")),
            ("subtype", json!("channel_join")),
            ("edited", json!({"ts": "3"})),
            // The mention's twin: app_mention carries it.
            ("text", json!("<@UBOT> fix it")),
            // Said to another person.
            ("text", json!("<@U2> what do you think?")),
            // Not in a thread.
            ("thread_ts", json!("")),
        ] {
            let mut x = r.clone();
            x[k] = v;
            assert_eq!(said(x), None, "{k}");
        }
    }

    #[test]
    fn a_removed_app_is_noticed_and_a_persons_own_token_is_not() {
        let gone = |e| matches!(event(&envelope(e), "UBOT"), Some(What::Gone { .. }));
        assert!(gone(json!({"type":"app_uninstalled"})));
        assert!(gone(
            json!({"type":"tokens_revoked","tokens":{"bot":["UBOT"]}})
        ));
        assert!(!gone(
            json!({"type":"tokens_revoked","tokens":{"oauth":["U1"],"bot":[]}})
        ));
    }

    #[test]
    fn a_removed_app_says_when_if_slack_did() {
        let mut v = envelope(json!({"type":"app_uninstalled"}));
        let at = |v: &Value| match event(v, "UBOT") {
            Some(What::Gone { at, .. }) => at,
            _ => panic!("not read"),
        };
        v["event_time"] = json!(1_700_000_000);
        assert_eq!(at(&v), Some(1_700_000_000));
        v.as_object_mut().unwrap().remove("event_time");
        assert_eq!(at(&v), None);
        // One queued before it carried a time.
        let old = json!({"kind":"gone","platform":"slack","app":"A1","workspace":"T1"});
        let old: What = serde_json::from_value(old).unwrap();
        assert!(matches!(old, What::Gone { at: None, .. }));
    }

    #[test]
    fn text_reads_as_words() {
        let names = BTreeMap::from([("U2".to_string(), "Mara".to_string())]);
        assert_eq!(
            readable(
                "<@UBOT> ask <@U2> and <@U3> in <#C1|web>: <https://x.test/a|the page> &lt;b&gt; <https://x.test>",
                "UBOT",
                &names
            ),
            "ask @Mara and @someone in #web: the page (https://x.test/a) <b> https://x.test"
        );
        assert_eq!(readable("a < b", "UBOT", &names), "a < b");
    }

    fn q(id: &str, suggestions: &[&str]) -> Question {
        Question {
            id: id.into(),
            question: "Which <!channel> one?".into(),
            suggestions: suggestions.iter().map(|s| s.to_string()).collect(),
            ..Default::default()
        }
    }

    #[test]
    fn a_press_says_which_run_and_what_was_picked() {
        let c = Card {
            title: "T".into(),
            run: "R1".into(),
            questions: vec![q("q1", &["Yes", "No"]), q("q2", &[])],
            repos: vec!["fernway/api".into()],
            can_stop: true,
            ..Default::default()
        };
        let m = render(&c, "U1");
        let find = |id: &str| -> Value {
            m["blocks"]
                .as_array()
                .unwrap()
                .iter()
                .flat_map(|b| b["elements"].as_array().cloned().unwrap_or_default())
                .find(|e| e["action_id"] == id)
                .unwrap_or_else(|| panic!("{id}"))
        };
        let payload = |action: Value| {
            json!({
                "type": "block_actions", "api_app_id": "A1", "team": {"id": "T1"},
                "user": {"id": "U1", "team_id": "T1"}, "channel": {"id": "C1"},
                "container": {"message_ts": "2.0"}, "message": {"thread_ts": "1.0"},
                "state": {"values": {
                    "a": {"answer:q1": {"selected_option": {"value": "1"}}},
                    "b": {"answer:q2": {"value": "Both"}},
                }},
                "actions": [action],
            })
        };
        let send = find("ch_answers");
        let Some(What::Pressed {
            run, fields, from, ..
        }) = press(&payload(send))
        else {
            panic!()
        };
        assert_eq!((run.as_str(), from.root.as_str()), ("R1", "1.0"));
        assert_eq!(answer_of(&c.questions[0], &fields["answer:q1"]), "No");
        assert_eq!(answer_of(&c.questions[1], &fields["answer:q2"]), "Both");
        // A pick is sent with its block, which names the run.
        let pick = json!({"action_id": "ch_repo", "block_id": "run:R1", "selected_option": {"value": "fernway/api"}});
        let Some(What::Pressed { run, fields, .. }) = press(&payload(pick)) else {
            panic!()
        };
        assert_eq!(
            (run.as_str(), fields["ch_repo"].as_str()),
            ("R1", "fernway/api")
        );
        // Nobody else's words ring the channel.
        assert!(!m.to_string().contains("<!channel>"));
    }

    #[test]
    fn long_choices_are_written_out() {
        let c = Card {
            questions: vec![q("q1", &["Yes", &"x".repeat(90)])],
            ..Default::default()
        };
        let m = render(&c, "").to_string();
        assert!(m.contains("Option 2: xxx") && m.contains("\"Option 1\""));
    }

    #[test]
    fn the_manifest_fits_slacks_limits() {
        let m = manifest("https://api.example.test");
        let n = |k: &str| {
            m["display_information"][k]
                .as_str()
                .unwrap()
                .chars()
                .count()
        };
        assert!(n("name") <= 35 && n("description") <= 140);
        let u = create_app_url("https://api.example.test");
        assert!(u.starts_with("https://api.slack.com/apps?new_app=1&manifest_json=%7B"));
    }
}
