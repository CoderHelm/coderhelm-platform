//! Microsoft Teams' side: the app package a team uploads, what a bot
//! activity says, and the thread's message as an Adaptive Card.

use std::io::{Cursor, Write};

use serde_json::{json, Value};

use super::card::{clip, Card, Press};
use super::turn::{From, What};
use super::Platform;

/// The bot's messaging endpoint.
pub const MESSAGES_PATH: &str = "/webhooks/teams/messages";
/// Where Microsoft sends a person back after proving their account.
pub const LINK_CALLBACK: &str = "/auth/chat/teams/linked";

/// Reading a channel's messages, in the teams the app is added to and no
/// other: the thread it was mentioned in, and replies in its own threads.
const READ_CHANNEL: &str = "ChannelMessage.Read.Group";

/// The package's manifest. `app` is the bot's app id, `api` this
/// deployment's API address, `site` its dashboard.
pub fn manifest(app: &str, api: &str, site: &str) -> Value {
    let host = |u: &str| {
        u.split("://")
            .last()
            .and_then(|r| r.split('/').next())
            .unwrap_or("")
            .to_string()
    };
    // Teams wants both addresses. An install with no site of its own gives its
    // dashboard's.
    let legal = |page: &str| {
        crate::public_urls::site_url().map_or(site.to_string(), |s| format!("{s}/{page}"))
    };
    json!({
        "$schema": "https://developer.microsoft.com/json-schemas/teams/v1.17/MicrosoftTeams.schema.json",
        "manifestVersion": "1.17",
        "version": "1.0.0",
        "id": app,
        "developer": {
            "name": "CoderHelm",
            "websiteUrl": site,
            "privacyUrl": legal("privacy"),
            "termsOfUseUrl": legal("terms"),
        },
        "name": { "short": "CoderHelm", "full": "CoderHelm" },
        "description": {
            "short": "Give CoderHelm work and follow it in one thread.",
            "full": "Mention CoderHelm with a task. It starts the work as you, asks its questions in the thread, waits for your OK on its plan when you want that, and shows the pull request.",
        },
        "icons": { "color": "color.png", "outline": "outline.png" },
        "accentColor": "#111827",
        "bots": [{
            "botId": app,
            "scopes": ["team"],
            "isNotificationOnly": false,
            "supportsCalling": false,
            "supportsVideo": false,
            "supportsFiles": false,
        }],
        "validDomains": [host(api)],
        "webApplicationInfo": { "id": app, "resource": format!("https://{}", host(api)) },
        "authorization": {
            "permissions": {
                "resourceSpecific": [{ "name": READ_CHANNEL, "type": "Application" }],
            },
        },
    })
}

/// The package as the zip Teams takes.
pub fn package(app: &str, api: &str, site: &str) -> Result<Vec<u8>, String> {
    let text = serde_json::to_vec_pretty(&manifest(app, api, site)).map_err(|e| e.to_string())?;
    let mut z = zip::ZipWriter::new(Cursor::new(Vec::new()));
    let how = zip::write::SimpleFileOptions::default();
    let files: [(&str, &[u8]); 3] = [
        ("manifest.json", &text),
        ("color.png", include_bytes!("icons/color.png")),
        ("outline.png", include_bytes!("icons/outline.png")),
    ];
    for (name, bytes) in files {
        z.start_file(name, how).map_err(|e| e.to_string())?;
        z.write_all(bytes).map_err(|e| e.to_string())?;
    }
    z.finish()
        .map(Cursor::into_inner)
        .map_err(|e| e.to_string())
}

fn st(v: &Value, k: &str) -> String {
    v[k].as_str().unwrap_or("").to_string()
}

/// An id Teams gives a bot is `28:<app id>`.
fn app_of(v: &Value) -> String {
    let id = st(&v["recipient"], "id");
    id.strip_prefix("28:").unwrap_or(&id).to_string()
}

fn tenant_of(v: &Value) -> String {
    let t = st(&v["channelData"]["tenant"], "id");
    if t.is_empty() {
        st(&v["conversation"], "tenantId")
    } else {
        t
    }
}

/// The app and tenant an activity names, to find whose bot it is for. Read
/// before the token is checked and trusted for nothing else.
pub fn named(v: &Value) -> (String, String) {
    (app_of(v).to_lowercase(), tenant_of(v).to_lowercase())
}

/// A channel conversation's id is `<channel>;messageid=<root>`.
fn place(v: &Value) -> Option<(String, String)> {
    if v["conversation"]["conversationType"].as_str() != Some("channel") {
        return None;
    }
    let id = st(&v["conversation"], "id");
    let (channel, root) = match id.split_once(";messageid=") {
        Some((c, r)) => (c.to_string(), r.to_string()),
        None => (id, st(v, "id")),
    };
    (!channel.is_empty() && !root.is_empty()).then_some((channel, root))
}

/// What an activity says, when it can be for us: a mention or a reply in a
/// channel, a button, or the app added to a team or taken out of it.
pub fn activity(v: &Value) -> Option<What> {
    let (app, workspace) = named(v);
    let bot = st(&v["recipient"], "id");
    let data = &v["channelData"];
    let kind = v["type"].as_str()?;
    let group = st(&data["team"], "id");
    let group_id = st(&data["team"], "aadGroupId");
    let service_url = st(v, "serviceUrl");
    if kind == "conversationUpdate" || kind == "installationUpdate" {
        let has = |k: &str| {
            v[k].as_array()
                .is_some_and(|m| m.iter().any(|x| x["id"].as_str() == Some(&bot)))
        };
        let added = has("membersAdded") || v["action"].as_str() == Some("add");
        let left = has("membersRemoved")
            || v["action"].as_str() == Some("remove")
            || data["eventType"].as_str() == Some("teamDeleted");
        let renamed = data["eventType"].as_str() == Some("teamRenamed");
        if group.is_empty() || !(added || left || renamed) {
            return None;
        }
        return Some(What::Team {
            app,
            workspace,
            group,
            group_id,
            name: st(&data["team"], "name"),
            service_url,
            here: !left,
        });
    }
    if kind != "message" {
        return None;
    }
    let (conversation, root) = place(v)?;
    let user = st(&v["from"], "id");
    if user.is_empty() || user == bot || user.starts_with("28:") {
        return None;
    }
    // Teams' ids are unique within a conversation only.
    let event = Some(st(v, "id"))
        .filter(|id| !id.is_empty())
        .map(|id| format!("{conversation}:{id}"))
        .unwrap_or_default();
    let from = From {
        app,
        workspace,
        conversation,
        root,
        user,
        user_workspace: String::new(),
        external: data["channel"]["type"].as_str() == Some("shared"),
        event,
        service_url,
        group,
    };
    if let Some(o) = v["value"].as_object() {
        let get = |k: &str| o.get(k).and_then(Value::as_str).unwrap_or("").to_string();
        let press = get("press");
        Press::parse(&press)?;
        return Some(What::Pressed {
            platform: Platform::Teams,
            from,
            message: st(v, "replyToId"),
            press,
            run: get("run"),
            fields: o
                .iter()
                .filter_map(|(k, x)| Some((k.clone(), x.as_str()?.to_string())))
                // Teams sends what was left blank too.
                .filter(|(k, v)| k != "press" && k != "run" && !v.trim().is_empty())
                .collect(),
        });
    }
    let mentions: Vec<&Value> = v["entities"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|e| e["type"].as_str() == Some("mention"))
        .collect();
    let mentioned = mentions
        .iter()
        .any(|e| e["mentioned"]["id"].as_str() == Some(&bot));
    let raw = st(v, "text");
    // A reply that opens by mentioning another person is for them.
    if !mentioned && raw.trim_start().starts_with("<at") {
        return None;
    }
    let mut text = raw;
    for e in &mentions {
        let tag = st(e, "text");
        if tag.is_empty() {
            continue;
        }
        let with = if e["mentioned"]["id"].as_str() == Some(&bot) {
            String::new()
        } else {
            format!("@{}", st(&e["mentioned"], "name"))
        };
        text = text.replace(&tag, &with);
    }
    Some(What::Said {
        platform: Platform::Teams,
        from,
        message: st(v, "id"),
        text: words(&text, v["textFormat"].as_str() == Some("xml")),
        mentioned,
    })
}

fn words(text: &str, html: bool) -> String {
    let t = if html {
        crate::knowledge::extract::html_text(text)
    } else {
        text.replace("&nbsp;", " ")
            .replace("&lt;", "<")
            .replace("&gt;", ">")
            .replace("&quot;", "\"")
            .replace("&#39;", "'")
            .replace("&amp;", "&")
    };
    t.trim().to_string()
}

/// A message as Microsoft Graph has it: who wrote it and its words. `None`
/// for a deleted one or a system note.
pub fn graph_said(m: &Value) -> Option<super::Said> {
    if !m["deletedDateTime"].is_null()
        || m["messageType"].as_str().unwrap_or("message") != "message"
    {
        return None;
    }
    let from = &m["from"];
    let name = ["user", "application"]
        .iter()
        .find_map(|k| from[*k]["displayName"].as_str())
        .unwrap_or("Someone")
        .to_string();
    let text = words(
        &st(&m["body"], "content"),
        m["body"]["contentType"].as_str() == Some("html"),
    );
    (!text.is_empty()).then_some(super::Said { name, text })
}

/// Words that show as they are written: a card's text is Markdown.
fn plain(s: &str) -> String {
    let mut out = String::with_capacity(s.len() + 8);
    for (i, line) in s.lines().enumerate() {
        if i > 0 {
            out.push_str("\n\n");
        }
        // A list or a heading only counts at the start of a line.
        let l = line.trim_start();
        if l.starts_with(['-', '+', '#']) {
            out.push('\\');
        }
        for ch in l.chars() {
            if matches!(ch, '\\' | '*' | '_' | '[' | ']' | '`' | '~') {
                out.push('\\');
            }
            out.push(ch);
        }
    }
    out
}

fn text(t: String) -> Value {
    json!({ "type": "TextBlock", "text": t, "wrap": true })
}

fn quiet(t: String) -> Value {
    json!({ "type": "TextBlock", "text": t, "wrap": true, "isSubtle": true, "size": "Small", "spacing": "Small" })
}

fn submit(title: &str, press: Press, run: &str) -> Value {
    json!({
        "type": "Action.Submit",
        "title": title,
        "data": { "press": press.id(), "run": run },
    })
}

fn choices(id: &str, placeholder: &str, list: Vec<(String, String)>) -> Value {
    json!({
        "type": "Input.ChoiceSet",
        "id": id,
        "style": "compact",
        "placeholder": placeholder,
        "choices": list.iter().map(|(t, v)| json!({ "title": t, "value": v })).collect::<Vec<_>>(),
    })
}

/// The thread's message, as an activity.
pub fn render(c: &Card, asked_by: &str) -> Value {
    let mut b: Vec<Value> = Vec::new();
    let title = plain(&c.title);
    let title = if c.url.is_empty() {
        title
    } else {
        format!("[{title}]({})", c.url)
    };
    b.push(json!({ "type": "TextBlock", "text": title, "wrap": true, "weight": "Bolder", "size": "Medium" }));
    let mut facts = vec![plain(&c.state)];
    if !c.repo.is_empty() {
        facts.push(plain(&c.repo));
    }
    if !asked_by.is_empty() {
        facts.push(format!("asked by {}", plain(asked_by)));
    }
    b.push(quiet(facts.join("  |  ")));
    if !c.detail.is_empty() {
        b.push(text(plain(&c.detail)));
    }
    if !c.steps.is_empty() {
        b.push(json!({ "type": "TextBlock", "text": "Plan", "wrap": true, "weight": "Bolder", "spacing": "Medium" }));
        for (i, (step, done)) in c.steps.iter().enumerate() {
            let t = plain(&step.replace('\n', " "));
            b.push(json!({
                "type": "TextBlock",
                "text": if *done { format!("{}\\. {t} (done)", i + 1) } else { format!("{}\\. {t}", i + 1) },
                "wrap": true,
                "spacing": "Small",
                "isSubtle": done,
            }));
        }
        if c.more_steps > 0 {
            b.push(quiet(format!(
                "and {} more on the run's page",
                c.more_steps
            )));
        }
    }
    if c.approve {
        b.push(quiet("To change the plan, say how in this thread.".into()));
    }
    questions(&mut b, c);
    if let Some(pr) = &c.pr {
        b.push(text(format!("[{}]({})", plain(&pr.text), pr.url)));
    }
    if !c.repos.is_empty() {
        let list = c.repos.iter().take(100).map(|r| (r.clone(), r.clone()));
        let hint = if c.choosing {
            "Start in..."
        } else {
            "Change repository"
        };
        b.push(json!({
            "type": "ColumnSet",
            "spacing": "Medium",
            "columns": [
                { "type": "Column", "width": "stretch", "items": [choices(&Press::Repo.id(), hint, list.collect())] },
                { "type": "Column", "width": "auto", "items": [{
                    "type": "ActionSet",
                    "actions": [submit(if c.choosing { "Start" } else { "Change" }, Press::Repo, &c.run)],
                }] },
            ],
        }));
    }
    let mut act: Vec<Value> = Vec::new();
    if c.approve {
        let mut x = submit("Approve plan", Press::Approve, &c.run);
        x["style"] = json!("positive");
        x["associatedInputs"] = json!("none");
        act.push(x);
    }
    if c.can_stop {
        let mut x = submit("Stop", Press::Stop, &c.run);
        x["associatedInputs"] = json!("none");
        act.push(x);
    }
    if !act.is_empty() {
        b.push(json!({ "type": "ActionSet", "actions": act }));
    }
    card(b, &c.line())
}

/// A card alone in a message.
pub fn card(body: Vec<Value>, summary: &str) -> Value {
    json!({
        "type": "message",
        "summary": clip(summary, 200),
        "attachments": [{
            "contentType": "application/vnd.microsoft.card.adaptive",
            "content": {
                "$schema": "http://adaptivecards.io/schemas/adaptive-card.json",
                "type": "AdaptiveCard",
                "version": "1.5",
                "msteams": { "width": "Full" },
                "body": body,
            },
        }],
    })
}

/// A note for one person, with a link when it has one.
pub fn note(words: &str, link: Option<(&str, &str)>) -> Value {
    let mut b = vec![text(plain(words))];
    if let Some((title, url)) = link {
        b.push(json!({
            "type": "ActionSet",
            "actions": [{ "type": "Action.OpenUrl", "title": title, "url": url }],
        }));
    }
    card(b, words)
}

fn questions(b: &mut Vec<Value>, c: &Card) {
    let one = c.questions.len() == 1;
    for (n, q) in c.questions.iter().enumerate() {
        let ask = plain(&q.question);
        b.push(json!({
            "type": "TextBlock",
            "text": if one { ask } else { format!("{}\\. {ask}", n + 1) },
            "wrap": true,
            "weight": "Bolder",
            "spacing": "Medium",
        }));
        if !q.why.is_empty() {
            b.push(quiet(plain(&q.why)));
        }
        if one {
            for (i, s) in q.suggestions.iter().enumerate() {
                let press = Press::Suggest {
                    question: q.id.clone(),
                    choice: i,
                };
                let mut x = submit(s, press, &c.run);
                x["associatedInputs"] = json!("none");
                b.push(json!({ "type": "ActionSet", "spacing": "Small", "actions": [x] }));
            }
            continue;
        }
        let id = super::answer_field(&q.id);
        b.push(if q.suggestions.is_empty() {
            json!({ "type": "Input.Text", "id": id, "isMultiline": true, "placeholder": "Your answer" })
        } else {
            let list = q.suggestions.iter().enumerate();
            choices(&id, "Choose", list.map(|(i, s)| (s.clone(), i.to_string())).collect())
        });
    }
    if c.questions.is_empty() {
        return;
    }
    if !one {
        let mut x = submit("Send answers", Press::Answers, &c.run);
        x["style"] = json!("positive");
        b.push(json!({ "type": "ActionSet", "actions": [x] }));
    }
    b.push(quiet(
        if one {
            "Or answer in your own words in this thread."
        } else {
            "Or answer in this thread, each on its own line with its number."
        }
        .into(),
    ));
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use super::*;
    use crate::run_questions::Question;

    fn msg(extra: Value) -> Value {
        let mut v = json!({
            "type": "message", "id": "1700000000002", "serviceUrl": "https://smba.example.test/emea/",
            "recipient": { "id": "28:APP", "name": "CoderHelm" },
            "from": { "id": "29:dana", "name": "Dana", "aadObjectId": "o-dana" },
            "conversation": { "conversationType": "channel", "id": "19:c@thread.tacv2;messageid=1700000000001", "tenantId": "TEN" },
            "channelData": { "tenant": { "id": "TEN" }, "team": { "id": "19:t" }, "channel": { "id": "19:c@thread.tacv2" } },
            "text": "<at>CoderHelm</at> ask <at>Mara</at> &amp; fix it",
            "entities": [
                { "type": "mention", "text": "<at>CoderHelm</at>", "mentioned": { "id": "28:APP", "name": "CoderHelm" } },
                { "type": "mention", "text": "<at>Mara</at>", "mentioned": { "id": "29:mara", "name": "Mara" } },
            ],
        });
        for (k, x) in extra.as_object().unwrap() {
            v[k] = x.clone();
        }
        v
    }

    #[test]
    fn a_mention_in_a_channel_is_heard_with_its_words() {
        let Some(What::Said {
            from,
            text,
            mentioned,
            message,
            ..
        }) = activity(&msg(json!({})))
        else {
            panic!()
        };
        assert_eq!((from.app.as_str(), from.workspace.as_str()), ("app", "ten"));
        assert_eq!(from.conversation, "19:c@thread.tacv2");
        assert_eq!(
            (from.root.as_str(), message.as_str()),
            ("1700000000001", "1700000000002")
        );
        assert!(mentioned);
        assert_eq!(text, "ask @Mara & fix it");
    }

    #[test]
    fn other_activities_are_nothing() {
        assert!(activity(&msg(json!({"type": "typing"}))).is_none());
        assert!(activity(&msg(json!({"from": {"id": "28:APP"}}))).is_none());
        let chat = json!({"conversation": {"conversationType": "personal", "id": "a:1"}});
        assert!(activity(&msg(chat)).is_none());
        // Said to someone else in one of our threads.
        let other = json!({
            "text": "<at>Mara</at> thoughts?",
            "entities": [{ "type": "mention", "text": "<at>Mara</at>", "mentioned": { "id": "29:mara", "name": "Mara" } }],
        });
        assert!(activity(&msg(other)).is_none());
        let reply = json!({"text": "use the helper", "entities": []});
        assert!(matches!(
            activity(&msg(reply)),
            Some(What::Said {
                mentioned: false,
                ..
            })
        ));
    }

    #[test]
    fn the_app_added_to_a_team_and_taken_out() {
        let up = |extra: Value| {
            let mut v =
                msg(json!({"type": "conversationUpdate", "membersAdded": [{"id": "28:APP"}]}));
            for (k, x) in extra.as_object().unwrap() {
                v[k] = x.clone();
            }
            activity(&v)
        };
        assert!(matches!(up(json!({})), Some(What::Team { here: true, .. })));
        let out = json!({"membersAdded": [], "membersRemoved": [{"id": "28:APP"}]});
        assert!(matches!(up(out), Some(What::Team { here: false, .. })));
        // Another person joined the team.
        assert!(up(json!({"membersAdded": [{"id": "29:x"}]})).is_none());
    }

    fn q(id: &str, s: &[&str]) -> Question {
        Question {
            id: id.into(),
            question: "Which *one*?".into(),
            suggestions: s.iter().map(|x| x.to_string()).collect(),
            ..Default::default()
        }
    }

    /// Every action's data in a card.
    fn actions(v: &Value, out: &mut Vec<Value>) {
        match v {
            Value::Object(o) => {
                if o.get("type").and_then(Value::as_str) == Some("Action.Submit") {
                    out.push(v.clone());
                }
                o.values().for_each(|x| actions(x, out));
            }
            Value::Array(a) => a.iter().for_each(|x| actions(x, out)),
            _ => {}
        }
    }

    #[test]
    fn a_press_says_which_run_and_what_was_filled_in() {
        let c = Card {
            title: "Keep [this](https://x.test)".into(),
            run: "R1".into(),
            questions: vec![q("q1", &["Yes", "No"]), q("q2", &[])],
            repos: vec!["fernway/api".into()],
            can_stop: true,
            ..Default::default()
        };
        let m = render(&c, "Dana");
        // Words from a run never become a link of their own.
        assert!(m.to_string().contains("Keep \\\\[this\\\\](https"));
        let mut all = Vec::new();
        actions(&m, &mut all);
        let send = all
            .iter()
            .find(|a| a["data"]["press"] == "ch_answers")
            .unwrap();
        let mut value = send["data"].clone();
        value["answer:q1"] = json!("1");
        value["answer:q2"] = json!("");
        let v = msg(json!({"value": value, "replyToId": "42", "text": null}));
        let Some(What::Pressed {
            press,
            run,
            fields,
            message,
            ..
        }) = activity(&v)
        else {
            panic!()
        };
        assert_eq!(
            (press.as_str(), run.as_str(), message.as_str()),
            ("ch_answers", "R1", "42")
        );
        assert_eq!(
            fields,
            BTreeMap::from([("answer:q1".to_string(), "1".to_string())])
        );
        // Another app's card is nothing to us.
        assert!(activity(&msg(json!({"value": {"press": "delete"}}))).is_none());
    }

    #[test]
    fn the_package_holds_the_manifest_and_both_icons() {
        let app = "11111111-2222-3333-4444-555555555555";
        let z = package(app, "https://api.example.test", "https://app.example.test").unwrap();
        let mut z = zip::ZipArchive::new(Cursor::new(z)).unwrap();
        let mut names: Vec<String> = z.file_names().map(|n| n.unwrap().into_owned()).collect();
        names.sort();
        assert_eq!(names, ["color.png", "manifest.json", "outline.png"]);
        let m: Value = serde_json::from_reader(z.by_name("manifest.json").unwrap()).unwrap();
        assert_eq!(m["bots"][0]["botId"], app);
        assert!(m["name"]["short"].as_str().unwrap().len() <= 30);
        assert!(m["description"]["short"].as_str().unwrap().len() <= 80);
    }

    #[test]
    fn a_threads_messages_read_as_words() {
        let m = json!({
            "messageType": "message", "from": { "user": { "displayName": "Mara" } },
            "body": { "contentType": "html", "content": "<p>It is <b>lost</b></p>" },
        });
        let s = graph_said(&m).unwrap();
        assert_eq!((s.name.as_str(), s.text.as_str()), ("Mara", "It is lost"));
        let mut gone = m.clone();
        gone["deletedDateTime"] = json!("2026-01-01T00:00:00Z");
        assert!(graph_said(&gone).is_none());
    }
}
