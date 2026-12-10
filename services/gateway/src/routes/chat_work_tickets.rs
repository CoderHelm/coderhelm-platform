//! Chat's ticket lookup: the team's Jira tickets by key, title words or
//! text, through the CoderHelm app the team installed in Jira (its
//! get-issues trigger, with the shared secret from the team's `JIRA#config`),
//! and the tickets CoderHelm's runs worked on.
//!
//! A title is looked for in both: Jira's text search (an app version that
//! has it), and the runs' titles, whose ticket keys are then read from Jira
//! by key. When Jira can't be reached, the tickets come from the runs alone,
//! and the answer is told so.

use common::mcp_remote::http::{Http, HttpRequest, Limit};
use serde_json::{json, Value};

use super::chat_work::{clip, Found};

/// Most tickets one lookup returns.
pub const MAX_RESULTS: usize = 6;

/// The team's Jira app, as the ticket lookup uses it.
#[derive(Clone)]
pub struct JiraApp {
    pub issues_url: String,
    pub secret: String,
    /// `https://<site>.atlassian.net`, for links.
    pub site: String,
}

impl std::fmt::Debug for JiraApp {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("JiraApp")
            .field("site", &self.site)
            .finish_non_exhaustive()
    }
}

/// What chat's ticket reads can use: the app's lookup, or exactly why not
/// (`common::jira_connection`, the same truth the integrations page shows).
#[derive(Debug, Clone, Default)]
pub struct Jira {
    pub app: Option<JiraApp>,
    /// Why `app` is `None`, in words for the answer.
    pub off: String,
}

impl Jira {
    /// From the team's `JIRA#config` and whether a plain webhook is set up
    /// (pure; tested).
    pub fn from_config(
        item: Option<&std::collections::HashMap<String, aws_sdk_dynamodb::types::AttributeValue>>,
        webhook: bool,
    ) -> Jira {
        use common::jira_connection::{Connection, TicketReads};
        match Connection::from_config(item, webhook).ticket_reads() {
            TicketReads::Ready {
                issues_url,
                secret,
                site,
            } => Jira {
                app: Some(JiraApp {
                    issues_url,
                    secret,
                    site,
                }),
                off: String::new(),
            },
            TicketReads::Off(gap) => Jira {
                app: None,
                off: gap.words().to_string(),
            },
        }
    }

    /// Why tickets can't be read, or the plain "not connected" when there's
    /// no reason recorded.
    pub fn off_words(&self) -> &str {
        if self.off.is_empty() {
            common::jira_connection::NOT_CONNECTED
        } else {
            &self.off
        }
    }
}

/// The note on tickets answered from the runs because Jira can't be read.
pub fn off_note(why: &str) -> String {
    format!("{why}, so this is what CoderHelm's runs know.")
}

async fn read_config(
    state: &crate::AppState,
    team_id: &str,
) -> Option<std::collections::HashMap<String, aws_sdk_dynamodb::types::AttributeValue>> {
    state
        .dynamo
        .get_item()
        .table_name(&state.config.jira_config_table_name)
        .key(
            "pk",
            aws_sdk_dynamodb::types::AttributeValue::S(team_id.to_string()),
        )
        .key(
            "sk",
            aws_sdk_dynamodb::types::AttributeValue::S(
                common::live::jira_app::JIRA_CONFIG_SK.to_string(),
            ),
        )
        .send()
        .await
        .ok()?
        .item
}

/// The team's Jira as chat reads it (only the asker's team is read). When
/// the app is connected but lacks the lookup, the system puts it right
/// first (`jira_heal`: the app registers again, a linked install copies
/// again) and reads once more, so the answer usually has the tickets.
pub async fn load(state: &crate::AppState, team_id: &str) -> Jira {
    let (item, hook) = tokio::join!(
        read_config(state, team_id),
        super::api::load_jira_secret(state, team_id),
    );
    let first = Jira::from_config(item.as_ref(), hook.is_some());
    let lacks_lookup = first.app.is_none()
        && common::jira_connection::Connection::from_config(item.as_ref(), false).app;
    if !lacks_lookup || !super::jira_heal::heal(state, team_id, item.as_ref()).await {
        return first;
    }
    let again = read_config(state, team_id).await;
    Jira::from_config(again.as_ref(), hook.is_some())
}

/// A ticket key as Jira writes them.
pub fn valid_key(k: &str) -> bool {
    let Some((p, n)) = k.split_once('-') else {
        return false;
    };
    !p.is_empty()
        && p.len() <= 10
        && p.bytes().next().is_some_and(|b| b.is_ascii_uppercase())
        && p.bytes()
            .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit())
        && !n.is_empty()
        && n.len() <= 7
        && n.bytes().all(|b| b.is_ascii_digit())
}

/// What a refused or failed lookup says, in the words of what is wrong with
/// the lookup itself: never that Jira "isn't connected", which the lookup's
/// own failure does not show.
pub fn app_failure(status: u16) -> String {
    match status {
        401 | 403 => "the Jira app can't read these tickets (Jira refused the app's lookup, so the app may have lost access to the project)".into(),
        404 | 410 => "the Jira app's ticket lookup address no longer answers (the app has to register it again)".into(),
        429 => "Jira asked the app to slow down".into(),
        s if s >= 500 => format!("the Jira app didn't answer (Jira answered {s})"),
        s => format!("the Jira app's ticket lookup answered {s}"),
    }
}

/// Whether a failed lookup means the app's link is stale, so registering
/// the links again may put it right.
pub fn is_stale_link(why: &str) -> bool {
    why.contains("no longer answers") || why.contains("can't read these tickets")
}

/// The Jira app's links asked to register again and read again, for a
/// lookup whose address no longer answered (`jira_heal`, once per team per
/// quiet period). `None` when nothing was put right.
pub async fn reload_after_stale(state: &crate::AppState, team_id: &str) -> Option<Jira> {
    let item = read_config(state, team_id).await;
    if !super::jira_heal::heal(state, team_id, item.as_ref()).await {
        return None;
    }
    let again = read_config(state, team_id).await;
    let hook = super::api::load_jira_secret(state, team_id).await.is_some();
    Some(Jira::from_config(again.as_ref(), hook))
}

/// A sentence for ticket keys Jira returned nothing for: the ticket may not
/// exist, or the app may not be able to read its project. Empty when all
/// came back.
pub fn missing_note(asked: &[String], found: &[Value]) -> String {
    let missing: Vec<&String> = asked
        .iter()
        .filter(|k| !found.iter().any(|i| i["key"].as_str() == Some(k.as_str())))
        .collect();
    if missing.is_empty() {
        return String::new();
    }
    let mut projects: Vec<&str> = missing.iter().filter_map(|k| k.split('-').next()).collect();
    projects.sort_unstable();
    projects.dedup();
    format!(
        "Jira returned nothing for {}: the ticket may not exist, or the Jira app can't read project {}.",
        missing.iter().map(|k| k.as_str()).collect::<Vec<_>>().join(", "),
        projects.join(", ")
    )
}

/// Asks the app for issues: by keys, or by a text search.
pub async fn ask_jira(
    http: &dyn Http,
    app: &JiraApp,
    keys: &[String],
    query: Option<&str>,
) -> Result<Vec<Value>, String> {
    let mut body = json!({ "forge_secret": app.secret });
    if !keys.is_empty() {
        body["keys"] = json!(keys.iter().take(MAX_RESULTS).collect::<Vec<_>>());
    } else if let Some(q) = query.filter(|q| !q.trim().is_empty()) {
        body["query"] = json!(clip(q, 200));
    } else {
        return Ok(Vec::new());
    }
    let r = http
        .send(HttpRequest::json(&app.issues_url, &body, Limit::Metadata))
        .await
        .map_err(|e| format!("the Jira app didn't answer ({e})"))?;
    if r.status != 200 {
        return Err(app_failure(r.status));
    }
    Ok(r.json()
        .and_then(|v| v["issues"].as_array().cloned())
        .unwrap_or_default())
}

/// One Jira issue as a citable record.
pub fn from_jira(issue: &Value, site: &str, runs: &[Found]) -> Found {
    let s = |k: &str| issue[k].as_str().unwrap_or("").trim().to_string();
    let key = s("key");
    let mut lines = vec![format!("Ticket {key}: {}", s("summary"))];
    for (label, k) in [
        ("Status", "status"),
        ("Type", "type"),
        ("Assignee", "assignee"),
        ("Priority", "priority"),
        ("Created", "created"),
        ("Last changed", "updated"),
    ] {
        let v = s(k);
        if !v.is_empty() {
            lines.push(format!("{label}: {v}"));
        }
    }
    if issue["assignee"].as_str() == Some("") {
        lines.push("Assignee: nobody".into());
    }
    let comments: Vec<String> = issue["comments"]
        .as_array()
        .into_iter()
        .flatten()
        .map(|c| {
            format!(
                "- {} ({}): {}",
                c["author"].as_str().unwrap_or("?"),
                c["created"].as_str().unwrap_or(""),
                clip(c["text"].as_str().unwrap_or(""), 400)
            )
        })
        .collect();
    if !comments.is_empty() {
        lines.push(format!("Latest comments:\n{}", comments.join("\n")));
    }
    let links: Vec<String> = issue["links"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|l| {
            let url = l["url"].as_str()?;
            Some(format!("- {} {url}", l["title"].as_str().unwrap_or("")))
        })
        .collect();
    if !links.is_empty() {
        lines.push(format!("Linked:\n{}", links.join("\n")));
    }
    let worked: Vec<&Found> = runs
        .iter()
        .filter(|r| r.passage.contains(&format!("Ticket: {key}")))
        .collect();
    if !worked.is_empty() {
        lines.push(format!(
            "CoderHelm runs on it: {}",
            worked
                .iter()
                .map(|r| r.title.clone())
                .collect::<Vec<_>>()
                .join("; ")
        ));
    }
    let url = (!site.is_empty() && valid_key(&key))
        .then(|| format!("{}/browse/{key}", site.trim_end_matches('/')));
    if let Some(u) = &url {
        lines.push(format!("Link: {u}"));
    }
    Found {
        kind: "ticket",
        title: format!("{key} {}", clip(&s("summary"), 100)),
        loc: "Jira".into(),
        as_of: s("updated"),
        passage: lines.join("\n"),
        href: None,
        url: url.and_then(|u| common::knowledge::answer::original_url(&u)),
    }
}

/// The tickets the runs worked on, from the runs found: one record per
/// ticket, with what CoderHelm knows (Jira's own state isn't in it).
pub fn from_runs(runs: &[Found], site: &str, why: &str) -> Vec<Found> {
    let mut out: Vec<Found> = Vec::new();
    for r in runs {
        let Some(line) = r.passage.lines().find(|l| l.starts_with("Ticket: ")) else {
            continue;
        };
        let ticket = line
            .trim_start_matches("Ticket: ")
            .split(' ')
            .next()
            .unwrap_or("")
            .to_string();
        let jira = line.ends_with("(jira)");
        if ticket.is_empty()
            || out
                .iter()
                .any(|o| o.title.starts_with(&format!("{ticket} ")))
        {
            continue;
        }
        let title = r
            .passage
            .lines()
            .find_map(|l| l.strip_prefix("Title: "))
            .unwrap_or("")
            .to_string();
        let url = (jira && !site.is_empty() && valid_key(&ticket))
            .then(|| format!("{}/browse/{ticket}", site.trim_end_matches('/')));
        let mut passage = format!(
            "Ticket {ticket}: {title}\n{why}\nCoderHelm's latest run on it:\n{}",
            r.passage
        );
        if let Some(u) = &url {
            passage.push_str(&format!("\nLink: {u}"));
        }
        out.push(Found {
            kind: "ticket",
            title: format!("{ticket} {}", clip(&title, 100)),
            loc: r.loc.clone(),
            as_of: r.as_of.clone(),
            passage,
            href: r.href.clone(),
            url: url.and_then(|u| common::knowledge::answer::original_url(&u)),
        });
        if out.len() >= MAX_RESULTS {
            break;
        }
    }
    out
}

/// The ticket keys among runs found (their `Ticket:` lines), Jira's only.
pub fn keys_of(runs: &[Found]) -> Vec<String> {
    let mut keys: Vec<String> = Vec::new();
    for r in runs {
        for l in r.passage.lines().filter(|l| l.ends_with("(jira)")) {
            if let Some(rest) = l.strip_prefix("Ticket: ") {
                let k = rest.split(' ').next().unwrap_or("");
                if valid_key(k) && !keys.iter().any(|x| x == k) && keys.len() < MAX_RESULTS {
                    keys.push(k.to_string());
                }
            }
        }
    }
    keys
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::routes::chat_work_prs::tests::fake;
    use crate::routes::chat_work_runs::{record, tests::run};

    /// A linked install's record from before the app had its lookup: the
    /// proxy links copied then, the secret, the site and a version seen
    /// today, and no lookup link.
    fn copied_before_lookup(
    ) -> std::collections::HashMap<String, aws_sdk_dynamodb::types::AttributeValue> {
        let p = "https://api.example.com/hybrid/jira/trigger/ins_a";
        [
            ("list_projects_url", format!("{p}/list_projects/t")),
            ("create_ticket_url", format!("{p}/create_ticket/t")),
            ("add_comment_url", format!("{p}/add_comment/t")),
            ("publish_release_url", String::new()),
            ("get_issues_url", String::new()),
            ("confluence_trigger_url", String::new()),
            ("forge_secret", "token-for-install".into()),
            ("site_url", "https://example.atlassian.net".into()),
            ("app_version", "7.3.0".into()),
        ]
        .into_iter()
        .map(|(k, v)| (k.to_string(), aws_sdk_dynamodb::types::AttributeValue::S(v)))
        .collect()
    }

    #[test]
    fn an_app_without_its_lookup_is_never_called_not_connected() {
        let item = copied_before_lookup();
        let j = Jira::from_config(Some(&item), false);
        assert!(j.app.is_none());
        assert!(
            !j.off_words().contains("isn't connected"),
            "{}",
            j.off_words()
        );
        assert!(
            j.off_words().starts_with("Jira is connected, but"),
            "{}",
            j.off_words()
        );
        assert!(j.off_words().contains("ticket lookup"), "{}", j.off_words());
        let note = off_note(j.off_words());
        assert!(
            note.ends_with("so this is what CoderHelm's runs know."),
            "{note}"
        );
        // The lookup registered: ready, with the site for links.
        let mut full = item.clone();
        full.insert(
            "get_issues_url".into(),
            aws_sdk_dynamodb::types::AttributeValue::S(
                "https://api.example.com/hybrid/jira/trigger/ins_a/get_issues/t".into(),
            ),
        );
        let j = Jira::from_config(Some(&full), false);
        let app = j.app.expect("ready");
        assert_eq!(app.site, "https://example.atlassian.net");
        // Only no connection at all is "not connected".
        assert_eq!(
            Jira::from_config(None, false).off_words(),
            common::jira_connection::NOT_CONNECTED
        );
        assert!(Jira::from_config(None, true)
            .off_words()
            .contains("Jira webhook"));
    }

    fn app() -> JiraApp {
        JiraApp {
            issues_url: "https://app.example.test/issues".into(),
            secret: "s3cret".into(),
            site: "https://team.atlassian.net".into(),
        }
    }

    #[test]
    fn keys_are_jira_keys_only() {
        assert!(valid_key("ABC-123"));
        assert!(!valid_key("abc-123") && !valid_key("ABC-") && !valid_key("GH 1"));
        assert!(!valid_key("plugin:x"));
    }

    #[tokio::test]
    async fn the_app_is_asked_by_key_or_by_words_with_the_secret() {
        let gh = fake(|r| {
            let body: Value =
                serde_json::from_slice(r.body.as_deref().unwrap_or(&b"{}"[..])).unwrap();
            assert_eq!(body["forge_secret"], "s3cret");
            if body["keys"].is_array() {
                (
                    200,
                    json!({"issues": [{"key": "ABC-7", "summary": "Add gift cards", "status": "In Review",
                    "assignee": "Dana", "updated": "2026-11-12T10:00:00.000+0000",
                    "comments": [{"author": "Dana", "created": "2026-11-12", "text": "PR is up"}],
                    "links": [{"title": "PR #5", "url": "https://github.com/acme/web/pull/5"}]}]}),
                )
            } else {
                (200, json!({"issues": []}))
            }
        });
        let got = ask_jira(&gh, &app(), &["ABC-7".into()], None)
            .await
            .unwrap();
        let t = from_jira(&got[0], &app().site, &[]);
        assert_eq!(t.kind, "ticket");
        assert!(t.passage.contains("Status: In Review"));
        assert!(t.passage.contains("Assignee: Dana"));
        assert!(t.passage.contains("PR is up"));
        assert!(t.passage.contains("https://github.com/acme/web/pull/5"));
        assert_eq!(
            t.url.as_deref(),
            Some("https://team.atlassian.net/browse/ABC-7")
        );
        assert_eq!(t.as_of, "2026-11-12T10:00:00.000+0000");
        let none = ask_jira(&gh, &app(), &[], Some("gift")).await.unwrap();
        assert!(none.is_empty());
        assert!(ask_jira(&gh, &app(), &[], None).await.unwrap().is_empty());
        // The secret never shows in a log.
        assert!(!format!("{:?}", app()).contains("s3cret"));
    }

    #[test]
    fn tickets_come_from_the_runs_when_jira_cant_say() {
        let runs = vec![
            record(&run("02", "running", "ABC-7", "Add gift cards", "acme/web")),
            record(&run("01", "failed", "ABC-7", "Add gift cards", "acme/web")),
            record(&{
                let mut r = run("00", "completed", "GH-4", "Fix the footer", "acme/web");
                r.insert(
                    "ticket_source".into(),
                    aws_sdk_dynamodb::types::AttributeValue::S("github".into()),
                );
                r
            }),
        ];
        assert_eq!(keys_of(&runs), ["ABC-7"]);
        let t = from_runs(
            &runs,
            "https://team.atlassian.net",
            "Jira couldn't be reached.",
        );
        assert_eq!(t.len(), 2);
        assert!(t[0].passage.contains("Jira couldn't be reached."));
        assert!(t[0].passage.contains("Run 02: running"));
        assert_eq!(
            t[0].url.as_deref(),
            Some("https://team.atlassian.net/browse/ABC-7")
        );
        // A GitHub issue has no Jira link.
        assert!(t[1].url.is_none());
    }

    /// A lookup that fails says what is wrong with the lookup, never that
    /// Jira "isn't connected" (the integrations page shows it connected),
    /// and a key Jira returned nothing for names its project.
    #[test]
    fn a_failed_lookup_names_what_is_missing_not_that_jira_is_unconnected() {
        for status in [401u16, 403, 404, 410, 429, 500, 502, 418] {
            let words = app_failure(status);
            assert!(
                !words.contains("isn't connected") && !words.contains("not connected"),
                "{status}: {words}"
            );
            assert!(words.contains("Jira"), "{status}: {words}");
        }
        assert!(app_failure(403).contains("the Jira app can't read these tickets"));
        assert!(is_stale_link(&app_failure(404)) && is_stale_link(&app_failure(403)));
        assert!(!is_stale_link(&app_failure(500)));
        let asked = vec![
            "ACME-1".to_string(),
            "OPS-7".to_string(),
            "OPS-9".to_string(),
        ];
        let found = vec![json!({"key": "ACME-1"})];
        let note = missing_note(&asked, &found);
        assert!(
            note.contains("OPS-7, OPS-9") && note.contains("can't read project OPS"),
            "{note}"
        );
        assert_eq!(missing_note(&asked[..1], &found), "");
    }
}
