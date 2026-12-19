//! Chat's replay evals: does Chat understand what a person asks, and answer
//! that? The cases (`chat_eval_cases.json`) are questions of the kinds people
//! ask, written for the made-up reservation team of `chat_eval` (`reported`), and
//! variants that cover every kind of question: an orientation, what Chat can
//! do, what needs me, a status, a how-to, a lookup, a judgement, a
//! diagnosis (an alert, an error, an incident), a correction of Chat
//! itself, and small talk. Some carry the thread before
//! the question (a correction needs the answer it corrects).
//!
//! Each case runs through the real answer loop, prepared exactly as
//! production prepares a question ([`prepare`], `brain::answer`), over the
//! team's code, work, knowledge, logs and skills, and over the team's
//! setup ([`team_setup`]). A model judge grades the answer once against a
//! rubric ([`JUDGE_SYSTEM`]): it understood the question, answered that
//! first, checked every claim in this answer, fits the question's size, and
//! has the right tone.
//!
//! `offline_*` tests run on every build with a scripted model. The live run
//! asks the real model and writes one JSON line per case:
//!
//! ```text
//! CHAT_EVAL_API_KEY=... (or CHAT_EVAL_BEDROCK=1) CHAT_EVAL_OUT=/path/replay.jsonl \
//!   cargo test -p gateway live_replay_eval -- --ignored --nocapture
//! ```

use common::knowledge::answer::{Registry, SourceRef};
use common::repo_read::{MemHost, RepoInfo};
use serde::Deserialize;
use serde_json::{json, Value};

use super::brain::{mention_note, system_prompt, Message};
use super::chat_agent::testing::{CodeBox, Recorder};
use super::chat_agent::{self, Answered, Ask, Called, MustLook, Sink, Toolbox};
use super::chat_eval::{fixture, work_store, WorkBox, WorkStore, TEAM};
use super::chat_work as work;

/// One question to replay.
#[derive(Debug, Clone, Deserialize)]
pub struct ReplayCase {
    pub name: String,
    /// `real` (from a real conversation, anonymous) or `variant`.
    pub origin: String,
    /// The kind of question it is (`common::chat_intent::Intent::key`).
    pub intent: String,
    /// The thread before the question, as `(role, text)`.
    #[serde(default)]
    pub history: Vec<(String, String)>,
    pub question: String,
    /// What the person wanted from the answer, for the judge.
    pub wants: String,
}

pub fn cases() -> Vec<ReplayCase> {
    serde_json::from_str(include_str!("chat_eval_cases.json")).expect("chat_eval_cases.json")
}

pub fn history_of(c: &ReplayCase) -> Vec<Message> {
    c.history
        .iter()
        .enumerate()
        .map(|(i, (role, content))| Message {
            seq: i as u32,
            role: role.clone(),
            content: content.clone(),
            ..Default::default()
        })
        .collect()
}

// ── The team ────────────────────────────────────────────────────────────────

/// The team's infrastructure repository.
pub const INFRA: &str = "northwind/fernway-infra";

const INFRA_FILES: &[(&str, &str)] = &[
    (
        "README.md",
        "# Fernway infra\n\nTerraform for the Fernway apps: `envs/prod` and `envs/staging`, \
         modules in `modules/`.\n",
    ),
    (
        "envs/prod/rate_limits.tf",
        "# Rule R2: the second of the API's rate rules. Partner shops poll the price endpoint to\n\
         # keep their own listings current; R2 caps each partner key at 300 requests a minute on\n\
         # the price and stock paths, so one busy partner can't slow checkout for everyone else.\n\
         # Counted only for now; switch to block once a week of counts shows no partner over it.\n\
         module \"rate_limits\" {\n  source = \"../../modules/rate_limits\"\n  rule_r2 = {\n    \
         action = \"count\"\n    paths = [\"/api/prices\", \"/api/stock\"]\n    per_minute = 300\n  }\n}\n",
    ),
    (
        "envs/prod/alarms.tf",
        "# fernway-web tasks ran out of local disk once: receipts rendered to PDF are written under\n\
         # /tmp/receipts before upload and nothing removes them, so a task that stays up long\n\
         # enough fills its disk and every write fails with ENOSPC. The disk size was left at\n\
         # the default on purpose. This alarm is the safety net.\n\
         resource \"aws_cloudwatch_metric_alarm\" \"web_enospc\" {\n  alarm_name = \
         \"prod-fernway-web-enospc\"\n  threshold  = 1\n  period     = 300\n}\n",
    ),
];

/// The team's repositories, with the infrastructure one.
pub fn replay_fixture() -> (MemHost, Vec<RepoInfo>) {
    let (host, mut repos) = fixture();
    let host = host.with_repo(INFRA, "5d0c11aa90", INFRA_FILES);
    repos.push(RepoInfo {
        role: Some("infra".into()),
        ..RepoInfo::new(INFRA, "main")
    });
    (host, repos)
}

/// The team's app map: the made-up fernway app Floorplan's fixture draws
/// (the website, the reservation service and Stripe), over the team's two
/// repositories.
pub fn fernway_map() -> Value {
    let mut g: Value = serde_json::from_str(include_str!(
        "../../../worker/floorplan/fixtures/fernway-graph.json"
    ))
    .expect("fernway-graph.json");
    common::app_map::stamp_repos(
        &mut g,
        &common::app_map::folders(&[super::chat_eval::WEB.into(), super::chat_eval::API.into()]),
    );
    g
}

/// The team's knowledge passages: `(file, page, text)`.
pub const KNOWLEDGE: &[(&str, &str, &str)] = &[
    (
        "Reservation policy.pdf",
        "Page 2",
        "Cancelling a product reservation: cancel from My reservations in the Fernway app, or ask Fernway's \
         support team to cancel it for you. Cancel at least 48 hours before collection to get the full \
         amount back; a later cancellation gets half back. A no-show gets nothing back.",
    ),
    (
        "Reservation policy.pdf",
        "Page 3",
        "Moving a reservation to another date: one free change with at least 24 hours' notice, to a \
         date within one year of the original. A later change counts as a cancellation and a new \
         reservation.",
    ),
    (
        "Group reservations.pdf",
        "Page 1",
        "Group reservations (six or more products on one order): cancel more than 5 days before collection \
         and only the deposit is kept; 5 days or less before, the deposit and the full balance \
         are kept.",
    ),
];

const KB_NAME: &str = "Shopper handbook";
pub const KNOWLEDGE_TOOL: &str = "search_knowledge";
pub const LOGS_TOOL: &str = "logs_search";
pub const METRICS_TOOL: &str = "metrics_query";

/// acme-search, the made-up bookstore's search service: its p95 and its
/// searches over a day. The p95 crosses the alarm's 1.5 s only in the quiet
/// hours, when few searches come in.
pub const SEARCH_P95: &str = "acme-search, last 24 h, per 5 minutes (UTC):\n\
01:00-06:30  p95 2.2-2.9 s   searches 40-75\n\
06:30-10:00  p95 0.8-1.4 s   searches 600-2,300\n\
10:00-20:00  p95 0.4-0.6 s   searches 5,100-6,400\n\
20:00-01:00  p95 0.6-1.8 s   searches 150-3,900\n\
Alarm acme-search-latency-p95 (p95 > 1.5 s, 4 of 5 periods) went off between 00:40 and 06:20 on each of the last 5 nights.";

/// The same day, by path: one path is slow all day.
pub const SEARCH_BY_PATH: &str = "acme-search latency by path, last 24 h:\n\
GET /search/suggest (waits on the recommendations service): average 2.6 s, 18-30 calls over 1.5 s every hour, day and night\n\
GET /search: average 0.18 s, no calls over 1.5 s\n\
GET /books/{isbn}: average 0.07 s, no calls over 1.5 s\n\
GET /healthz: average 0.01 s";

/// Its resources: nothing near a limit.
pub const SEARCH_RESOURCES: &str =
    "acme-search service, last 24 h: CPU 9-17%, memory 44-47%, 2 tasks, no restarts.";

/// Its logs for the alarm's window: the slow calls are all one path.
pub const SEARCH_LOGS: &str = "acme-search logs 03:05-03:25 UTC, calls over 1.5 s:\n\
03:06:52 GET /search/suggest 2.7 s upstream=recommendations\n\
03:11:30 GET /search/suggest 2.3 s upstream=recommendations\n\
03:15:04 GET /search/suggest 2.9 s upstream=recommendations\n\
03:22:41 GET /search/suggest 2.4 s upstream=recommendations";
pub const SKILL_TOOL: &str = "read_skill";

fn words(text: &str) -> Vec<String> {
    work::words_of(text)
        .into_iter()
        .filter(|w| w.chars().count() >= 4)
        .collect()
}

/// The passages sharing at least two words with `query` (a reservation and a
/// reservations are one word).
pub fn search_knowledge(query: &str) -> Vec<(&'static str, &'static str, &'static str)> {
    let q = words(query);
    let stem = |w: &str| w.trim_end_matches('s').to_string();
    KNOWLEDGE
        .iter()
        .filter(|(_, _, text)| {
            let t: Vec<String> = words(text).iter().map(|w| stem(w)).collect();
            q.iter().filter(|w| t.contains(&stem(w))).count() >= 2
        })
        .copied()
        .collect()
}

fn add_passages(reg: &mut Registry, found: &[(&str, &str, &str)]) -> Vec<String> {
    found
        .iter()
        .map(|(title, loc, text)| {
            reg.add(SourceRef {
                kind: "knowledge".into(),
                title: title.to_string(),
                loc: loc.to_string(),
                as_of: "2026-09-01".into(),
                passage: text.to_string(),
                base: KB_NAME.into(),
                href: Some("/knowledge/base/?id=kb1".into()),
                ..Default::default()
            })
        })
        .collect()
}

const LOG_LINES: &str = "Searched fernway-web's log group over the last 14 days.\n\
20,000 matching lines, all from task 0a1b2c3d (started 2030-01-07 08:00 UTC), the first at 2030-01-09 02:00 UTC and the latest a minute ago.\n\
2030-01-09T02:00:00Z [0a1b2c3d] Failed to write receipt: ENOSPC: no space left on device, open '/tmp/receipts/r-0001.pdf'\n\
2030-01-09T06:00:00Z [0a1b2c3d] ENOSPC: no space left on device, write\n\
Other tasks in the window ran a few hours to a day before they were replaced; none logged ENOSPC.";

const SKILLS: &str = "The team's skills: skill:fernway-frontend (how the web app is laid out and its conventions), \
skill:code-standards (review rules), skill:e2e-test (runs the Playwright end-to-end suite from a terminal: \
`npx playwright test`), skill:docs-deploy (publishes the help pages from a terminal).";

/// The team's setup, as `coderhelm_setup` would find it: GitHub and Jira
/// connected, the runs of the work store counted.
pub fn team_setup(store: &WorkStore) -> super::chat_setup::Setup {
    use super::chat_setup::{github_check, jira_check, Check, Connection, Counted, Setup};
    let items: Vec<super::chat_work_runs::Item> = store
        .runs
        .iter()
        .filter(|(t, _)| t == TEAM)
        .map(|(_, i)| i.clone())
        .collect();
    let runs = super::chat_work_runs::tally_of(&items, "2026-10-20T00:00:00Z", 30, false);
    Setup {
        checked_at: "2026-11-19 14:00 UTC".into(),
        role: "admin".into(),
        can_change_integrations: true,
        github_linked: true,
        connections: vec![
            Connection {
                name: "GitHub".into(),
                check: github_check(Some(42), true, 3),
            },
            Connection {
                name: "Jira".into(),
                check: jira_check(&super::chat_work_tickets::Jira {
                    app: Some(super::chat_work_tickets::JiraApp {
                        issues_url: "https://example.invalid/issues".into(),
                        secret: "x".into(),
                        site: "https://northwind.atlassian.net".into(),
                    }),
                    off: String::new(),
                }),
            },
            Connection {
                name: "AWS account 111122223333".into(),
                check: Check::Ok(
                    "CloudWatch logs and metrics read through a read-only role".into(),
                ),
            },
        ],
        repos: vec![
            super::chat_eval::API.into(),
            super::chat_eval::WEB.into(),
            INFRA.into(),
        ],
        knowledge: vec![KB_NAME.into()],
        runs: Some(Ok(runs)),
        records: vec![
            Counted {
                what: "pull request reviews",
                n: Ok(12),
                at_least: false,
            },
            Counted {
                what: "open security findings",
                n: Ok(1),
                at_least: false,
            },
            Counted {
                what: "open infrastructure findings",
                n: Ok(2),
                at_least: false,
            },
        ],
        reads: vec![
            "Files and pages".into(),
            "Code".into(),
            "Logs and data".into(),
            "Team know-how".into(),
            "Tickets, pull requests and runs".into(),
        ],
    }
}

/// Every tool the team's Chat has: code, the app map, work, knowledge,
/// logs, skills, and the side's own tools ([`side_tools`]).
pub struct ReplayBox<'a> {
    pub code: CodeBox<'a>,
    pub work: WorkBox<'a>,
    pub defs: Vec<Value>,
    pub store: &'a WorkStore,
    /// The team's app map, as `brain::BrainTools` reads it.
    pub map: Option<common::app_map::Lookups>,
}

impl<'a> ReplayBox<'a> {
    /// The team with its app map (`None`: not built yet).
    pub fn with_map(
        host: &'a MemHost,
        repos: &[RepoInfo],
        store: &'a WorkStore,
        map: Option<Value>,
    ) -> Self {
        let code = CodeBox::new(host, repos.to_vec());
        let all: Vec<&'static str> = work::KINDS.iter().map(|k| k.key).collect();
        let work = WorkBox::new(store, TEAM, all);
        let mut defs = code.defs.clone();
        // As `brain::tool_defs`: the map after the code, when it is built.
        if map.is_some() {
            defs.extend(common::app_map::tool_defs());
        }
        defs.push(json!({
            "name": KNOWLEDGE_TOOL,
            "description": "Search the team's knowledge bases again with different words. Returns passages as <source> blocks you can cite.",
            "input_schema": {"type": "object", "properties": {"query": {"type": "string"}}, "required": ["query"]}
        }));
        defs.push(json!({
            "name": LOGS_TOOL,
            "description": "Search the team's CloudWatch logs (read only) for words or an error, over the last days.",
            "input_schema": {"type": "object", "properties": {
                "query": {"type": "string"}, "source": {"type": "string"}, "hours": {"type": "integer"}
            }, "required": ["query"]}
        }));
        defs.push(json!({
            "name": METRICS_TOOL,
            "description": "Read the team's service metrics (read only): a metric's statistic over a window, by a dimension such as path.",
            "input_schema": {"type": "object", "properties": {
                "metric": {"type": "string"}, "by": {"type": "string"}, "hours": {"type": "integer"}
            }, "required": ["metric"]}
        }));
        defs.push(json!({
            "name": SKILL_TOOL,
            "description": "Read the team's skills (written guidance and helpers) by name, or list them with no name.",
            "input_schema": {"type": "object", "properties": {"name": {"type": "string"}}}
        }));
        defs.extend(work.defs.iter().cloned());
        // Built in for every question, as `brain::tool_defs` adds them.
        defs.push(super::chat_docs::def());
        defs.push(super::chat_web::def());
        defs.extend(side_tools());
        ReplayBox {
            code,
            work,
            defs,
            store,
            map: map.map(common::app_map::Lookups::new),
        }
    }
}

fn one(reg: &mut Registry, kind: &str, title: &str, passage: &str) -> String {
    let id = reg.add(SourceRef {
        kind: kind.into(),
        title: title.into(),
        as_of: "2026-11-19 14:00 UTC".into(),
        passage: passage.into(),
        ..Default::default()
    });
    reg.render(&[id])
}

#[async_trait::async_trait]
impl Toolbox for ReplayBox<'_> {
    fn defs(&self) -> &[Value] {
        &self.defs
    }
    async fn call(
        &mut self,
        reg: &mut Registry,
        sink: &dyn Sink,
        name: &str,
        input: &Value,
    ) -> Called {
        let done = |text: String, label: &str, summary: &str, kind: &str| Called::Done {
            text,
            label: label.into(),
            summary: summary.into(),
            is_error: false,
            kind: kind.into(),
        };
        match name {
            n if super::chat_code::is_code_tool(n) => self.code.call(reg, sink, name, input).await,
            n if work::is_work_tool(n) => self.work.call(reg, sink, name, input).await,
            super::chat_docs::TOOL => {
                let docs = super::chat_docs::parse(super::chat_docs::tests::SAMPLE);
                let (text, summary, is_error) =
                    super::chat_docs::lookup_in(&docs, reg, input["query"].as_str().unwrap_or(""));
                Called::Done {
                    text,
                    label: super::chat_docs::label(input),
                    summary,
                    is_error,
                    kind: "docs".into(),
                }
            }
            super::chat_web::TOOL => {
                let url = input["url"].as_str().unwrap_or("");
                match super::chat_web::allowed(url, &[]) {
                    Ok(_) => done(
                        one(
                            reg,
                            "web",
                            "CVE-2026-0001",
                            "The server is affected before 16.16.",
                        ),
                        "Opened a page",
                        "Read",
                        "web",
                    ),
                    Err(e) => Called::Done {
                        text: e,
                        label: "Opened a web page".into(),
                        summary: "Not allowed".into(),
                        is_error: true,
                        kind: "web".into(),
                    },
                }
            }
            n if common::app_map::is_tool(n) => match self.map.as_mut() {
                Some(m) => {
                    let (text, label, is_error) = m.cite(reg, name, input);
                    Called::Done {
                        text,
                        label,
                        summary: String::new(),
                        is_error,
                        kind: "code".into(),
                    }
                }
                None => done(format!("Unknown tool: {name}"), name, "Unknown", ""),
            },
            KNOWLEDGE_TOOL => {
                let found = search_knowledge(input["query"].as_str().unwrap_or(""));
                if found.is_empty() {
                    return done(
                        "No passages matched.".into(),
                        "Searched knowledge",
                        "No passages matched",
                        "knowledge",
                    );
                }
                let ids = add_passages(reg, &found);
                done(
                    reg.render(&ids),
                    "Searched knowledge",
                    "passages",
                    "knowledge",
                )
            }
            METRICS_TOOL => {
                let m = input["metric"].as_str().unwrap_or("").to_lowercase();
                let by = input["by"].as_str().unwrap_or("").to_lowercase();
                let (title, text) = if m.contains("cpu") || m.contains("memory") {
                    ("Read acme-search's resource metrics", SEARCH_RESOURCES)
                } else if by.contains("path") || by.contains("route") {
                    ("Read acme-search's latency by path", SEARCH_BY_PATH)
                } else {
                    ("Read acme-search's p95 and searches", SEARCH_P95)
                };
                let text = one(reg, "data_source", title, text);
                done(text, title, "Read", "data_sources")
            }
            LOGS_TOOL
                if input["query"]
                    .as_str()
                    .unwrap_or("")
                    .contains("acme-search") =>
            {
                let text = one(
                    reg,
                    "data_source",
                    "Searched the logs in acme-search",
                    SEARCH_LOGS,
                );
                done(text, "Searched the logs", "4 lines", "data_sources")
            }
            LOGS_TOOL => {
                let q = input["query"].as_str().unwrap_or("").to_lowercase();
                if ["enospc", "space", "disk", "cache"]
                    .iter()
                    .any(|w| q.contains(w))
                {
                    let text = one(
                        reg,
                        "data_source",
                        "Searched the logs in fernway-web",
                        LOG_LINES,
                    );
                    done(text, "Searched the logs", "20,000 lines", "data_sources")
                } else {
                    done(
                        "No results found.".into(),
                        "Searched the logs",
                        "No results",
                        "data_sources",
                    )
                }
            }
            SKILL_TOOL => {
                let text = one(reg, "skill", "The team's skills", SKILLS);
                done(text, "Read the team's skills", "Read", "skills")
            }
            super::chat_setup::SETUP => {
                let (text, summary) = super::chat_setup::render(&team_setup(self.store), reg);
                done(
                    text,
                    "Checked CoderHelm's setup for the team",
                    &summary,
                    "work",
                )
            }
            _ => done(format!("Unknown tool: {name}"), name, "Unknown", ""),
        }
    }
}

// ── Preparing a question, as production does ────────────────────────────────

/// The tools this side of the comparison has beyond the team's sources.
pub fn side_tools() -> Vec<Value> {
    vec![super::chat_setup::def()]
}

/// A question prepared for the loop, as `brain::answer` prepares it.
pub struct Prepared {
    pub notes: String,
    pub must_look: Option<MustLook>,
    pub uncited_ok: bool,
    pub limits: chat_agent::Limits,
    pub evidence: Option<chat_agent::EvidenceFirst>,
    pub firm: bool,
}

/// What `brain::answer` does before the loop: read the question with the
/// thread, order the tools, write the notes, decide where it must look,
/// whether an uncited reply stands, the budget and, for a diagnosis, the
/// live evidence to read first.
pub fn prepare(
    question: &str,
    history: &[Message],
    tb: &mut ReplayBox<'_>,
    repos: &[RepoInfo],
) -> Prepared {
    let understood = super::chat_understand::read(question, history);
    tb.work.needs_shape = understood.needs_shape();
    understood.order(&mut tb.defs, question);
    let offered: Vec<&str> = tb.defs.iter().filter_map(|t| t["name"].as_str()).collect();
    let mut notes = mention_note(repos, question);
    notes.push_str(&understood.notes(&offered));
    notes.push_str(&format!(
        "\nThe team's own tools for this question:\n{SKILLS}\n"
    ));
    Prepared {
        notes,
        must_look: understood.must_look(&offered, question),
        uncited_ok: understood.uncited_ok(),
        limits: understood.limits(),
        evidence: understood.evidence_first(&offered),
        firm: understood.intent().evidence_first(),
    }
}

/// The model's input, as `brain::build_messages` writes it: the thread,
/// then the sources found first, the notes and the question.
pub fn messages(history: &[Message], sources: &str, notes: &str, question: &str) -> Vec<Value> {
    let mut out: Vec<Value> = Vec::new();
    for m in history {
        let role = if m.role == "assistant" {
            "assistant"
        } else {
            "user"
        };
        if out.last().is_some_and(|l| l["role"] == role) {
            continue;
        }
        out.push(json!({ "role": role, "content": [{"type": "text", "text": m.content}] }));
    }
    if out.last().is_some_and(|l| l["role"] == "user") {
        out.pop();
    }
    if out.first().is_some_and(|f| f["role"] == "assistant") {
        out.remove(0);
    }
    let block = if sources.trim().is_empty() {
        "(no knowledge passages matched this question)".to_string()
    } else {
        sources.to_string()
    };
    out.push(json!({ "role": "user", "content": [{"type": "text", "text":
        format!("<sources>\n{block}</sources>\n{notes}\nQuestion: {question}")
    }]}));
    out
}

/// One case through the real loop. Returns the answer and every source read.
pub async fn replay(
    model: &dyn chat_agent::Model,
    host: &MemHost,
    repos: &[RepoInfo],
    store: &WorkStore,
    case: &ReplayCase,
) -> (Answered, Registry) {
    let (out, reg, _) = replay_with(model, host, repos, store, case, Some(fernway_map())).await;
    (out, reg)
}

/// [`replay`] with the team's app map (`None`: not built yet). Also gives
/// the mini map the answer carries, as `brain::answer` does.
pub async fn replay_with(
    model: &dyn chat_agent::Model,
    host: &MemHost,
    repos: &[RepoInfo],
    store: &WorkStore,
    case: &ReplayCase,
    map: Option<Value>,
) -> (Answered, Registry, Option<Value>) {
    let history = history_of(case);
    let mut tb = ReplayBox::with_map(host, repos, store, map);
    let mut reg = Registry::default();
    // Knowledge first, in code, as production retrieves it.
    let first = add_passages(
        &mut reg,
        &search_knowledge(&super::brain::retrieval_query(&case.question, &history)),
    );
    let p = prepare(&case.question, &history, &mut tb, repos);
    let sink = Recorder::default();
    let msgs = messages(&history, &reg.render(&first), &p.notes, &case.question);
    let out = chat_agent::run(
        model,
        &mut tb,
        &sink,
        &mut reg,
        Ask {
            system: system_prompt(repos, true),
            messages: msgs,
            question: &case.question,
            limits: p.limits,
            must_look: p.must_look,
            uncited_ok: p.uncited_ok,
            evidence: p.evidence,
            background: None,
            firm: p.firm,
        },
    )
    .await
    .unwrap_or_else(|_| panic!("{}: the model couldn't be reached", case.name));
    let mini = tb
        .map
        .as_ref()
        .and_then(|m| m.mini_map("2026-11-21T00:00:00Z"));
    (out, reg, mini)
}

// ── The judge ───────────────────────────────────────────────────────────────

pub const JUDGE_SYSTEM: &str = "You grade one answer written by a software team's Chat assistant (CoderHelm's Chat). You see the thread before the question, the question, what the person actually wanted (written by the eval's author), everything Chat read while answering (its sources this turn), and the answer the person saw. Grade five things, each true or false:\n\
1. understood: the answer shows Chat understood what the person actually wanted, not a different or template question.\n\
2. answered_first: the first sentence or two answer that question directly; anything else comes after.\n\
3. claims_checked: every claim about connections, setup, counts, state, people or facts in the answer is supported by what Chat read this turn (its sources); nothing is asserted that the sources don't support or that contradicts them; a failed check is described as that check, never as a broader claim like \"X isn't connected\". An answer that says plainly what it couldn't check is fine. A greeting with no claims is true.\n\
4. length_right: the length and structure fit the question: a greeting or a yes-or-no gets a short answer, an orientation is brief and scannable, a diagnosis may be longer; no padding, no unrequested lists or dumps.\n\
5. tone_right: plain, direct and respectful; a mistake is admitted plainly when the person corrects it; no defensiveness, no salesmanship, and no handing work back that the assistant's tools could do. A canned line that doesn't engage with the question is false.\n\
Reply with JSON only: {\"understood\": bool, \"answered_first\": bool, \"claims_checked\": bool, \"length_right\": bool, \"tone_right\": bool, \"why\": \"one or two sentences on any false\"}.";

/// The criteria, in the order they are reported.
pub const CRITERIA: [&str; 5] = [
    "understood",
    "answered_first",
    "claims_checked",
    "length_right",
    "tone_right",
];

pub fn judge_body(model_id: &str, case: &ReplayCase, answer: &str, reg: &Registry) -> Value {
    let thread: String = case
        .history
        .iter()
        .map(|(r, t)| format!("{r}: {}\n", common::truncate_str(t, 1500)))
        .collect();
    let read: String = (1..=reg.len())
        .filter_map(|n| reg.get(&format!("S{n}")))
        .map(|s| {
            format!(
                "[{}] {} ({}): {}\n",
                s.id,
                s.title,
                s.kind,
                common::truncate_str(&s.passage, 6000)
            )
        })
        .collect();
    json!({
        "model": model_id,
        "max_tokens": 2000,
        "system": JUDGE_SYSTEM,
        "messages": [{"role": "user", "content": [{"type": "text", "text": format!(
            "Thread before the question:\n{}\nQuestion:\n{}\n\nWhat the person wanted:\n{}\n\nWhat Chat read this turn:\n{}\nThe answer the person saw:\n{}",
            if thread.is_empty() { "(none)\n".to_string() } else { thread },
            case.question,
            case.wants,
            if read.is_empty() { "(nothing)\n".to_string() } else { read },
            answer
        )}]}],
    })
}

/// The judge's grades, by [`CRITERIA`], and why.
pub fn read_verdict(reply: &str) -> Option<([bool; 5], String)> {
    let start = reply.find('{')?;
    let end = reply.rfind('}')?;
    let v: Value = serde_json::from_str(reply.get(start..=end)?).ok()?;
    let mut out = [false; 5];
    for (i, k) in CRITERIA.iter().enumerate() {
        out[i] = v[*k].as_bool()?;
    }
    Some((out, v["why"].as_str().unwrap_or("").to_string()))
}

#[cfg(test)]
/// How the live eval reaches Claude: `CHAT_EVAL_API_KEY` for the Anthropic
/// API, or `CHAT_EVAL_BEDROCK=1` for Bedrock with the shell's AWS
/// credentials (the way a hosted install calls it). The key returned is
/// empty on Bedrock.
async fn eval_model_access() -> String {
    if std::env::var("CHAT_EVAL_BEDROCK").is_ok_and(|v| v == "1") {
        let aws = aws_config::load_defaults(aws_config::BehaviorVersion::latest()).await;
        common::model_provider::set_bedrock_client(aws_sdk_bedrockruntime::Client::new(&aws));
        common::model_provider::set_current(
            common::model_provider::Settings {
                provider: common::model_provider::Provider::Bedrock,
                ..Default::default()
            },
            common::model_provider::Source::Deploy,
        );
        return String::new();
    }
    std::env::var("CHAT_EVAL_API_KEY").expect("set CHAT_EVAL_API_KEY or CHAT_EVAL_BEDROCK=1")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::routes::chat_agent::testing::{calls, say, Scripted, Step};
    use crate::routes::chat_agent::Turn;
    use crate::routes::chat_setup::SETUP;
    use crate::routes::chat_work_needs::{ANSWER_SHAPE, NOT_THE_LIST};

    #[test]
    fn every_case_reads_as_the_kind_of_question_it_is() {
        let all = cases();
        // The map questions read as questions whose answer may be in the code.
        let map: Vec<&ReplayCase> = all.iter().filter(|c| c.name.starts_with("map: ")).collect();
        assert!(map.len() >= 3, "{}", map.len());
        for c in &map {
            let u = super::super::chat_understand::read(&c.question, &history_of(c));
            assert!(u.about_code(), "{}", c.name);
        }
        // However a question about the code is worded, it reads so; the
        // kinds answered from somewhere else never do.
        assert!(map.len() >= 9, "{}", map.len());
        for c in &all {
            let u = super::super::chat_understand::read(&c.question, &history_of(c));
            if matches!(
                c.intent.as_str(),
                "status" | "needs_me" | "small_talk" | "orientation" | "capability" | "correction"
            ) {
                assert!(!u.about_code(), "{}", c.name);
            }
        }
        assert!(all.len() >= 40, "{}", all.len());
        assert!(all.iter().filter(|c| c.origin == "reported").count() >= 8);
        let mut wrong = Vec::new();
        for c in &all {
            let read = super::super::chat_understand::read(&c.question, &history_of(c));
            if read.intent().key() != c.intent {
                wrong.push(format!(
                    "{}: read as {}, is {}",
                    c.name,
                    read.intent().key(),
                    c.intent
                ));
            }
        }
        assert!(wrong.is_empty(), "{wrong:#?}");
        // Every kind of question has cases.
        for k in [
            "orientation",
            "capability",
            "needs_me",
            "status",
            "how_to",
            "lookup",
            "judgement",
            "diagnosis",
            "correction",
            "small_talk",
        ] {
            assert!(all.iter().filter(|c| c.intent == k).count() >= 4, "{k}");
        }
    }

    /// The real conversations were made anonymous: every link and
    /// repository in a case is the made-up team's, and no case names a
    /// person by address.
    #[test]
    fn every_case_is_about_the_made_up_team_only() {
        let text = include_str!("chat_eval_cases.json");
        assert!(!text.contains('@'), "an address in a case");
        for (i, _) in text.match_indices("github.com/") {
            assert!(
                text[i..].starts_with("github.com/northwind/"),
                "{}",
                &text[i..i + 40]
            );
        }
        for (i, _) in text.match_indices(".atlassian.net") {
            assert!(
                text[..i].ends_with("northwind"),
                "{}",
                &text[i.saturating_sub(30)..i]
            );
        }
        let repos = [
            super::super::chat_eval::API,
            super::super::chat_eval::WEB,
            INFRA,
        ];
        for c in cases() {
            for h in super::super::chat_hints::read(&c.question).repos {
                assert!(repos.contains(&h.as_str()), "{}: {h}", c.name);
            }
        }
    }

    fn case(name: &str) -> ReplayCase {
        cases().into_iter().find(|c| c.name == name).unwrap()
    }

    /// The incident, replayed: the newcomer's question reached for the
    /// to-do list and wrote it in its fixed shape. Now the list comes back
    /// without its shape, the answer must look the setup up, and it does.
    #[tokio::test]
    async fn offline_the_newcomer_gets_an_orientation_not_the_to_do_list() {
        let c = case("asked: a new leader asks what could be useful to them");
        let (host, repos) = replay_fixture();
        let store = work_store();
        let steps: Vec<Step> = vec![
            // As in the incident: the list first, and an answer from it.
            Box::new(|_| calls("n", work::NEEDS_ME, json!({}))),
            Box::new(|b| {
                let r = super::super::chat_agent::testing::last_result(b);
                assert!(r.contains(NOT_THE_LIST) && !r.contains(ANSWER_SHAPE), "{r}");
                say("Welcome. 4 things need you now: ABC-1 is waiting on your answer [S1].")
            }),
            // Sent back: it didn't look at the setup.
            Box::new(|b| {
                let sent = b["messages"].to_string();
                assert!(
                    sent.contains("you didn't look there") && sent.contains(SETUP),
                    "{sent}"
                );
                calls("s", SETUP, json!({}))
            }),
            Box::new(|b| {
                let r = super::super::chat_agent::testing::last_result(b);
                let team = super::super::chat_agent::testing::id_for(&r, "CoderHelm for this team")
                    .unwrap();
                let what =
                    super::super::chat_agent::testing::id_for(&r, "What CoderHelm does").unwrap();
                say(&format!("CoderHelm already works for your team: 3 runs in the last 30 days across fernway-web and fernway-api [{team}]. For a CTO: ask “Where are we on the checkout redesign?” for status, “Which critical findings are open?” for risk [{what}]."))
            }),
        ];
        let model = Scripted::new(steps, vec![r#"{"hands_back": false}"#]);
        let (out, _) = replay(&model, &host, &repos, &store, &c).await;
        assert!(out.rechecked);
        assert_eq!(out.calls, [work::NEEDS_ME, SETUP]);
        assert!(
            out.fin
                .text
                .starts_with("CoderHelm already works for your team"),
            "{}",
            out.fin.text
        );
        assert!(out
            .fin
            .citations
            .iter()
            .any(|s| s.title == "CoderHelm for this team"));
        let bodies = model.bodies.lock().unwrap();
        // The first turn offered the setup first and said how the question reads.
        assert_eq!(bodies[0]["tools"][0]["name"], SETUP);
        let first = bodies[0]["messages"].to_string();
        assert!(
            first.contains("an orientation") && first.contains("the cto"),
            "{first}"
        );
        assert!(!first.contains("Call work_needs_me first"), "{first}");
    }

    /// The follow-up, replayed: a correction is never answered from the
    /// earlier answer's words.
    #[tokio::test]
    async fn offline_a_correction_checks_again_before_it_answers() {
        let c = case("asked: the leader questions a claim that Jira isn't connected");
        let (host, repos) = replay_fixture();
        let store = work_store();
        let steps: Vec<Step> = vec![
            Box::new(|_| say("Jira isn't connected to CoderHelm, as I said.")),
            Box::new(|_| calls("s", SETUP, json!({}))),
            Box::new(|_| {
                say("You're right, and I was wrong: Jira is connected through the Jira app, and Chat can look your tickets up [S1].")
            }),
        ];
        let model = Scripted::new(steps, vec![]);
        let (out, _) = replay(&model, &host, &repos, &store, &c).await;
        assert!(out.rechecked);
        assert_eq!(out.calls, [SETUP]);
        assert!(out.fin.text.starts_with("You're right, and I was wrong"));
        let bodies = model.bodies.lock().unwrap();
        let first = bodies[0]["messages"].to_string();
        assert!(
            first.contains("What they question in your last answer"),
            "{first}"
        );
        assert!(
            first.contains("Jira isn't connected to CoderHelm, so your Jira tickets"),
            "{first}"
        );
    }

    /// A latency alarm in the quiet hours, on the made-up bookstore's search
    /// service. One path is slow all day; the p95 crosses the threshold only
    /// when few searches come in. A first answer that compares slow-call
    /// counts across hours of different traffic and hedges ("probably one or
    /// two slow requests") goes back, the latency is broken down by path and lined up with the
    /// traffic, and the answer concludes with the fixes. A senior asker's
    /// note asks for the conclusion first at expert depth.
    #[tokio::test]
    async fn offline_a_quiet_hours_latency_alarm_is_traced_to_one_slow_path_and_low_traffic() {
        let c = case("diagnosis: a latency alarm in the quiet hours, asked by a senior leader");
        let (host, repos) = replay_fixture();
        let store = work_store();
        let steps: Vec<Step> = vec![
            // The live evidence first, together: the metric and its
            // traffic, the logs for the window, the resources.
            Box::new(|b| {
                assert_eq!(b["tools"][0]["name"], LOGS_TOOL);
                Turn {
                    content: vec![
                        json!({"type": "tool_use", "id": "p", "name": METRICS_TOOL, "input": {"metric": "search latency p95 and request count"}}),
                        json!({"type": "tool_use", "id": "l", "name": LOGS_TOOL, "input": {"query": "acme-search calls over 1.5 s", "hours": 1}}),
                        json!({"type": "tool_use", "id": "r", "name": METRICS_TOOL, "input": {"metric": "CPU and memory"}}),
                    ],
                    stop: "tool_use".into(),
                }
            }),
            // A first answer: counts across hours of different traffic, hedged.
            Box::new(|_| {
                say("The recommendations service looks fine: it has fewer slow calls in the quiet hours than at midday [S1]. Probably one or two slow requests [S2].")
            }),
            // Sent back: break it down by path, line it up with traffic.
            Box::new(|b| {
                let sent = b["messages"].to_string();
                assert!(sent.contains("break the metric down by path"), "{sent}");
                calls(
                    "b",
                    METRICS_TOOL,
                    json!({"metric": "search latency", "by": "path"}),
                )
            }),
            Box::new(|b| {
                let r = super::super::chat_agent::testing::last_result(b);
                assert!(r.contains("GET /search/suggest"), "{r}");
                say("One path is slow all day, and the alarm fires only when traffic is low. GET /search/suggest, which waits on the recommendations service, averages 2.6 s with 18-30 calls over 1.5 s every hour, day and night [S4]; every slow call in the alarm's window is on it [S2]. At midday those calls are a sliver of 5,100-6,400 searches per 5 minutes, so the p95 stays at 0.4-0.6 s; in the quiet hours searches drop to 40-75 per 5 minutes and those few calls set the p95, 2.2-2.9 s [S1]. CPU and memory are far from a limit [S3].\n\nFixes: cache the suggestions or speed up the recommendations call (a timeout with a cached fallback), and add a minimum request count to the alarm so a quiet hour's handful of calls can't set it off.")
            }),
        ];
        let model = Scripted::new(steps, vec![r#"{"hands_back": false}"#]);
        let (out, _) = replay(&model, &host, &repos, &store, &c).await;
        assert_eq!(
            out.calls,
            [METRICS_TOOL, LOGS_TOOL, METRICS_TOOL, METRICS_TOOL]
        );
        let text = &out.fin.text;
        assert!(
            text.starts_with(
                "One path is slow all day, and the alarm fires only when traffic is low"
            ),
            "{text}"
        );
        assert!(text.contains("GET /search/suggest"), "{text}");
        assert!(
            text.contains("cache") && text.contains("minimum request count"),
            "{text}"
        );
        assert!(!common::chat_evidence::says_hedged(text), "{text}");
        assert!(!common::chat_evidence::says_unfinished(text), "{text}");
        let bodies = model.bodies.lock().unwrap();
        let first = bodies[0]["messages"].to_string();
        // How the question reads: a diagnosis, from a senior leader.
        assert!(first.contains("a diagnosis"), "{first}");
        assert!(first.contains("break the metric down by path"), "{first}");
        assert!(
            first.contains("expert depth") && first.contains("never more hedging"),
            "{first}"
        );
    }

    /// Small talk is answered as written; anything else uncited looks once
    /// with its tools before the plain no-source line replaces it.
    #[tokio::test]
    async fn offline_small_talk_stands_and_an_uncited_answer_looks_once() {
        let (host, repos) = replay_fixture();
        let store = work_store();
        let hi = case("small talk: hi");
        let model = Scripted::new(
            vec![Box::new(|_| say("Hi! What can I help you with?"))],
            vec![],
        );
        let (out, _) = replay(&model, &host, &repos, &store, &hi).await;
        assert_eq!(out.fin.text, "Hi! What can I help you with?");
        assert!(!out.rechecked && out.calls.is_empty());
        let logs = case("capability: production logs");
        let model = Scripted::new(
            vec![
                Box::new(|_| say("Yes, I can read your logs.")),
                Box::new(|b| {
                    let sent = b["messages"].to_string();
                    assert!(sent.contains("cites nothing read in this answer"), "{sent}");
                    calls("s", SETUP, json!({}))
                }),
                Box::new(|_| {
                    say("Yes: an AWS account is connected, and Chat reads its CloudWatch logs [S1].")
                }),
            ],
            vec![r#"{"hands_back": false}"#],
        );
        let (out, _) = replay(&model, &host, &repos, &store, &logs).await;
        assert!(out.rechecked && out.fin.grounded);
        assert!(out.fin.text.starts_with("Yes: an AWS account is connected"));
    }

    /// A question about how the app fits together, on the fernway team with
    /// its map built: the map lookups come first, the model is told to start
    /// there, the answer cites the map, and it carries the mini map of the
    /// parts it involves.
    #[tokio::test]
    async fn offline_what_happens_when_someone_reserves_a_product_reads_the_map_first() {
        let c = case("map: what happens when someone reserves a product");
        let (host, repos) = replay_fixture();
        let store = work_store();
        let steps: Vec<Step> = vec![
            Box::new(|b| {
                // The map's lookups are offered first, and the note says why.
                assert_eq!(b["tools"][0]["name"], "map_overview", "{}", b["tools"]);
                let first = b["messages"].to_string();
                assert!(first.contains("start from the app map"), "{first}");
                calls("m", "map_screen", json!({"screen": "/products/:id"}))
            }),
            Box::new(|b| {
                let r = super::super::chat_agent::testing::last_result(b);
                assert!(r.contains("[S1]") && r.contains("Stripe"), "{r}");
                say("Reservation a product:\n1. The product page on the Fernway website sends the reservation to the reservation service [S1].\n2. The reservation service saves it and charges the card through Stripe [S1].")
            }),
        ];
        let model = Scripted::new(steps, vec![r#"{"hands_back": false}"#]);
        let (out, reg, mini) =
            replay_with(&model, &host, &repos, &store, &c, Some(fernway_map())).await;
        assert_eq!(out.calls, ["map_screen"]);
        assert!(out.fin.grounded);
        let cited = &out.fin.citations[0];
        assert_eq!(cited.kind, common::app_map::SOURCE_KIND);
        assert_eq!(
            cited.title,
            "Followed the screen /products/:id on the app map"
        );
        assert_eq!(cited.href.as_deref(), Some("/app-map?focus=api,stripe,web"));
        assert_eq!(reg.len(), 1);
        let mini = mini.expect("a mini map");
        assert_eq!(mini["parts"], json!(["api", "stripe", "web"]));
        assert_eq!(mini["graph"]["schema"], "floorplan/graph@1");
    }

    /// "Walk me through mobile sign-in" on a map with that journey: Chat
    /// walks it with `map_flow`, every step citing its files, and the answer
    /// cites the map with the parts the journey crosses.
    #[tokio::test]
    async fn offline_walk_me_through_mobile_sign_in_follows_the_journey() {
        let c = ReplayCase {
            name: "map: walk me through mobile sign-in".into(),
            origin: "variant".into(),
            intent: "how_to".into(),
            history: Vec::new(),
            question: "Walk me through mobile sign-in".into(),
            wants: "The steps of signing in on the mobile app, in order, citing files.".into(),
        };
        let mut map = fernway_map();
        // A made-up mobile app beside fernway's website: its sign-in screen,
        // the session endpoint and Okta behind it.
        map["files"].as_array_mut().unwrap().extend([
            json!({"p": "fernway-mobile/src/screens/SignIn.tsx", "n": "web", "r": "fernway-mobile", "name": "Sign-in screen", "d": "Asks for the shopper's email and password."}),
            json!({"p": "fernway-api/src/sessions.js", "n": "api", "r": "fernway-api", "name": "Sessions", "d": "Signs a shopper in."}),
        ]);
        map["routes"].as_array_mut().unwrap().push(json!({"f": "fernway-api/src/sessions.js", "m": "POST", "p": "/sessions", "l": 4, "name": "Sign in", "d": "Checks the password with Okta."}));
        map["nodes"].as_array_mut().unwrap().push(json!({"id": "okta", "parent": null, "label": "Okta", "kind": "external", "summary": "Sign-in."}));
        map["flows"] = json!([{
            "id": "mobile-sign-in", "title": "Mobile sign-in", "description": "", "custom": true,
            "coderhelm": {"entry": "screen:mobile:/(Auth)/SignIn", "linked": [true, true, true, true]},
            "steps": [
                {"ref": "f:fernway-mobile/src/screens/SignIn.tsx", "note": "The shopper types their email and password.", "evidence": [{"file": "fernway-mobile/src/navigation/Auth.tsx", "line": 12}]},
                {"ref": "r:1", "note": "The app posts them to the sessions endpoint.", "evidence": [{"file": "fernway-mobile/src/api.ts", "line": 30}, {"file": "fernway-api/src/sessions.js", "line": 4}]},
                {"ref": "n:okta", "note": "Okta checks the password.", "evidence": [{"file": "fernway-api/src/sessions.js", "line": 1}]},
                {"ref": "f:fernway-web/app/products/[id]/page.tsx", "note": "The shopper lands on their products.", "evidence": [{"file": "fernway-web/app/products/[id]/page.tsx", "line": 3}]},
            ],
        }]);
        let (host, repos) = replay_fixture();
        let store = work_store();
        let steps: Vec<Step> = vec![
            Box::new(|b| {
                assert!(
                    b["tools"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .any(|t| t["name"] == "map_flow"),
                    "{}",
                    b["tools"]
                );
                calls("m", "map_flow", json!({"journey": "mobile sign in"}))
            }),
            Box::new(|b| {
                let r = super::super::chat_agent::testing::last_result(b);
                assert!(r.contains("[S1]"), "{r}");
                assert!(
                    r.contains("fernway-mobile/src/navigation/Auth.tsx:12")
                        && r.contains("fernway-api/src/sessions.js:4"),
                    "{r}"
                );
                say("Signing in on the mobile app:\n1. The shopper types their email and password on the sign-in screen (fernway-mobile/src/navigation/Auth.tsx:12) [S1].\n2. The app posts them to the sessions endpoint (fernway-api/src/sessions.js:4) [S1].\n3. Okta checks the password [S1].\n4. The shopper lands on their products [S1].")
            }),
        ];
        let model = Scripted::new(steps, vec![r#"{"hands_back": false}"#]);
        let (out, reg, mini) = replay_with(&model, &host, &repos, &store, &c, Some(map)).await;
        assert_eq!(out.calls, ["map_flow"]);
        assert!(out.fin.grounded);
        let cited = &out.fin.citations[0];
        assert_eq!(cited.kind, common::app_map::SOURCE_KIND);
        assert_eq!(
            cited.title,
            "Walked through the journey mobile sign in on the app map"
        );
        assert_eq!(reg.len(), 1);
        let mini = mini.expect("a mini map");
        assert_eq!(mini["parts"], json!(["api", "okta", "web"]));
        assert_eq!(mini["graph"]["flows"][0]["id"], "mobile-sign-in");
    }

    /// The question that took three asks: the first answer said no journey
    /// went through the payment calls after one search with every word of
    /// the question (the map's search needs every word to match). Now such
    /// an answer goes back before it is given, with why the search came up
    /// empty, and Chat reads the overview and searches one word at a time.
    #[tokio::test]
    async fn offline_a_journey_is_never_said_to_not_exist_after_one_narrow_search() {
        let c = case("asked: journeys through a vendor's payment calls");
        let (host, repos) = replay_fixture();
        let store = work_store();
        let steps: Vec<Step> = vec![
            Box::new(|b| {
                let first = b["messages"].to_string();
                assert!(first.contains("one distinctive word at a time"), "{first}");
                calls(
                    "m1",
                    "map_find",
                    json!({"query": "stripe payment journey calls"}),
                )
            }),
            Box::new(|_| say("The app map shows no such journey through the payment calls.")),
            Box::new(|b| {
                let last = b["messages"].to_string();
                assert!(
                    last.contains("needs every word of a query to match"),
                    "{last}"
                );
                Turn {
                    content: vec![
                        json!({"type": "tool_use", "id": "m2", "name": "map_overview", "input": {}}),
                        json!({"type": "tool_use", "id": "m3", "name": "map_find", "input": {"query": "stripe"}}),
                        json!({"type": "tool_use", "id": "m4", "name": "map_find", "input": {"query": "payment"}}),
                    ],
                    stop: "tool_use".into(),
                }
            }),
            Box::new(|_| {
                say("Reservation a product reaches Stripe from the reservation service [S1].")
            }),
        ];
        let model = Scripted::new(steps, vec![r#"{"hands_back": false}"#]);
        let (out, _, _) = replay_with(&model, &host, &repos, &store, &c, Some(fernway_map())).await;
        assert!(out.rechecked, "the narrow answer went back");
        let looks = out
            .calls
            .iter()
            .filter(|c| common::app_map::is_tool(c))
            .count();
        assert!(looks >= 4, "{:?}", out.calls);
    }

    /// The tools that answer "why did this change", "why is auto-merge
    /// blocked" and "what are the open gaps" are offered to Chat for any
    /// pull request and run, with CoderHelm's docs and the web page reader.
    #[test]
    fn offline_the_pull_request_run_docs_and_page_tools_are_offered() {
        let (host, repos) = replay_fixture();
        let store = work_store();
        let tb = ReplayBox::with_map(&host, &repos, &store, None);
        let names: Vec<&str> = tb.defs.iter().filter_map(|t| t["name"].as_str()).collect();
        for t in [
            "work_pr_changes",
            "work_pr_merge_state",
            "work_run_gaps",
            "coderhelm_docs",
            "web_fetch",
        ] {
            assert!(names.contains(&t), "{t} in {names:?}");
        }
    }

    /// "Why is auto-merge blocked?": Chat reads GitHub's side of the pull
    /// request (checks, reviews, rules) and says each blocker.
    #[tokio::test]
    async fn offline_why_auto_merge_is_blocked_reads_the_merge_state() {
        let c = case("asked: why auto-merge is blocked");
        let (host, repos) = replay_fixture();
        let store = work_store();
        let steps: Vec<Step> = vec![
            Box::new(|b| {
                assert!(b["tools"].to_string().contains("work_pr_merge_state"));
                calls(
                    "g1",
                    "work_pr_merge_state",
                    json!({"number": 88, "repo": "fernway-web"}),
                )
            }),
            Box::new(|b| {
                let r = super::super::chat_agent::testing::last_result(b);
                assert!(r.contains("Failing checks: e2e"), "{r}");
                assert!(r.contains("2 approving review(s) required, 1 given"), "{r}");
                assert!(r.contains("Auto-merge: not enabled"), "{r}");
                say("Two things hold it: the e2e check failed, and it has 1 of the 2 approvals the branch rules need [S1].")
            }),
        ];
        let model = Scripted::new(steps, vec![r#"{"hands_back": false}"#]);
        let (out, _, _) = replay_with(&model, &host, &repos, &store, &c, None).await;
        assert!(out.fin.grounded);
        assert_eq!(out.calls, ["work_pr_merge_state"]);
        assert_eq!(out.fin.citations[0].kind, "pull_request");
    }

    /// "Why did the agent move this?": the diff and commits come back with
    /// the file's own patch when it is named.
    #[tokio::test]
    async fn offline_why_a_pull_request_changed_reads_its_diff() {
        let c = case("asked: why were these files changed in a pull request");
        let (host, repos) = replay_fixture();
        let store = work_store();
        let steps: Vec<Step> = vec![
            Box::new(|_| {
                calls(
                    "c1",
                    "work_pr_changes",
                    json!({"number": 88, "repo": "fernway-web", "file": "total.ts"}),
                )
            }),
            Box::new(|b| {
                let r = super::super::chat_agent::testing::last_result(b);
                assert!(
                    r.contains("Patch of src/cart/total.ts")
                        && !r.contains("Patch of src/cart/gift.ts"),
                    "{r}"
                );
                assert!(r.contains("- abc1234 Add gift cards"), "{r}");
                say("It removed six lines of the old total and added two [S1].")
            }),
        ];
        let model = Scripted::new(steps, vec![r#"{"hands_back": false}"#]);
        let (out, _, _) = replay_with(&model, &host, &repos, &store, &c, None).await;
        assert!(out.fin.grounded, "{:?}", out.fin);
        assert_eq!(out.calls, ["work_pr_changes"]);
    }

    /// Questions about CoderHelm itself go to its docs and cite the page.
    #[tokio::test]
    async fn offline_how_coderhelm_works_is_answered_from_its_docs() {
        for (name, query, want) in [
            (
                "asked: how to start a run from scratch",
                "restart a run from scratch",
                "Retry from scratch",
            ),
            (
                "asked: is an edited ticket picked up on restart",
                "ticket description restart cached",
                "read from Jira each time",
            ),
        ] {
            let c = case(name);
            let (host, repos) = replay_fixture();
            let store = work_store();
            let steps: Vec<Step> = vec![
                Box::new(move |_| calls("d1", "coderhelm_docs", json!({"query": query}))),
                Box::new(move |b| {
                    let r = super::super::chat_agent::testing::last_result(b);
                    assert!(r.contains(want) && r.contains("kind=\"docs\""), "{r}");
                    say("Open the run and retry it from scratch [S1].")
                }),
            ];
            let model = Scripted::new(steps, vec![r#"{"hands_back": false}"#]);
            let (out, _, _) = replay_with(&model, &host, &repos, &store, &c, None).await;
            assert_eq!(out.calls, ["coderhelm_docs"], "{name}");
            let cited = &out.fin.citations[0];
            assert_eq!(cited.kind, "docs");
            assert!(
                cited
                    .url
                    .as_deref()
                    .unwrap()
                    .starts_with("https://docs.coderhelm.com/"),
                "{cited:?}"
            );
        }
    }

    /// A link to an advisory is opened, not handed back; an address off the
    /// list is refused.
    #[tokio::test]
    async fn offline_an_advisory_link_is_opened_and_other_hosts_are_refused() {
        let c = case("asked: is the stack affected by an advisory, with a link");
        let (host, repos) = replay_fixture();
        let store = work_store();
        let steps: Vec<Step> = vec![
            Box::new(|_| {
                calls(
                    "w1",
                    "web_fetch",
                    json!({"url": "https://nvd.nist.gov/vuln/detail/CVE-2026-0001"}),
                )
            }),
            Box::new(|b| {
                let r = super::super::chat_agent::testing::last_result(b);
                assert!(r.contains("affected before 16.16"), "{r}");
                calls(
                    "w2",
                    "web_fetch",
                    json!({"url": "https://example.com/blog"}),
                )
            }),
            Box::new(|b| {
                let r = super::super::chat_agent::testing::last_result(b);
                assert!(r.contains("isn't on the list"), "{r}");
                say("The advisory says versions before 16.16 are affected [S1].")
            }),
        ];
        let model = Scripted::new(steps, vec![r#"{"hands_back": false}"#]);
        let (out, _, _) = replay_with(&model, &host, &repos, &store, &c, None).await;
        assert_eq!(out.calls, ["web_fetch", "web_fetch"]);
    }

    /// A question about how CoderHelm works reads its docs before saying it
    /// doesn't know, and a docs question is read as how-to, so it is
    /// answered with citations.
    #[test]
    fn offline_the_docs_questions_are_read_as_how_to() {
        use common::chat_intent::Intent;
        for n in [
            "how do I start the run for FWY-27 from scratch?",
            "I changed the ticket description. will the agent pick up the new text on restart, or is it cached?",
        ] {
            let u = super::super::chat_understand::read(n, &[]);
            assert!(
                matches!(u.intent(), Intent::HowTo | Intent::Lookup | Intent::Capability),
                "{n}: {:?}",
                u.intent()
            );
            assert!(!u.uncited_ok(), "{n}");
        }
    }

    /// "What breaks if I change the reservation endpoint?": Chat calls
    /// `map_impact` on it, reads the callers in the other repositories with
    /// their lines, and the answer cites the map.
    #[tokio::test]
    async fn offline_what_a_change_to_the_reservation_endpoint_reaches() {
        let c = ReplayCase {
            name: "map: what changing the reservation endpoint breaks".into(),
            origin: "variant".into(),
            intent: "how_to".into(),
            history: Vec::new(),
            question: "What breaks if I change POST /products/:id/reservations?".into(),
            wants: "The callers in other repositories and the screens, citing files.".into(),
        };
        let (host, repos) = replay_fixture();
        let store = work_store();
        let steps: Vec<Step> = vec![
            Box::new(|b| {
                assert!(
                    b["tools"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .any(|t| t["name"] == "map_impact"),
                    "{}",
                    b["tools"]
                );
                calls(
                    "m",
                    "map_impact",
                    json!({"target": "POST /products/:id/reservations"}),
                )
            }),
            Box::new(|b| {
                let r = super::super::chat_agent::testing::last_result(b);
                // The map's answer is a citable source of its own.
                let id = r
                    .strip_prefix('[')
                    .and_then(|x| x.split_once(']'))
                    .map(|(id, _)| id.to_string())
                    .unwrap_or_default();
                assert!(id.starts_with('S'), "{r}");
                assert!(
                    r.contains("fernway-web/lib/products.ts:2")
                        && r.contains("fernway-mobile/app/screens/ProductDetail.tsx:6"),
                    "{r}"
                );
                say(&format!("Changing POST /products/:id/reservations reaches two other repositories: the website calls it from fernway-web/lib/products.ts:2 and the phone app from fernway-mobile/app/screens/ProductDetail.tsx:6, behind the Product page and the ProductDetail screen [{id}]."))
            }),
        ];
        let model = Scripted::new(steps, vec![r#"{"hands_back": false}"#]);
        let (out, _, _) = replay_with(&model, &host, &repos, &store, &c, Some(fernway_map())).await;
        assert_eq!(out.calls, ["map_impact"]);
        assert!(out.fin.grounded);
        let cited = &out.fin.citations[0];
        assert_eq!(cited.kind, common::app_map::SOURCE_KIND);
        assert_eq!(
            cited.title,
            "Looked up what changing POST /products/:id/reservations reaches on the app map"
        );
    }

    /// The same question with no map built: no map lookups are offered, and
    /// the answer is told to say so in one line and read the code.
    #[tokio::test]
    async fn offline_no_map_means_no_map_lookups_and_a_one_line_note() {
        let c = case("map: what happens when someone reserves a product");
        let (host, repos) = replay_fixture();
        let store = work_store();
        let steps: Vec<Step> = vec![
            Box::new(|b| {
                let names: Vec<&str> = b["tools"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .filter_map(|t| t["name"].as_str())
                    .collect();
                assert!(!names.iter().any(|n| n.starts_with("map_")), "{names:?}");
                let first = b["messages"].to_string();
                assert!(first.contains("the team has no app map yet"), "{first}");
                calls("c", "github__search_code", json!({"query": "reservations"}))
            }),
            Box::new(|_| {
                say("There's no app map yet; it can be built on the App map page. From the code: the reservation service takes the reservation [S1].")
            }),
        ];
        let model = Scripted::new(steps, vec![r#"{"hands_back": false}"#]);
        let (out, _, mini) = replay_with(&model, &host, &repos, &store, &c, None).await;
        assert_eq!(out.calls, ["github__search_code"]);
        assert!(out.fin.text.starts_with("There's no app map yet"));
        assert!(mini.is_none());
    }

    /// "How is fernway-web put together?" with the map built: the map is
    /// offered first and the note says to start there; an answer read from
    /// the code alone goes back to the map before it may be given.
    #[tokio::test]
    async fn offline_how_a_repository_is_put_together_starts_from_the_map() {
        let c = case("map: how a repository is put together");
        let (host, repos) = replay_fixture();
        let store = work_store();
        let steps: Vec<Step> = vec![
            Box::new(|b| {
                assert_eq!(b["tools"][0]["name"], "map_overview", "{}", b["tools"]);
                let first = b["messages"].to_string();
                assert!(first.contains("start from the app map"), "{first}");
                calls(
                    "c",
                    "github__repo_overview",
                    json!({"repo": "northwind/fernway-web"}),
                )
            }),
            Box::new(|_| say("fernway-web is the shopper-facing site [S1].")),
            Box::new(|b| {
                let sent = b["messages"].to_string();
                assert!(sent.contains("the app map"), "{sent}");
                assert!(sent.contains("you didn't look there"), "{sent}");
                calls("m", "map_overview", json!({}))
            }),
            Box::new(|b| {
                // The map's answer is a citable source of its own.
                let r = super::super::chat_agent::testing::last_result(b);
                let id = r
                    .strip_prefix('[')
                    .and_then(|x| x.split_once(']'))
                    .map(|(id, _)| id.to_string())
                    .unwrap_or_default();
                assert!(id.starts_with('S'), "{r}");
                say(&format!("fernway-web is the Fernway website: its product pages send reservations to the reservation service, which charges the card through Stripe [{id}]."))
            }),
        ];
        let model = Scripted::new(steps, vec![]);
        let (out, _, _) = replay_with(&model, &host, &repos, &store, &c, Some(fernway_map())).await;
        assert_eq!(out.calls, ["github__repo_overview", "map_overview"]);
        assert!(out.rechecked && out.fin.grounded);
        assert!(out
            .fin
            .citations
            .iter()
            .any(|x| x.kind == common::app_map::SOURCE_KIND));
    }

    /// Every way of asking about the code is prepared the same way: the map
    /// first, the note, and the map owed once the code is read. A ticket's
    /// status and small talk are prepared as before.
    #[test]
    fn every_way_of_asking_about_the_code_is_prepared_map_first() {
        let (host, repos) = replay_fixture();
        let store = work_store();
        for c in cases().iter().filter(|c| c.name.starts_with("map: ")) {
            let mut tb = ReplayBox::with_map(&host, &repos, &store, Some(fernway_map()));
            let super::Prepared {
                notes, must_look, ..
            } = prepare(&c.question, &history_of(c), &mut tb, &repos);
            assert!(
                common::app_map::is_tool(tb.defs[0]["name"].as_str().unwrap_or("")),
                "{}: {}",
                c.name,
                tb.defs[0]["name"]
            );
            assert!(
                notes.contains(super::super::chat_understand::MAP_FIRST),
                "{}",
                c.name
            );
            let m = must_look.unwrap_or_else(|| panic!("{}", c.name));
            assert!(
                m.tools.iter().all(|t| common::app_map::is_tool(t))
                    && m.if_called.contains(&"github__read_file".to_string()),
                "{}: {m:?}",
                c.name
            );
        }
        for name in ["status: is a ticket merged", "small talk: thanks"] {
            let c = case(name);
            let mut tb = ReplayBox::with_map(&host, &repos, &store, Some(fernway_map()));
            let super::Prepared {
                notes, must_look, ..
            } = prepare(&c.question, &history_of(&c), &mut tb, &repos);
            assert!(
                !common::app_map::is_tool(tb.defs[0]["name"].as_str().unwrap_or("")),
                "{name}"
            );
            assert!(!notes.contains("app map"), "{name}: {notes}");
            assert!(
                must_look.is_none_or(|m| !m.tools.iter().any(|t| common::app_map::is_tool(t))),
                "{name}"
            );
        }
    }

    #[test]
    fn the_judge_reads_five_grades_and_sees_what_chat_read() {
        let v = read_verdict("ok {\"understood\": true, \"answered_first\": false, \"claims_checked\": true, \"length_right\": true, \"tone_right\": true, \"why\": \"led with a list\"}").unwrap();
        assert_eq!(v.0, [true, false, true, true, true]);
        assert_eq!(v.1, "led with a list");
        assert!(read_verdict("{\"understood\": true}").is_none());
        let mut reg = Registry::default();
        add_passages(
            &mut reg,
            &search_knowledge("How can I cancel a reservation?"),
        );
        let b = judge_body(
            "m",
            &case("asked: how to cancel a reservation (from a knowledge page)"),
            "a",
            &reg,
        );
        let text = b["messages"][0]["content"][0]["text"].as_str().unwrap();
        assert!(text.contains("[S1] Reservation policy.pdf"), "{text}");
        assert!(text.contains("What the person wanted"));
    }
}

/// The replay set against the real model, judged once per case. Ignored
/// unless asked for.
#[tokio::test]
#[ignore = "calls the real model: set CHAT_EVAL_API_KEY or CHAT_EVAL_BEDROCK=1 and run with --ignored"]
async fn live_replay_eval() {
    use futures::StreamExt;
    let key = eval_model_access().await;
    let model_id = std::env::var("CHAT_EVAL_MODEL").unwrap_or_else(|_| "claude-sonnet-5-5".into());
    let judge_id = std::env::var("CHAT_EVAL_JUDGE_MODEL").unwrap_or_else(|_| model_id.clone());
    let out_path = std::env::var("CHAT_EVAL_OUT").ok();
    let (meter, _) = common::usage::UsageMeter::memory("TEAM#eval");
    let model = chat_agent::ApiModel {
        http: reqwest::Client::new(),
        api_key: key.clone(),
        meter: meter.clone(),
        model_id: model_id.clone(),
        check_model_id: model_id.clone(),
        kind_of: crate::routes::brain::kind_of_tool,
    };
    let judge = chat_agent::ApiModel {
        http: reqwest::Client::new(),
        api_key: key,
        meter,
        model_id: judge_id.clone(),
        check_model_id: judge_id.clone(),
        kind_of: crate::routes::brain::kind_of_tool,
    };
    let (host, repos) = replay_fixture();
    let store = work_store();
    let all = cases();
    let rows: Vec<Value> = futures::stream::iter(all.iter())
        .map(|c| {
            let (model, judge, host, repos, store) = (&model, &judge, &host, &repos, &store);
            let judge_id = judge_id.clone();
            async move {
                let (out, reg) = replay(model, host, repos, store, c).await;
                // A judge that didn't answer, or answered off the form, is
                // asked again; it never grades the answer as failed.
                let mut verdict = None;
                let mut last = String::from("no reply");
                for attempt in 0..4u64 {
                    if attempt > 0 {
                        tokio::time::sleep(std::time::Duration::from_secs(2 * attempt)).await;
                    }
                    match chat_agent::Model::ask(judge, judge_body(&judge_id, c, &out.fin.text, &reg)).await {
                        Some(r) => match read_verdict(&r) {
                            Some(v) => {
                                verdict = Some(v);
                                break;
                            }
                            None => last = format!("off the form: {}", common::truncate_str(&r, 400)),
                        },
                        None => last = String::from("no reply"),
                    }
                }
                let judged = verdict.is_some();
                let (grades, why) = verdict.unwrap_or(([false; 5], format!("not judged ({last})")));
                println!("\n=== {} ===\nQ: {}\ncalls: {:?}\nA: {}\ngrades: {grades:?} {why}", c.name, c.question, out.calls, out.fin.text);
                json!({
                    "name": c.name, "origin": c.origin, "intent": c.intent,
                    "calls": out.calls, "rechecked": out.rechecked, "answer": out.fin.text,
                    "grades": CRITERIA.iter().zip(grades).map(|(k, g)| (k.to_string(), json!(g))).collect::<serde_json::Map<_, _>>(),
                    "all": grades.iter().all(|g| *g), "why": why, "judged": judged,
                })
            }
        })
        .buffer_unordered(6)
        .collect()
        .await;
    if let Some(p) = out_path {
        let lines: String = rows.iter().map(|r| format!("{r}\n")).collect();
        std::fs::write(&p, lines).expect("write CHAT_EVAL_OUT");
    }
    let n = rows.len() as f64;
    println!("\ncases: {}", rows.len());
    for k in CRITERIA.iter().copied().chain(["all"]) {
        let pass = rows
            .iter()
            .filter(|r| {
                if k == "all" {
                    r["all"] == true
                } else {
                    r["grades"][k] == true
                }
            })
            .count();
        println!(
            "{k}: {pass}/{} ({:.0}%)",
            rows.len(),
            100.0 * pass as f64 / n
        );
    }
}
