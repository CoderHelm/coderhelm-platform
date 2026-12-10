//! How the app map has been used: one record per lookup an agent, Chat or an
//! app made on it, and one per outcome the map caused (a plan sent back, an
//! "Affected elsewhere" section, a breaking change the reviewer raised, a
//! Navigator suggestion). Kept 90 days. The App map page's Usage tab is
//! worked out from these when it is read ([`summarize`]); it reads kept rows
//! only and never the map.
//!
//! Record: `pk` = team, `sk` = `MAPUSE#<at>#<id>`, `ttl`. [`record`] is the
//! one writer: every caller that reads the map goes through it (an
//! architecture test in the worker and the gateway holds them to it).

use std::collections::{BTreeMap, HashMap};

use aws_sdk_dynamodb::types::AttributeValue;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

/// How long a record is kept.
pub const USE_TTL_SECS: i64 = 90 * 24 * 3600;
/// Records one summary reads at most (the newest).
pub const MAX_READ: usize = 5_000;
/// Characters of "what was asked" and "what came back" kept.
pub const TEXT_CHARS: usize = 160;
/// Rows the recent list shows.
pub const RECENT_ROWS: usize = 40;
/// The sort key prefix.
pub const PREFIX: &str = "MAPUSE#";

/// Who made the lookup.
pub mod agent {
    pub const PLANNER: &str = "planner";
    pub const CODER: &str = "coder";
    pub const REVIEWER: &str = "reviewer";
    pub const PLAN_CHAT: &str = "plan_chat";
    pub const FOLLOW_UP: &str = "follow_up";
    pub const CHAT: &str = "chat";
    pub const MCP: &str = "mcp";
    pub const NAVIGATOR: &str = "navigator";
    /// Agents whose uses name a person (only they and admins see who).
    pub fn names_a_person(a: &str) -> bool {
        a == CHAT || a == MCP
    }
    pub fn label(a: &str) -> &'static str {
        match a {
            PLANNER => "Planner",
            CODER => "Coder",
            REVIEWER => "Reviewer",
            PLAN_CHAT => "Plan chat",
            FOLLOW_UP => "Follow-up",
            CHAT => "Chat",
            MCP => "An app through MCP",
            NAVIGATOR => "Navigator",
            _ => "An agent",
        }
    }
}

/// What the map caused (the `what` of an `outcome` record).
pub mod outcome {
    /// A plan went back because it missed something the map showed.
    pub const PLAN_SENT_BACK: &str = "plan_sent_back";
    /// A plan carries an "Affected elsewhere" section; `n` is its places.
    pub const AFFECTED_ELSEWHERE: &str = "affected_elsewhere";
    /// The reviewer raised a breaking change the map showed.
    pub const BREAKING_CHANGE: &str = "breaking_change";
    /// A review of a pull request ran with the map; `n` is the breaking
    /// changes it raised. A later one with `n` of 0 means people acted.
    pub const REVIEW_CHECKED: &str = "review_checked";
    /// Navigator suggested an order from the map.
    pub const NAVIGATOR_SUGGESTED: &str = "navigator_suggested";
    /// The suggestion was accepted.
    pub const NAVIGATOR_ACCEPTED: &str = "navigator_accepted";
    pub const ALL: [&str; 6] = [
        PLAN_SENT_BACK,
        AFFECTED_ELSEWHERE,
        BREAKING_CHANGE,
        REVIEW_CHECKED,
        NAVIGATOR_SUGGESTED,
        NAVIGATOR_ACCEPTED,
    ];
}

/// One use of the map.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct MapUse {
    /// RFC 3339.
    pub at: String,
    /// "lookup" or "outcome".
    pub kind: String,
    /// [`agent`].
    pub agent: String,
    /// The person, for Chat and MCP (an email).
    #[serde(default)]
    pub person: String,
    #[serde(default)]
    pub run_id: String,
    /// `owner/name`.
    #[serde(default)]
    pub repo: String,
    #[serde(default)]
    pub pr: u64,
    /// A ticket id such as CPM-123 or an issue as `#12`.
    #[serde(default)]
    pub ticket: String,
    /// The Chat thread, to link to (its asker only).
    #[serde(default)]
    pub chat_id: String,
    /// A lookup: overview, find, part, screen, file, flow, impact. An
    /// outcome: [`outcome`].
    pub what: String,
    /// What was asked: the file, endpoint, journey or words.
    #[serde(default)]
    pub asked: String,
    /// What came back, in words ("3 callers in web and mobile").
    #[serde(default)]
    pub found: String,
    /// How many (callers, places, findings).
    #[serde(default)]
    pub n: u32,
    /// Part ids the lookup touched, for the most-looked-up lists.
    #[serde(default)]
    pub parts: Vec<String>,
}

impl MapUse {
    pub fn lookup(agent: &str, tool: &str, input: &Value, result: &str, at: &str) -> MapUse {
        let (found, n, parts) = found_of(tool, result);
        MapUse {
            at: at.to_string(),
            kind: "lookup".into(),
            agent: agent.to_string(),
            what: lookup_name(tool).to_string(),
            asked: asked_of(tool, input),
            found,
            n,
            parts,
            ..Default::default()
        }
    }

    pub fn outcome(agent: &str, what: &str, n: u32, found: &str, at: &str) -> MapUse {
        MapUse {
            at: at.to_string(),
            kind: "outcome".into(),
            agent: agent.to_string(),
            what: what.to_string(),
            n,
            found: crate::truncate_str(found, TEXT_CHARS).to_string(),
            ..Default::default()
        }
    }

    /// Where the use happened.
    pub fn at_work(mut self, run_id: &str, repo: &str, pr: u64, ticket: &str) -> MapUse {
        self.run_id = run_id.to_string();
        self.repo = repo.to_string();
        self.pr = pr;
        self.ticket = ticket.to_string();
        self
    }

    pub fn by(mut self, person: &str, chat_id: &str) -> MapUse {
        self.person = person.to_string();
        self.chat_id = chat_id.to_string();
        self
    }

    pub fn asking(mut self, asked: &str) -> MapUse {
        self.asked = crate::truncate_str(asked, TEXT_CHARS).to_string();
        self
    }
}

/// The lookup's short name: `map_impact` is "impact".
pub fn lookup_name(tool: &str) -> &str {
    tool.strip_prefix("map_").unwrap_or(tool)
}

/// What a lookup asked about: the file, endpoint, journey or words.
pub fn asked_of(tool: &str, input: &Value) -> String {
    let key = match tool {
        "map_find" => "query",
        "map_part" => "id",
        "map_screen" => "screen",
        "map_file" => "path",
        "map_flow" => "journey",
        "map_impact" => "target",
        _ => return String::new(),
    };
    crate::truncate_str(input[key].as_str().unwrap_or("").trim(), TEXT_CHARS).to_string()
}

fn count(v: &Value, k: &str) -> usize {
    v[k].as_array().map(|a| a.len()).unwrap_or(0)
}

fn plural(n: usize, one: &str, many: &str) -> String {
    format!("{n} {}", if n == 1 { one } else { many })
}

fn join_words(items: &[String]) -> String {
    match items {
        [] => String::new(),
        [a] => a.clone(),
        [a, b] => format!("{a} and {b}"),
        [rest @ .., last] => format!("{} and {last}", rest.join(", ")),
    }
}

/// What came back, from a lookup's text: (words, count, part ids touched).
pub fn found_of(tool: &str, result: &str) -> (String, u32, Vec<String>) {
    let v: Value =
        serde_json::from_str(result.trim_start_matches(|c| c != '{')).unwrap_or(Value::Null);
    if v.is_null() {
        return (String::new(), 0, Vec::new());
    }
    if v.get("error").is_some() {
        return ("Nothing on the map".into(), 0, Vec::new());
    }
    match tool {
        "map_overview" => {
            let n = count(&v, "parts");
            (
                format!(
                    "{}, {}",
                    plural(n, "part", "parts"),
                    plural(count(&v, "journeys"), "journey", "journeys")
                ),
                n as u32,
                Vec::new(),
            )
        }
        "map_find" => {
            let n = count(&v, "parts")
                + count(&v, "files")
                + count(&v, "endpoints")
                + count(&v, "screens")
                + count(&v, "journeys");
            (plural(n, "match", "matches"), n as u32, Vec::new())
        }
        "map_impact" => {
            let callers = v["callers_elsewhere"]
                .as_array()
                .cloned()
                .unwrap_or_default();
            let mut repos: Vec<String> = Vec::new();
            for c in &callers {
                if let Some(r) = c["repo"].as_str() {
                    let short = r.rsplit('/').next().unwrap_or(r).to_string();
                    if !repos.contains(&short) {
                        repos.push(short);
                    }
                }
            }
            let mut bits: Vec<String> = Vec::new();
            if !callers.is_empty() {
                bits.push(format!(
                    "{}{}",
                    plural(callers.len(), "caller", "callers"),
                    if repos.is_empty() {
                        String::new()
                    } else {
                        format!(" in {}", join_words(&repos))
                    }
                ));
            }
            let journeys: Vec<String> = v["journeys"]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(|j| j["title"].as_str().map(str::to_string))
                .collect();
            if let Some(j) = journeys.first() {
                bits.push(format!(
                    "the journey {j}{}",
                    if journeys.len() > 1 {
                        format!(" and {} more", journeys.len() - 1)
                    } else {
                        String::new()
                    }
                ));
            }
            let screens = count(&v, "screens");
            if screens > 0 {
                bits.push(plural(screens, "screen", "screens"));
            }
            let n = callers.len() + screens + journeys.len();
            if bits.is_empty() {
                ("nothing elsewhere".into(), 0, Vec::new())
            } else {
                (bits.join(", "), n as u32, Vec::new())
            }
        }
        "map_flow" => {
            let steps = count(&v, "steps");
            (plural(steps, "step", "steps"), steps as u32, Vec::new())
        }
        "map_part" => {
            let label = v["label"]
                .as_str()
                .or(v["part"]["label"].as_str())
                .unwrap_or("a part");
            let id = v["id"]
                .as_str()
                .or(v["part"]["id"].as_str())
                .map(str::to_string);
            (format!("the part {label}"), 1, id.into_iter().collect())
        }
        "map_screen" => {
            let name = v["name"]
                .as_str()
                .or(v["screen"]["name"].as_str())
                .unwrap_or("a screen");
            (format!("the screen {name}"), 1, Vec::new())
        }
        "map_file" => {
            let part = v["part"].as_str().or(v["part"]["label"].as_str());
            (
                match part {
                    Some(p) => format!("a file in {p}"),
                    None => "the file".into(),
                },
                1,
                part.map(str::to_string).into_iter().collect(),
            )
        }
        _ => (String::new(), 0, Vec::new()),
    }
}

/// The records of one use.
pub fn records(team: &str, ev: &MapUse, id: &str) -> HashMap<String, AttributeValue> {
    let at = chrono::DateTime::parse_from_rfc3339(&ev.at)
        .map(|t| t.timestamp())
        .unwrap_or(0);
    HashMap::from([
        ("pk".into(), AttributeValue::S(team.to_string())),
        (
            "sk".into(),
            AttributeValue::S(format!("{PREFIX}{}#{id}", ev.at)),
        ),
        (
            "data".into(),
            AttributeValue::S(serde_json::to_string(ev).unwrap_or_default()),
        ),
        (
            "ttl".into(),
            AttributeValue::N((at + USE_TTL_SECS).to_string()),
        ),
    ])
}

fn rand_id() -> u32 {
    use std::time::{SystemTime, UNIX_EPOCH};
    let n = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.subsec_nanos())
        .unwrap_or(0);
    n ^ std::process::id().rotate_left(16)
}

/// Keeps one use of the map. The one writer: every lookup and every outcome
/// goes through here. Never fails the work: a lost record is logged.
pub async fn record(dynamo: &aws_sdk_dynamodb::Client, table: &str, team: &str, ev: MapUse) {
    let mut ev = ev;
    if ev.at.is_empty() {
        ev.at = chrono::Utc::now().to_rfc3339();
    }
    let id = format!("{:08x}", rand_id());
    if let Err(e) = dynamo
        .put_item()
        .table_name(table)
        .set_item(Some(records(team, &ev, &id)))
        .send()
        .await
    {
        tracing::warn!(error = %e, "App map use not recorded");
    }
}

/// [`record`] without waiting for it: a lookup never waits on its record.
pub fn record_in_background(
    dynamo: &aws_sdk_dynamodb::Client,
    table: &str,
    team: &str,
    ev: MapUse,
) {
    let (d, t, team) = (dynamo.clone(), table.to_string(), team.to_string());
    tokio::spawn(async move { record(&d, &t, &team, ev).await });
}

/// A team's newest records, newest first, at most [`MAX_READ`].
pub async fn read(
    dynamo: &aws_sdk_dynamodb::Client,
    table: &str,
    team: &str,
) -> Result<Vec<MapUse>, String> {
    let mut out = Vec::new();
    let mut start = None;
    loop {
        let r = dynamo
            .query()
            .table_name(table)
            .key_condition_expression("pk = :pk AND begins_with(sk, :p)")
            .expression_attribute_values(":pk", AttributeValue::S(team.to_string()))
            .expression_attribute_values(":p", AttributeValue::S(PREFIX.to_string()))
            .scan_index_forward(false)
            .set_exclusive_start_key(start.take())
            .send()
            .await
            .map_err(|e| format!("app map use: {e}"))?;
        out.extend(
            r.items()
                .iter()
                .filter_map(crate::knowledge::read_data::<MapUse>),
        );
        match r.last_evaluated_key() {
            Some(k) if out.len() < MAX_READ => start = Some(k.clone()),
            _ => break,
        }
    }
    out.truncate(MAX_READ);
    Ok(out)
}

fn secs(at: &str) -> i64 {
    chrono::DateTime::parse_from_rfc3339(at)
        .map(|t| t.timestamp())
        .unwrap_or(0)
}

/// The page's link for where a use happened: the run, else the pull
/// request, else the person's own Chat thread.
pub fn href_of(e: &MapUse, me: &str) -> Option<String> {
    if !e.run_id.is_empty() {
        return Some(format!("/runs/detail?id={}", e.run_id));
    }
    if e.pr > 0 && !e.repo.is_empty() {
        return Some(format!("https://github.com/{}/pull/{}", e.repo, e.pr));
    }
    if !e.chat_id.is_empty() && e.person.eq_ignore_ascii_case(me) {
        return Some(format!("/chat?thread={}", e.chat_id));
    }
    None
}

/// What a row says, in plain words.
pub fn sentence(e: &MapUse) -> String {
    let who = agent::label(&e.agent);
    let ticket = if !e.ticket.is_empty() {
        e.ticket.clone()
    } else if e.pr > 0 {
        format!("#{}", e.pr)
    } else {
        String::new()
    };
    let for_work = if ticket.is_empty() {
        String::new()
    } else {
        format!(" before working on {ticket}")
    };
    if e.kind == "outcome" {
        return match e.what.as_str() {
            outcome::PLAN_SENT_BACK => format!(
                "{who} sent a plan back{}: the map showed it reaches {}.",
                if ticket.is_empty() {
                    String::new()
                } else {
                    format!(" for {ticket}")
                },
                if e.found.is_empty() {
                    "places the plan left out"
                } else {
                    &e.found
                }
            ),
            outcome::AFFECTED_ELSEWHERE => format!(
                "The plan{} lists {} elsewhere.",
                if ticket.is_empty() {
                    String::new()
                } else {
                    format!(" for {ticket}")
                },
                plural(e.n as usize, "place", "places")
            ),
            outcome::BREAKING_CHANGE => format!(
                "{who} raised a breaking change{}: {}.",
                if ticket.is_empty() {
                    String::new()
                } else {
                    format!(" on {ticket}")
                },
                if e.found.is_empty() {
                    "other repositories call what this changes"
                } else {
                    &e.found
                }
            ),
            outcome::NAVIGATOR_SUGGESTED => format!(
                "Navigator suggested an order from the map{}.",
                if e.found.is_empty() {
                    String::new()
                } else {
                    format!(": {}", e.found)
                }
            ),
            outcome::NAVIGATOR_ACCEPTED => "A Navigator order from the map was accepted.".into(),
            _ => format!("{who}: {}.", e.what.replace('_', " ")),
        };
    }
    let found = if e.found.is_empty() {
        String::new()
    } else {
        format!(": {}", e.found)
    };
    let asked = if e.asked.is_empty() {
        String::new()
    } else {
        format!(" {}", e.asked)
    };
    let head = match e.what.as_str() {
        "impact" => format!("{who} checked who calls{asked}{for_work}"),
        "find" => format!("{who} searched the map for{asked}{for_work}"),
        "overview" => format!("{who} read the map overview{for_work}"),
        "part" => format!("{who} opened the part{asked}{for_work}"),
        "file" => format!("{who} opened{asked}{for_work}"),
        "screen" => format!("{who} followed the screen{asked}{for_work}"),
        "flow" => format!("{who} walked through the journey{asked}{for_work}"),
        other => format!("{who} looked up {other}{for_work}"),
    };
    format!("{head}{found}.")
}

fn top(counts: BTreeMap<String, u32>, limit: usize) -> Vec<Value> {
    let mut v: Vec<(String, u32)> = counts.into_iter().collect();
    v.sort_by(|a, b| b.1.cmp(&a.1).then(a.0.cmp(&b.0)));
    v.into_iter()
        .take(limit)
        .map(|(name, n)| json!({ "name": name, "n": n }))
        .collect()
}

/// The page's Usage tab from the kept records: lookups in 7 and 30 days by
/// agent, the outcomes, the most looked-up parts, files and journeys (30
/// days), and the recent uses. Chat and MCP uses name the person only to
/// them (`me`) and to admins.
pub fn summarize(evs: &[MapUse], now: i64, me: &str, admin: bool) -> Value {
    let day = 86_400;
    let ago = |e: &MapUse| now - secs(&e.at);
    let lookups: Vec<&MapUse> = evs.iter().filter(|e| e.kind == "lookup").collect();
    let by_agent = |days: i64| -> BTreeMap<String, u32> {
        let mut m = BTreeMap::new();
        for e in lookups.iter().filter(|e| ago(e) < days * day) {
            *m.entry(e.agent.clone()).or_default() += 1;
        }
        m
    };
    let (week, month) = (by_agent(7), by_agent(30));
    let outcomes = |days: i64| -> Value {
        let mut m: BTreeMap<&str, u32> = BTreeMap::new();
        for name in outcome::ALL {
            m.insert(name, 0);
        }
        for e in evs
            .iter()
            .filter(|e| e.kind == "outcome" && ago(e) < days * day)
        {
            if let Some(k) = outcome::ALL.iter().find(|k| **k == e.what) {
                *m.entry(k).or_default() += 1;
            }
        }
        // A review that raised nothing counts for no outcome of its own.
        m.remove(outcome::REVIEW_CHECKED);
        json!(m)
    };
    // Breaking changes people acted on: a later review of the same pull
    // request raised none.
    let mut acted = 0u32;
    let mut open = 0u32;
    for b in evs
        .iter()
        .filter(|e| e.kind == "outcome" && e.what == outcome::BREAKING_CHANGE && ago(e) < 30 * day)
    {
        let cleared = evs.iter().any(|r| {
            r.kind == "outcome"
                && r.what == outcome::REVIEW_CHECKED
                && r.n == 0
                && r.pr == b.pr
                && r.repo == b.repo
                && r.at > b.at
        });
        if cleared {
            acted += 1;
        } else {
            open += 1;
        }
    }
    let accepted = evs
        .iter()
        .filter(|e| {
            e.kind == "outcome" && e.what == outcome::NAVIGATOR_ACCEPTED && ago(e) < 30 * day
        })
        .count();
    let suggested = evs
        .iter()
        .filter(|e| {
            e.kind == "outcome" && e.what == outcome::NAVIGATOR_SUGGESTED && ago(e) < 30 * day
        })
        .count();
    // The most looked-up, 30 days.
    let (mut parts, mut files, mut journeys): (
        BTreeMap<String, u32>,
        BTreeMap<String, u32>,
        BTreeMap<String, u32>,
    ) = Default::default();
    for e in lookups.iter().filter(|e| ago(e) < 30 * day) {
        for p in &e.parts {
            *parts.entry(p.clone()).or_default() += 1;
        }
        let asked = e.asked.trim();
        if asked.is_empty() {
            continue;
        }
        match e.what.as_str() {
            "file" => *files.entry(asked.to_string()).or_default() += 1,
            "impact" if asked.contains('/') && !asked.contains(' ') => {
                *files.entry(asked.to_string()).or_default() += 1
            }
            "impact" => *files.entry(asked.to_string()).or_default() += 1,
            "flow" => *journeys.entry(asked.to_string()).or_default() += 1,
            "part" => *parts.entry(asked.to_string()).or_default() += 1,
            _ => {}
        }
    }
    let recent: Vec<Value> = evs
        .iter()
        .filter(|e| e.what != outcome::REVIEW_CHECKED)
        .take(RECENT_ROWS)
        .map(|e| {
            let mine = e.person.eq_ignore_ascii_case(me);
            let may_see_person = admin || mine;
            let person_row = agent::names_a_person(&e.agent);
            json!({
                "at": e.at,
                "agent": e.agent,
                "kind": e.kind,
                "what": e.what,
                "text": sentence(e),
                "who": if person_row && may_see_person { e.person.clone() } else { String::new() },
                "href": if person_row && !may_see_person { None } else { href_of(e, me) },
                "work": if e.ticket.is_empty() && e.pr == 0 { String::new() } else if !e.ticket.is_empty() { e.ticket.clone() } else { format!("#{}", e.pr) },
            })
        })
        .collect();
    json!({
        "week": week,
        "month": month,
        "week_total": week.values().sum::<u32>(),
        "month_total": month.values().sum::<u32>(),
        "outcomes_week": outcomes(7),
        "outcomes_month": outcomes(30),
        "breaking_acted_on": acted,
        "breaking_open": open,
        "navigator_suggested": suggested,
        "navigator_accepted": accepted,
        "top_parts": top(parts, 8),
        "top_files": top(files, 8),
        "top_journeys": top(journeys, 8),
        "recent": recent,
        "empty": evs.is_empty(),
        "kept_days": USE_TTL_SECS / day,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    const NOW: i64 = 1_800_000_000;
    const DAY: i64 = 86_400;

    fn at(ago: i64) -> String {
        chrono::DateTime::from_timestamp(NOW - ago, 0)
            .unwrap()
            .to_rfc3339()
    }

    fn impact_text() -> String {
        json!({
            "target": "api/orders",
            "callers_elsewhere": [
                {"from": "web/cart.ts", "repo": "acme/web", "at": "web/cart.ts:10"},
                {"from": "web/pay.ts", "repo": "acme/web", "at": "web/pay.ts:4"},
                {"from": "m/o.ts", "repo": "acme/mobile", "at": "m/o.ts:9"}
            ],
            "journeys": [{"title": "Checkout"}], "screens": []
        })
        .to_string()
    }

    #[test]
    fn a_lookup_becomes_a_record_that_says_what_was_asked_and_found() {
        let ev = MapUse::lookup(
            agent::PLANNER,
            "map_impact",
            &json!({"target": "api/orders"}),
            &impact_text(),
            &at(0),
        )
        .at_work("run1", "acme/api", 0, "CPM-123");
        assert_eq!(ev.what, "impact");
        assert_eq!(ev.asked, "api/orders");
        assert_eq!(ev.n, 4);
        assert!(
            ev.found.starts_with("3 callers in web and mobile"),
            "{}",
            ev.found
        );
        assert_eq!(
            sentence(&ev),
            "Planner checked who calls api/orders before working on CPM-123: 3 callers in web and mobile, the journey Checkout."
        );
        let rec = records("t", &ev, "ab");
        assert!(rec["sk"].as_s().unwrap().starts_with(PREFIX));
        assert_eq!(
            rec["ttl"].as_n().unwrap(),
            &(NOW + USE_TTL_SECS).to_string()
        );
        let miss = MapUse::lookup(
            agent::CODER,
            "map_file",
            &json!({"path": "x.ts"}),
            "{\"error\":\"no\"}",
            &at(0),
        );
        assert_eq!(miss.found, "Nothing on the map");
        assert_eq!(lookup_name("map_flow"), "flow");
    }

    #[test]
    fn the_summary_counts_by_agent_and_window_and_ranks_what_is_looked_up() {
        let l = |a: &str, tool: &str, input: Value, ago: i64| {
            MapUse::lookup(a, tool, &input, &impact_text(), &at(ago))
        };
        let evs = vec![
            l(
                agent::PLANNER,
                "map_impact",
                json!({"target": "api/orders"}),
                3600,
            ),
            l(
                agent::PLANNER,
                "map_impact",
                json!({"target": "api/orders"}),
                DAY,
            ),
            l(
                agent::REVIEWER,
                "map_flow",
                json!({"journey": "Checkout"}),
                2 * DAY,
            ),
            l(
                agent::CODER,
                "map_file",
                json!({"path": "api/cart.ts"}),
                10 * DAY,
            ),
            l(agent::CHAT, "map_overview", json!({}), 40 * DAY),
        ];
        let s = summarize(&evs, NOW, "ada@x.com", false);
        assert_eq!(s["week"]["planner"], 2);
        assert_eq!(s["week_total"], 3);
        assert_eq!(s["month_total"], 4);
        assert_eq!(s["top_files"][0]["name"], "api/orders");
        assert_eq!(s["top_files"][0]["n"], 2);
        assert_eq!(s["top_journeys"][0]["name"], "Checkout");
        assert_eq!(s["empty"], false);
        assert_eq!(summarize(&[], NOW, "a", true)["empty"], true);
    }

    #[test]
    fn outcomes_count_and_a_breaking_change_is_acted_on_when_a_later_review_raises_none() {
        let mut b = MapUse::outcome(
            agent::REVIEWER,
            outcome::BREAKING_CHANGE,
            1,
            "GET /orders is called from web/cart.ts:10",
            &at(2 * DAY),
        );
        b.pr = 7;
        b.repo = "acme/api".into();
        let mut clean = MapUse::outcome(agent::REVIEWER, outcome::REVIEW_CHECKED, 0, "", &at(DAY));
        clean.pr = 7;
        clean.repo = "acme/api".into();
        let mut other = b.clone();
        other.pr = 8;
        let evs = vec![
            clean,
            MapUse::outcome(
                agent::PLANNER,
                outcome::PLAN_SENT_BACK,
                1,
                "web and mobile",
                &at(3 * DAY),
            ),
            MapUse::outcome(
                agent::PLANNER,
                outcome::AFFECTED_ELSEWHERE,
                4,
                "",
                &at(3 * DAY),
            ),
            MapUse::outcome(
                agent::NAVIGATOR,
                outcome::NAVIGATOR_SUGGESTED,
                2,
                "",
                &at(3 * DAY),
            ),
            MapUse::outcome(
                agent::NAVIGATOR,
                outcome::NAVIGATOR_ACCEPTED,
                1,
                "",
                &at(3 * DAY),
            ),
            b,
            other,
        ];
        let s = summarize(&evs, NOW, "x", false);
        assert_eq!(s["outcomes_week"]["plan_sent_back"], 1);
        assert_eq!(s["outcomes_week"]["breaking_change"], 2);
        assert_eq!(s["breaking_acted_on"], 1);
        assert_eq!(s["breaking_open"], 1);
        assert_eq!(s["navigator_accepted"], 1);
        assert!(s["outcomes_week"].get("review_checked").is_none());
        let rows: Vec<String> = s["recent"]
            .as_array()
            .unwrap()
            .iter()
            .map(|r| r["text"].as_str().unwrap().to_string())
            .collect();
        assert!(rows.iter().any(|t| t.contains("lists 4 places elsewhere")));
        assert!(rows.iter().all(|t| !t.contains("review checked")));
    }

    #[test]
    fn chat_and_mcp_name_the_person_only_to_them_and_to_admins() {
        let chat = MapUse::lookup(agent::CHAT, "map_overview", &json!({}), "{}", &at(10))
            .by("ada@x.com", "th1");
        let run = MapUse::lookup(agent::CODER, "map_overview", &json!({}), "{}", &at(20))
            .at_work("run9", "acme/api", 0, "CPM-1");
        let evs = vec![chat, run];
        let for_ada = summarize(&evs, NOW, "ada@x.com", false);
        assert_eq!(for_ada["recent"][0]["who"], "ada@x.com");
        assert_eq!(for_ada["recent"][0]["href"], "/chat?thread=th1");
        let for_ben = summarize(&evs, NOW, "ben@x.com", false);
        assert_eq!(for_ben["recent"][0]["who"], "");
        assert!(for_ben["recent"][0]["href"].is_null());
        assert_eq!(for_ben["recent"][1]["href"], "/runs/detail?id=run9");
        let admin = summarize(&evs, NOW, "cy@x.com", true);
        assert_eq!(admin["recent"][0]["who"], "ada@x.com");
        assert!(!for_ben.to_string().contains("ada@x.com"));
    }
}
