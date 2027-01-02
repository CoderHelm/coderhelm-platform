//! For you by whose turn it is: the one thing to do next and why it is
//! first, then what else is yours now, what waits on someone else, and what
//! CoderHelm has, with the sections folded below them summarized.
//!
//! This is the one place that orders and groups a person's page. The page
//! (`GET /api/foryou`), the side menu's number and the `for_you` tool of the
//! MCP server all read it, so an app asking "what should I do next" gets the
//! answer the page shows.
//!
//! Rules:
//! - Ranking: a broken main or deploy stops everyone, so it is first; then
//!   what CoderHelm has stopped on until you answer; then your own pull
//!   requests sent back to you; then reviews, oldest first; then a security
//!   finding to decide. A draft waits on nobody: it comes after everything
//!   that does.
//! - Each thing shows once. A row that is yours is never repeated under
//!   Waiting on others or With CoderHelm.
//! - Copies of one ask or finding (same kind and title) are one row.
//! - Past [`BUNDLE_OVER`] security findings they are one row that opens
//!   Security, counted once.
//! - A row idle for over [`STALE_DAYS`] is folded away, never counted.
//! - The sentence under the title names only the counts that aren't zero.

use std::collections::{HashMap, HashSet};

use serde_json::{json, Value};

/// Past this many days without a move, a row is old, probably abandoned.
pub const STALE_DAYS: i64 = 30;
/// Past this many of one kind, findings are one row.
pub const BUNDLE_OVER: usize = 2;

const DAY_MS: i64 = 86_400_000;

pub fn group_title(id: &str) -> &'static str {
    match id {
        "answer" => "Answer CoderHelm",
        "unblock" => "Get things moving again",
        "fix" => "Finish your pull requests",
        "reviews" => "Review for others",
        _ => "Decide on a security finding",
    }
}

/// Kinds only a team admin is sent; shown only when the item says so.
const ADMIN_KINDS: [&str; 2] = ["update_held", "merge_blocked"];
/// A broken main or deploy holds up everyone, not just you.
const BROKEN_KINDS: [&str; 3] = ["main_red", "deploy_failed", "change_worse"];

fn s<'a>(v: &'a Value, k: &str) -> &'a str {
    v[k].as_str().unwrap_or("")
}

fn list(v: &Value) -> Vec<Value> {
    v.as_array().cloned().unwrap_or_default()
}

/// Milliseconds since the epoch of an ISO time; `None` when it isn't one.
fn ms(t: &str) -> Option<i64> {
    if t.is_empty() {
        return None;
    }
    chrono::DateTime::parse_from_rfc3339(t)
        .map(|d| d.timestamp_millis())
        .ok()
        .or_else(|| {
            chrono::NaiveDateTime::parse_from_str(t, "%Y-%m-%dT%H:%M:%S%.f")
                .ok()
                .map(|d| d.and_utc().timestamp_millis())
        })
        .or_else(|| {
            chrono::NaiveDate::parse_from_str(t, "%Y-%m-%d")
                .ok()
                .and_then(|d| d.and_hms_opt(0, 0, 0))
                .map(|d| d.and_utc().timestamp_millis())
        })
}

fn is_stale(since: &str, now: i64) -> bool {
    ms(since).is_some_and(|t| now - t > STALE_DAYS * DAY_MS)
}

fn is_security(i: &Value) -> bool {
    s(i, "kind").starts_with("security")
}

fn pr_id(pr: &Value) -> Option<String> {
    let repo = pr["repo"].as_str()?;
    let n = match &pr["number"] {
        Value::Number(n) => n.to_string(),
        Value::String(x) => x.clone(),
        _ => return None,
    };
    Some(format!("{repo}#{n}"))
}

/// One row: the item, and the copies of it one answer covers.
#[derive(Debug, Clone)]
struct Move {
    item: Value,
    more: Vec<Value>,
}

impl Move {
    fn single(item: Value) -> Self {
        Move {
            item,
            more: Vec::new(),
        }
    }
    fn size(&self) -> usize {
        1 + self.more.len()
    }
    fn json(&self) -> Value {
        json!({ "item": self.item, "more": self.more })
    }
}

/// Rows that are copies of one thing (same kind and title): the first stands for them.
fn alike(items: Vec<Value>) -> Vec<Move> {
    let mut out: Vec<Move> = Vec::new();
    let mut by_title: HashMap<String, usize> = HashMap::new();
    for i in items {
        let title = match i["title"].as_str() {
            Some(t) => t.trim().to_lowercase(),
            None => s(&i, "key").to_string(),
        };
        let k = format!("{}|{title}", s(&i, "kind"));
        match by_title.get(&k) {
            Some(&at) => out[at].more.push(i),
            None => {
                by_title.insert(k, out.len());
                out.push(Move::single(i));
            }
        }
    }
    out
}

/// Oldest first; a row with no date goes last and keeps its place among the others.
fn oldest_first(a: &Value, b: &Value) -> std::cmp::Ordering {
    let at = ms(s(a, "since")).unwrap_or(i64::MAX);
    let bt = ms(s(b, "since")).unwrap_or(i64::MAX);
    at.cmp(&bt)
}

/// A run CoderHelm paused until you answer is always your move. Who to ask
/// and who owns a run are decided separately, so one can be paused on you
/// with no row of its own: it gets one here. A snoozed one stays snoozed.
fn paused_runs(page: &Value) -> Vec<Value> {
    let needs = &page["needs"];
    let listed: HashSet<String> = ["fix", "returned", "asks"]
        .iter()
        .flat_map(|k| list(&needs[*k]))
        .filter_map(|i| i["run_id"].as_str().map(str::to_string))
        .collect();
    let snoozed: HashSet<String> = list(&page["later"])
        .iter()
        .map(|l| s(l, "key").to_string())
        .collect();
    list(&page["working"])
        .into_iter()
        .filter(|w| {
            let id = s(w, "run_id");
            w["waiting_on_you"].as_bool() == Some(true)
                && !listed.contains(id)
                && !snoozed.contains(&format!("run:{id}"))
        })
        .map(|w| {
            let id = s(&w, "run_id");
            let place: Vec<&str> = [s(&w, "ticket"), s(&w, "repo")]
                .into_iter()
                .filter(|x| !x.is_empty())
                .collect();
            json!({
                "key": format!("run:{id}"),
                "group": "asks",
                "kind": "wait",
                "label": "Paused",
                "where": place.join(" \u{b7} "),
                "title": w["title"],
                "why": "CoderHelm has paused this run until you answer.",
                "since": null,
                "who": null,
                "by_coderhelm": true,
                "action": { "label": "Answer", "href": format!("/foryou/answer?run={}", urlencoding::encode(id)) },
                "href": w["href"],
                "run_id": id,
                "ticket": w["ticket"],
            })
        })
        .collect()
}

/// The `code` of a run that ended on a change somebody makes outside the
/// code: it asks nothing.
const OUTSIDE_CHANGE: &str = common::run_status::NEEDS_OUTSIDE_CHANGE;

/// Why the first thing is first.
pub fn reason_for(group: &str, item: &Value) -> &'static str {
    let kind = s(item, "kind");
    if BROKEN_KINDS.contains(&kind) {
        return "First because it holds up everyone";
    }
    // A pull request by what its standing waits on, in its words.
    if group != "reviews" {
        if let Some(why) = common::merge_standing::first_because(s(item, "code")) {
            return why;
        }
    }
    match group {
        // Only a question, a paused run or a call to allow is answered.
        "answer" => match kind {
            "question" | "approval" | "wait" if s(item, "code") != OUTSIDE_CHANGE => {
                "First because CoderHelm has stopped until you answer"
            }
            "plan" => "First because the plan waits for you",
            _ => "First because it can't go on without you",
        },
        "unblock" => "First because work has stopped on it",
        _ if kind == "draft" => "First because nothing else is waiting on you",
        "fix" => "First because it is your own work and it waits on you",
        "reviews" => "First because it has waited on you the longest",
        _ => "First because nothing else is waiting on you",
    }
}

/// Each thing in one place only: by its key and by its pull request.
#[derive(Default)]
struct Once(HashSet<String>);

impl Once {
    fn first(&mut self, i: &Value) -> bool {
        let mut ids = vec![s(i, "key").to_string()];
        if let Some(p) = pr_id(&i["pr"]) {
            ids.push(format!("pr:{p}"));
        }
        ids.retain(|x| !x.is_empty());
        if ids.iter().any(|x| self.0.contains(x)) {
            return false;
        }
        self.0.extend(ids);
        true
    }
}

/// The ranked rows, before they are grouped by whose turn it is.
struct Moves {
    next: Option<(Move, &'static str, &'static str)>,
    groups: Vec<(&'static str, Vec<Move>)>,
    suggested: Vec<Value>,
    stale: Vec<Value>,
    waiting: Vec<Value>,
}

fn arrange_moves(page: &Value, now: i64) -> Moves {
    let needs = &page["needs"];
    let mut once = Once::default();
    let mut pick = |l: Vec<Value>| -> Vec<Value> {
        l.into_iter()
            .filter(|i| !ADMIN_KINDS.contains(&s(i, "kind")) || i["admin"].as_bool() == Some(true))
            .filter(|i| once.first(i))
            .collect()
    };
    let fix = pick(list(&needs["fix"]));
    let reviews = pick(list(&needs["reviews"]));
    let suggested = pick(list(&needs["suggested_reviews"]));
    let returned = pick(list(&needs["returned"]));
    let mut asks_in = list(&needs["asks"]);
    asks_in.extend(paused_runs(page));
    let asks = pick(asks_in);
    let waiting: Vec<Value> = list(&page["waiting"])
        .into_iter()
        .filter(|w| once.first(w))
        .collect();

    let mut stale: Vec<Value> = Vec::new();
    let mut fresh = |l: Vec<Value>| -> Vec<Value> {
        l.into_iter()
            .filter(|i| {
                let old = is_stale(s(i, "since"), now);
                if old {
                    stale.push(i.clone());
                }
                !old
            })
            .collect()
    };
    let answer = alike(fresh(
        asks.iter().filter(|i| !is_security(i)).cloned().collect(),
    ));
    let unblock: Vec<Move> = fresh(fix.iter().filter(|i| !is_security(i)).cloned().collect())
        .into_iter()
        .map(Move::single)
        .collect();
    let mut own = fresh(returned);
    own.sort_by_key(|i| s(i, "kind") == "draft");
    let mut rev = fresh(reviews);
    rev.sort_by(oldest_first);
    let sec = alike(fresh(
        fix.iter()
            .chain(asks.iter())
            .filter(|i| is_security(i))
            .cloned()
            .collect(),
    ));
    let mut rows: Vec<(&'static str, Vec<Move>)> = vec![
        ("answer", answer),
        ("unblock", unblock),
        ("fix", own.into_iter().map(Move::single).collect()),
        ("reviews", rev.into_iter().map(Move::single).collect()),
        ("security", sec),
    ];

    let broken = rows[1]
        .1
        .iter()
        .position(|m| BROKEN_KINDS.contains(&s(&m.item, "kind")));
    let at = match broken {
        Some(at) => Some((1, at)),
        None => rows
            .iter()
            .position(|(_, r)| r.iter().any(|m| s(&m.item, "kind") != "draft"))
            .or_else(|| rows.iter().position(|(_, r)| !r.is_empty()))
            .map(|g| (g, 0)),
    };
    let next = at.map(|(g, i)| {
        let m = rows[g].1.remove(i);
        let group = rows[g].0;
        let why = reason_for(group, &m.item);
        (m, group, why)
    });
    Moves {
        next,
        groups: rows.into_iter().filter(|(_, r)| !r.is_empty()).collect(),
        suggested,
        stale,
        waiting,
    }
}

/// "7 working days left", today included; "" when the end isn't known.
fn days_left_words(end: &str, now: i64) -> String {
    let Some(b) = ms(end) else {
        return String::new();
    };
    if now >= b {
        return "ended".into();
    }
    use chrono::{Datelike, Duration, Weekday};
    let day = |t: i64| {
        chrono::DateTime::from_timestamp_millis(t)
            .map(|d| d.date_naive())
            .unwrap_or_default()
    };
    let (mut d, last) = (day(now), day(b - 1));
    let mut n = 0;
    // Wild dates stop at two years.
    for _ in 0..730 {
        if d > last {
            break;
        }
        if !matches!(d.weekday(), Weekday::Sat | Weekday::Sun) {
            n += 1;
        }
        d += Duration::days(1);
    }
    match n {
        0 => "no working days left".into(),
        1 => "1 working day left".into(),
        n => format!("{n} working days left"),
    }
}

fn plural(n: usize, one: &str, many: &str) -> String {
    format!("{n} {}", if n == 1 { one } else { many })
}

/// A ticket sent with only its key for a title gets its real one from the sprint.
fn named(page: &mut Value) {
    let titles: HashMap<String, String> = list(&page["sprint"]["tickets"])
        .iter()
        .map(|t| (s(t, "key").to_string(), s(t, "title").to_string()))
        .collect();
    if let Some(fix) = page["needs"]["fix"].as_array_mut() {
        for i in fix {
            let ticket = s(i, "ticket").to_string();
            if !ticket.is_empty() && s(i, "title") == ticket {
                if let Some(t) = titles.get(&ticket).filter(|t| !t.is_empty()) {
                    i["title"] = json!(t);
                }
            }
        }
    }
}

/// Navigator's stuck work for the person (already past their snoozes and
/// done marks) added to the page: a row already on it isn't listed twice.
/// Returns how many rows were added.
pub fn with_stuck(page: &mut Value, items: &[Value], later: &[Value]) -> usize {
    let needs = &page["needs"];
    let shown: Vec<Value> = ["fix", "reviews", "returned", "asks"]
        .iter()
        .flat_map(|k| list(&needs[*k]))
        .collect();
    let seen = |i: &Value| {
        shown.iter().any(|v| {
            (!s(i, "ticket").is_empty() && s(v, "ticket") == s(i, "ticket"))
                || (!s(i, "href").is_empty() && s(v, "href") == s(i, "href"))
        })
    };
    let extra: Vec<Value> = items.iter().filter(|i| !seen(i)).cloned().collect();
    let added = extra.len();
    if !page["needs"].is_object() {
        page["needs"] = json!({});
    }
    let mut fix = list(&page["needs"]["fix"]);
    fix.extend(extra);
    page["needs"]["fix"] = Value::Array(fix);
    let mut l = list(&page["later"]);
    for x in later {
        if !l.iter().any(|y| s(y, "key") == s(x, "key")) {
            l.push(x.clone());
        }
    }
    page["later"] = Value::Array(l);
    if added > 0 {
        let bump = |v: &mut Value| {
            *v = json!(v.as_u64().unwrap_or(0) + added as u64);
        };
        bump(&mut page["header"]["needs"]);
        bump(&mut page["stats"]["waiting_on_you"]["count"]);
    }
    added
}

/// What the page says next, grouped and counted: `next`, `groups`, `counts`
/// and `folded`, as `GET /api/foryou` adds them to the page.
pub fn arrange(page: &Value, now: i64) -> Value {
    let mut page = page.clone();
    named(&mut page);
    let moves = arrange_moves(&page, now);

    // Yours now: every row after the first; many findings are one row.
    let mut yours: Vec<(&'static str, Move)> = Vec::new();
    let mut security: Vec<Value> = Vec::new();
    for (g, items) in &moves.groups {
        for m in items {
            if *g == "security" {
                security.push(m.item.clone());
                security.extend(m.more.iter().cloned());
            } else {
                yours.push((g, m.clone()));
            }
        }
    }
    let mut bundles: Vec<Value> = Vec::new();
    if security.len() > BUNDLE_OVER {
        let oldest = security
            .iter()
            .map(|i| s(i, "since"))
            .filter(|x| !x.is_empty())
            .min()
            .map(str::to_string);
        bundles.push(json!({
            "id": "security",
            "count": security.len(),
            "title": format!("{} security findings to decide", security.len()),
            "action": { "label": "Open Security", "href": "/security" },
            "since": oldest,
            "keys": security.iter().map(|i| s(i, "key")).collect::<Vec<_>>(),
        }));
    } else {
        yours.extend(security.into_iter().map(|i| ("security", Move::single(i))));
    }

    // What is already a row of yours, by run, ticket and pull request.
    let mine: Vec<&Value> = moves
        .next
        .iter()
        .map(|(m, _, _)| m)
        .chain(yours.iter().map(|(_, m)| m))
        .flat_map(|m| std::iter::once(&m.item).chain(m.more.iter()))
        .collect();
    let runs: HashSet<&str> = mine
        .iter()
        .map(|i| s(i, "run_id"))
        .filter(|x| !x.is_empty())
        .collect();
    let tickets: HashSet<&str> = mine
        .iter()
        .map(|i| s(i, "ticket"))
        .filter(|x| !x.is_empty())
        .collect();
    let prs: HashSet<String> = mine.iter().filter_map(|i| pr_id(&i["pr"])).collect();

    let runs_at_work: Vec<Value> = list(&page["working"])
        .into_iter()
        .filter(|w| {
            let t = s(w, "ticket");
            w["waiting_on_you"].as_bool() != Some(true)
                && !runs.contains(s(w, "run_id"))
                && !(!t.is_empty() && tickets.contains(t))
        })
        .collect();
    let run_prs: HashSet<String> = runs_at_work
        .iter()
        .filter(|w| w["pr"].is_object())
        .filter_map(|w| pr_id(&json!({ "repo": w["repo"], "number": w["pr"]["number"] })))
        .collect();
    let mut waiting: Vec<Value> = Vec::new();
    let mut on_coderhelm: Vec<Value> = Vec::new();
    for w in moves.waiting {
        let id = pr_id(&w["pr"]);
        if id.as_ref().is_some_and(|p| prs.contains(p)) {
            continue;
        }
        if s(&w["next"], "turn") == "coderhelm" {
            // The run that has it already says so.
            if !id.as_ref().is_some_and(|p| run_prs.contains(p)) {
                on_coderhelm.push(w);
            }
        } else {
            waiting.push(w);
        }
    }
    let summaries = list(&page["waiting_summary"]);
    let working: Vec<Value> = runs_at_work
        .into_iter()
        .map(|w| json!({ "kind": "run", "work": w }))
        .chain(
            on_coderhelm
                .into_iter()
                .map(|w| json!({ "kind": "pr", "item": w })),
        )
        .collect();
    let first = moves.next.as_ref().map(|(m, _, _)| m.size()).unwrap_or(0);
    let yours_count: usize = yours.iter().map(|(_, m)| m.size()).sum::<usize>() + bundles.len();
    let needs = first + yours_count;

    let mut groups: Vec<Value> = Vec::new();
    if !yours.is_empty() || !bundles.is_empty() {
        groups.push(json!({
            "key": "yours",
            "title": "Yours now",
            "count": yours_count,
            "items": yours.iter().map(|(g, m)| {
                let mut v = m.json();
                v["group"] = json!(g);
                v["group_title"] = json!(group_title(g));
                v
            }).collect::<Vec<_>>(),
            "bundles": bundles,
        }));
    }
    if !waiting.is_empty() || !summaries.is_empty() {
        groups.push(json!({
            "key": "waiting",
            "title": "Waiting on others",
            "count": waiting.len(),
            "summaries": summaries,
            "items": waiting,
        }));
    }
    if !working.is_empty() {
        groups.push(json!({
            "key": "working",
            "title": "With CoderHelm",
            "count": working.len(),
            "lead": "Nothing to do here. It asks above when it needs you.",
            "items": working,
        }));
    }
    let n_waiting = groups
        .iter()
        .find(|g| g["key"] == "waiting")
        .map(|g| g["count"].as_u64().unwrap_or(0) as usize)
        .unwrap_or(0);
    let n_working = groups
        .iter()
        .find(|g| g["key"] == "working")
        .map(|g| g["count"].as_u64().unwrap_or(0) as usize)
        .unwrap_or(0);

    json!({
        "next": moves.next.as_ref().map(|(m, g, why)| json!({
            "item": m.item,
            "more": m.more,
            "group": g,
            "group_title": group_title(g),
            "why": why,
        })),
        "groups": groups,
        "counts": {
            "needs": needs,
            "waiting": n_waiting,
            "working": n_working,
            "status": status_words(needs, n_waiting, n_working),
        },
        "folded": folded(&page, &moves.suggested, &moves.stale, now),
    })
}

/// The sentence under the page's title: only the parts that aren't zero.
pub fn status_words(needs: usize, waiting: usize, working: usize) -> String {
    let mut parts = vec![if needs > 0 {
        format!(
            "{needs} {}",
            if needs == 1 {
                "thing needs you"
            } else {
                "things need you"
            }
        )
    } else {
        "Nothing needs you".to_string()
    }];
    if waiting > 0 {
        parts.push(format!(
            "{waiting} {} on others",
            if waiting == 1 { "waits" } else { "wait" }
        ));
    }
    if working > 0 {
        parts.push(format!("{working} with CoderHelm"));
    }
    format!("{}.", parts.join(" \u{b7} "))
}

/// The sections folded at the bottom, each with the line it shows closed.
fn folded(page: &Value, suggested: &[Value], stale: &[Value], now: i64) -> Vec<Value> {
    let mut out = Vec::new();
    // Your sprint.
    let sprint = &page["sprint"];
    let offers = list(&page["suggestions"])
        .iter()
        .filter(|x| s(x, "kind") == "give")
        .count();
    let summary = match s(sprint, "state") {
        "not_linked" => "Link Jira to see it".to_string(),
        "ok" => {
            let open = list(&sprint["tickets"])
                .iter()
                .filter(|t| s(t, "status_category") != "done")
                .count();
            let meta = &sprint["meta"];
            let name = s(meta, "name");
            let when = if name.is_empty() {
                String::new()
            } else {
                [name.to_string(), days_left_words(s(meta, "end_date"), now)]
                    .into_iter()
                    .filter(|x| !x.is_empty())
                    .collect::<Vec<_>>()
                    .join(", ")
            };
            [
                if open > 0 {
                    format!("{open} open")
                } else {
                    "No open tickets".into()
                },
                if offers > 0 {
                    format!("CoderHelm can take {offers}")
                } else {
                    String::new()
                },
                when,
            ]
            .into_iter()
            .filter(|x| !x.is_empty())
            .collect::<Vec<_>>()
            .join(" \u{b7} ")
        }
        "unavailable" => "Not here yet".into(),
        _ => "Couldn't be read".into(),
    };
    out.push(
        json!({ "key": "sprint", "title": "Your sprint", "summary": summary, "count": offers }),
    );

    // Reviews nobody asked of you.
    let reviews: Vec<Value> = list(&page["suggestions"])
        .into_iter()
        .filter(|x| s(x, "kind") == "review")
        .collect();
    let extra = reviews
        .iter()
        .filter(|r| !suggested.iter().any(|i| s(i, "key") == s(r, "target")))
        .count();
    let n = suggested.len() + extra;
    if n > 0 {
        out.push(json!({
            "key": "suggested",
            "title": "Reviews you could pick up",
            "summary": format!("{n} with no reviewer yet"),
            "count": n,
            "items": suggested,
        }));
    }

    // Older and snoozed.
    let later = list(&page["later"]);
    let snoozed = later.iter().filter(|l| s(l, "later") == "snoozed").count();
    let other = later.len() - snoozed;
    if !later.is_empty() || !stale.is_empty() {
        let parts: Vec<String> = [
            (snoozed > 0).then(|| format!("{snoozed} snoozed")),
            (!stale.is_empty())
                .then(|| format!("{} quiet for over {STALE_DAYS} days", stale.len())),
            (other > 0).then(|| format!("{other} for later")),
        ]
        .into_iter()
        .flatten()
        .collect();
        out.push(json!({
            "key": "later",
            "title": "Older and snoozed",
            "summary": parts.join(", "),
            "count": later.len() + stale.len(),
            "stale": stale,
        }));
    }

    // Runs nobody owns, for an admin.
    let unowned = page["unowned"]["count"].as_u64().unwrap_or(0) as usize;
    if unowned > 0 {
        out.push(json!({
            "key": "unowned",
            "title": plural(unowned, "run with no owner", "runs with no owner"),
            "summary": format!("Waiting, and nobody started {}. Only admins see this.", if unowned == 1 { "it" } else { "them" }),
            "count": unowned,
        }));
    }
    out
}

/// The page with its order added: `next`, `groups`, `counts`, `folded`.
pub fn attach(page: &mut Value, now: i64) {
    let a = arrange(page, now);
    if let (Some(o), Value::Object(a)) = (page.as_object_mut(), a) {
        o.extend(a);
    }
}

/// True when the page already carries its order.
pub fn has_order(page: &Value) -> bool {
    page.get("groups").is_some_and(Value::is_array)
}

#[cfg(test)]
#[path = "foryou_turns_tests.rs"]
mod tests;
