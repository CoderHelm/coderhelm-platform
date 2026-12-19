//! Chat's read of the team's voyages ([`super::chat_work::VOYAGES`]): where
//! each one stands, what is stuck, what needs the asker, why a forecast
//! moved, and the decisions log ("why did we split ACME-515?").
//!
//! It reads through the same `crate::voyage_api` functions the voyage routes
//! call, and words a voyage with the same code as the MCP tools
//! (`mcp_server::voyages`), so the page, the MCP tools and Chat can't
//! disagree. Text from a voyage's sources (specs, ideas, tickets) is put on
//! one line, kept short and marked as data.

use serde_json::{json, Value};

use super::chat_work::{fail, live_stamp, register, Ctx, Found};
use crate::mcp_server::voyages as words;
use crate::routes::voyages::{DecisionsQuery, ListQuery};

/// The most voyages one question reads in full.
pub const MOST: usize = 8;

/// What the tool can be asked.
pub const WHAT: [&str; 6] = [
    "overview",
    "voyage",
    "stuck",
    "needs_me",
    "forecast",
    "decisions",
];

pub fn def(name: &str) -> Value {
    json!({
        "name": name,
        "description": "The team's voyages (CoderHelm's project mode: one outcome too big for one run, broken into milestones and items that run in order, with a forecast). what \"overview\": each active voyage's state, items merged of how many, forecast and what needs someone; \"voyage\": one voyage in full (voyage: its id or words of its title): the forecast (a likely date and an 8-in-10 date, and what moved it), what needs someone, the stuck items and why, since yesterday; \"stuck\": stuck and failed items and why; \"needs_me\": what in the voyages waits on the person asking; \"forecast\": why a forecast moved (what moved it, the item most likely to slip, the forecast changes and overrules); \"decisions\": search the decisions log (query: a key like ACME-515 or words) for who decided what and when. Use it for \"where is the saved addresses voyage\", \"what's stuck\", \"what needs me in the voyages\", \"why did the forecast move\", \"why did we split ACME-515\". Read only. A plan too big for one run becomes a voyage, keeping its tasks, order, tickets and runs, with Turn into a voyage on the plan's page (or the voyage_from_plan tool).",
        "input_schema": {"type": "object", "properties": {
            "what": {"type": "string", "enum": WHAT},
            "voyage": {"type": "string", "description": "A voyage's id, or words of its title. Without it: every active voyage."},
            "query": {"type": "string", "description": "For decisions: a ticket key or words to find"}
        }, "required": ["what"]}
    })
}

/// What a failed read says.
fn refused(status: axum::http::StatusCode) -> (String, String, bool) {
    match status.as_u16() {
        501 => fail("voyages can't be read in Chat yet."),
        403 => fail("your role can't see voyages in the dashboard, so Chat doesn't read them."),
        404 => fail("no voyage like that in this team."),
        _ => fail("the team's voyages couldn't be read just now."),
    }
}

fn href(id: &str) -> Option<String> {
    Some(format!("/voyages/detail?id={}", urlencoding::encode(id)))
}

fn found(v: &Value, title: String, passage: String) -> Found {
    Found {
        kind: "record",
        title,
        loc: "voyages".into(),
        as_of: live_stamp(),
        passage,
        href: href(v["id"].as_str().unwrap_or("")),
        url: None,
    }
}

fn s<'a>(v: &'a Value, k: &str) -> &'a str {
    v[k].as_str().unwrap_or("")
}

/// Whether a "needs you" line waits on the asker: named for them, or for
/// anyone on the voyage.
pub fn waits_on_me(n: &Value, me: &[&str]) -> bool {
    let who = s(n, "waits_on").trim();
    who.is_empty()
        || me
            .iter()
            .any(|m| !m.is_empty() && who.eq_ignore_ascii_case(m))
}

/// The lines of one voyage that answer `what`; empty when it has nothing
/// to say for it.
pub fn passage(what: &str, v: &Value, me: &[&str]) -> String {
    let st = words::status_of(v);
    let title = words::data(s(v, "title"), 120);
    match what {
        "stuck" => {
            let lines: Vec<String> = st["stuck"]
                .as_array()
                .into_iter()
                .flatten()
                .map(|i| {
                    let mut l = format!("- {} {} ({})", s(i, "key"), s(i, "title"), s(i, "state"));
                    if !s(i, "why").is_empty() {
                        l.push_str(&format!(": {}", s(i, "why")));
                    }
                    if !s(i, "runs_on").is_empty() {
                        l.push_str(&format!(" [{}]", s(i, "runs_on")));
                    }
                    l
                })
                .collect();
            if lines.is_empty() {
                return String::new();
            }
            format!("{title}, stuck:\n{}", lines.join("\n"))
        }
        "needs_me" => {
            let lines: Vec<String> = st["needs_you"]
                .as_array()
                .into_iter()
                .flatten()
                .filter(|n| waits_on_me(n, me))
                .map(|n| {
                    let mut l = format!("- {}", s(n, "title"));
                    if !s(n, "item").is_empty() {
                        l.push_str(&format!(" ({})", s(n, "item")));
                    }
                    if !s(n, "text").is_empty() {
                        l.push_str(&format!(": {}", s(n, "text")));
                    }
                    if !s(n, "when").is_empty() {
                        l.push_str(&format!(", {}", s(n, "when")));
                    }
                    let ways: Vec<&str> = n["actions"]
                        .as_array()
                        .into_iter()
                        .flatten()
                        .filter_map(|a| a["label"].as_str())
                        .collect();
                    if !ways.is_empty() {
                        l.push_str(&format!(". Ways on: {}", ways.join(", ")));
                    }
                    l
                })
                .collect();
            if lines.is_empty() {
                return String::new();
            }
            format!("{title}, needs you:\n{}", lines.join("\n"))
        }
        "forecast" => {
            let f = &v["forecast"];
            let mut out = format!("{title}: {}", words::forecast_line(f));
            let moved = words::data(s(f, "moved"), 240);
            if !moved.is_empty() {
                out.push_str(&format!("\nWhat moved it last: {moved}"));
            }
            for k in ["basis_text", "quiet_text"] {
                let t = words::data(s(f, k), 240);
                if !t.is_empty() {
                    out.push_str(&format!("\n{t}"));
                }
            }
            let slip = &f["likely_to_slip"];
            if slip.is_object() {
                out.push_str(&format!(
                    "\nMost likely to slip: {} {}: {}",
                    words::data(s(slip, "item_key"), 60),
                    words::data(s(slip, "title"), 120),
                    words::data(s(slip, "why"), 200)
                ));
            }
            for e in v["since_yesterday"]
                .as_array()
                .into_iter()
                .flatten()
                .filter(|e| e["kind"] == "forecast_moved")
            {
                out.push_str(&format!(
                    "\n{}: {} {}",
                    s(e, "at"),
                    words::data(s(e, "title"), 160),
                    words::data(s(e, "detail"), 200)
                ));
            }
            for d in v["recent_decisions"]
                .as_array()
                .into_iter()
                .flatten()
                .filter(|d| d["kind"] == "forecast_overruled")
            {
                out.push_str(&format!("\n{}", decision_line(d)));
            }
            out
        }
        // "voyage" and "overview" read the whole status.
        _ => st["text"].as_str().unwrap_or("").to_string(),
    }
}

/// One decision: when, who, what, and what it affected.
pub fn decision_line(d: &Value) -> String {
    let mut l = format!(
        "{} {}: {}",
        s(d, "at"),
        words::data(s(d, "by_name"), 80),
        words::data(s(d, "text"), 400)
    );
    let ok = words::data(s(d, "approved_by"), 80);
    if !ok.is_empty() {
        l.push_str(&format!(" (approved by {ok})"));
    }
    let affects: Vec<&str> = d["affects"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
        .take(10)
        .collect();
    if !affects.is_empty() {
        l.push_str(&format!(" [affects {}]", affects.join(", ")));
    }
    l
}

/// One tab of the voyage list, as the list route answers it.
async fn load(ctx: &Ctx, tab: &str, title: Option<&str>) -> Result<Value, (String, String, bool)> {
    let q = ListQuery {
        tab: Some(tab.into()),
        q: title.map(str::to_string),
        limit: Some(50),
        ..Default::default()
    };
    match crate::voyage_api::list(&ctx.state, &ctx.claims, q).await {
        Ok(axum::Json(l)) => Ok(serde_json::to_value(l).unwrap_or_default()),
        Err(status) => Err(refused(status)),
    }
}

/// Reads the team's voyages for one question.
pub async fn read(
    ctx: &Ctx,
    reg: &mut common::knowledge::answer::Registry,
    input: &Value,
) -> (String, String, bool) {
    let what = input["what"].as_str().unwrap_or("overview");
    if !WHAT.contains(&what) {
        return fail("pick one of the listed whats.");
    }
    let (state, claims) = (&ctx.state, &ctx.claims);
    let wanted = input["voyage"]
        .as_str()
        .map(str::trim)
        .filter(|x| !x.is_empty());
    let mut list = match load(ctx, "active", None).await {
        Ok(l) => l,
        Err(r) => return r,
    };
    // The active ones answer most questions; the other tabs only to find a
    // voyage by name.
    if let Some(w) = wanted {
        for tab in ["planning", "done"] {
            if !words::matching(&list, w).is_empty() {
                break;
            }
            // The search runs on the server, so a team with thousands of
            // voyages is never read whole for one name.
            let more = match load(ctx, tab, Some(w)).await {
                Ok(l) => l,
                Err(r) => return r,
            };
            for k in ["voyages", "done_recently"] {
                if let (Some(all), Some(add)) = (list["voyages"].as_array_mut(), more[k].as_array())
                {
                    all.extend(add.iter().cloned());
                }
            }
        }
    }
    let ids: Vec<String> = match wanted {
        Some(w) => {
            let m = words::matching(&list, w);
            if m.is_empty() {
                return fail(&format!(
                    "no voyage's title matches \u{201c}{}\u{201d}.",
                    words::data(w, 80)
                ));
            }
            m.iter()
                .take(MOST)
                .filter_map(|v| v["id"].as_str().map(str::to_string))
                .collect()
        }
        None => list["voyages"]
            .as_array()
            .into_iter()
            .flatten()
            .take(MOST)
            .filter_map(|v| v["id"].as_str().map(str::to_string))
            .collect(),
    };
    let mut out: Vec<Found> = Vec::new();
    if what == "overview" && wanted.is_none() {
        for v in list["voyages"].as_array().into_iter().flatten() {
            let t = words::overview(&json!({ "voyages": [v] }), &claims.sub)["text"]
                .as_str()
                .unwrap_or("")
                .lines()
                .nth(1)
                .unwrap_or("")
                .trim_start_matches("- ")
                .to_string();
            out.push(found(
                v,
                format!("Voyage: {}", words::data(s(v, "title"), 120)),
                t,
            ));
        }
        return register(reg, out, "voyages", &format!("\n{}", words::DATA_NOTE));
    }
    let me = [
        claims.sub.as_str(),
        claims.email.as_str(),
        claims.github_login.as_deref().unwrap_or(""),
    ];
    let query = input["query"]
        .as_str()
        .map(str::trim)
        .filter(|x| !x.is_empty());
    for id in &ids {
        if what == "decisions" {
            let q = DecisionsQuery {
                q: query.map(str::to_string),
            };
            let ds = match crate::voyage_api::decisions(state, claims, id, q).await {
                Ok(axum::Json(d)) => serde_json::to_value(d).unwrap_or_default(),
                Err(status) => return refused(status),
            };
            let v = list["voyages"]
                .as_array()
                .into_iter()
                .flatten()
                .find(|v| v["id"] == id.as_str())
                .cloned()
                .unwrap_or_else(|| json!({ "id": id }));
            for d in ds["decisions"].as_array().into_iter().flatten().take(20) {
                out.push(found(
                    &v,
                    format!("Decision on {}", words::data(s(&v, "title"), 120)),
                    decision_line(d),
                ));
            }
            continue;
        }
        let v = match crate::voyage_api::get(state, claims, id).await {
            Ok(axum::Json(v)) => serde_json::to_value(v).unwrap_or_default(),
            Err(status) => return refused(status),
        };
        let p = passage(what, &v, &me);
        if !p.is_empty() {
            out.push(found(
                &v,
                format!("Voyage: {}", words::data(s(&v, "title"), 120)),
                p,
            ));
        }
    }
    let noun = match what {
        "decisions" => "decisions",
        "stuck" => "voyages with stuck items",
        "needs_me" => "voyages waiting on you",
        _ => "voyages",
    };
    register(reg, out, noun, &format!("\n{}", words::DATA_NOTE))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::routes::chat_work::{self as work, VOYAGES};

    fn voyage() -> Value {
        json!({
            "id": "v1",
            "title": "Saved addresses",
            "state": "running",
            "items": [
                { "id": "t2", "key": "ACME-518", "title": "Preselect the default address", "state": "stuck", "status_line": "26 h without progress", "runner": { "label": "Dana's MacBook" } },
                { "id": "t3", "key": "ACME-517", "title": "List saved addresses", "state": "running" }
            ],
            "forecast": { "likely": "2026-12-22", "p80": "2026-12-30", "moved": "1 day later: ACME-518 is on the longest chain.", "basis_text": "From this voyage's own pace.", "quiet_text": "24 to 31 December count as quiet days.", "merged": 1, "total": 3 },
            "needs_you": [
                { "kind": "question", "title": "How far back do saved addresses go?", "text": "41% last ordered over a year ago", "when": "asked 5 h ago", "waits_on": "", "actions": [{ "id": "year", "label": "The last 12 months" }] },
                { "kind": "approve_plan", "title": "Approve the plan for ACME-517", "item_key": "ACME-517", "waits_on": "USER#sam", "actions": [] }
            ],
            "since_yesterday": [{ "at": "2026-12-14T09:00:00Z", "kind": "forecast_moved", "title": "Forecast moved a day", "detail": "ACME-518 stuck" }],
            "recent_decisions": [{ "kind": "forecast_overruled", "text": "Kept the date: finance agreed", "by_name": "Dana Ortiz", "at": "2026-12-14T10:00:00Z", "affects": [] }]
        })
    }

    #[test]
    fn stuck_items_say_why_and_where_they_run() {
        let p = passage("stuck", &voyage(), &["USER#dana"]);
        assert_eq!(p, "Saved addresses, stuck:\n- ACME-518 Preselect the default address (stuck): 26 h without progress [Dana's MacBook]");
        let mut calm = voyage();
        calm["items"] = json!([]);
        assert_eq!(passage("stuck", &calm, &["USER#dana"]), "");
    }

    #[test]
    fn needs_me_keeps_what_waits_on_the_asker_or_anyone() {
        let p = passage("needs_me", &voyage(), &["USER#dana", "dana@acme.test"]);
        assert!(p.contains("How far back do saved addresses go?"), "{p}");
        assert!(p.contains("Ways on: The last 12 months"));
        assert!(!p.contains("ACME-517"), "{p}");
        let sam = passage("needs_me", &voyage(), &["USER#sam"]);
        assert!(sam.contains("Approve the plan for ACME-517"));
    }

    #[test]
    fn why_the_forecast_moved_names_the_cause_the_change_and_the_overrule() {
        let p = passage("forecast", &voyage(), &[]);
        assert!(
            p.starts_with("Saved addresses: Likely Tue 22 Dec, 8 in 10 by Wed 30 Dec."),
            "{p}"
        );
        assert!(p.contains("What moved it last: 1 day later: ACME-518 is on the longest chain."));
        assert!(p.contains("24 to 31 December count as quiet days."));
        assert!(p.contains("Forecast moved a day ACME-518 stuck"));
        assert!(p.contains("Dana Ortiz: Kept the date: finance agreed"));
    }

    #[test]
    fn a_decision_says_when_who_what_and_what_it_touched() {
        let d = json!({ "kind": "split", "text": "Split ACME-515 in two: the table and its backfill", "by_name": "CoderHelm", "approved_by": "Dana Ortiz", "at": "2026-12-10T15:00:00Z", "affects": ["ACME-515", "HELM-12"] });
        assert_eq!(
            decision_line(&d),
            "2026-12-10T15:00:00Z CoderHelm: Split ACME-515 in two: the table and its backfill (approved by Dana Ortiz) [affects ACME-515, HELM-12]"
        );
    }

    #[test]
    fn the_tool_is_offered_to_who_may_see_voyages_and_labelled_plainly() {
        let repos = vec!["acme/web".to_string()];
        let only = work::defs(&["voyages"], &repos, true);
        let names: Vec<&str> = only.iter().filter_map(|t| t["name"].as_str()).collect();
        assert_eq!(names, [VOYAGES]);
        assert_eq!(
            only[0]["input_schema"]["properties"]["what"]["enum"],
            json!(WHAT)
        );
        assert!(!work::defs(&["runs"], &repos, true)
            .iter()
            .any(|t| t["name"] == VOYAGES));
        // A viewer sees voyages in the dashboard, so Chat reads them.
        assert!(
            work::readable(&crate::permissions::Holder::builtin("viewer")).contains(&"voyages")
        );
        assert_eq!(
            work::label(VOYAGES, &json!({ "what": "overview" })),
            "Looked at the team's voyages"
        );
        assert_eq!(
            work::label(
                VOYAGES,
                &json!({ "what": "voyage", "voyage": "saved addresses" })
            ),
            "Looked at the voyage \u{201c}saved addresses\u{201d}"
        );
        assert_eq!(
            work::label(
                VOYAGES,
                &json!({ "what": "decisions", "query": "ACME-515" })
            ),
            "Looked up voyage decisions for \u{201c}ACME-515\u{201d}"
        );
    }

    /// Through `chat_work::call`, as Chat calls it, against the AWS
    /// stand-in: the role check first, then the voyage reads, and a plain
    /// answer while the work behind them isn't there yet.
    #[tokio::test]
    async fn chat_reads_voyages_through_the_same_functions_as_the_routes() {
        let f = crate::fake_aws::start().await;
        let state = crate::fake_aws::state(&f.url);
        let ctx = |readable: Vec<&'static str>| Ctx {
            state: state.clone(),
            claims: crate::models::Claims {
                sub: "USER#dana".into(),
                team_id: "TEAM#acme".into(),
                email: "dana@acme.test".into(),
                role: "member".into(),
                github_login: None,
                aud: "test".into(),
                exp: 0,
                iat: 0,
                support_view: None,
                custom: None,
                api_key: None,
                held: false,
                via_okta: false,
                okta_sub: None,
                entra: None,
            },
            holder: crate::permissions::Holder::builtin("member"),
            readable,
            repos: vec!["acme/web".into()],
            github_token: None,
            installation_id: None,
            jira: super::super::chat_work_tickets::Jira {
                app: None,
                off: String::new(),
            },
            caller: "chat",
            needs_shape: false,
        };
        let mut reg = common::knowledge::answer::Registry::default();
        let (text, _, failed) = work::call(
            &ctx(vec!["runs"]),
            &mut reg,
            VOYAGES,
            &json!({ "what": "overview" }),
        )
        .await;
        assert!(
            failed && text.starts_with("Your role can't see these"),
            "{text}"
        );
        for what in WHAT {
            let (text, _, failed) = work::call(
                &ctx(vec!["voyages"]),
                &mut reg,
                VOYAGES,
                &json!({ "what": what, "query": "ACME-515" }),
            )
            .await;
            match failed {
                true => assert!(
                    text == "Error: voyages can't be read in Chat yet."
                        || text.starts_with("Error:"),
                    "{what}: {text}"
                ),
                false => assert!(
                    text.contains("voyages")
                        || text.contains("decisions")
                        || text.starts_with("No "),
                    "{what}: {text}"
                ),
            }
        }
        let (text, _, failed) = work::call(
            &ctx(vec!["voyages"]),
            &mut reg,
            VOYAGES,
            &json!({ "what": "everything" }),
        )
        .await;
        assert!(failed && text.contains("pick one"), "{text}");
    }
}
