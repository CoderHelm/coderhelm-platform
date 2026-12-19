//! The app map's journeys (flows): the model's part.
//!
//! The sandbox (`floorplan/coderhelm/flows.mjs`, run by the driver) lists
//! every step a journey could take from the built map and the code, each
//! citing file:line and a token on that line, and re-checks the journeys
//! kept from the last build. When an entry is new or what it stands on
//! changed, it hands back `todo`: the candidate list, the cited lines as
//! they are now, and the entries to (re)write. Here, after the map is
//! ready, the team's light model names journeys and picks and orders steps,
//! citing candidate ids only. The checker then accepts only:
//!
//! - ids from the list, whose cited lines still hold their tokens;
//! - journeys that start at a screen and have 3 to [`MAX_STEPS`] steps,
//!   repeated steps folded into one.
//!
//! A step no extracted edge connects to an earlier one is kept but marked
//! `linked: false` (the page draws it dashed). Nothing runs when `todo` is
//! empty, so a rebuild that changed nothing a journey stands on costs no
//! tokens. Journeys are kept in `floorplan/coderhelm/flows.json` inside the
//! map's state, and shown (`graph.flows`) only when [`visible`].

use std::collections::{BTreeMap, BTreeSet};
use std::io::Read;

use serde_json::{json, Value};

/// Steps in one journey, at most.
pub const MAX_STEPS: usize = 25;
/// Where journeys are kept inside the map's state.
pub const STORE: &str = "floorplan/coderhelm/flows.json";
/// The store's format.
pub const SCHEMA: &str = "coderhelm/flows@1";

/// Whether journeys are shown on the map and to Chat. They are kept and
/// re-checked either way; `APP_MAP_JOURNEYS=on` or `off` overrides.
pub fn visible() -> bool {
    match std::env::var("APP_MAP_JOURNEYS").as_deref() {
        Ok("on") => true,
        Ok("off") => false,
        _ => SHOWN_BY_DEFAULT,
    }
}

/// Journeys are shown unless the install turns them off: they passed the
/// ship gate on the gold set (step recall, no invented and no out-of-order
/// steps).
const SHOWN_BY_DEFAULT: bool = true;

/// The instructions the model reads. The model chooses which candidates
/// belong to each journey; the checker puts them in order from the code.
pub const SYSTEM: &str = "You write user journeys for an app map. You see only a list of candidates that a static extractor found in the code; use no other knowledge of this code.

## The candidate list
One line per candidate; the first word is its id.
- `S..` screen: a routed screen, a step inside a page, or a form no router registers. `next[...]` are screens it goes to; `requests[...]` the requests it makes; `outside[...]` outside services it uses directly.
- `R..` request: a call the app makes and the endpoint that answers it. `outside[...]` are services its handler uses; `async[...]` callbacks it starts; `requests[...]` further requests its handler makes.
- `X..` outside service. `async[...]` are endpoints it calls back.
- `A..` async callback: a webhook endpoint an outside service calls, an event and its listener, or webhooks the app sends out.

## Task
The user message names one journey family in one app (for example sign in on the mobile app) and the screens it may start at.
1. Write the journeys of that family in that app: usually one; more only when the app has clearly separate ways to do it.
2. For each journey, choose every candidate that is part of it: the screens the person goes through (including the steps of a form), each request those screens make for this journey, the outside services behind those requests, the callbacks that follow, and the screen they land on. Choose by what the candidates connect to (next, requests, outside, async); leave out requests the screens make for other purposes.
3. You don't need to order the steps: the code puts them in order. List the entry screen first.
4. Every step cites one candidate id in `ref`, from the list only. `note` is one short sentence in plain words (under 15 words): what the person or the system does at that step. No arrows or symbols in place of words.

## Output
Only JSON, no prose:
{\"flows\": [{\"id\": \"sign-in\", \"title\": \"Sign in\", \"steps\": [{\"ref\": \"S3\", \"note\": \"...\"}]}]}";

/// The groups the model is asked about, one call each: a journey family
/// in one app with its own candidates. A todo from before groups is one
/// group.
pub fn groups(todo: &Value) -> Vec<Value> {
    match todo["groups"].as_array() {
        Some(g) if !g.is_empty() => g.clone(),
        _ => vec![json!({
            "family": "any",
            "app": "",
            "list": todo["list"],
            "entries": todo["entries"].as_array().into_iter().flatten().filter_map(|e| e["id"].as_str()).collect::<Vec<_>>(),
        })],
    }
}

/// What the model is asked for one group: its family and app, the screens
/// a journey may start at, the journeys already kept, and its candidates.
pub fn user_prompt(todo: &Value, group: &Value) -> String {
    let family = group["family"].as_str().unwrap_or("any");
    let app = group["app"].as_str().unwrap_or("");
    let entries: Vec<String> = group["entries"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|e| {
            let id = e.as_str()?;
            let label = todo["table"][id]["label"].as_str().unwrap_or("");
            Some(format!("- {id} {label}"))
        })
        .collect();
    let keep: Vec<String> = todo["keep"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|k| Some(format!("- {}", k["title"].as_str()?)))
        .collect();
    let mut out = format!("## Journey family: {family}, in the app {app}\n\n");
    if !entries.is_empty() {
        out.push_str("## Screens it may start at\n");
        out.push_str(&entries.join("\n"));
        out.push_str("\n\n");
    }
    if !keep.is_empty() {
        out.push_str("## Journeys the map already has (don't write these again)\n");
        out.push_str(&keep.join("\n"));
        out.push_str("\n\n");
    }
    out.push_str("## Candidates\n");
    out.push_str(group["list"].as_str().unwrap_or(""));
    out
}

/// The JSON object in the model's reply (it may wrap it in a code fence).
pub fn parse_answer(text: &str) -> Option<Value> {
    let start = text.find('{')?;
    let end = text.rfind('}')?;
    serde_json::from_str(text.get(start..=end)?).ok()
}

/// What the checker did, for the log and the eval.
#[derive(Debug, Default, Clone, PartialEq, Eq, serde::Serialize)]
pub struct Checked {
    pub steps: usize,
    pub unknown: usize,
    pub citation: usize,
    pub folded: usize,
    /// Steps the code's evidence couldn't place, kept where the model put
    /// them relative to the others (drawn dashed).
    pub model_ordered: usize,
    pub cut: usize,
    pub unlinked: usize,
    pub flows_dropped: usize,
}

/// Whether a cited token is on its line (plus or minus 3) in the window
/// the sandbox read: the lines around it as they are in this build.
fn cited(e: &Value) -> bool {
    let token = e["token"].as_str().unwrap_or("");
    let line = e["line"].as_u64().unwrap_or(0) as i64;
    let from = e["from"].as_u64().unwrap_or(1) as i64;
    if token.is_empty() || line < 1 {
        return false;
    }
    e["window"]
        .as_array()
        .into_iter()
        .flatten()
        .enumerate()
        .any(|(i, l)| {
            let at = from + i as i64;
            (at - line).abs() <= 3 && l.as_str().is_some_and(|l| l.contains(token))
        })
}

/// Plain words: no arrows or symbols standing in for them, one line,
/// short.
pub fn plain(s: &str, max: usize) -> String {
    let mut t = s.replace(['\n', '\r', '\t'], " ");
    for (from, to) in [
        ("-->", " then "),
        ("->", " then "),
        ("=>", " then "),
        ("\u{2192}", " then "),
        ("\u{21d2}", " then "),
        ("\u{279c}", " then "),
        ("\u{27f6}", " then "),
        ("\u{2190}", " from "),
    ] {
        t = t.replace(from, to);
    }
    let t = t.split_whitespace().collect::<Vec<_>>().join(" ");
    common::truncate_str(&t, max).to_string()
}

pub fn slug(s: &str) -> String {
    let mut out = String::new();
    for c in s.chars() {
        if c.is_ascii_alphanumeric() {
            out.push(c.to_ascii_lowercase());
        } else if !out.ends_with('-') && !out.is_empty() {
            out.push('-');
        }
    }
    out.trim_end_matches('-').chars().take(60).collect()
}

/// The chosen steps in order. Each outside service (and the callbacks it
/// starts) goes right after the request whose handler calls it most
/// directly (the fewest files between the handler and the call); when
/// several are as close, the first. A route that forwards every path under
/// it (a proxy, `/api/*`) reaches its service on every request through it,
/// so that service goes after the last of the requests in a row through
/// that file's catch-all routes, with a note that the earlier ones use it
/// too. Then the blocks keep the model's
/// order except where the code says otherwise:
/// - a screen comes before the requests it makes itself (a request belongs
///   to the latest screen the model lists that makes it, so a form's own
///   call belongs to the form, not the page around it);
/// - a screen's requests come in the order its code makes them;
/// - a request a route handler makes comes after that route;
/// - a screen comes before the screens it goes to (when that doesn't
///   contradict an order already set).
///
/// Returns (order, linked per step, how many blocks the code had nothing
/// to say about, so their place is the model's, and notes for steps placed
/// after a run of requests).
pub fn order(
    refs: &[String],
    table: &Value,
) -> (Vec<String>, Vec<bool>, usize, BTreeMap<String, String>) {
    let chosen: BTreeSet<&str> = refs.iter().map(String::as_str).collect();
    let pos = |id: &str| refs.iter().position(|r| r == id).unwrap_or(usize::MAX);
    let kind = |id: &str| table[id]["kind"].as_str().unwrap_or("").to_string();
    let next = |from: &str| -> Vec<String> {
        table[from]["next"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|x| x.as_str())
            .filter(|x| chosen.contains(x))
            .map(str::to_string)
            .collect()
    };
    let links = |from: &str, to: &str| next(from).iter().any(|x| x == to);
    let weak = |from: &str, to: &str| {
        table[from]["weak"]
            .as_array()
            .is_some_and(|w| w.iter().any(|x| x == to))
    };
    // How deep behind a request's handler a service is (unknown: far).
    let near = |r: &str, o: &str| table[r]["near"][o].as_u64().unwrap_or(u64::MAX);
    let requests_in_order: Vec<&String> = refs.iter().filter(|r| kind(r) == "request").collect();
    // The request each service goes with: the closest, then the first.
    let owner = |o: &str| -> Option<&String> {
        requests_in_order
            .iter()
            .filter(|r| links(r, o))
            .min_by_key(|r| near(r, o))
            .copied()
    };
    // Blocks: a request with its services and their callbacks; a screen
    // with the services it uses that no chosen request leads to; anything
    // else alone.
    let mut block_of: BTreeMap<String, usize> = BTreeMap::new();
    let mut blocks: Vec<Vec<String>> = Vec::new();
    for r in &requests_in_order {
        let r = *r;
        let i = blocks.len();
        let mut b = vec![r.clone()];
        block_of.insert(r.clone(), i);
        for o in next(r) {
            let k = kind(&o);
            if (k == "outside" || k == "async")
                && !block_of.contains_key(&o)
                && owner(&o).is_none_or(|w| w == r)
            {
                block_of.insert(o.clone(), i);
                b.push(o.clone());
                for a in next(&o) {
                    if kind(&a) == "async" && !block_of.contains_key(&a) {
                        block_of.insert(a.clone(), i);
                        b.push(a);
                    }
                }
            }
        }
        blocks.push(b);
    }
    for s in refs.iter().filter(|r| kind(r) == "screen") {
        let i = blocks.len();
        let mut b = vec![s.clone()];
        block_of.insert(s.clone(), i);
        for o in next(s) {
            let k = kind(&o);
            if (k == "outside" || k == "async") && !block_of.contains_key(&o) {
                block_of.insert(o.clone(), i);
                b.push(o);
            }
        }
        blocks.push(b);
    }
    for r in refs {
        if !block_of.contains_key(r) {
            block_of.insert(r.clone(), blocks.len());
            blocks.push(vec![r.clone()]);
        }
    }
    let head = |b: usize| blocks[b].iter().map(|x| pos(x)).min().unwrap_or(usize::MAX);
    // Constraints between blocks (a before b).
    let n = blocks.len();
    let mut after: Vec<BTreeSet<usize>> = vec![BTreeSet::new(); n];
    // Blocks the code's evidence places (the entry pin doesn't count).
    let mut placed_by_code = vec![false; n];
    let reaches = |after: &Vec<BTreeSet<usize>>, from: usize, to: usize| {
        let mut stack = vec![from];
        let mut seen = BTreeSet::new();
        while let Some(x) = stack.pop() {
            if x == to {
                return true;
            }
            if seen.insert(x) {
                stack.extend(after[x].iter().copied());
            }
        }
        false
    };
    let add = |after: &mut Vec<BTreeSet<usize>>, by_code: &mut Vec<bool>, a: usize, b: usize| {
        if a != b && !reaches(after, b, a) {
            after[a].insert(b);
            by_code[a] = true;
            by_code[b] = true;
        }
    };
    let screens: Vec<&String> = refs.iter().filter(|r| kind(r) == "screen").collect();
    let requests: Vec<&String> = refs.iter().filter(|r| kind(r) == "request").collect();
    // The screen each request belongs to.
    let mut owned: BTreeMap<&String, Vec<&String>> = BTreeMap::new();
    for r in &requests {
        let own = screens.iter().rev().find(|s| links(s, r) && !weak(s, r));
        let any = screens.iter().rev().find(|s| links(s, r));
        if let Some(s) = own.or(any) {
            owned.entry(*s).or_default().push(*r);
        }
    }
    for (s, rs) in &owned {
        let mut rs: Vec<&&String> = rs.iter().collect();
        // In the order the screen's code makes them.
        let rank = |r: &String| next(s).iter().position(|x| x == r).unwrap_or(usize::MAX);
        rs.sort_by_key(|r| rank(r));
        let sb = block_of[*s];
        let mut prev = sb;
        for r in rs {
            let rb = block_of[r.as_str()];
            add(&mut after, &mut placed_by_code, sb, rb);
            add(&mut after, &mut placed_by_code, prev, rb);
            prev = rb;
        }
    }
    for a in &requests {
        for b in &requests {
            if a != b && links(a, b) && !owned.values().any(|v| v.contains(b)) {
                add(&mut after, &mut placed_by_code, block_of[*a], block_of[*b]);
            }
        }
    }
    // The entry (the first screen the model lists) comes first.
    if let Some(e) = screens.first() {
        let eb = block_of[e.as_str()];
        for b in 0..blocks.len() {
            if b != eb && !reaches(&after, b, eb) {
                after[eb].insert(b);
            }
        }
    }
    // Navigation, in the model's order of the screens.
    for a in &screens {
        for b in next(a) {
            if kind(&b) == "screen" {
                add(&mut after, &mut placed_by_code, block_of[*a], block_of[&b]);
            }
        }
    }
    // Stable topological order: of the blocks ready, the one the model
    // lists first.
    let mut indeg = vec![0usize; n];
    for a in &after {
        for b in a {
            indeg[*b] += 1;
        }
    }
    let constrained = placed_by_code;
    let mut done = vec![false; n];
    let mut seq: Vec<usize> = Vec::new();
    for _ in 0..n {
        let pick = (0..n)
            .filter(|i| !done[*i] && indeg[*i] == 0)
            .min_by_key(|i| head(*i))
            .or_else(|| (0..n).filter(|i| !done[*i]).min_by_key(|i| head(*i)));
        let Some(i) = pick else { break };
        done[i] = true;
        seq.push(i);
        for b in after[i].clone() {
            indeg[b] = indeg[b].saturating_sub(1);
        }
    }
    // A route that forwards every path under it: what it reaches goes after
    // the last request through it in a row (screens between them don't
    // break the row; a request through another route does).
    let mut notes = BTreeMap::new();
    let routes: Vec<Option<String>> = blocks
        .iter()
        .map(|b| {
            let r = b.first()?;
            (kind(r) == "request")
                .then(|| table[r.as_str()]["all"].as_str().map(str::to_string))
                .flatten()
        })
        .collect();
    let route = |b: usize| routes[b].as_deref();
    let is_request = |b: usize| blocks[b].first().is_some_and(|r| kind(r) == "request");
    let is_request: Vec<bool> = (0..blocks.len()).map(is_request).collect();
    let mut k = 0;
    while k < seq.len() {
        let Some(v) = route(seq[k]) else {
            k += 1;
            continue;
        };
        let mut last = k;
        let mut run = vec![k];
        for j in k + 1..seq.len() {
            if route(seq[j]) == Some(v) {
                last = j;
                run.push(j);
            } else if is_request[seq[j]] {
                break;
            }
        }
        if last > k {
            let mut moved = Vec::new();
            for j in run.iter().filter(|j| **j < last) {
                let b = seq[*j];
                moved.extend(blocks[b].drain(1..));
            }
            for x in moved {
                if !blocks[seq[last]].contains(&x) {
                    notes.insert(
                        x.clone(),
                        "The requests before it through the same route use it too.".to_string(),
                    );
                    blocks[seq[last]].push(x);
                }
            }
        }
        k = last + 1;
    }
    // A service's callback (a webhook it calls) reports on what the
    // requests to it started: it comes after the last request in the
    // journey that uses that service.
    for k in 0..seq.len() {
        let b = seq[k];
        let calls_back: Vec<(String, String)> = blocks[b]
            .iter()
            .filter(|o| kind(o) == "outside")
            .flat_map(|o| {
                blocks[b]
                    .iter()
                    .filter(|a| kind(a) == "async" && links(o, a))
                    .map(|a| (o.clone(), a.clone()))
                    .collect::<Vec<_>>()
            })
            .collect();
        for (o, a) in calls_back {
            let last = (k + 1..seq.len()).rev().find(|j| {
                blocks[seq[*j]]
                    .first()
                    .is_some_and(|r| kind(r) == "request" && links(r, &o))
            });
            if let Some(j) = last {
                blocks[b].retain(|x| x != &a);
                blocks[seq[j]].push(a);
            }
        }
    }
    let mut placed = Vec::new();
    let mut linked = Vec::new();
    let mut by_model = 0;
    for (k, i) in seq.iter().enumerate() {
        if !constrained[*i] && k > 0 {
            by_model += 1;
        }
        for (j, x) in blocks[*i].iter().enumerate() {
            placed.push(x.clone());
            linked.push(k == 0 || j > 0 || constrained[*i]);
        }
    }
    (placed, linked, by_model, notes)
}

/// The model's answer, checked against the candidate table: the journeys
/// accepted, as stored (`flows.json`), and what was refused. The model
/// chooses the steps; their order comes from the code ([`order`]).
pub fn check(answer: &Value, todo: &Value) -> (Vec<Value>, Checked) {
    let table = &todo["table"];
    let mut rep = Checked::default();
    let mut out: Vec<Value> = Vec::new();
    let mut ids: BTreeSet<String> = BTreeSet::new();
    for f in answer["flows"].as_array().into_iter().flatten() {
        let mut refs: Vec<String> = Vec::new();
        let mut notes: BTreeMap<String, String> = BTreeMap::new();
        for s in f["steps"].as_array().into_iter().flatten() {
            rep.steps += 1;
            let r = s["ref"]
                .as_str()
                .or(s.as_str())
                .unwrap_or("")
                .trim()
                .to_string();
            let c = &table[r.as_str()];
            if c.is_null() {
                rep.unknown += 1;
                continue;
            }
            let ev = c["evidence"].as_array().cloned().unwrap_or_default();
            if ev.is_empty() || !ev.iter().all(cited) {
                rep.citation += 1;
                continue;
            }
            let note = plain(s["note"].as_str().unwrap_or(""), 160);
            if refs.contains(&r) {
                // The same step twice is one step.
                rep.folded += 1;
                let prev = notes.get(&r).cloned().unwrap_or_default();
                if !note.is_empty() && note != prev {
                    notes.insert(r.clone(), plain(&format!("{prev} {note}"), 240));
                }
                continue;
            }
            notes.insert(r.clone(), note);
            refs.push(r);
        }
        let (mut ordered, mut linked, by_model, placed_notes) = order(&refs, table);
        for (r, n) in placed_notes {
            let prev = notes.get(&r).cloned().unwrap_or_default();
            notes.insert(r, plain(&format!("{prev} {n}"), 240));
        }
        rep.model_ordered += by_model;
        if ordered.len() > MAX_STEPS {
            rep.cut += ordered.len() - MAX_STEPS;
            ordered.truncate(MAX_STEPS);
            linked.truncate(MAX_STEPS);
        }
        rep.unlinked += linked.iter().filter(|l| !**l).count();
        let steps: Vec<Value> = ordered
            .iter()
            .zip(&linked)
            .map(|(r, l)| {
                let c = &table[r.as_str()];
                json!({
                    "key": c["key"],
                    "kind": c["kind"],
                    "view": c["view"],
                    "note": notes.get(r).cloned().unwrap_or_default(),
                    "evidence": c["evidence"].as_array().into_iter().flatten().map(|e| json!({"file": e["file"], "line": e["line"], "token": e["token"]})).collect::<Vec<_>>(),
                    "linked": l,
                })
            })
            .collect();
        if steps.len() < 3 || steps[0]["kind"] != "screen" {
            rep.flows_dropped += 1;
            continue;
        }
        let title = plain(f["title"].as_str().unwrap_or(""), 80);
        let title = if title.is_empty() {
            "Journey".to_string()
        } else {
            title
        };
        let mut id = slug(f["id"].as_str().unwrap_or(&title));
        if id.is_empty() {
            id = slug(&title);
        }
        let base = id.clone();
        let mut n = 2;
        while !ids.insert(id.clone()) {
            id = format!("{base}-{n}");
            n += 1;
        }
        out.push(json!({
            "id": id,
            "title": title,
            "entry": steps[0]["key"],
            "origin": "model",
            "steps": steps,
        }));
    }
    (out, rep)
}

/// The store after a model run: journeys for the entries asked about are
/// replaced by the new ones (an entry the model wrote nothing for keeps
/// what it had), and each entry asked about is remembered with its hash and
/// the files it stands on (`{hash, files}`) so it is not asked again until
/// it changes; a new extractor alone, with the code as it was, is not a
/// change (`flows.mjs` `prepare`). What else the store keeps (the screens
/// the map had, the code by content, what is pending) stays.
pub fn merge(store: &Value, todo: &Value, new: Vec<Value>) -> Value {
    let hashes: BTreeMap<String, Value> = todo["entries"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|e| {
            let hash = e["hash"].as_str()?;
            let asked = match e["files"].as_array() {
                Some(files) => json!({ "hash": hash, "files": files }),
                None => json!(hash),
            };
            Some((e["key"].as_str()?.into(), asked))
        })
        .collect();
    let written: BTreeSet<String> = new
        .iter()
        .filter_map(|f| f["entry"].as_str().map(str::to_string))
        .collect();
    // A retrace replaces every journey that came from its entry, including
    // one moved here from a split catch-all (`from`).
    let mut flows: Vec<Value> = store["flows"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|f| !from_of(f).iter().any(|e| written.contains(e)))
        .cloned()
        .collect();
    for mut f in new {
        let entry = f["entry"].as_str().unwrap_or("").to_string();
        let hash = hashes.get(&entry).map(|a| match a {
            Value::String(h) => h.clone(),
            a => a["hash"].as_str().unwrap_or("").to_string(),
        });
        f["hash"] = json!(hash.unwrap_or_default());
        f["from"] = json!([entry]);
        f["_fresh"] = json!(true);
        flows.push(f);
    }
    let flows = dedupe(flows);
    let mut asked: serde_json::Map<String, Value> =
        store["asked"].as_object().cloned().unwrap_or_default();
    for (k, h) in hashes {
        asked.insert(k, h);
    }
    let mut out = match store {
        Value::Object(_) => store.clone(),
        _ => json!({}),
    };
    out["schema"] = json!(SCHEMA);
    out["flows"] = json!(flows);
    out["asked"] = Value::Object(asked);
    out
}

/// The entries a stored journey stands for (`from`, else its entry).
fn from_of(f: &Value) -> BTreeSet<String> {
    let mut out: BTreeSet<String> = f["from"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|e| e.as_str().map(str::to_string))
        .collect();
    if f["from"].as_array().is_none() {
        if let Some(e) = f["entry"].as_str().filter(|e| !e.is_empty()) {
            out.insert(e.to_string());
        }
    }
    out
}

/// A title compared as words: case, punctuation and a leading article
/// ignored (`flows.mjs` `titleWords`).
pub fn title_words(t: &str) -> String {
    let lower = t.to_lowercase();
    let spaced: String = lower
        .chars()
        .map(|c| {
            if c.is_ascii_lowercase() || c.is_ascii_digit() {
                c
            } else {
                ' '
            }
        })
        .collect();
    let mut w: Vec<&str> = spaced.split_whitespace().collect();
    while w.len() > 1 && ["a", "an", "the"].contains(&w[0]) {
        w.remove(0);
    }
    w.join(" ")
}

/// A step's place in plain words (`flows.mjs` `stepLabel`).
pub fn step_label(key: &str) -> String {
    if let Some(r) = key.strip_prefix("screen:") {
        return match r.split_once(':') {
            Some((app, rest)) => format!("{app} {rest}"),
            None => r.to_string(),
        };
    }
    for p in ["part:", "code:"] {
        if let Some(r) = key.strip_prefix(p) {
            return match key.find('#') {
                Some(i) => key[i + 1..].to_string(),
                None => r.to_string(),
            };
        }
    }
    for p in ["req:", "hook:", "event:", "n:"] {
        if let Some(r) = key.strip_prefix(p) {
            return r.to_string();
        }
    }
    key.to_string()
}

fn step_keys(f: &Value) -> Vec<String> {
    f["steps"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|s| {
            s["key"]
                .as_str()
                .filter(|k| !k.is_empty())
                .map(str::to_string)
        })
        .collect()
}

/// Whether two journeys are one (`flows.mjs` `sameJourney`): a journey
/// from a catch-all route and the trace of a screen it was split into with
/// the same goal or end; else the same goal with mostly the same steps (the
/// same last 3, or 60% shared), or 80% of their steps shared.
pub fn same_journey(a: &Value, b: &Value) -> bool {
    let (ka, kb) = (step_keys(a), step_keys(b));
    let sa: BTreeSet<&String> = ka.iter().collect();
    let sb: BTreeSet<&String> = kb.iter().collect();
    let both = sa.intersection(&sb).count();
    let union = sa.union(&sb).count();
    let j = if union == 0 {
        0.0
    } else {
        both as f64 / union as f64
    };
    let last3 = ka.len() >= 3 && kb.len() >= 3 && ka[ka.len() - 3..] == kb[kb.len() - 3..];
    let same_title = title_words(a["title"].as_str().unwrap_or(""))
        == title_words(b["title"].as_str().unwrap_or(""));
    let split_of = |o: &Value, f: &Value| {
        o["split"]
            .as_array()
            .is_some_and(|s| s.iter().any(|k| *k == f["entry"]))
    };
    let same_end = !ka.is_empty() && ka.last() == kb.last();
    if (split_of(a, b) || split_of(b, a)) && (same_title || same_end) {
        return true;
    }
    (same_title && (last3 || j >= 0.6)) || j >= 0.8
}

/// One journey per goal (`flows.mjs` `dedupe`, the same rules, both tested
/// on `floorplan/fixtures/journeys-dedupe.json`). Near-identical journeys
/// are merged into the most complete one (a fresh trace, `_fresh`, first;
/// then the most steps on the map, the most steps, the most cited steps),
/// which stands for all their entries (`from`). Journeys left with the same
/// title are titled by how they differ (where they start, or a step only
/// they take), and every id is its title's.
pub fn dedupe(flows: Vec<Value>) -> Vec<Value> {
    let mut list: Vec<(Value, usize)> = flows
        .into_iter()
        .enumerate()
        .map(|(i, mut f)| {
            f["from"] = json!(from_of(&f).into_iter().collect::<Vec<_>>());
            (f, i)
        })
        .collect();
    let on_map = |f: &Value| {
        step_keys(f)
            .iter()
            .filter(|k| !k.starts_with("code:"))
            .count()
    };
    let steps = |f: &Value| f["steps"].as_array().map(Vec::len).unwrap_or(0);
    let cited = |f: &Value| {
        f["steps"]
            .as_array()
            .into_iter()
            .flatten()
            .filter(|s| {
                s["evidence"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .any(|e| e["line"].as_f64().is_some_and(|l| l >= 1.0))
            })
            .count()
    };
    list.sort_by(|(x, i), (y, j)| {
        (y["_fresh"] == true)
            .cmp(&(x["_fresh"] == true))
            .then(on_map(y).cmp(&on_map(x)))
            .then(steps(y).cmp(&steps(x)))
            .then(cited(y).cmp(&cited(x)))
            .then(i.cmp(j))
    });
    let mut kept: Vec<(Value, usize)> = Vec::new();
    for (f, i) in list {
        if let Some((into, _)) = kept.iter_mut().find(|(k, _)| same_journey(k, &f)) {
            let mut from = from_of(into);
            from.extend(from_of(&f));
            into["from"] = json!(from.into_iter().collect::<Vec<_>>());
            continue;
        }
        kept.push((f, i));
    }
    kept.sort_by_key(|(_, i)| *i);
    let mut out: Vec<Value> = kept.into_iter().map(|(f, _)| f).collect();
    // Titles that still repeat say how the journeys differ.
    let mut groups: Vec<(String, Vec<usize>)> = Vec::new();
    for (i, f) in out.iter().enumerate() {
        let w = title_words(f["title"].as_str().unwrap_or(""));
        match groups.iter_mut().find(|(g, _)| *g == w) {
            Some((_, v)) => v.push(i),
            None => groups.push((w, vec![i])),
        }
    }
    for (_, g) in &groups {
        if g.len() < 2 {
            continue;
        }
        let keys: Vec<Vec<String>> = g.iter().map(|i| step_keys(&out[*i])).collect();
        let starts: Vec<String> = keys
            .iter()
            .map(|k| k.first().map(|s| step_label(s)).unwrap_or_default())
            .collect();
        for (n, i) in g.iter().enumerate() {
            let own = keys[n].iter().find(|k| {
                keys.iter()
                    .enumerate()
                    .all(|(m, o)| m == n || !o.contains(k))
            });
            let base = out[*i]["title"]
                .as_str()
                .filter(|t| !t.is_empty())
                .unwrap_or("Journey")
                .to_string();
            if !starts[n].is_empty() && starts.iter().filter(|s| **s == starts[n]).count() == 1 {
                out[*i]["title"] = json!(format!("{base} from {}", starts[n]));
            } else if let Some(own) = own {
                out[*i]["title"] = json!(format!("{base} through {}", step_label(own)));
            }
        }
    }
    let mut seen = BTreeSet::new();
    for f in out.iter_mut() {
        let title = f["title"]
            .as_str()
            .filter(|t| !t.is_empty())
            .unwrap_or("Journey")
            .to_string();
        let mut t = title.clone();
        let mut n = 2;
        while seen.contains(&title_words(&t)) {
            t = format!("{title} ({n})");
            n += 1;
        }
        seen.insert(title_words(&t));
        f["title"] = json!(t);
    }
    let mut ids = BTreeSet::new();
    for f in out.iter_mut() {
        let s = slug(f["title"].as_str().unwrap_or(""));
        let base = if s.is_empty() {
            "journey".to_string()
        } else {
            s
        };
        let mut id = base.clone();
        let mut n = 2;
        while !ids.insert(id.clone()) {
            id = format!("{base}-{n}");
            n += 1;
        }
        f["id"] = json!(id);
        if let Some(o) = f.as_object_mut() {
            o.remove("_fresh");
        }
    }
    out
}

/// A stored journey as the viewer draws it (`graph.flows`): one step per
/// drawable hop, steps on the same chip folded into one.
pub fn for_viewer(f: &Value) -> Value {
    let mut steps: Vec<Value> = Vec::new();
    let mut linked: Vec<bool> = Vec::new();
    for s in f["steps"].as_array().into_iter().flatten() {
        let Some(r) = s["view"].as_str() else {
            continue;
        };
        let note = s["note"].as_str().unwrap_or("");
        let evidence: Vec<Value> = s["evidence"]
            .as_array()
            .into_iter()
            .flatten()
            .map(|e| json!({"file": e["file"], "line": e["line"]}))
            .collect();
        if let Some(last) = steps.last_mut() {
            if last["ref"] == r {
                let prev = last["note"].as_str().unwrap_or("").to_string();
                last["note"] = json!(format!("{prev} Then {}", lower_first(note)));
                if let Some(ev) = last["evidence"].as_array_mut() {
                    ev.extend(evidence);
                }
                continue;
            }
        }
        steps.push(json!({"ref": r, "note": note, "evidence": evidence}));
        linked.push(s["linked"] != false);
    }
    json!({
        "id": f["id"],
        "title": f["title"],
        "description": f["description"].as_str().unwrap_or(""),
        "steps": steps,
        "custom": true,
        "coderhelm": {"entry": f["entry"], "linked": linked},
    })
}

fn lower_first(s: &str) -> String {
    let mut c = s.chars();
    match c.next() {
        Some(f) => f.to_lowercase().collect::<String>() + c.as_str(),
        None => String::new(),
    }
}

/// The map's flows with the store's journeys in place of the last ones
/// CoderHelm wrote (Floorplan's own flows are kept).
pub fn put_in_graph(graph: &mut Value, store: &Value) {
    let mut flows: Vec<Value> = graph["flows"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|f| f.get("coderhelm").is_none())
        .cloned()
        .collect();
    flows.extend(
        store["flows"]
            .as_array()
            .into_iter()
            .flatten()
            .map(for_viewer),
    );
    graph["flows"] = json!(flows);
    // Journeys still being traced, so the map says so instead of nothing.
    if !graph["coderhelm"].is_object() {
        graph["coderhelm"] = json!({});
    }
    graph["coderhelm"]["journeys_pending"] = json!(store["pending"].as_u64().unwrap_or(0));
}

/// The map's state with one file replaced (or added).
pub fn replace_in_tgz(tgz: &[u8], path: &str, body: &[u8]) -> Result<Vec<u8>, String> {
    let mut ar = tar::Archive::new(flate2::read::GzDecoder::new(tgz));
    let gz = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
    let mut out = tar::Builder::new(gz);
    let mut put = |p: &str, b: &[u8]| -> Result<(), String> {
        let mut h = tar::Header::new_gnu();
        h.set_size(b.len() as u64);
        h.set_mode(0o644);
        h.set_cksum();
        out.append_data(&mut h, p, b).map_err(|e| e.to_string())
    };
    for e in ar.entries().map_err(|e| e.to_string())? {
        let mut e = e.map_err(|e| e.to_string())?;
        if e.header().entry_type() != tar::EntryType::Regular {
            continue;
        }
        let p = e
            .path()
            .map_err(|e| e.to_string())?
            .to_string_lossy()
            .to_string();
        if p.trim_start_matches("./") == path {
            continue;
        }
        let mut buf = Vec::new();
        e.read_to_end(&mut buf).map_err(|e| e.to_string())?;
        put(&p, &buf)?;
    }
    put(path, body)?;
    out.into_inner()
        .and_then(|g| g.finish())
        .map_err(|e| e.to_string())
}

/// One file out of the map's state.
pub fn read_from_tgz(tgz: &[u8], path: &str) -> Option<Vec<u8>> {
    let mut ar = tar::Archive::new(flate2::read::GzDecoder::new(tgz));
    for e in ar.entries().ok()? {
        let mut e = e.ok()?;
        let p = e.path().ok()?.to_string_lossy().to_string();
        if p.trim_start_matches("./") == path {
            let mut buf = Vec::new();
            e.read_to_end(&mut buf).ok()?;
            return Some(buf);
        }
    }
    None
}

/// Asks the model once and checks its answer. Shared by the worker step
/// and the live eval, so both run the same prompt and checker.
pub async fn ask(
    client: &crate::agent::anthropic::AnthropicClient,
    model_id: &str,
    todo: &Value,
    usage: &mut crate::models::TokenUsage,
) -> Result<(Vec<Value>, Checked, Value), String> {
    // One call per journey family in each app, a few at a time.
    let groups = groups(todo);
    let mut flows: Vec<Value> = Vec::new();
    let mut failed = Vec::new();
    for chunk in groups.chunks(4) {
        let calls = chunk.iter().map(|g| async move {
            let mut u = crate::models::TokenUsage::default();
            let text = crate::agent::anthropic::converse_simple(
                client,
                model_id,
                SYSTEM,
                &user_prompt(todo, g),
                &mut u,
            )
            .await
            .map_err(|e| e.to_string());
            (text, u)
        });
        for (text, u) in futures::future::join_all(calls).await {
            usage.merge(&u);
            match text.map(|t| parse_answer(&t)) {
                Ok(Some(a)) => flows.extend(a["flows"].as_array().cloned().unwrap_or_default()),
                Ok(None) => failed.push("the model's answer was not JSON".to_string()),
                Err(e) => failed.push(e),
            }
        }
    }
    if flows.is_empty() && !failed.is_empty() {
        return Err(failed.join("; "));
    }
    let answer = json!({ "flows": flows });
    let (out, rep) = check(&answer, todo);
    Ok((out, rep, answer))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A candidate table as the sandbox writes it, for a made-up fernway
    /// app: the sign-in screen, its request and the service behind it, a
    /// second screen, and a step whose token is no longer on its line.
    fn todo() -> Value {
        let ev = |file: &str, line: u64, token: &str, window: &[&str]| json!({"file": file, "line": line, "token": token, "from": line.saturating_sub(3).max(1), "window": window});
        json!({
            "list": "S1 screen web /login @ fernway-web/app/login/page.tsx:4 requests[R1]\nR1 request POST /api/session @ fernway-web/lib/session.ts:9 then fernway-web/app/api/session/route.ts:3 outside[X1]\nX1 outside Okta @ fernway-api/src/auth.js:1\nS2 screen web /orders @ fernway-web/app/orders/page.tsx:2",
            "entries": [{"id": "S1", "key": "screen:web:/login", "hash": "h1"}],
            "keep": [{"id": "buy-a-book", "title": "Buy a book"}],
            "table": {
                "S1": {"key": "screen:web:/login", "kind": "screen", "view": "f:fernway-web/app/login/page.tsx", "label": "web /login", "next": ["R1"],
                       "evidence": [ev("fernway-web/app/login/page.tsx", 4, "LoginPage", &["", "", "", "export default function LoginPage() {"])]},
                "R1": {"key": "req:POST /api/session", "kind": "request", "view": "r:2", "label": "POST /api/session", "next": ["X1"],
                       "evidence": [ev("fernway-web/lib/session.ts", 9, "/api/session", &["a", "b", "c", "d", "e", "f", "  await fetch('/api/session', {"]),
                                    ev("fernway-web/app/api/session/route.ts", 3, "POST", &["", "", "export async function POST(req) {"])]},
                "X1": {"key": "n:okta", "kind": "outside", "view": "n:okta", "label": "Okta", "next": [],
                       "evidence": [ev("fernway-api/src/auth.js", 1, "@okta/okta-auth-js", &["import { OktaAuth } from '@okta/okta-auth-js';"])]},
                "S2": {"key": "screen:web:/orders", "kind": "screen", "view": "f:fernway-web/app/orders/page.tsx", "label": "web /orders", "next": [],
                       "evidence": [ev("fernway-web/app/orders/page.tsx", 2, "Orders()", &["", "export default function Orders() {"])]},
            }
        })
    }

    #[test]
    fn the_checker_takes_only_listed_ids_whose_lines_still_hold_their_tokens() {
        let answer = json!({"flows": [
            {"id": "sign-in", "title": "Sign in", "steps": [
                {"ref": "S1", "note": "The shopper opens the sign-in page."},
                {"ref": "R1", "note": "The page posts the email -> the session route."},
                {"ref": "R1", "note": "The route checks the password."},
                {"ref": "R9", "note": "An invented request."},
                {"ref": "X1", "note": "Okta checks the password."},
                {"ref": "S2", "note": "The shopper lands on their orders."},
            ]},
            {"id": "too-short", "title": "Too short", "steps": [{"ref": "S1", "note": "a"}, {"ref": "R1", "note": "b"}]},
            {"id": "not-a-screen", "title": "Starts at a request", "steps": [{"ref": "R1", "note": "a"}, {"ref": "X1", "note": "b"}, {"ref": "S1", "note": "c"}]},
        ]});
        let (flows, rep) = check(&answer, &todo());
        // The journey listed from its request comes out from its screen:
        // the code orders it.
        assert_eq!(flows.len(), 2, "{flows:#?}");
        let f = &flows[0];
        assert_eq!(f["entry"], "screen:web:/login");
        let keys: Vec<&str> = f["steps"]
            .as_array()
            .unwrap()
            .iter()
            .map(|s| s["key"].as_str().unwrap())
            .collect();
        assert_eq!(
            keys,
            [
                "screen:web:/login",
                "req:POST /api/session",
                "n:okta",
                "screen:web:/orders"
            ]
        );
        // Words, never arrows; the repeated request folded into one step.
        let note = f["steps"][1]["note"].as_str().unwrap();
        assert!(
            !note.contains("->") && note.contains("then the session route"),
            "{note}"
        );
        assert!(note.contains("checks the password"), "{note}");
        // S2 has no edge from an earlier step: kept, drawn dashed.
        assert_eq!(f["steps"][3]["linked"], false);
        assert_eq!(f["steps"][2]["linked"], true);
        assert_eq!(rep.unknown, 1);
        assert_eq!(rep.folded, 1);
        assert_eq!(rep.unlinked, 1);
        assert_eq!(rep.model_ordered, 1);
        assert_eq!(rep.flows_dropped, 1);
        let second: Vec<&str> = flows[1]["steps"]
            .as_array()
            .unwrap()
            .iter()
            .map(|s| s["key"].as_str().unwrap())
            .collect();
        assert_eq!(
            second,
            ["screen:web:/login", "req:POST /api/session", "n:okta"]
        );

        // A cited line that no longer holds its token is refused.
        let mut moved = todo();
        moved["table"]["X1"]["evidence"][0]["window"] = json!(["import { Auth } from './auth';"]);
        let (flows, rep) = check(&answer, &moved);
        // X1 is cited by two journeys; both are refused.
        assert_eq!(rep.citation, 2);
        assert!(flows[0]["steps"]
            .as_array()
            .unwrap()
            .iter()
            .all(|s| s["key"] != "n:okta"));
    }

    #[test]
    fn the_code_orders_the_chosen_steps_and_the_model_places_only_what_it_cannot() {
        let mut t = todo();
        t["table"]["R2"] = json!({"key": "req:GET /me", "kind": "request", "view": "r:3", "label": "GET /me", "next": ["X1"],
            "evidence": [{"file": "fernway-web/lib/me.ts", "line": 2, "token": "/me", "from": 1, "window": ["", "  fetch('/me')"]}]});
        // Listed out of order, the service twice: the code puts the screen,
        // its request and the service behind it in order, once.
        let answer = json!({"flows": [{"id": "sign-in", "title": "Sign in", "steps": [
            {"ref": "X1", "note": "Okta checks it."},
            {"ref": "R1", "note": "Posts the email."},
            {"ref": "S1", "note": "Opens the page."},
            {"ref": "X1", "note": "Okta answers again."},
            {"ref": "R2", "note": "Loads the shopper."},
            {"ref": "S2", "note": "Lands on the orders."},
        ]}]});
        let (flows, rep) = check(&answer, &t);
        let keys: Vec<&str> = flows[0]["steps"]
            .as_array()
            .unwrap()
            .iter()
            .map(|s| s["key"].as_str().unwrap())
            .collect();
        // R2 and S2 have no edge from the steps before them: they keep the
        // model's place (after R1's service and after R2), drawn dashed.
        assert_eq!(
            keys,
            [
                "screen:web:/login",
                "req:POST /api/session",
                "n:okta",
                "req:GET /me",
                "screen:web:/orders"
            ]
        );
        assert_eq!(
            flows[0]["steps"][2]["note"],
            "Okta checks it. Okta answers again."
        );
        let linked: Vec<bool> = flows[0]["steps"]
            .as_array()
            .unwrap()
            .iter()
            .map(|s| s["linked"] == true)
            .collect();
        assert_eq!(linked, [true, true, true, false, false]);
        assert_eq!(rep.folded, 1);
        assert_eq!(rep.model_ordered, 2);
        // Order alone: a screen's requests by where its code makes them.
        let mut t = todo();
        t["table"]["S1"]["next"] = json!(["R2", "R1"]);
        t["table"]["R2"] = json!({"key": "req:GET /csrf", "kind": "request", "view": "r:4", "label": "GET /csrf", "next": [],
            "evidence": [{"file": "fernway-web/lib/csrf.ts", "line": 1, "token": "/csrf", "from": 1, "window": ["fetch('/csrf')"]}]});
        let (o, l, m, _) = order(
            &["R1".into(), "X1".into(), "S1".into(), "R2".into()],
            &t["table"],
        );
        assert_eq!(o, ["S1", "R2", "R1", "X1"]);
        assert_eq!(l, [true; 4]);
        assert_eq!(m, 0);
    }

    fn request(key: &str, view: &str, next: Value, near: Value, all: bool) -> Value {
        let mut r = json!({"key": key, "kind": "request", "view": view, "label": key, "next": next, "near": near,
            "evidence": [{"file": "fernway-web/lib/api.ts", "line": 1, "token": "fetch", "from": 1, "window": ["fetch()"]}]});
        if all {
            r["all"] = json!("fernway-api/src/proxy.module.ts");
        }
        r
    }

    #[test]
    fn a_service_goes_with_the_request_whose_handler_calls_it_most_directly() {
        let mut t = todo();
        // R1's handler reaches Okta three files down; R2's handler calls it
        // itself.
        t["table"]["S1"]["next"] = json!(["R1", "R2"]);
        t["table"]["R1"] = request(
            "req:POST /api/session",
            "r:1",
            json!(["X1"]),
            json!({"X1": 3}),
            false,
        );
        t["table"]["R2"] = request(
            "req:POST /api/verify",
            "r:2",
            json!(["X1"]),
            json!({"X1": 0}),
            false,
        );
        let (o, _, _, notes) = order(
            &["S1".into(), "R1".into(), "R2".into(), "X1".into()],
            &t["table"],
        );
        assert_eq!(o, ["S1", "R1", "R2", "X1"]);
        assert!(notes.is_empty());
        // As close: the first request that reaches it.
        t["table"]["R1"]["near"] = json!({"X1": 0});
        let (o, _, _, _) = order(
            &["S1".into(), "R1".into(), "R2".into(), "X1".into()],
            &t["table"],
        );
        assert_eq!(o, ["S1", "R1", "X1", "R2"]);
    }

    #[test]
    fn a_service_callback_comes_after_the_last_request_to_that_service() {
        let mut t = todo();
        // Two requests to the payment service; it calls a webhook back.
        t["table"]["S1"]["next"] = json!(["R1", "R2"]);
        t["table"]["R1"] = request(
            "req:POST /pay/session",
            "r:1",
            json!(["X1"]),
            json!({"X1": 0}),
            false,
        );
        t["table"]["R2"] = request(
            "req:POST /pay/confirm",
            "r:2",
            json!(["X1"]),
            json!({"X1": 0}),
            false,
        );
        t["table"]["X1"]["next"] = json!(["A1"]);
        t["table"]["A1"] = json!({"key": "hook:POST /webhook", "kind": "async", "view": "r:9", "label": "webhook", "next": [],
            "evidence": [{"file": "fernway-api/src/webhook.ts", "line": 1, "token": "webhook", "from": 1, "window": ["@Post('webhook')"]}]});
        let refs: Vec<String> = ["S1", "R1", "X1", "A1", "R2"].map(String::from).to_vec();
        let (o, _, _, _) = order(&refs, &t["table"]);
        assert_eq!(o, ["S1", "R1", "X1", "R2", "A1"]);
    }

    #[test]
    fn a_proxy_service_goes_after_the_last_request_through_the_proxy() {
        let mut t = todo();
        // Three requests in a row through one route that forwards every
        // path, then one through another route.
        t["table"]["S1"]["next"] = json!(["R1", "R2", "R3", "R4"]);
        for (id, path) in [("R1", "/proxy/a"), ("R2", "/proxy/b"), ("R3", "/proxy/c")] {
            t["table"][id] = request(
                &format!("req:ALL {path}"),
                "r:7",
                json!(["X1"]),
                json!({"X1": 0}),
                true,
            );
        }
        t["table"]["R4"] = request("req:GET /me", "r:8", json!([]), json!({}), false);
        let refs: Vec<String> = ["S1", "R1", "R2", "R3", "X1", "R4"]
            .map(String::from)
            .to_vec();
        let (o, l, _, notes) = order(&refs, &t["table"]);
        assert_eq!(o, ["S1", "R1", "R2", "R3", "X1", "R4"]);
        assert_eq!(l, [true; 6]);
        assert_eq!(
            notes.get("X1").map(String::as_str),
            Some("The requests before it through the same route use it too.")
        );
        // A screen between requests through the proxy doesn't break the row.
        t["table"]["S2"]["next"] = json!(["R2"]);
        t["table"]["S1"]["next"] = json!(["R1", "S2"]);
        let with_screen: Vec<String> = ["S1", "R1", "X1", "S2", "R2", "R4"]
            .map(String::from)
            .to_vec();
        let (o, _, _, _) = order(&with_screen, &t["table"]);
        assert_eq!(o, ["S1", "R1", "S2", "R2", "X1", "R4"]);
        // A route that names one path keeps the service after its own request.
        for id in ["R1", "R2", "R3"] {
            t["table"][id].as_object_mut().unwrap().remove("all");
        }
        let (o, _, _, notes) = order(&refs, &t["table"]);
        assert_eq!(o, ["S1", "R1", "X1", "R2", "R3", "R4"]);
        assert!(notes.is_empty());
    }

    #[test]
    fn a_journey_has_at_most_max_steps() {
        let mut t = todo();
        let mut steps = vec![json!({"ref": "S1", "note": "start"})];
        for i in 0..30 {
            let id = format!("S{}", i + 10);
            t["table"][&id] = json!({"key": format!("screen:web:/{i}"), "kind": "screen", "view": format!("f:p{i}.tsx"), "label": "x", "next": [],
                "evidence": [{"file": format!("p{i}.tsx"), "line": 1, "token": "Page", "from": 1, "window": ["export default function Page() {}"]}]});
            steps.push(json!({"ref": id, "note": "next"}));
        }
        let (flows, rep) = check(
            &json!({"flows": [{"id": "long", "title": "Long", "steps": steps}]}),
            &t,
        );
        assert_eq!(flows[0]["steps"].as_array().unwrap().len(), MAX_STEPS);
        assert_eq!(rep.cut, 31 - MAX_STEPS);
    }

    #[test]
    fn the_prompt_lists_the_entries_the_kept_journeys_and_the_candidates() {
        let t = todo();
        let p = user_prompt(&t, &groups(&t)[0]);
        assert!(p.contains("- S1 web /login"));
        assert!(p.contains("## Journey family: any"));
        assert!(p.contains("- Buy a book"));
        assert!(p.contains("R1 request POST /api/session"));
        assert!(!SYSTEM.contains('\u{2192}'));
        assert_eq!(
            parse_answer("Here:\n```json\n{\"flows\": []}\n```").unwrap(),
            json!({"flows": []})
        );
        assert!(parse_answer("no json").is_none());
    }

    #[test]
    fn near_identical_journeys_are_one_and_no_two_share_a_title_as_the_sandbox_has_it() {
        // The same cases the sandbox's `dedupe` is tested on.
        let cases: Value = serde_json::from_str(include_str!(
            "../../floorplan/fixtures/journeys-dedupe.json"
        ))
        .unwrap();
        for c in cases.as_array().unwrap() {
            let out = dedupe(c["flows"].as_array().unwrap().clone());
            let got = |k: &str| out.iter().map(|f| f[k].clone()).collect::<Vec<_>>();
            let name = c["name"].as_str().unwrap();
            assert_eq!(json!(got("title")), c["want"]["titles"], "{name}");
            assert_eq!(json!(got("id")), c["want"]["ids"], "{name}");
            assert_eq!(json!(got("from")), c["want"]["from"], "{name}");
            assert!(out.iter().all(|f| f.get("_fresh").is_none()));
            let titles: BTreeSet<String> = out
                .iter()
                .map(|f| title_words(f["title"].as_str().unwrap()))
                .collect();
            assert_eq!(
                titles.len(),
                out.len(),
                "{name}: no two journeys share a title"
            );
            // Running it again changes nothing.
            assert_eq!(dedupe(out.clone()), out, "{name}");
        }
    }

    #[test]
    fn a_retrace_replaces_every_journey_from_its_entry() {
        let step = |k: &str| json!({"key": k, "kind": "screen", "view": "f:x.tsx", "note": "A step.", "evidence": [{"file": "x.tsx", "line": 1, "token": "x"}]});
        let fl = |id: &str, title: &str, entry: &str, from: Option<Value>, keys: &[&str]| {
            let mut f = json!({"id": id, "title": title, "entry": entry, "origin": "trace", "steps": keys.iter().map(|k| step(k)).collect::<Vec<_>>()});
            if let Some(from) = from {
                f["from"] = from;
            }
            f
        };
        let store = json!({"schema": SCHEMA, "flows": [
            // Two older traces of the sign-in screen, under different titles.
            fl("sign-in", "Sign in", "screen:web:/login", None, &["screen:web:/login", "req:POST /api/session", "screen:web:/orders"]),
            fl("log-in-again", "Log in again", "screen:web:/login", None, &["screen:web:/login", "req:POST /api/refresh", "screen:web:/orders"]),
            // A journey moved here from a split catch-all.
            fl("book-an-event", "Book an event", "screen:web:/events/(event)", Some(json!(["screen:web:/[...slug]", "screen:web:/events/(event)"])), &["screen:web:/events/(event)", "req:GET /api/events", "screen:web:/events/booked"]),
            fl("buy-a-book", "Buy a book", "screen:web:/books/:id", None, &["screen:web:/books/:id", "req:POST /api/orders", "screen:web:/orders/placed"]),
        ], "asked": {}});
        let todo = json!({"entries": [{"key": "screen:web:/login", "hash": "h1"}, {"key": "screen:web:/[...slug]", "hash": "h2"}]});
        let new = vec![
            fl(
                "sign-in",
                "Sign in",
                "screen:web:/login",
                None,
                &[
                    "screen:web:/login",
                    "req:POST /auth/login",
                    "n:okta",
                    "screen:web:/orders",
                ],
            ),
            fl(
                "book-an-event",
                "Book an event",
                "screen:web:/[...slug]",
                None,
                &[
                    "screen:web:/[...slug]",
                    "req:POST /api/events/book",
                    "screen:web:/events/booked",
                ],
            ),
        ];
        let m = merge(&store, &todo, new);
        let got: Vec<(String, String, Value)> = m["flows"]
            .as_array()
            .unwrap()
            .iter()
            .map(|f| {
                (
                    f["id"].as_str().unwrap().to_string(),
                    f["title"].as_str().unwrap().to_string(),
                    f["from"].clone(),
                )
            })
            .collect();
        assert_eq!(
            got,
            [
                (
                    "buy-a-book".to_string(),
                    "Buy a book".to_string(),
                    json!(["screen:web:/books/:id"])
                ),
                (
                    "sign-in".to_string(),
                    "Sign in".to_string(),
                    json!(["screen:web:/login"])
                ),
                (
                    "book-an-event".to_string(),
                    "Book an event".to_string(),
                    json!(["screen:web:/[...slug]"])
                ),
            ]
        );
        assert_eq!(
            m["flows"][1]["steps"].as_array().unwrap().len(),
            4,
            "the new trace"
        );
    }

    #[test]
    fn a_merge_replaces_only_the_entries_asked_about_and_remembers_them() {
        let store = json!({"schema": SCHEMA, "flows": [
            {"id": "sign-in", "title": "Old sign in", "entry": "screen:web:/login", "hash": "h0", "steps": []},
            {"id": "buy-a-book", "title": "Buy a book", "entry": "screen:web:/books/:id", "hash": "h2", "steps": []},
        ], "asked": {"screen:web:/books/:id": "h2"}});
        let new = vec![
            json!({"id": "sign-in", "title": "Sign in", "entry": "screen:web:/login", "steps": []}),
        ];
        let m = merge(&store, &todo(), new);
        let titles: Vec<&str> = m["flows"]
            .as_array()
            .unwrap()
            .iter()
            .map(|f| f["title"].as_str().unwrap())
            .collect();
        assert_eq!(titles, ["Buy a book", "Sign in"]);
        assert_eq!(m["flows"][1]["hash"], "h1");
        assert_eq!(m["asked"]["screen:web:/login"], "h1");
        assert_eq!(m["asked"]["screen:web:/books/:id"], "h2");
        // The model wrote nothing for an entry: it keeps what it had.
        let m = merge(&store, &todo(), Vec::new());
        assert_eq!(m["flows"].as_array().unwrap().len(), 2);
        assert_eq!(m["asked"]["screen:web:/login"], "h1");
        // An entry that names the files it stands on is remembered with
        // them, and what else the store keeps stays.
        let mut t = todo();
        t["entries"][0]["files"] = json!(["fernway-web/app/login/page.tsx"]);
        let mut kept = store.clone();
        kept["code"] = json!({"fernway-web/app/login/page.tsx": "c1"});
        kept["screens"] = json!(["screen:web:/login"]);
        let m = merge(&kept, &t, Vec::new());
        assert_eq!(
            m["asked"]["screen:web:/login"],
            json!({"hash": "h1", "files": ["fernway-web/app/login/page.tsx"]})
        );
        assert_eq!(m["code"], kept["code"]);
        assert_eq!(m["screens"], kept["screens"]);
        let m = merge(
            &kept,
            &t,
            vec![json!({"id": "s", "title": "S", "entry": "screen:web:/login", "steps": []})],
        );
        assert_eq!(m["flows"][1]["hash"], "h1");
    }

    #[test]
    fn the_viewer_gets_one_step_per_hop_and_floorplans_own_flows_stay() {
        let stored = json!({"flows": [{"id": "sign-in", "title": "Sign in", "entry": "screen:web:/login", "steps": [
            {"view": "f:fernway-web/app/login/page.tsx", "note": "Opens the page.", "linked": true},
            {"view": "r:2", "note": "Posts the email.", "linked": true},
            {"view": "r:2", "note": "Checks it.", "linked": true},
            {"view": "n:okta", "note": "Okta answers.", "linked": false},
        ]}]});
        let mut g = json!({"flows": [{"id": "fp", "title": "Floorplan's", "steps": []}, {"id": "old", "coderhelm": {}, "steps": []}]});
        put_in_graph(&mut g, &stored);
        let flows = g["flows"].as_array().unwrap();
        assert_eq!(flows.len(), 2);
        assert_eq!(flows[0]["id"], "fp");
        let steps = flows[1]["steps"].as_array().unwrap();
        assert_eq!(steps.len(), 3);
        assert_eq!(steps[1]["note"], "Posts the email. Then checks it.");
        assert_eq!(flows[1]["coderhelm"]["linked"], json!([true, true, false]));
    }

    /// Live: the team's light model on a gold set's candidates, through the
    /// same prompt and checker as the worker. One `<set>.todo.json` per set
    /// in the folder (written by the sandbox's `prepare`); writes
    /// `<set>.flows.json` (the checked journeys), `<set>.answer.json` and
    /// `<set>.usage.json` beside it.
    ///
    /// ```text
    /// APP_MAP_FLOWS_EVAL=/path EVAL_PROVIDER=bedrock EVAL_MODEL=claude-sonnet-5-5 \
    ///   cargo test -p worker live_journeys -- --ignored --nocapture
    /// ```
    #[tokio::test]
    #[ignore = "calls the real model: set APP_MAP_FLOWS_EVAL and EVAL_PROVIDER=bedrock, run with --ignored"]
    async fn live_journeys_on_the_gold_set() {
        let dir = std::path::PathBuf::from(
            std::env::var("APP_MAP_FLOWS_EVAL").expect("APP_MAP_FLOWS_EVAL"),
        );
        let (client, model) = super::super::review_eval::eval_client().await;
        if std::env::var("EVAL_PROVIDER").is_ok_and(|p| p == "bedrock") {
            // As a Bedrock install sends it (CHAT_EVAL_BEDROCK's pattern):
            // Bedrock's request shape, no API-only fields.
            common::model_provider::set_current(
                common::model_provider::Settings {
                    provider: common::model_provider::Provider::Bedrock,
                    ..Default::default()
                },
                common::model_provider::Source::Deploy,
            );
        }
        let mut sets: Vec<_> = std::fs::read_dir(&dir)
            .unwrap()
            .flatten()
            .filter_map(|e| {
                let n = e.file_name().to_string_lossy().to_string();
                n.strip_suffix(".todo.json").map(str::to_string)
            })
            .collect();
        sets.sort();
        for set in sets {
            let todo: Value = serde_json::from_slice(
                &std::fs::read(dir.join(format!("{set}.todo.json"))).unwrap(),
            )
            .unwrap();
            if groups(&todo)
                .iter()
                .all(|g| g["list"].as_str().unwrap_or("").is_empty())
            {
                continue;
            }
            let mut usage = crate::models::TokenUsage::default();
            let started = std::time::Instant::now();
            // A replayed answer (`<set>.replay.json`) goes through the same
            // checker with no model call: how the code orders a given set.
            let replay = std::fs::read(dir.join(format!("{set}.replay.json")))
                .ok()
                .and_then(|b| serde_json::from_slice::<Value>(&b).ok());
            let (flows, rep, answer) = match replay {
                Some(a) => {
                    let (f, r) = check(&a, &todo);
                    (f, r, a)
                }
                None => ask(&client, &model, &todo, &mut usage).await.unwrap(),
            };
            println!(
                "{set}: {} journeys, {:?}, {} in / {} out tokens, ${:.4}, {:.0}s",
                flows.len(),
                rep,
                usage.input_tokens + usage.cache_read_tokens + usage.cache_write_tokens,
                usage.output_tokens,
                usage.cost_usd,
                started.elapsed().as_secs_f64()
            );
            std::fs::write(
                dir.join(format!("{set}.flows.json")),
                serde_json::to_vec_pretty(&flows).unwrap(),
            )
            .unwrap();
            std::fs::write(
                dir.join(format!("{set}.answer.json")),
                serde_json::to_vec_pretty(&answer).unwrap(),
            )
            .unwrap();
            std::fs::write(
                dir.join(format!("{set}.usage.json")),
                serde_json::to_vec_pretty(&json!({
                    "model": model,
                    "input": usage.input_tokens,
                    "cache_read": usage.cache_read_tokens,
                    "cache_write": usage.cache_write_tokens,
                    "output": usage.output_tokens,
                    "cost_usd": usage.cost_usd,
                    "checked": rep,
                    "secs": started.elapsed().as_secs_f64(),
                }))
                .unwrap(),
            )
            .unwrap();
        }
    }

    #[test]
    fn the_store_is_replaced_inside_the_maps_state() {
        let mut b = tar::Builder::new(flate2::write::GzEncoder::new(
            Vec::new(),
            flate2::Compression::fast(),
        ));
        for (p, body) in [
            ("floorplan/architecture.json", &b"{}"[..]),
            (STORE, &b"{\"old\":1}"[..]),
        ] {
            let mut h = tar::Header::new_gnu();
            h.set_size(body.len() as u64);
            h.set_mode(0o644);
            h.set_cksum();
            b.append_data(&mut h, p, body).unwrap();
        }
        let tgz = b.into_inner().unwrap().finish().unwrap();
        let out = replace_in_tgz(&tgz, STORE, b"{\"new\":1}").unwrap();
        assert_eq!(read_from_tgz(&out, STORE).unwrap(), b"{\"new\":1}");
        assert_eq!(
            read_from_tgz(&out, "floorplan/architecture.json").unwrap(),
            b"{}"
        );
    }
}
