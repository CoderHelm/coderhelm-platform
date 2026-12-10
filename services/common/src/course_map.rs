//! Navigator reads the team's app map to order tickets.
//!
//! The app map (`app_map`) knows which repositories call an endpoint, which
//! screens and journeys stand on a file, and which cloud resources deploy or
//! start it. Runs already read it; here Navigator's order inference does too.
//!
//! For each ticket the files it touches come from its plan or pull request
//! when one was read, otherwise from the map's own search over the ticket's
//! words (and then only when at least two of its words land on the same
//! place). Each file is looked up with the map's `impact` once, and pairs of
//! tickets are read from those answers:
//!
//! | The map shows | Edge |
//! | --- | --- |
//! | B's file calls an endpoint in A's file | B after A |
//! | B's screen stands on, or imports, a file A changes | B after A |
//! | A's file is a cloud resource that deploys or starts B's file | B after A, deploy order |
//! | A and B touch the same journey | work in sequence, not in parallel |
//!
//! Every edge carries a first line that says why in one sentence with the
//! `file:line` on both sides, so it can be shown as a suggestion that a
//! person accepts or dismisses. Nothing here is a rule until then.
//!
//! No map, an unreadable map, one older than [`STALE_SECS`], or a repository
//! the map does not cover: the reading says so once ([`MapReach::note`]) and
//! Navigator orders from plans and pull requests alone, as before.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;

use serde_json::Value;

use crate::app_map::{self as am, MapIndex};
use crate::course_facts::{ChangeFacts, Source as FactSource, TicketInfo};
use crate::course_model::Evidence;

/// A map older than this is not read for order: what it says about callers
/// may no longer hold (the same bound the run's agents use).
pub const STALE_SECS: i64 = 30 * 24 * 3600;
/// Most files read for one ticket.
const MAX_FILES: usize = 12;
/// Most tickets read.
pub const MAX_TICKETS: usize = 80;
/// Most evidence lines on one edge.
const MAX_EDGE_EVIDENCE: usize = 3;

/// What the gateway found when it asked for the team's map.
#[derive(Debug, Clone, Default)]
pub enum AppMapState {
    /// The team has no map.
    #[default]
    Missing,
    /// There is one but it could not be read just now.
    Unread,
    /// It is older than [`STALE_SECS`].
    Stale,
    /// A map to read.
    Fresh(Arc<Value>),
}

/// Where a ticket's files came from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Basis {
    Plan,
    PullRequest,
    /// The ticket's own words matched places on the map.
    Words,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScreenRef {
    pub name: String,
    pub file: String,
    pub at: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JourneyRef {
    pub id: String,
    pub title: String,
    pub at: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Caller {
    pub from: String,
    pub at: String,
    pub kind: String,
    pub labels: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CloudRef {
    pub id: String,
    pub label: String,
    pub at: String,
}

/// What the map says one file reaches.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct FileReach {
    /// The path on the map (`folder/path`).
    pub path: String,
    /// Endpoints in the file: (`METHOD /path`, `file:line`).
    pub endpoints: Vec<(String, String)>,
    pub callers: Vec<Caller>,
    pub screens: Vec<ScreenRef>,
    pub journeys: Vec<JourneyRef>,
    pub cloud: Vec<CloudRef>,
}

/// What the map says one ticket touches.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TicketReach {
    pub basis: Basis,
    pub files: Vec<FileReach>,
    /// Journeys the ticket touches through its files or its words.
    pub journeys: Vec<JourneyRef>,
    /// Cloud resources among the ticket's own files: (part id, label).
    pub infra: Vec<(String, String)>,
    /// Short names for the ticket card: "Checkout journey", "Orders API".
    pub touches: Vec<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EdgeKind {
    /// The later ticket calls or stands on an endpoint the first changes.
    Endpoint,
    /// The later ticket's screen or code uses shared code the first changes.
    Component,
    /// The first changes a cloud resource that deploys or starts the later.
    Infra,
}

/// One order the map shows: `first` goes before `second`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MapEdge {
    pub first: String,
    pub second: String,
    pub kind: EdgeKind,
    /// The repository the first ticket's change lands in (for a deploy wait).
    pub repo: String,
    pub evidence: Vec<Evidence>,
}

/// Two tickets on the same journey.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SharedJourney {
    pub title: String,
    pub evidence: Vec<Evidence>,
}

/// The map read for one answer: per ticket, plus the one line to say when
/// the map could not be used.
#[derive(Debug, Clone, Default)]
pub struct MapReach {
    pub note: Option<String>,
    pub tickets: BTreeMap<String, TicketReach>,
    /// Map folder to `owner/name`.
    folders: BTreeMap<String, String>,
    /// Files that are a screen.
    screen_files: BTreeSet<String>,
}

fn s(v: &Value) -> String {
    v.as_str().unwrap_or("").to_string()
}

fn arr<'a>(v: &'a Value, k: &str) -> impl Iterator<Item = &'a Value> {
    v[k].as_array().into_iter().flatten()
}

const STOP: [&str; 24] = [
    "the", "and", "for", "with", "from", "that", "this", "into", "when", "make", "add", "fix",
    "update", "support", "should", "after", "before", "have", "page", "ticket", "story", "task",
    "bug", "new",
];

/// The words of a ticket's title worth looking up.
fn words_of(title: &str) -> Vec<String> {
    let mut out: Vec<String> = Vec::new();
    for w in title
        .split(|c: char| !c.is_ascii_alphanumeric())
        .map(str::to_ascii_lowercase)
    {
        if w.len() >= 4 && !STOP.contains(&w.as_str()) && !out.contains(&w) {
            out.push(w);
        }
    }
    out.truncate(6);
    out
}

struct Reader<'a> {
    graph: &'a Value,
    index: MapIndex,
    memo: HashMap<String, FileReach>,
    kinds: HashMap<String, (Option<String>, String, String)>,
    file_part: HashMap<String, String>,
}

impl<'a> Reader<'a> {
    fn new(graph: &'a Value) -> Self {
        let kinds = arr(graph, "nodes")
            .map(|n| {
                (
                    s(&n["id"]),
                    (
                        n["parent"].as_str().map(str::to_string),
                        s(&n["kind"]),
                        s(&n["label"]),
                    ),
                )
            })
            .collect();
        let file_part = arr(graph, "files")
            .map(|f| (s(&f["p"]), s(&f["n"])))
            .collect();
        Reader {
            graph,
            index: MapIndex::of(graph),
            memo: HashMap::new(),
            kinds,
            file_part,
        }
    }

    /// The part a file is in, and the parts above it, nearest first.
    fn chain(&self, path: &str) -> Vec<String> {
        let mut out = Vec::new();
        let mut cur = self.file_part.get(path).cloned().unwrap_or_default();
        for _ in 0..20 {
            if cur.is_empty() {
                break;
            }
            out.push(cur.clone());
            cur = self
                .kinds
                .get(&cur)
                .and_then(|k| k.0.clone())
                .unwrap_or_default();
        }
        out
    }

    fn reach(&mut self, path: &str) -> FileReach {
        if let Some(r) = self.memo.get(path) {
            return r.clone();
        }
        let mut r = FileReach {
            path: path.to_string(),
            ..Default::default()
        };
        if let Some(v) = am::impact(self.graph, path) {
            for e in arr(&v, "endpoints") {
                r.endpoints.push((
                    format!("{} {}", s(&e["method"]), s(&e["path"])),
                    s(&e["at"]),
                ));
            }
            for c in arr(&v, "callers_elsewhere").chain(arr(&v, "callers_here")) {
                r.callers.push(Caller {
                    from: s(&c["from"]),
                    at: s(&c["at"]),
                    kind: s(&c["kind"]),
                    labels: arr(c, "labels")
                        .filter_map(|l| l.as_str().map(|l| l.to_ascii_uppercase()))
                        .collect(),
                });
            }
            for x in arr(&v, "screens") {
                r.screens.push(ScreenRef {
                    name: s(&x["name"]),
                    file: s(&x["file"]),
                    at: s(&x["at"]),
                });
            }
            for j in arr(&v, "journeys") {
                r.journeys.push(JourneyRef {
                    id: s(&j["id"]),
                    title: s(&j["title"]),
                    at: j["at"][0].as_str().unwrap_or("").to_string(),
                });
            }
            for c in arr(&v, "cloud") {
                r.cloud.push(CloudRef {
                    id: s(&c["id"]).trim_start_matches("n:").to_string(),
                    label: s(&c["label"]),
                    at: s(&c["at"]),
                });
            }
        }
        self.memo.insert(path.to_string(), r.clone());
        r
    }

    fn ticket(
        &mut self,
        basis: Basis,
        paths: Vec<String>,
        words_journeys: Vec<JourneyRef>,
    ) -> Option<TicketReach> {
        let files: Vec<FileReach> = paths
            .iter()
            .take(MAX_FILES)
            .map(|p| self.reach(p))
            .collect();
        let mut journeys: Vec<JourneyRef> = Vec::new();
        for j in files
            .iter()
            .flat_map(|f| f.journeys.iter())
            .chain(words_journeys.iter())
        {
            if !journeys.iter().any(|x| x.id == j.id) {
                journeys.push(j.clone());
            }
        }
        let mut infra: Vec<(String, String)> = Vec::new();
        let mut parts: Vec<String> = Vec::new();
        for f in &files {
            for id in self.chain(&f.path) {
                if let Some((_, kind, label)) = self.kinds.get(&id) {
                    if kind == "infra" && !infra.iter().any(|(i, _)| *i == id) {
                        infra.push((id.clone(), label.clone()));
                    }
                }
            }
            if let Some(id) = self.file_part.get(&f.path) {
                if let Some((_, _, label)) = self.kinds.get(id) {
                    if !label.is_empty() && label.len() <= 40 && !parts.contains(label) {
                        parts.push(label.clone());
                    }
                }
            }
        }
        let mut touches: Vec<String> = Vec::new();
        for j in journeys.iter().take(2) {
            let t = j.title.trim();
            if !t.is_empty() {
                touches.push(if t.to_ascii_lowercase().contains("journey") {
                    t.to_string()
                } else {
                    format!("{t} journey")
                });
            }
        }
        touches.extend(parts.into_iter().take(2));
        if journeys.is_empty() {
            for f in &files {
                for sc in f.screens.iter().take(1) {
                    if !sc.name.is_empty() && touches.len() < 4 {
                        touches.push(format!("{} screen", sc.name));
                    }
                }
            }
        }
        touches.dedup();
        touches.truncate(4);
        if files.is_empty() && journeys.is_empty() {
            return None;
        }
        Some(TicketReach {
            basis,
            files,
            journeys,
            infra,
            touches,
        })
    }

    /// The places the ticket's words land on twice or more.
    fn by_words(&mut self, title: &str, repos: &[String]) -> Option<TicketReach> {
        let words = words_of(title);
        if words.len() < 2 {
            return None;
        }
        let mut files: BTreeMap<String, usize> = BTreeMap::new();
        let mut journeys: BTreeMap<String, (usize, String)> = BTreeMap::new();
        for w in &words {
            let found = am::search(self.graph, w);
            let mut seen_files: BTreeSet<String> = BTreeSet::new();
            for f in arr(&found, "files") {
                seen_files.insert(s(&f["path"]));
            }
            for e in arr(&found, "endpoints") {
                seen_files.insert(s(&e["file"]));
            }
            for sc in arr(&found, "screens") {
                seen_files.insert(s(&sc["file"]));
            }
            for f in seen_files.into_iter().filter(|f| !f.is_empty()) {
                *files.entry(f).or_default() += 1;
            }
            for j in arr(&found, "journeys") {
                let e = journeys.entry(s(&j["id"])).or_insert((0, s(&j["title"])));
                e.0 += 1;
            }
        }
        let mut paths: Vec<(usize, String)> = files
            .into_iter()
            .filter(|(p, n)| *n >= 2 && self.in_repos(p, repos))
            .map(|(p, n)| (n, p))
            .collect();
        paths.sort_by(|a, b| b.0.cmp(&a.0).then_with(|| a.1.cmp(&b.1)));
        let paths: Vec<String> = paths.into_iter().take(6).map(|(_, p)| p).collect();
        let js: Vec<JourneyRef> = journeys
            .into_iter()
            .filter(|(_, (n, _))| *n >= 2)
            .map(|(id, (_, title))| JourneyRef {
                id,
                title,
                at: String::new(),
            })
            .collect();
        self.ticket(Basis::Words, paths, js)
    }

    fn in_repos(&self, path: &str, repos: &[String]) -> bool {
        if repos.is_empty() {
            return true;
        }
        let folder = path.split('/').next().unwrap_or("");
        match self.index.repos.get(folder) {
            Some(r) => repos.iter().any(|x| x.eq_ignore_ascii_case(r)),
            None => true,
        }
    }
}

/// Reads the map for the tickets of one board. `items` are (key, title) of
/// the tickets still open.
pub fn read(
    state: &AppMapState,
    items: &[(String, String)],
    changes: &BTreeMap<String, ChangeFacts>,
    tickets: &BTreeMap<String, TicketInfo>,
) -> MapReach {
    let graph = match state {
        AppMapState::Fresh(g) => g.as_ref(),
        _ => {
            return MapReach {
                note: (!items.is_empty()).then(|| {
                    match state {
                        AppMapState::Stale => "The app map is older than a month, so order is read from plans and pull requests only. Build the map again to include it.",
                        AppMapState::Unread => "The app map couldn't be read just now, so order is read from plans and pull requests only.",
                        _ => "No app map is built for this team yet, so order is read from plans and pull requests only.",
                    }
                    .to_string()
                }),
                ..Default::default()
            }
        }
    };
    let mut rd = Reader::new(graph);
    let covered: BTreeSet<String> = rd
        .index
        .repos
        .values()
        .map(|r| r.to_ascii_lowercase())
        .collect();
    let cut: BTreeSet<String> = graph["coderhelm"]["cut"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|c| c.as_str().map(|c| c.to_ascii_lowercase()))
        .collect();
    let mut out = MapReach {
        folders: rd.index.repos.clone(),
        screen_files: arr(graph, "screens").map(|x| s(&x["file"])).collect(),
        ..Default::default()
    };
    let mut missing: BTreeSet<String> = BTreeSet::new();
    for (key, title) in items.iter().take(MAX_TICKETS) {
        let repos: Vec<String> = tickets
            .get(key)
            .map(|t| t.repos.clone())
            .unwrap_or_default();
        let ch = changes.get(key).filter(|c| !c.is_empty());
        let mut used: Vec<String> = repos.clone();
        if let Some(c) = ch {
            used.extend(c.files.iter().map(|f| f.repo.clone()));
        }
        for r in used.into_iter().filter(|r| !r.is_empty()) {
            let l = r.to_ascii_lowercase();
            if !covered.contains(&l) || cut.contains(&l) {
                missing.insert(r);
            }
        }
        let reach = match ch {
            Some(c) => {
                let paths: Vec<String> = c
                    .files
                    .iter()
                    .filter_map(|f| rd.index.map_path(&f.repo, &f.path))
                    .collect();
                let basis = if c.source == FactSource::Diff {
                    Basis::PullRequest
                } else {
                    Basis::Plan
                };
                rd.ticket(basis, paths, Vec::new())
            }
            None => rd.by_words(title, &repos),
        };
        if let Some(r) = reach {
            out.tickets.insert(key.clone(), r);
        }
    }
    if !missing.is_empty() {
        let list: Vec<String> = missing.iter().take(3).cloned().collect();
        let more = missing.len().saturating_sub(3);
        out.note = Some(format!(
            "The app map doesn't cover {}{}, so order for tickets there is read from plans and pull requests only.",
            list.join(", "),
            if more > 0 { format!(" and {more} more") } else { String::new() }
        ));
    }
    out
}

impl MapReach {
    fn evidence(&self, text: String, at: &str) -> Evidence {
        let (path, line) = match at.rsplit_once(':') {
            Some((p, l)) if l.parse::<u32>().is_ok() => (p, l.parse::<u32>().ok()),
            _ => (at, None),
        };
        let folder = path.split('/').next().unwrap_or("");
        Evidence {
            text,
            repo: self.folders.get(folder).cloned(),
            path: (!path.is_empty()).then(|| {
                path.strip_prefix(&format!("{folder}/"))
                    .unwrap_or(path)
                    .to_string()
            }),
            line,
        }
    }

    fn how(&self, t: &TicketReach, key: &str) -> Evidence {
        Evidence {
            text: match t.basis {
                Basis::Words => format!(
                    "{key}'s files come from the app map matching its words: no plan or pull request has been read for it yet."
                ),
                Basis::Plan => format!("{key}'s files come from its plan."),
                Basis::PullRequest => format!("{key}'s files come from its pull request."),
            },
            ..Default::default()
        }
    }

    /// The short names of what a ticket touches, for its card.
    pub fn touches(&self, key: &str) -> Vec<String> {
        self.tickets
            .get(key)
            .map(|t| t.touches.clone())
            .unwrap_or_default()
    }

    /// What the map shows that puts `first` before `second`.
    pub fn edges_between(&self, first: &str, second: &str) -> Vec<MapEdge> {
        let (Some(a), Some(b)) = (self.tickets.get(first), self.tickets.get(second)) else {
            return Vec::new();
        };
        let b_has = |p: &str| b.files.iter().any(|f| f.path == p);
        if a.files.iter().any(|f| b_has(&f.path)) {
            // Same file: a conflict, read elsewhere.
            return Vec::new();
        }
        let mut out: Vec<MapEdge> = Vec::new();
        let mut push = |kind: EdgeKind, repo: String, mut ev: Vec<Evidence>| {
            ev.push(self.how(
                if a.basis == Basis::Words { a } else { b },
                if a.basis == Basis::Words {
                    first
                } else {
                    second
                },
            ));
            out.push(MapEdge {
                first: first.to_string(),
                second: second.to_string(),
                kind,
                repo,
                evidence: ev,
            });
        };
        let repo_of = |p: &str| {
            self.folders
                .get(p.split('/').next().unwrap_or(""))
                .cloned()
                .unwrap_or_default()
        };
        let mut seen_from: BTreeSet<String> = BTreeSet::new();
        for fr in &a.files {
            for c in fr.callers.iter().filter(|c| b_has(&c.from)) {
                if !seen_from.insert(c.from.clone()) {
                    continue;
                }
                let who = if self.screen_files.contains(&c.from) {
                    "screen"
                } else {
                    "code"
                };
                if matches!(c.kind.as_str(), "http" | "webhook") && !fr.endpoints.is_empty() {
                    let ep = fr
                        .endpoints
                        .iter()
                        .find(|(l, _)| c.labels.contains(&l.to_ascii_uppercase()))
                        .unwrap_or(&fr.endpoints[0]);
                    push(
                        EdgeKind::Endpoint,
                        repo_of(&fr.path),
                        vec![
                            self.evidence(
                                format!(
                                    "{second}'s {} calls the endpoint {first} changes ({} called from {})",
                                    if who == "screen" { "screen" } else { "client code" },
                                    ep.1,
                                    c.at
                                ),
                                &ep.1,
                            ),
                            self.evidence(format!("{second} changes {}", c.from), &c.at),
                        ],
                    );
                } else if c.kind == "import" {
                    push(
                        EdgeKind::Component,
                        repo_of(&fr.path),
                        vec![
                            self.evidence(
                                format!(
                                    "{second}'s {who} uses the shared code {first} changes ({}:1 used by {})",
                                    fr.path, c.at
                                ),
                                &format!("{}:1", fr.path),
                            ),
                            self.evidence(format!("{second} changes {}", c.from), &c.at),
                        ],
                    );
                }
            }
            let on_screens: Vec<&ScreenRef> = fr
                .screens
                .iter()
                .filter(|sc| b_has(&sc.file) && !seen_from.contains(&sc.file))
                .collect();
            for sc in on_screens {
                seen_from.insert(sc.file.clone());
                if let Some((label, at)) = fr.endpoints.first() {
                    push(
                        EdgeKind::Endpoint,
                        repo_of(&fr.path),
                        vec![
                            self.evidence(
                                format!(
                                    "{second}'s {} screen calls the endpoint {first} changes ({at} used by {})",
                                    sc.name, sc.at
                                ),
                                at,
                            ),
                            self.evidence(format!("{first} changes {label}"), at),
                        ],
                    );
                } else {
                    push(
                        EdgeKind::Component,
                        repo_of(&fr.path),
                        vec![
                            self.evidence(
                                format!(
                                    "{second} changes the {} screen, which uses the shared component {first} changes ({}:1 used by {})",
                                    sc.name, fr.path, sc.at
                                ),
                                &format!("{}:1", fr.path),
                            ),
                            self.evidence(format!("{second} changes {}", sc.file), &sc.at),
                        ],
                    );
                }
            }
        }
        for (id, label) in &a.infra {
            for fr in &b.files {
                if let Some(c) = fr.cloud.iter().find(|c| c.id == *id) {
                    push(
                        EdgeKind::Infra,
                        repo_of(&fr.path),
                        vec![
                            self.evidence(
                                format!(
                                    "{second}'s {} is deployed or started by {label}, which {first} changes ({})",
                                    fr.path, c.at
                                ),
                                &c.at,
                            ),
                            self.evidence(format!("{first} changes the cloud resource {label}"), &c.at),
                        ],
                    );
                    break;
                }
            }
        }
        out.truncate(MAX_EDGE_EVIDENCE);
        out
    }

    /// The journeys both tickets touch, with the evidence for the first.
    pub fn shared_journeys(&self, a: &str, b: &str) -> Vec<SharedJourney> {
        let (Some(ta), Some(tb)) = (self.tickets.get(a), self.tickets.get(b)) else {
            return Vec::new();
        };
        ta.journeys
            .iter()
            .filter_map(|ja| {
                let jb = tb.journeys.iter().find(|j| j.id == ja.id)?;
                let title = if ja.title.is_empty() { ja.id.clone() } else { ja.title.clone() };
                let mut ev = vec![Evidence {
                    text: format!("{a} and {b} both touch the {title} journey."),
                    ..Default::default()
                }];
                if !ja.at.is_empty() {
                    ev.push(self.evidence(format!("{a} touches {title} at {}", ja.at), &ja.at));
                }
                if !jb.at.is_empty() {
                    ev.push(self.evidence(format!("{b} touches {title} at {}", jb.at), &jb.at));
                }
                if ta.basis == Basis::Words || tb.basis == Basis::Words {
                    ev.push(Evidence {
                        text: "At least one of them is placed on the journey by the app map matching its words: no plan or pull request has been read for it yet.".into(),
                        ..Default::default()
                    });
                }
                Some(SharedJourney { title, evidence: ev })
            })
            .collect()
    }
}

#[cfg(test)]
pub mod fixture {
    use serde_json::{json, Value};

    /// An invented map of an invented shop: an orders API, a web app with a
    /// cart and a checkout screen on one journey, a shared button, and a
    /// queue that starts the API's worker.
    pub fn acme() -> Value {
        json!({
            "schema": "floorplan/graph@1",
            "coderhelm": {"repos": {"api": "acme/api", "web": "acme/web", "infra": "acme/infra"}},
            "nodes": [
                {"id": "web", "parent": null, "label": "Web app", "kind": "app"},
                {"id": "orders-api", "parent": null, "label": "Orders API", "kind": "service"},
                {"id": "orders-queue", "parent": null, "label": "Orders queue", "kind": "infra"}
            ],
            "files": [
                {"p": "api/routes/orders.rs", "name": "orders", "n": "orders-api", "r": "api"},
                {"p": "api/worker.rs", "name": "worker", "n": "orders-api", "r": "api"},
                {"p": "web/src/checkout.tsx", "name": "checkout", "d": "Checkout payment form", "n": "web", "r": "web"},
                {"p": "web/src/cart.tsx", "name": "cart", "n": "web", "r": "web"},
                {"p": "web/src/ui/Button.tsx", "name": "button", "n": "web", "r": "web"},
                {"p": "web/src/profile.tsx", "name": "profile", "n": "web", "r": "web"},
                {"p": "infra/queue.tf", "name": "queue", "n": "orders-queue", "r": "infra"}
            ],
            "routes": [{"m": "POST", "p": "/orders", "f": "api/routes/orders.rs", "l": 42, "name": "Create order"}],
            "links": [
                {"a": "f:web/src/checkout.tsx", "b": "f:api/routes/orders.rs", "k": "http", "route": "r:0",
                 "labels": ["POST /orders"], "evidence": [{"file": "web/src/checkout.tsx", "line": 88}]},
                {"a": "f:web/src/checkout.tsx", "b": "f:web/src/ui/Button.tsx", "k": "import",
                 "evidence": [{"file": "web/src/checkout.tsx", "line": 3}]},
                {"a": "n:orders-queue", "b": "f:api/worker.rs", "k": "starts",
                 "evidence": [{"file": "infra/queue.tf", "line": 7}]}
            ],
            "screens": [
                {"id": "screen:web:/checkout", "url": "/checkout", "name": "Checkout", "app": "web",
                 "file": "web/src/checkout.tsx",
                 "behind": [{"id": "r:0", "kind": "request"}, {"id": "f:web/src/ui/Button.tsx", "kind": "component"}]},
                {"id": "screen:web:/cart", "url": "/cart", "name": "Cart", "app": "web", "file": "web/src/cart.tsx", "behind": []}
            ],
            "flows": [{
                "id": "checkout", "title": "Checkout",
                "steps": [
                    {"ref": "f:web/src/cart.tsx", "evidence": [{"file": "web/src/cart.tsx", "line": 20}]},
                    {"ref": "f:web/src/checkout.tsx", "evidence": [{"file": "web/src/checkout.tsx", "line": 88}]},
                    {"ref": "f:api/routes/orders.rs", "evidence": [{"file": "api/routes/orders.rs", "line": 42}]}
                ]
            }]
        })
    }
}

#[cfg(test)]
mod tests {
    use super::fixture::acme;
    use super::*;
    use crate::course_facts::{FileRef, SCHEMA};

    fn plan(key: &str, files: &[(&str, &str)]) -> (String, ChangeFacts) {
        (
            key.into(),
            ChangeFacts {
                item: key.into(),
                source: FactSource::Plan,
                schema: SCHEMA,
                files: files
                    .iter()
                    .map(|(r, p)| FileRef {
                        repo: (*r).into(),
                        path: (*p).into(),
                    })
                    .collect(),
                ..Default::default()
            },
        )
    }

    fn reach(items: &[(&str, &str)], changes: Vec<(String, ChangeFacts)>) -> MapReach {
        let items: Vec<(String, String)> = items
            .iter()
            .map(|(k, t)| ((*k).into(), (*t).into()))
            .collect();
        read(
            &AppMapState::Fresh(Arc::new(acme())),
            &items,
            &changes.into_iter().collect(),
            &BTreeMap::new(),
        )
    }

    #[test]
    fn the_endpoint_goes_before_the_screen_that_calls_it_and_the_line_says_where() {
        let r = reach(
            &[("SHOP-1", "Orders"), ("SHOP-2", "Checkout")],
            vec![
                plan("SHOP-1", &[("acme/api", "routes/orders.rs")]),
                plan("SHOP-2", &[("acme/web", "src/checkout.tsx")]),
            ],
        );
        let e = r.edges_between("SHOP-1", "SHOP-2");
        assert_eq!(e[0].kind, EdgeKind::Endpoint);
        assert_eq!(
            e[0].evidence[0].text,
            "SHOP-2's screen calls the endpoint SHOP-1 changes (api/routes/orders.rs:42 called from web/src/checkout.tsx:88)"
        );
        assert_eq!(e[0].evidence[0].repo.as_deref(), Some("acme/api"));
        assert_eq!(e[0].evidence[0].path.as_deref(), Some("routes/orders.rs"));
        assert_eq!(e[0].evidence[0].line, Some(42));
        // Not the other way round.
        assert!(r.edges_between("SHOP-2", "SHOP-1").is_empty());
    }

    #[test]
    fn a_shared_component_goes_before_the_screen_that_uses_it() {
        let r = reach(
            &[("SHOP-3", "Button"), ("SHOP-2", "Checkout")],
            vec![
                plan("SHOP-3", &[("acme/web", "src/ui/Button.tsx")]),
                plan("SHOP-2", &[("acme/web", "src/checkout.tsx")]),
            ],
        );
        let e = r.edges_between("SHOP-3", "SHOP-2");
        assert_eq!(e.len(), 1);
        assert_eq!(e[0].kind, EdgeKind::Component);
        assert!(e[0].evidence[0].text.contains("SHOP-2"), "{:?}", e[0]);
        assert!(e[0].evidence[0].text.contains("web/src/ui/Button.tsx:1"));
        assert!(e[0].evidence[0].text.contains("web/src/checkout.tsx"));
    }

    #[test]
    fn a_cloud_resource_goes_before_the_service_it_starts() {
        let r = reach(
            &[("SHOP-4", "Queue"), ("SHOP-1", "Worker")],
            vec![
                plan("SHOP-4", &[("acme/infra", "queue.tf")]),
                plan("SHOP-1", &[("acme/api", "worker.rs")]),
            ],
        );
        let e = r.edges_between("SHOP-4", "SHOP-1");
        assert_eq!(e[0].kind, EdgeKind::Infra);
        assert!(e[0].evidence[0].text.contains("Orders queue"));
        assert!(e[0].evidence[0].text.contains("infra/queue.tf:7"));
    }

    #[test]
    fn two_tickets_on_one_journey_are_found_and_named() {
        let r = reach(
            &[("SHOP-5", "Cart"), ("SHOP-2", "Checkout")],
            vec![
                plan("SHOP-5", &[("acme/web", "src/cart.tsx")]),
                plan("SHOP-2", &[("acme/web", "src/checkout.tsx")]),
            ],
        );
        let j = r.shared_journeys("SHOP-5", "SHOP-2");
        assert_eq!(j.len(), 1);
        assert_eq!(j[0].title, "Checkout");
        assert!(j[0].evidence[0]
            .text
            .contains("both touch the Checkout journey"));
        assert_eq!(r.touches("SHOP-5")[0], "Checkout journey");
    }

    #[test]
    fn a_ticket_with_no_plan_is_placed_by_its_words_and_says_so() {
        let r = reach(&[("SHOP-6", "Fix the checkout payment form")], vec![]);
        let t = &r.tickets["SHOP-6"];
        assert_eq!(t.basis, Basis::Words);
        assert!(t.files.iter().any(|f| f.path == "web/src/checkout.tsx"));
        // One word is never enough.
        let one = reach(&[("SHOP-7", "Checkout")], vec![]);
        assert!(one.tickets.is_empty());
    }

    #[test]
    fn no_map_a_stale_map_and_an_uncovered_repository_say_so_once() {
        let items = vec![("SHOP-1".to_string(), "Orders".to_string())];
        for (state, word) in [
            (AppMapState::Missing, "No app map"),
            (AppMapState::Stale, "older than a month"),
            (AppMapState::Unread, "couldn't be read"),
        ] {
            let r = read(&state, &items, &BTreeMap::new(), &BTreeMap::new());
            assert!(r.tickets.is_empty());
            assert!(r.note.unwrap().contains(word));
        }
        let none = read(
            &AppMapState::Missing,
            &[],
            &BTreeMap::new(),
            &BTreeMap::new(),
        );
        assert!(none.note.is_none());
        let r = reach(
            &[("SHOP-8", "Billing")],
            vec![plan("SHOP-8", &[("acme/billing", "src/pay.rs")])],
        );
        assert!(r.note.unwrap().contains("doesn't cover acme/billing"));
    }
}
