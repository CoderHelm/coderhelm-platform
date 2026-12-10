//! The worker's side of the app map's usage record (`common::app_map_use`):
//! what a run's agents looked up, and what the map caused. Every call here
//! ends in `common::app_map_use::record_in_background`, so a lookup never
//! waits on its record and a lost record never fails a run.
//!
//! - Lookups: [`lookup`], called by the one place a run's agent reaches the
//!   map (`RepoGraphs::handle`).
//! - Outcomes: [`plan_sent_back`], [`affected_elsewhere`] (plan), [`review`]
//!   (the reviewer's breaking-change findings), and the hooks
//!   [`navigator_suggested`] and [`navigator_accepted`] for Navigator.

use common::app_map_use::{self as mu, agent, outcome, MapUse};
use serde_json::Value;

use crate::WorkerState;

/// The work a use belongs to.
#[derive(Debug, Clone, Default)]
pub struct Work {
    pub team_id: String,
    pub run_id: String,
    /// `owner/name`.
    pub repo: String,
    pub pr: u64,
    /// A ticket id, or `#12` for an issue.
    pub ticket: String,
}

impl Work {
    pub fn new(team_id: &str, run_id: &str, repo: &str, pr: u64, ticket: &str) -> Work {
        Work {
            team_id: team_id.into(),
            run_id: run_id.into(),
            repo: repo.into(),
            pr,
            ticket: ticket.into(),
        }
    }
}

/// The ticket in a run's origin: `owner/name#12` is `#12`, `owner/name ·
/// CPM-1` is `CPM-1`.
pub fn ticket_of(origin: &str) -> String {
    if let Some((_, t)) = origin.split_once(" · ") {
        return t.trim().to_string();
    }
    match origin.rsplit_once('#') {
        Some((_, n)) if n.chars().all(|c| c.is_ascii_digit()) && !n.is_empty() => {
            format!("#{n}")
        }
        _ => String::new(),
    }
}

fn keep(state: &WorkerState, work: &Work, ev: MapUse) {
    let ev = ev.at_work(&work.run_id, &work.repo, work.pr, &work.ticket);
    mu::record_in_background(
        &state.dynamo,
        &state.config.settings_table_name,
        &work.team_id,
        ev,
    );
}

/// One lookup an agent made on the map, with what came back.
pub fn lookup(
    state: &WorkerState,
    work: &Work,
    agent_name: &str,
    tool: &str,
    input: &Value,
    result: &str,
) {
    let at = chrono::Utc::now().to_rfc3339();
    keep(
        state,
        work,
        MapUse::lookup(agent_name, tool, input, result, &at),
    );
}

/// A plan went back because the map showed places it left out.
pub fn plan_sent_back(state: &WorkerState, work: &Work, gaps: &[String]) {
    if gaps.is_empty() {
        return;
    }
    let found = gaps
        .first()
        .and_then(|g| g.split(": ").last())
        .unwrap_or("")
        .to_string();
    let at = chrono::Utc::now().to_rfc3339();
    keep(
        state,
        work,
        MapUse::outcome(
            agent::PLANNER,
            outcome::PLAN_SENT_BACK,
            gaps.len() as u32,
            &found,
            &at,
        ),
    );
}

/// Places the `## Affected elsewhere` section of a design lists.
pub fn affected_places(design: &str) -> usize {
    let mut inside = false;
    let mut n = 0;
    for l in design.lines() {
        let t = l.trim();
        if t.starts_with("## ") {
            inside = t.eq_ignore_ascii_case(super::run_map::AFFECTED_HEADING);
            continue;
        }
        if inside
            && (t.starts_with("- ") || t.starts_with("* "))
            && !t.contains("None found on the app map")
        {
            n += 1;
        }
    }
    n
}

/// A kept plan carries an "Affected elsewhere" section with places in it.
pub fn affected_elsewhere(state: &WorkerState, work: &Work, design: &str) {
    let n = affected_places(design);
    if n == 0 {
        return;
    }
    let at = chrono::Utc::now().to_rfc3339();
    keep(
        state,
        work,
        MapUse::outcome(
            agent::PLANNER,
            outcome::AFFECTED_ELSEWHERE,
            n as u32,
            "",
            &at,
        ),
    );
}

/// The endpoints a pull request changes that other repositories call, as
/// the reviewer was shown them: `(METHOD /path, callers as file:line)`.
pub type Flagged = Vec<(String, Vec<String>)>;

/// The findings of a review that name a caller or an endpoint the map
/// showed: the breaking changes the map caused. `findings` are `(file,
/// title, body)`.
pub fn breaking_findings(flagged: &Flagged, findings: &[(String, String, String)]) -> Vec<String> {
    let mut out = Vec::new();
    for (endpoint, callers) in flagged {
        let path = endpoint.split_once(' ').map(|(_, p)| p).unwrap_or(endpoint);
        let named = findings.iter().any(|(_, title, body)| {
            let text = format!("{title}\n{body}");
            callers
                .iter()
                .any(|c| c.split(" (").next().is_some_and(|loc| text.contains(loc)))
                || (!path.is_empty() && text.contains(path))
        });
        if named {
            let first = callers
                .first()
                .map(|c| c.split(" (").next().unwrap_or(c))
                .unwrap_or("");
            out.push(format!("{endpoint} is called from {first}"));
        }
    }
    out
}

/// A review ran with the map: what it raised that the map showed, and a
/// marker a later review settles ("people acted on it").
pub fn review(
    state: &WorkerState,
    work: &Work,
    flagged: &Flagged,
    findings: &[(String, String, String)],
) {
    let raised = breaking_findings(flagged, findings);
    let at = chrono::Utc::now().to_rfc3339();
    for r in &raised {
        keep(
            state,
            work,
            MapUse::outcome(agent::REVIEWER, outcome::BREAKING_CHANGE, 1, r, &at),
        );
    }
    if !flagged.is_empty() || !raised.is_empty() {
        keep(
            state,
            work,
            MapUse::outcome(
                agent::REVIEWER,
                outcome::REVIEW_CHECKED,
                raised.len() as u32,
                "",
                &at,
            ),
        );
    }
}

/// Hook for Navigator (called once the `navigator-app-map` branch lands): it suggested an order from what the map shows
/// (`n` items ordered, `found` says why in a few words).
#[allow(dead_code)]
pub fn navigator_suggested(state: &WorkerState, team_id: &str, n: u32, found: &str) {
    let at = chrono::Utc::now().to_rfc3339();
    keep(
        state,
        &Work::new(team_id, "", "", 0, ""),
        MapUse::outcome(
            agent::NAVIGATOR,
            outcome::NAVIGATOR_SUGGESTED,
            n,
            found,
            &at,
        ),
    );
}

/// Hook for Navigator: a person accepted the order the map suggested.
#[allow(dead_code)]
pub fn navigator_accepted(state: &WorkerState, team_id: &str, n: u32) {
    let at = chrono::Utc::now().to_rfc3339();
    keep(
        state,
        &Work::new(team_id, "", "", 0, ""),
        MapUse::outcome(agent::NAVIGATOR, outcome::NAVIGATOR_ACCEPTED, n, "", &at),
    );
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_ticket_is_read_from_the_origin() {
        assert_eq!(ticket_of("acme/api · CPM-123"), "CPM-123");
        assert_eq!(ticket_of("acme/api#12"), "#12");
        assert_eq!(ticket_of("acme/api"), "");
    }

    #[test]
    fn affected_places_counts_bullets_under_the_heading_only() {
        let d = "## Approach\n- a\n## Affected elsewhere\n- web/cart.ts:10 calls it\n- mobile/o.ts:9\n\n## Risks\n- x\n";
        assert_eq!(affected_places(d), 2);
        assert_eq!(
            affected_places("## Affected elsewhere\n- None found on the app map.\n"),
            0
        );
        assert_eq!(affected_places("## Approach\n- a\n"), 0);
    }

    #[test]
    fn a_review_that_names_a_caller_raised_the_breaking_change() {
        let flagged: Flagged = vec![(
            "GET /orders".into(),
            vec!["web/cart.ts:10 (acme/web)".into()],
        )];
        let named = vec![(
            "src/orders.ts".to_string(),
            "Breaking change".to_string(),
            "The response drops `total`; web/cart.ts:10 reads it.".to_string(),
        )];
        let r = breaking_findings(&flagged, &named);
        assert_eq!(
            r,
            vec!["GET /orders is called from web/cart.ts:10".to_string()]
        );
        let silent = vec![("a.ts".to_string(), "Typo".to_string(), "nit".to_string())];
        assert!(breaking_findings(&flagged, &silent).is_empty());
    }

    /// The source of a file without its tests.
    fn production(src: &str) -> &str {
        src.split("#[cfg(test)]").next().unwrap_or(src)
    }

    fn rs_files(dir: &std::path::Path, out: &mut Vec<std::path::PathBuf>) {
        for e in std::fs::read_dir(dir).unwrap().flatten() {
            let p = e.path();
            if p.is_dir() {
                rs_files(&p, out);
            } else if p.extension().is_some_and(|x| x == "rs") {
                out.push(p);
            }
        }
    }

    /// Architecture: every place in the worker that reads the map goes
    /// through the usage record, and nothing but `common::app_map_use`
    /// writes a `MAPUSE#` row.
    #[test]
    fn every_map_lookup_goes_through_the_one_recorder() {
        let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
        let mut files = Vec::new();
        rs_files(&root, &mut files);
        let mut readers = 0;
        for f in &files {
            let name = f.file_name().unwrap().to_string_lossy().to_string();
            let src = std::fs::read_to_string(f).unwrap();
            let prod = production(&src);
            // Nobody else writes the rows.
            assert!(
                !prod.contains("\"MAPUSE#"),
                "{name} writes MAPUSE# itself; use common::app_map_use::record"
            );
            // Whoever runs a map lookup for an agent records it.
            // `run_map.rs` holds the map itself; its one door to an agent
            // is `RepoGraphs::handle`, checked below.
            let reads = prod.contains("Lookups::new") || prod.contains(".and_then(|m| m.handle(");
            // `app_map_trace.rs` is the map's own build reading its draft
            // (not a use of the map by work), so it is exempt too.
            if reads && !["map_use.rs", "run_map.rs", "app_map_trace.rs"].contains(&name.as_str()) {
                readers += 1;
                assert!(
                    prod.contains("map_use::lookup(") || prod.contains("app_map_use::"),
                    "{name} reads the app map without recording the use (map_use::lookup)"
                );
            }
        }
        assert!(
            readers >= 1,
            "found no map reader: the test's pattern is stale"
        );
        assert_eq!(
            files
                .iter()
                .filter(|f| std::fs::read_to_string(f)
                    .map(|s| production(&s).contains(".and_then(|m| m.handle("))
                    .unwrap_or(false))
                .count(),
            1,
            "RunMap::handle has one caller: RepoGraphs::handle"
        );
        // The one reader is RepoGraphs::handle, and it records right where
        // the map answers.
        let g = std::fs::read_to_string(root.join("passes/code_graph.rs")).unwrap();
        let at = g.find(".and_then(|m| m.handle(").unwrap();
        assert!(g[at..at + 600].contains("map_use::lookup("));
    }

    /// Architecture: the outcomes are recorded where the map caused them.
    #[test]
    fn the_outcomes_are_recorded_where_the_map_caused_them() {
        let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src/passes");
        let plan = std::fs::read_to_string(root.join("plan.rs")).unwrap();
        assert!(plan.contains("map_use::plan_sent_back("));
        assert!(plan.contains("map_use::affected_elsewhere("));
        let review = std::fs::read_to_string(root.join("review_pr.rs")).unwrap();
        assert!(review.contains("map_use::review("));
    }
}
