//! Voyage intake: from an idea, files, links or tickets to a breakdown.
//!
//! - [`extract`]: reading one uploaded source (Markdown, text, CSV, PDF,
//!   Word, images) within the limits of [`crate::voyage`].
//! - [`require`]: requirements anchored to their quotes, contradictions as
//!   questions with both quotes, a huge spec split by area.
//! - [`breakdown`]: the drafter's JSON made into milestones and items with
//!   the breakdown rules applied.
//! - [`diff`]: a new spec version read against the old, proposed and never
//!   applied without a yes.
//! - [`idea`]: the idea conversation.
//!
//! Storage: uploads go to the team's storage under
//! `teams/{team}/voyages/{id}/sources/` ([`source_key`]), the extracted text
//! beside them ([`text_key`]); both are deleted [`Settings::retention_days`]
//! after the voyage ends or is abandoned ([`due_for_deletion`]), or at once
//! when a source is removed.
//!
//! [`Settings::retention_days`]: crate::voyage::Settings::retention_days

pub mod ask;
pub mod breakdown;
pub mod diff;
pub mod extract;
pub mod idea;
pub mod links;
pub mod require;

use serde::{Deserialize, Serialize};

use crate::voyage::{PassState, ReadPass, Reading, SourceKind, Voyage, VoyageState};

/// The S3 folder of a voyage's sources.
pub fn sources_prefix(team: &str, voyage_id: &str) -> String {
    format!("teams/{team}/voyages/{voyage_id}/sources/")
}

/// Where one uploaded file is kept.
pub fn source_key(team: &str, voyage_id: &str, source_id: &str, version: u32) -> String {
    format!("{}{source_id}/v{version}", sources_prefix(team, voyage_id))
}

/// Where one source's extracted text is kept (JSON of
/// [`extract::Extracted`]).
pub fn text_key(team: &str, voyage_id: &str, source_id: &str, version: u32) -> String {
    format!(
        "{}{source_id}/v{version}.text.json",
        sources_prefix(team, voyage_id)
    )
}

/// Whether a voyage's sources and extracted text are due for deletion: it
/// ended (done) or was abandoned more than `retention_days` ago. `ended_at`
/// is RFC 3339; `now` is unix seconds.
pub fn due_for_deletion(v: &Voyage, ended_at: &str, now: i64) -> bool {
    if !matches!(v.state, VoyageState::Done | VoyageState::Abandoned) {
        return false;
    }
    let Ok(t) = chrono::DateTime::parse_from_rfc3339(ended_at) else {
        return false;
    };
    let days = v.settings.retention_days.clamp(7, 365) as i64;
    now >= t.timestamp() + days * 86_400
}

/// When the voyage ended, for the retention sweep: its `done_at`, else the
/// time of its last abandoning event the caller found.
pub fn ended_at(v: &Voyage, abandoned_at: Option<&str>) -> Option<String> {
    match v.state {
        VoyageState::Done if !v.done_at.is_empty() => Some(v.done_at.clone()),
        VoyageState::Abandoned => abandoned_at
            .map(str::to_string)
            .or_else(|| (!v.done_at.is_empty()).then(|| v.done_at.clone())),
        _ => None,
    }
}

/// A link, by host: the connected service that may fetch it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LinkService {
    Jira,
    Github,
    Figma,
    /// A Google Docs or Confluence page, read through a data source.
    DataSource,
}

/// What a link is and which connected service reads it. `None`: no service
/// CoderHelm connects to reads it, so it isn't fetched.
pub fn link_service(url: &str) -> Option<(LinkService, SourceKind)> {
    let u = url::Url::parse(url.trim()).ok()?;
    if u.scheme() != "https" {
        return None;
    }
    let host = u.host_str()?.to_ascii_lowercase();
    let path = u.path();
    if host.ends_with(".atlassian.net") && path.starts_with("/wiki") {
        return Some((LinkService::DataSource, SourceKind::Doc));
    }
    if host.ends_with(".atlassian.net") || host.ends_with(".jira.com") {
        return Some((LinkService::Jira, SourceKind::Jira));
    }
    if host == "github.com" {
        return Some((LinkService::Github, SourceKind::Github));
    }
    if host == "figma.com" || host == "www.figma.com" {
        return Some((LinkService::Figma, SourceKind::Figma));
    }
    if host == "docs.google.com" || host == "drive.google.com" {
        return Some((LinkService::DataSource, SourceKind::Doc));
    }
    None
}

/// The passes, all waiting.
pub fn fresh_reading() -> Reading {
    Reading {
        passes: ReadPass::ALL
            .iter()
            .map(|p| PassState {
                pass: *p,
                status: "waiting".into(),
                lines: Vec::new(),
            })
            .collect(),
        stopped: None,
        tokens: 0,
    }
}

/// Sets one pass's status and lines (lines replace the pass's own when
/// given).
pub fn set_pass(r: &mut Reading, pass: ReadPass, status: &str, lines: Option<Vec<String>>) {
    if r.passes.is_empty() {
        *r = Reading {
            tokens: r.tokens,
            stopped: r.stopped.clone(),
            ..fresh_reading()
        };
    }
    if let Some(p) = r.passes.iter_mut().find(|p| p.pass == pass) {
        p.status = status.to_string();
        if let Some(l) = lines {
            p.lines = l;
        }
    }
}

/// The state a voyage moves to when a read is asked for: `Reading` from
/// `Describing` or `Breakdown` (a re-read after an answer or a new source);
/// refused otherwise.
/// Whether a new version of a source is read as a spec update: the voyage
/// is created, so its items exist and changes are proposed, never applied.
pub fn may_update(state: VoyageState) -> bool {
    matches!(
        state,
        VoyageState::Creating
            | VoyageState::Running
            | VoyageState::Paused
            | VoyageState::OverBudget
    )
}

/// Whether a voyage may be read from scratch (the breakdown is drafted
/// again): before it is created. After that a new source version is read
/// against the old one instead ([`may_update`]).
pub fn may_read(state: VoyageState) -> bool {
    matches!(
        state,
        VoyageState::Describing | VoyageState::Reading | VoyageState::Breakdown
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn v(state: &str, done_at: &str, days: u16) -> Voyage {
        serde_json::from_value(serde_json::json!({
            "id": "v1", "title": "t", "state": state, "owner": "o", "owner_name": "o",
            "settings": {"retention_days": days}, "created_at": "2026-11-01T00:00:00Z",
            "done_at": done_at,
        }))
        .unwrap()
    }

    #[test]
    fn keys_live_under_the_teams_voyage_folder() {
        assert_eq!(
            source_key("TEAM#acme", "v1", "s1", 2),
            "teams/TEAM#acme/voyages/v1/sources/s1/v2"
        );
        assert!(
            text_key("TEAM#acme", "v1", "s1", 1).starts_with(&sources_prefix("TEAM#acme", "v1"))
        );
    }

    #[test]
    fn retention_counts_from_the_end() {
        let now = chrono::DateTime::parse_from_rfc3339("2026-12-14T00:00:00Z")
            .unwrap()
            .timestamp();
        let done = v("done", "2026-11-10T00:00:00Z", 30);
        assert!(due_for_deletion(
            &done,
            &ended_at(&done, None).unwrap(),
            now
        ));
        let recent = v("done", "2026-12-01T00:00:00Z", 30);
        assert!(!due_for_deletion(&recent, "2026-12-01T00:00:00Z", now));
        let short = v("abandoned", "", 7);
        assert!(due_for_deletion(&short, "2026-12-01T00:00:00Z", now));
        assert_eq!(ended_at(&short, None), None);
        let running = v("running", "", 7);
        assert!(!due_for_deletion(&running, "2026-01-01T00:00:00Z", now));
    }

    #[test]
    fn links_only_through_connected_services() {
        assert_eq!(
            link_service("https://acme.atlassian.net/browse/ACME-517")
                .unwrap()
                .0,
            LinkService::Jira
        );
        assert_eq!(
            link_service("https://acme.atlassian.net/wiki/spaces/X/pages/1")
                .unwrap()
                .1,
            SourceKind::Doc
        );
        assert_eq!(
            link_service("https://github.com/acme/web/issues/12")
                .unwrap()
                .0,
            LinkService::Github
        );
        assert_eq!(
            link_service("https://www.figma.com/file/abc/Checkout")
                .unwrap()
                .0,
            LinkService::Figma
        );
        assert!(link_service("https://example.com/spec").is_none());
        assert!(link_service("http://github.com/acme/web").is_none());
        assert!(link_service("not a link").is_none());
    }

    #[test]
    fn passes_report_live() {
        let mut r = fresh_reading();
        assert_eq!(r.passes.len(), 6);
        set_pass(
            &mut r,
            ReadPass::Code,
            "running",
            Some(vec!["23 files".into()]),
        );
        assert_eq!(r.passes[2].status, "running");
        assert_eq!(r.passes[2].lines, vec!["23 files".to_string()]);
        assert!(may_read(VoyageState::Describing));
        assert!(!may_read(VoyageState::Running));
        assert!(may_update(VoyageState::Running));
        assert!(!may_update(VoyageState::Breakdown));
    }
}
