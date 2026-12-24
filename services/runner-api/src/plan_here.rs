//! Planning on the person's own machine, and the models a local run uses.
//!
//! A started run is planned by CoderHelm's planner. When its assignee's
//! machine is set up with "Run my tickets on my machine" on, and "Plan on
//! this Mac too" is on (the default), the plan pass is offered to that
//! machine first, as a round of kind [`crate::run::RoundKind::Plan`]: the
//! same offer, claim, lease, progress stream and finish as a coding round.
//! The machine runs Claude read-only in the plan folder ([`pick_folder`])
//! and sends the plan back ([`PlanSubmit`]); CoderHelm keeps it exactly as
//! it keeps a plan written in its cloud, runs the same plan checks on it,
//! and the run goes on from there. When the machine is offline or busy past
//! [`PLAN_WAIT_SECS`], the cloud plans it and the run says why
//! ([`PlanReason`]).
//!
//! Models: a local round runs on the team's CoderHelm models (the planning
//! model for a plan round, the coding model for a coding round), passed to
//! Claude Code with `--model`, unless the person chose their own
//! ([`crate::machines::PersonSettings::plan_model`] and `code_model`). When
//! the person's Claude plan can't use it, the runner falls back to the next
//! one in [`crate::run::Limits::fallback_models`], then to the plan's own
//! default, and says so ([`model_note`]).

use serde::{Deserialize, Serialize};
use std::path::{Path, PathBuf};

/// The plan round's number: before the first coding round (round 1).
pub const PLAN_ROUND: u32 = 0;

/// How long a plan waits for the person's machine (offline, or busy with
/// another ticket) before the cloud plans it.
pub const PLAN_WAIT_SECS: i64 = 120;

/// The longest plan the server takes from a machine.
pub const PLAN_MAX_BYTES: usize = 200 * 1024;

/// Where a run's plan is written.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum PlanOn {
    /// CoderHelm's cloud.
    #[default]
    Cloud,
    /// The assignee's own machine.
    Mac,
}

impl PlanOn {
    pub fn as_str(self) -> &'static str {
        match self {
            PlanOn::Cloud => "cloud",
            PlanOn::Mac => "mac",
        }
    }
    pub fn parse(s: &str) -> Option<Self> {
        match s.trim() {
            "cloud" | "coderhelm" => Some(PlanOn::Cloud),
            "mac" | "local" | "machine" => Some(PlanOn::Mac),
            _ => None,
        }
    }
}

/// Why the plan was written where it was.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum PlanReason {
    /// "Plan on this Mac too" is on and the machine took it.
    MacSetting,
    /// Someone chose "Plan on: My Mac" for this run.
    ChoseMac,
    /// Someone chose "Plan on: CoderHelm" for this run.
    ChoseCloud,
    /// The person turned "Plan on this Mac too" off.
    SettingOff,
    /// The run doesn't go to the person's machine at all (local runs off,
    /// not assigned, their machine switched off, the team's policy).
    NotLocal,
    /// The ticket has no assignee CoderHelm could find (nobody in the
    /// tracker, or nobody the run could read), so nobody's Mac takes it.
    NoAssignee,
    /// The machine was offline past the short wait.
    MacOffline,
    /// The machine was busy with another ticket past the short wait.
    MacBusy,
    /// The machine reported a problem (signed out, too old).
    MacNotReady,
    /// The machine started the plan and couldn't finish it.
    MacStopped,
}

impl PlanReason {
    pub fn as_str(self) -> &'static str {
        match self {
            PlanReason::MacSetting => "mac_setting",
            PlanReason::ChoseMac => "chose_mac",
            PlanReason::ChoseCloud => "chose_cloud",
            PlanReason::SettingOff => "setting_off",
            PlanReason::NotLocal => "not_local",
            PlanReason::NoAssignee => "no_assignee",
            PlanReason::MacOffline => "mac_offline",
            PlanReason::MacBusy => "mac_busy",
            PlanReason::MacNotReady => "mac_not_ready",
            PlanReason::MacStopped => "mac_stopped",
        }
    }
    pub fn parse(s: &str) -> Option<Self> {
        serde_json::from_value(serde_json::Value::String(s.to_string())).ok()
    }
    /// The run page's words, after "Planned in CoderHelm's cloud" or
    /// "Planning on <machine>".
    pub fn words(self) -> &'static str {
        match self {
            PlanReason::MacSetting => "Plan on this Mac too is on",
            PlanReason::ChoseMac => "you chose your Mac for this run",
            PlanReason::ChoseCloud => "you chose CoderHelm for this run",
            PlanReason::SettingOff => "Plan on this Mac too is off",
            PlanReason::NotLocal => "this run doesn't go to your Mac",
            PlanReason::NoAssignee => "no assignee was found for this ticket",
            PlanReason::MacOffline => "your Mac was offline",
            PlanReason::MacBusy => "your Mac was busy with another ticket",
            PlanReason::MacNotReady => "your Mac reported a problem",
            PlanReason::MacStopped => "your Mac couldn't finish the plan",
        }
    }
}

/// What a plan round works from, besides the ticket: CoderHelm's planner
/// instructions (the same the cloud planner gets) and the repositories the
/// plan may read. Content from CoderHelm, not from the ticket.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct PlanPrompt {
    /// The planner's system instructions.
    pub system: String,
    /// The planner's request (the ticket, its history and context).
    pub ask: String,
    /// The repositories (`owner/name`) the plan may read, the ticket's own
    /// first.
    #[serde(default)]
    pub repos: Vec<String>,
    /// The team's own agents that review the plan once it is written, each
    /// in a session of its own.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub reviewers: Vec<PlanReviewer>,
}

/// The longest one review of a plan may take, in minutes.
pub const PLAN_REVIEW_MINUTES: u64 = 5;

/// How many reviews of a plan run at the same time.
pub const PLAN_REVIEWS_AT_ONCE: usize = 3;

/// The most reviews a plan comes back with, and the most of each kept.
pub const PLAN_REVIEWS_MAX: usize = 4;
pub const PLAN_REVIEW_MAX_BYTES: usize = 12_000;

/// One of the team's agents that reviews plans: what it is told and asked,
/// the same as when CoderHelm's cloud runs it.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct PlanReviewer {
    pub name: String,
    /// Where its file is: the repository and the path.
    pub repo: String,
    pub path: String,
    pub instructions: String,
    pub question: String,
    #[serde(default)]
    pub model: String,
}

/// How a review of a plan went.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum PlanReviewOutcome {
    Answered,
    /// Claude was signed out on the machine.
    SignedOut,
    /// The person's Claude plan reached its limit.
    PlanLimit,
    /// It didn't start, stopped or gave no answer: never an approval.
    #[default]
    #[serde(other)]
    Failed,
}

/// One reviewer's answer: its gaps, or `none`.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct PlanReview {
    pub name: String,
    pub repo: String,
    pub path: String,
    #[serde(default)]
    pub outcome: PlanReviewOutcome,
    #[serde(default)]
    pub answer: String,
}

/// `POST /api/runner/runs/{run_id}/plan`: the plan a plan round wrote.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct PlanSubmit {
    pub round: u32,
    pub epoch: u64,
    /// The plan document, in the planner's format.
    pub text: String,
    /// The plan folder as the person sees it (`~/code`).
    #[serde(default)]
    pub folder: String,
    /// The model that wrote it (from Claude's own start line).
    #[serde(default)]
    pub model: String,
    /// What the reviewers it was given said; one per reviewer.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub reviews: Vec<PlanReview>,
}

/// The answer to [`PlanSubmit`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct PlanTaken {
    pub taken: bool,
}

// ── The plan folder ────────────────────────────────────────────────────

/// A folder holding more git repositories than this is too wide to plan
/// in (each one is scanned).
pub const MAX_REPOS_IN_FOLDER: usize = 40;

/// Folders a plan never runs in, under the person's home.
const NEVER_UNDER_HOME: &[&str] = &["Documents", "Desktop", "Downloads", "Library"];

/// The folder a plan runs in, and why.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Picked {
    pub folder: PathBuf,
    pub why: FolderWhy,
}

/// Why that folder.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FolderWhy {
    /// The person chose it.
    Chosen,
    /// One repository: its own clone.
    OneRepo,
    /// The nearest folder holding every picked clone.
    CommonParent,
    /// The clones share no sensible parent: the ticket's repository's own
    /// clone.
    Scattered,
}

/// Whether `dir` is a folder no plan runs in: the home folder itself or
/// anything above it, or Documents, Desktop, Downloads or Library under it.
pub fn refused_folder(dir: &Path, home: &Path) -> bool {
    if home.starts_with(dir) {
        return true;
    }
    NEVER_UNDER_HOME.iter().any(|n| dir == home.join(n))
}

/// The nearest folder holding every path, if any.
pub fn common_parent(paths: &[PathBuf]) -> Option<PathBuf> {
    let first = paths.first()?;
    let mut common: PathBuf = first.clone();
    for p in &paths[1..] {
        while !p.starts_with(&common) {
            if !common.pop() {
                return None;
            }
        }
    }
    Some(common)
}

/// The plan folder by default. `clones` are the picked repositories'
/// clones on this machine, the ticket's own (`own`) among them;
/// `repos_in(dir)` counts the git repositories directly in `dir` and one
/// level below. One clone is its own folder; several use their nearest
/// common parent unless that is refused ([`refused_folder`]) or holds more
/// than [`MAX_REPOS_IN_FOLDER`] repositories, and then the ticket's own
/// clone.
pub fn pick_folder(
    own: &Path,
    clones: &[PathBuf],
    home: &Path,
    repos_in: &dyn Fn(&Path) -> usize,
) -> Picked {
    let mut all: Vec<PathBuf> = vec![own.to_path_buf()];
    for c in clones {
        if !all.contains(c) {
            all.push(c.clone());
        }
    }
    if all.len() == 1 {
        return Picked {
            folder: own.to_path_buf(),
            why: FolderWhy::OneRepo,
        };
    }
    match common_parent(&all) {
        Some(p) if !refused_folder(&p, home) && repos_in(&p) <= MAX_REPOS_IN_FOLDER => Picked {
            folder: p,
            why: FolderWhy::CommonParent,
        },
        _ => Picked {
            folder: own.to_path_buf(),
            why: FolderWhy::Scattered,
        },
    }
}

/// Why a folder the person chose can't be the plan folder; `Ok` when it
/// can. `own` is the ticket's repository's clone, `exists` and `readable`
/// what the machine found.
pub fn check_folder(
    dir: &Path,
    own: Option<&Path>,
    home: &Path,
    exists: bool,
    readable: bool,
    repos: usize,
) -> Result<(), String> {
    if !exists {
        return Err(format!("{} isn't there.", label(dir, home)));
    }
    if !readable {
        return Err(format!("CoderHelm can't read {}.", label(dir, home)));
    }
    if refused_folder(dir, home) {
        return Err(format!(
            "{} is too wide to plan in: pick the folder that holds your repos.",
            label(dir, home)
        ));
    }
    if repos > MAX_REPOS_IN_FOLDER {
        return Err(format!(
            "{} holds more than {MAX_REPOS_IN_FOLDER} repos: pick a narrower folder.",
            label(dir, home)
        ));
    }
    match own {
        Some(o) if o.starts_with(dir) => Ok(()),
        Some(o) => Err(format!(
            "{} doesn't hold this repo's clone ({}).",
            label(dir, home),
            label(o, home)
        )),
        None => Err("This repo has no clone on this Mac yet.".into()),
    }
}

/// A path as the person reads it: `~/code` under their home.
pub fn label(p: &Path, home: &Path) -> String {
    match p.strip_prefix(home) {
        Ok(rest) if rest.as_os_str().is_empty() => "~".into(),
        Ok(rest) => format!("~/{}", rest.display()),
        Err(_) => p.display().to_string(),
    }
}

// ── Models ─────────────────────────────────────────────────────────────

/// The person's choice that means "the team's model".
pub const TEAM_MODEL: &str = "team";

/// The model a local round asks Claude Code for: the person's own choice
/// when they made one, else the team's.
pub fn round_model(team: &str, person: &str) -> String {
    let p = person.trim();
    if p.is_empty() || p == TEAM_MODEL {
        team.trim().to_string()
    } else {
        p.to_string()
    }
}

/// A model's short name for people: `claude-opus-5-6` is "Opus 5.6".
pub fn short_name(id: &str) -> String {
    let rest = id.trim().strip_prefix("claude-").unwrap_or(id.trim());
    let mut parts = rest.split('-');
    let Some(family) = parts.next().filter(|f| !f.is_empty()) else {
        return id.to_string();
    };
    let nums: Vec<&str> = parts
        .filter(|p| p.len() <= 2 && p.chars().all(|c| c.is_ascii_digit()))
        .collect();
    let mut f = family.to_string();
    if let Some(c) = f.get_mut(0..1) {
        c.make_ascii_uppercase();
    }
    if nums.is_empty() {
        f
    } else {
        format!("{f} {}", nums.join("."))
    }
}

/// The run page's words when a round ran on another model than the one
/// asked, as "Planned with Sonnet 5.6: your Claude plan doesn't include
/// Opus 5.6". Empty when it ran on the one asked (or none was asked).
pub fn model_note(asked: &str, used: &str, why: &str) -> String {
    if asked.is_empty() || used.is_empty() || asked == used {
        return String::new();
    }
    let why = if why.is_empty() {
        format!("your Claude plan doesn't include {}", short_name(asked))
    } else {
        why.to_string()
    };
    format!("{}: {why}", short_name(used))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn home() -> PathBuf {
        PathBuf::from("/Users/dana")
    }

    #[test]
    fn one_repo_plans_in_its_own_clone() {
        let own = home().join("code/checkout");
        let p = pick_folder(&own, &[], &home(), &|_| 1);
        assert_eq!(p.folder, own);
        assert_eq!(p.why, FolderWhy::OneRepo);
    }

    #[test]
    fn several_repos_under_one_parent_plan_in_the_parent() {
        let own = home().join("code/checkout");
        let p = pick_folder(
            &own,
            &[home().join("code/billing"), home().join("code/web/app")],
            &home(),
            &|_| 6,
        );
        assert_eq!(p.folder, home().join("code"));
        assert_eq!(p.why, FolderWhy::CommonParent);
        assert_eq!(label(&p.folder, &home()), "~/code");
    }

    #[test]
    fn scattered_clones_plan_in_the_tickets_own_clone() {
        let own = home().join("code/checkout");
        // The only common parent is the home folder: refused.
        let p = pick_folder(&own, &[home().join("work/billing")], &home(), &|_| 2);
        assert_eq!(p.folder, own);
        assert_eq!(p.why, FolderWhy::Scattered);
        // Under Documents: refused too.
        let own = home().join("Documents/checkout");
        let p = pick_folder(&own, &[home().join("Documents/billing")], &home(), &|_| 2);
        assert_eq!(p.folder, own);
        // Different volumes: no common parent but `/`, refused.
        let p = pick_folder(
            &PathBuf::from("/Volumes/src/checkout"),
            &[home().join("code/billing")],
            &home(),
            &|_| 2,
        );
        assert_eq!(p.why, FolderWhy::Scattered);
    }

    #[test]
    fn the_home_folder_and_wide_folders_are_never_the_plan_folder() {
        assert!(refused_folder(&home(), &home()));
        assert!(refused_folder(Path::new("/Users"), &home()));
        assert!(refused_folder(Path::new("/"), &home()));
        assert!(refused_folder(&home().join("Downloads"), &home()));
        assert!(!refused_folder(&home().join("code"), &home()));
        let own = home().join("code/checkout");
        let p = pick_folder(&own, &[home().join("code/billing")], &home(), &|_| 120);
        assert_eq!(p.folder, own, "a folder of 120 repos is too wide");
    }

    #[test]
    fn a_chosen_folder_must_exist_be_readable_and_hold_the_clone() {
        let own = home().join("code/checkout");
        let code = home().join("code");
        assert_eq!(
            check_folder(&code, Some(&own), &home(), true, true, 5),
            Ok(())
        );
        assert!(check_folder(&code, Some(&own), &home(), false, true, 5)
            .unwrap_err()
            .contains("isn't there"));
        assert!(check_folder(&code, Some(&own), &home(), true, false, 5)
            .unwrap_err()
            .contains("can't read"));
        assert!(check_folder(&home(), Some(&own), &home(), true, true, 5)
            .unwrap_err()
            .contains("too wide"));
        let other = home().join("src");
        assert!(check_folder(&other, Some(&own), &home(), true, true, 5)
            .unwrap_err()
            .contains("doesn't hold"));
        assert!(check_folder(&code, Some(&own), &home(), true, true, 41).is_err());
        assert!(check_folder(&code, None, &home(), true, true, 1).is_err());
    }

    #[test]
    fn the_round_model_is_the_teams_unless_the_person_chose() {
        assert_eq!(round_model("claude-opus-5-5", ""), "claude-opus-5-5");
        assert_eq!(round_model("claude-opus-5-5", "team"), "claude-opus-5-5");
        assert_eq!(
            round_model("claude-opus-5-5", "claude-fable-5-1"),
            "claude-fable-5-1"
        );
    }

    #[test]
    fn a_fallback_is_said_in_plain_words() {
        assert_eq!(short_name("claude-opus-5-5"), "Opus 5.5");
        assert_eq!(short_name("claude-haiku-4-5-20251001"), "Haiku 4.5");
        assert_eq!(short_name("claude-fable-5-1"), "Fable 5.1");
        assert_eq!(
            model_note("claude-opus-5-5", "claude-sonnet-5-5", ""),
            "Sonnet 5.5: your Claude plan doesn't include Opus 5.5"
        );
        assert_eq!(model_note("claude-opus-5-5", "claude-opus-5-5", ""), "");
        assert_eq!(model_note("", "claude-opus-5-5", ""), "");
    }

    #[test]
    fn reasons_and_places_read_back() {
        for r in [
            PlanReason::MacSetting,
            PlanReason::ChoseMac,
            PlanReason::ChoseCloud,
            PlanReason::SettingOff,
            PlanReason::NotLocal,
            PlanReason::MacOffline,
            PlanReason::MacBusy,
            PlanReason::MacNotReady,
            PlanReason::MacStopped,
        ] {
            assert_eq!(PlanReason::parse(r.as_str()), Some(r));
        }
        assert_eq!(PlanOn::parse("coderhelm"), Some(PlanOn::Cloud));
        assert_eq!(PlanOn::parse("mac"), Some(PlanOn::Mac));
        assert_eq!(PlanOn::parse("moon"), None);
    }
}
