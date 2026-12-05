//! The installation's contract index for runs: every step of PR work knows
//! which other repositories of the installation its change reaches, the
//! way a senior developer who knows the whole system does, without
//! searching every repository per request.
//!
//! The index (`common::contracts`) holds, per repository, the endpoints,
//! GraphQL fields, events, packages, imported symbols and environment
//! variables it exposes and uses, kept current by the code graph's index
//! pass. A step reads it once ([`RunContracts::load`], one cached query per
//! team) and rides it in [`super::code_graph::RepoGraphs`], the registry
//! every pass that reads code already asks, next to the app map:
//!
//! - **Planning**: the planner's first message lists what the ticket's
//!   likely files expose to other repositories and use from them
//!   ([`RunContracts::planner_section`]). A plan whose files carry
//!   contracts another repository uses goes back once
//!   ([`RunContracts::plan_gaps`]) unless it either changes every consumer
//!   (a `## owner/repo` group per consumer: the multi-repository plan the
//!   run builds and links in merge order) or says how it stays compatible
//!   under `## Compatibility`.
//! - **Coding, fix rounds and CI rounds** (all through the coder): the
//!   consumers' own lines, read from their repositories, are in the first
//!   message ([`RunContracts::coder_context`]).
//! - **Review**: the reviewer is shown every contract the change touches
//!   that another repository uses ([`RunContracts::review_section`]), and a
//!   contract the change removes or renames while a consumer still uses it
//!   is a required finding citing the consumer ([`RunContracts::
//!   break_findings`]), whatever the model said.
//! - **Shipping**: a pull request whose change touches contracts other
//!   repositories use, with neither those repositories in the run nor a
//!   compatibility section in its description, gets one
//!   ([`RunContracts::compat_note`]).
//!
//! Reading is never limited. What is written into a public repository
//! never names a private one: every private repository this step shows
//! the run is kept for the public repository the work posts to
//! (`common::repo_reach::note_private`), and the GitHub client takes it
//! out of anything written there; the reviewer and the compatibility
//! section say "a private repository of the installation" instead.

use std::collections::BTreeSet;
use std::sync::Arc;

use common::contracts::{self as xc, Index, Link};
use common::repo_reach::{self, Read};
use tracing::info;

use super::review_agent::Finding;
use crate::clients::github::GitHubClient;
use crate::WorkerState;

/// Consumer excerpts the coder is given at most.
pub const MAX_EXCERPTS: usize = 6;
/// Lines of each excerpt.
pub const EXCERPT_LINES: usize = 24;
/// The longest related-code section the coder reads (about 3,000 tokens).
pub const CONTEXT_CHARS: usize = 12_000;
/// The longest section the planner or the reviewer reads (about 1,000 tokens).
pub const SECTION_CHARS: usize = 4_000;
/// Repositories without a record queued for a first read, per step.
pub const BACKFILL_PER_STEP: usize = 3;
/// The rule a certain break is required by.
pub const BREAK_RULE: &str =
    "a contract another repository of the installation uses is never removed or renamed while it still uses it";
/// The title of a certain break's finding.
pub const BREAK_TITLE: &str = "Breaks a consumer in another repository";

/// The index for one step of work on one repository.
pub struct RunContracts {
    repo: String,
    index: Arc<Index>,
    /// What the listing says about visibility; unknown fails closed.
    vis: crate::agent::reach::Visibility,
    /// The installation the work reads with.
    installation: u64,
    /// The run the step is for: what it shows is kept under it.
    run: String,
}

impl RunContracts {
    /// Reads the team's index once for this step (cached per team), and
    /// queues a first read of the work's repository and of a few others
    /// that have no record yet, so the index covers the installation.
    /// `None` (and nothing said) when the index holds nothing yet.
    pub async fn load(
        state: &WorkerState,
        team_id: &str,
        repo: &str,
        installation_id: u64,
        run: &str,
    ) -> Option<RunContracts> {
        let table = &state.config.settings_table_name;
        let index = xc::team_index(&state.dynamo, table, team_id).await;
        let known: BTreeSet<String> = index
            .as_ref()
            .map(|i| i.records.iter().map(|r| r.repo.to_lowercase()).collect())
            .unwrap_or_default();
        // Repositories with no record yet, whatever their graph's state,
        // are read for their contracts only: at most BACKFILL_PER_STEP
        // queued per step, from at most four times as many tries.
        let mut repos = vec![repo.to_string()];
        repos.extend(super::plan::fetch_team_repos(state, team_id).await);
        let mut queued = 0;
        for r in xc::backfill(&known, &repos, BACKFILL_PER_STEP * 4) {
            if queued >= BACKFILL_PER_STEP {
                break;
            }
            if super::code_graph::queue_contract_read(state, team_id, &r, installation_id).await {
                queued += 1;
            }
        }
        let index = index?;
        // A listing that can't be read fails closed: the work's repository
        // counts as public, every other as private.
        let vis =
            crate::agent::reach::Visibility::of(&crate::agent::reach::access(state, team_id).await);
        tracing::debug!(
            team_id,
            repo,
            repos = index.records.len(),
            "Contract index: offered to the step"
        );
        let mut c = Self::of(index, repo, vis, installation_id);
        c.run = run.to_string();
        Some(c)
    }

    /// Over an index already read (tests; callers that hold one).
    pub fn of(
        index: Arc<Index>,
        repo: &str,
        vis: crate::agent::reach::Visibility,
        installation: u64,
    ) -> RunContracts {
        RunContracts {
            repo: repo.to_string(),
            index,
            vis,
            installation,
            run: String::new(),
        }
    }

    /// Whether the work's repository is public.
    pub fn public_target(&self) -> bool {
        self.vis.target_public(&self.repo)
    }

    fn private(&self, repo: &str) -> bool {
        self.vis.source_private(repo)
    }

    /// Every private repository and path `links` show, kept for the work's
    /// public repository: nothing written there will name them.
    fn note(&self, links: &[Link], lines: &[(String, String, Vec<String>)]) {
        if !self.public_target() {
            return;
        }
        let mut reads: Vec<Read> = links
            .iter()
            .filter(|l| self.private(&l.repo))
            .map(|l| Read {
                repo: l.repo.clone(),
                path: l
                    .at
                    .rsplit_once(':')
                    .map(|(p, _)| p)
                    .unwrap_or("")
                    .to_string(),
                lines: Vec::new(),
            })
            .collect();
        reads.extend(
            lines
                .iter()
                .filter(|(r, _, _)| self.private(r))
                .map(|(r, p, l)| Read {
                    repo: r.clone(),
                    path: p.clone(),
                    lines: l.clone(),
                }),
        );
        repo_reach::note_private(self.installation, &self.repo, &self.run, &reads);
    }

    /// The links of planned files `(repo, path)`, each repository's asked
    /// of the index at once.
    pub fn links(&self, files: &[(String, String)]) -> Vec<Link> {
        let mut by_repo: std::collections::BTreeMap<String, Vec<String>> = Default::default();
        for (r, p) in files.iter().take(60) {
            by_repo.entry(r.clone()).or_default().push(p.clone());
        }
        let mut out: Vec<Link> = Vec::new();
        for (r, paths) in by_repo {
            out.extend(self.index.links(&r, &paths));
        }
        out.truncate(xc::MAX_LINKS);
        self.note(&out, &[]);
        out
    }

    /// What an agent is told about the index, by role.
    pub fn prompt_line(&self, role: super::code_graph::Role) -> String {
        use super::code_graph::Role;
        let intro = format!(
            "\n\nThe team's installation has a CONTRACT INDEX over all {} of its indexed \
             repositories ({}): which repository exposes and which uses each endpoint, GraphQL \
             field, event, package, imported symbol and environment variable.",
            self.index.records.len(),
            xc::TOOL
        );
        let what = match role {
            Role::Planner => format!(
                " Call {} on each file you plan to change. When a change alters a contract \
                 another repository uses, the plan either changes every consumer (a `## \
                 owner/repo` group in tasks.md for each, in merge order) or keeps it backward \
                 compatible and says how under `{}` in design.md, naming each consumer.",
                xc::TOOL,
                xc::COMPAT_HEADING
            ),
            Role::Coder => format!(
                " Before you change what a file exposes, call {} on it and keep every consumer \
                 working; the related code is in your first message.",
                xc::TOOL
            ),
            Role::Reviewer => format!(
                " For each changed file, call {} on it: a change that removes, renames or \
                 reshapes a contract another repository uses is a breaking change; raise it \
                 naming the consumer's file:line.",
                xc::TOOL
            ),
        };
        let public = if self.public_target() {
            " This repository is public: what you write into it (code, commits, the pull \
             request, findings) never names a private repository or its paths, and never \
             copies its code; say \"a private repository of the installation\"."
        } else {
            ""
        };
        format!("{intro}{what}{public}")
    }

    /// The planner's section: what the ticket's likely files expose to and
    /// use from other repositories. At most [`SECTION_CHARS`].
    pub fn planner_section(&self, likely: &[String]) -> String {
        let files: Vec<(String, String)> = likely
            .iter()
            .map(|p| (self.repo.clone(), p.clone()))
            .collect();
        let links = self.links(&files);
        let mut out = String::from(
            "\n\n## Other repositories this work reaches (the installation's contract index)\n",
        );
        if links.is_empty() {
            out.push_str(&format!(
                "None of the ticket's likely files expose or use a contract another of the {} \
                 indexed repositories has. Call {} on each file you plan to change.\n",
                self.index.records.len(),
                xc::TOOL
            ));
            return out;
        }
        for l in &links {
            let line = format!("- {}\n", l.line());
            if out.len() + line.len() > SECTION_CHARS - 400 {
                break;
            }
            out.push_str(&line);
        }
        out.push_str(&format!(
            "A plan that changes one of these contracts changes every consumer too (a `## \
             owner/repo` group in tasks.md for each, in merge order), or keeps the change \
             backward compatible and says how under `{}` in design.md.\n",
            xc::COMPAT_HEADING
        ));
        out
    }

    /// Plan gaps: the planned files carry contracts other repositories
    /// use, the plan changes none of those repositories, and design.md
    /// has no compatibility section. Sent back once.
    pub fn plan_gaps(
        &self,
        planned: &[(String, String)],
        design: &str,
        work_repos: &[String],
    ) -> Vec<String> {
        if xc::has_compat(design) {
            return Vec::new();
        }
        let links = self.links(planned);
        let owed = xc::outside(&links, work_repos);
        if owed.is_empty() {
            return Vec::new();
        }
        let lines: Vec<String> = owed.iter().take(10).map(|l| l.line()).collect();
        let text = format!(
            "The planned files carry contracts other repositories of the installation use, and \
             the plan neither changes them nor says how it stays compatible: {}. Either add a \
             `## owner/repo` group in tasks.md for each consumer that needs the matching change \
             (in the order the pull requests merge), or keep the change backward compatible and \
             add a `{}` section to design.md that says how, naming each consumer.",
            lines.join("; "),
            xc::COMPAT_HEADING
        );
        vec![common::truncate_str(&text, 3_000).to_string()]
    }

    /// The consumers' own lines for the coder's first message: what the
    /// files this work changes expose, used elsewhere, read from each
    /// consumer's default branch. At most [`MAX_EXCERPTS`] excerpts and
    /// [`CONTEXT_CHARS`]; empty when nothing elsewhere uses them.
    pub async fn coder_context(&self, github: &GitHubClient, files: &[(String, String)]) -> String {
        let links: Vec<Link> = self
            .links(files)
            .into_iter()
            .filter(|l| l.direction == xc::Direction::Consumer && l.kind != xc::Kind::Env)
            .collect();
        if links.is_empty() {
            return String::new();
        }
        let mut out = String::from(
            "\n\n## Code in other repositories that uses what this work changes\nFrom the \
             installation's contract index, read at each repository's default branch. Keep every \
             one working: change it in the plan's group for its repository, or keep the contract \
             backward compatible.\n",
        );
        let mut seen: BTreeSet<(String, String)> = BTreeSet::new();
        let mut read: Vec<(String, String, Vec<String>)> = Vec::new();
        for l in &links {
            if seen.len() >= MAX_EXCERPTS || out.len() >= CONTEXT_CHARS {
                break;
            }
            let Some((path, line)) = l.at.rsplit_once(':') else {
                continue;
            };
            if !seen.insert((l.repo.clone(), path.to_string())) {
                continue;
            }
            let Some((owner, name)) = l.repo.split_once('/') else {
                continue;
            };
            let line: usize = line.parse().unwrap_or(1);
            let start = line.saturating_sub(EXCERPT_LINES / 3).max(1);
            let end = start + EXCERPT_LINES;
            let Ok(branch) = github.get_default_branch(owner, name).await else {
                continue;
            };
            let Ok(text) = github
                .read_file_lines(owner, name, path, &branch, start, end)
                .await
            else {
                continue;
            };
            let block = format!(
                "\n### {} {} ({} `{}`, here at {})\n```\n{}```\n",
                l.repo,
                l.at,
                l.kind.word(),
                l.contract,
                l.here,
                text
            );
            if out.len() + block.len() > CONTEXT_CHARS {
                break;
            }
            out.push_str(&block);
            read.push((
                l.repo.clone(),
                path.to_string(),
                text.lines()
                    .map(|x| x.split_once(" | ").map(|(_, t)| t).unwrap_or(x).to_string())
                    .collect(),
            ));
        }
        self.note(&links, &read);
        tracing::debug!(repo = %self.repo, excerpts = read.len(), tokens = out.len().div_ceil(4), "Contract index: the coder's related code");
        if read.is_empty() {
            // Nothing could be read: the links alone, as the planner had them.
            for l in links.iter().take(12) {
                out.push_str(&format!("- {}\n", l.line()));
            }
        }
        out
    }

    /// The reviewer's section for a pull request's changed files
    /// (`(path, patch)`): each certain break, and every contract the
    /// changed files carry that another repository uses. At most
    /// [`SECTION_CHARS`]; empty when nothing elsewhere is reached.
    pub fn review_section(&self, changed: &[(String, String)]) -> String {
        let breaks = self.index.breaks(&self.repo, changed);
        let files: Vec<(String, String)> = changed
            .iter()
            .map(|(p, _)| (self.repo.clone(), p.clone()))
            .collect();
        let links: Vec<Link> = self
            .links(&files)
            .into_iter()
            .filter(|l| l.direction == xc::Direction::Consumer)
            .collect();
        if breaks.is_empty() && links.is_empty() {
            return String::new();
        }
        let mut out =
            String::from("\n## Other repositories (from the installation's contract index)\n");
        if !breaks.is_empty() {
            out.push_str(
                "Contracts this pull request REMOVES or RENAMES that other repositories still \
                 use. Each is a certain break, raised as a blocking finding:\n",
            );
            for b in &breaks {
                out.push_str(&format!(
                    "- {} `{}` (removed at {}) is used by {}\n",
                    b.kind.word(),
                    b.contract,
                    b.at,
                    b.consumers
                        .iter()
                        .map(|(r, at)| format!("{r} at {at}"))
                        .collect::<Vec<_>>()
                        .join(", ")
                ));
            }
        }
        if !links.is_empty() {
            out.push_str(
                "Contracts the changed files carry that other repositories use. If the change \
                 alters one (its path, method, fields, payload, type, name or meaning), raise a \
                 breaking-change finding naming the consumer's file:line; if it keeps it, say \
                 nothing about it:\n",
            );
            for l in links.iter().take(20) {
                out.push_str(&format!("- {}\n", l.line()));
            }
        }
        if self.public_target() {
            out.push_str(
                "This repository is public: a finding about a consumer in a private repository \
                 says \"a private repository of the installation\" and never names it or its \
                 paths.\n",
            );
        }
        let out = common::truncate_str(&out, SECTION_CHARS).to_string();
        tracing::debug!(repo = %self.repo, breaks = breaks.len(), consumers = links.len(), "Contract index: the reviewer's check");
        out
    }

    /// One required finding for each contract the change removes or
    /// renames while another repository still uses it, citing the
    /// consumer (never a private one's name in a public repository).
    pub fn break_findings(&self, changed: &[(String, String)]) -> Vec<Finding> {
        let public = self.public_target();
        self.index
            .breaks(&self.repo, changed)
            .into_iter()
            .map(|b| {
                let named: Vec<String> = b
                    .consumers
                    .iter()
                    .filter(|(r, _)| !(public && self.private(r)))
                    .map(|(r, at)| format!("`{at}` in {r}"))
                    .collect();
                let hidden = b.consumers.len() - named.len();
                let mut who = named.join(", ");
                if hidden > 0 {
                    if !who.is_empty() {
                        who.push_str(", and ");
                    }
                    who.push_str(&format!(
                        "{hidden} place(s) in a private repository of the installation"
                    ));
                }
                let mut f = Finding {
                    file: b.file.clone(),
                    severity: "blocking".into(),
                    category: "breaking-change".into(),
                    title: BREAK_TITLE.into(),
                    body: format!(
                        "This change removes the {} `{}` (it was at {}), and other repositories \
                         of this installation still use it: {who}. Keep it, or change those \
                         callers in the same change and merge them first.",
                        b.kind.word(),
                        b.contract,
                        b.at
                    ),
                    evidence: Some("verified-defect".into()),
                    caused_by_diff: Some(true),
                    critical_path: Some("a contract other repositories use".into()),
                    ..Default::default()
                };
                super::review_rules::require(
                    &mut f,
                    BREAK_RULE,
                    &format!(
                        "the installation's contract index lists {} use(s) of it in other repositories",
                        b.consumers.len()
                    ),
                );
                f
            })
            .collect()
    }

    /// The compatibility section a pull request's description gets when
    /// its change (`changed`: `(path, patch)`) touches contracts other
    /// repositories use, none of them is one of `work_repos`, and `body`
    /// has no `## Compatibility` section. `None` when nothing is owed.
    pub fn compat_note(
        &self,
        changed: &[(String, String)],
        work_repos: &[String],
        body: &str,
    ) -> Option<String> {
        if xc::has_compat(body) {
            return None;
        }
        let files: Vec<(String, String)> = changed
            .iter()
            .map(|(p, _)| (self.repo.clone(), p.clone()))
            .collect();
        let links = self.links(&files);
        let owed = xc::outside(&links, work_repos);
        let breaks: Vec<xc::Break> = self
            .index
            .breaks(&self.repo, changed)
            .into_iter()
            .filter(|b| {
                b.consumers
                    .iter()
                    .any(|(r, _)| !work_repos.iter().any(|w| w.eq_ignore_ascii_case(r)))
            })
            .collect();
        let public = self.public_target();
        xc::compat_section(&owed, &breaks, public, &|r| self.private(r))
    }
}

/// The changed files of a compare, as `(path, patch)`.
pub fn changed_of(compare: &serde_json::Value) -> Vec<(String, String)> {
    compare["files"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|f| {
            Some((
                f["filename"].as_str()?.to_string(),
                f["patch"].as_str().unwrap_or("").to_string(),
            ))
        })
        .collect()
}

/// The repositories a run's plan changes: the work's own, and each
/// multi-repository group's.
pub fn work_repos(msg_repo: &str, plan: &super::plan::PlanResult) -> Vec<String> {
    let mut out = vec![msg_repo.to_string()];
    out.extend(
        plan.repo_tasks
            .iter()
            .map(|r| format!("{}/{}", r.owner, r.name)),
    );
    out
}

/// A pull request description with the compatibility section its change
/// owes (see [`RunContracts::compat_note`]), when the team has an index.
pub async fn with_compat(
    state: &WorkerState,
    msg: &crate::models::TicketMessage,
    plan: &super::plan::PlanResult,
    compare: &serde_json::Value,
    body: &str,
    run_id: &str,
) -> String {
    let repo = format!("{}/{}", msg.repo_owner, msg.repo_name);
    let Some(c) = RunContracts::load(state, &msg.team_id, &repo, msg.installation_id, run_id).await
    else {
        return body.to_string();
    };
    match c.compat_note(&changed_of(compare), &work_repos(&repo, plan), body) {
        Some(section) => {
            info!(repo = %repo, "Contract index: the pull request carries its compatibility section");
            format!("{}\n\n{section}", body.trim_end())
        }
        None => body.to_string(),
    }
}
