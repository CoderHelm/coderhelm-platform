//! Putting back the file modes CoderHelm's own commits dropped.
//!
//! Until every tree write kept each path's mode (`clients::git_mode`), a
//! commit CoderHelm made through GitHub's API wrote every file it touched
//! as a plain file: a merge of the base into a pull request, or a fix round
//! editing a script, turned an executable script into a plain file and
//! could turn a symbolic link into a text file.
//!
//! On the pull request watch sweep, each open pull request of a run
//! changed in the last [`WINDOW_DAYS`] is read once ([`FIELD`] claims it on
//! the run, against [`VERSION`]): CoderHelm's own commits of the window are
//! compared with their first parents, and the pull request's files with its
//! merge base ([`against_base`]: a script deleted by one commit and written
//! again by the next shows no drop commit by commit). Each path turned from
//! an executable, a symbolic link or a submodule into a plain file gets its
//! mode back at the branch's head, in one commit named
//! [`git_mode::RESTORE_MESSAGE`] that changes nothing but modes. GitHub
//! signs a commit an app makes through its API. The sweep reads runs of
//! every status a pull request can still be open under ([`reads`]), failed
//! ones first, and a run that ended on red CI is resumed once its modes are
//! back (`resume::resume_after_mode_repair`).
//!
//! The CI loop asks the same base comparison before any fix round on a
//! check red on the pull request and green on its base ([`on_red`]), and
//! the fix rounds get `set_mode` ([`set_mode_tool`]); `restore_file`
//! restores a file's mode with its bytes ([`restore_mode`]).
//!
//! Only the mode moves, and only where nothing else is in doubt
//! (`git_mode::repair`): a path a person touched since, a link whose text
//! changed, a submodule, are left as they are and listed on the run page
//! and in an internal alert. The branch moves only as a fast forward from
//! the head that was read. A second look finds nothing to do: the modes
//! are back.

use std::collections::{BTreeMap, HashMap, HashSet};

use tracing::{info, warn};

use super::pr_watch::{self, Candidate};
use super::{attr_n, attr_s};
use crate::clients::git_mode::{self, Dropped, Repair};
use crate::clients::github::{GitEntry, GitHubClient};
use crate::WorkerState;

/// The run attribute claiming the repair of its pull request.
pub const FIELD: &str = "modes_repaired";
/// The repair's version: a pull request is read once per version. Version
/// 2 compares each pull request with its base too (a script deleted and
/// written again showed no drop commit by commit), and reads the runs of
/// every status a pull request can still be open under, failed ones first
/// among them.
pub const VERSION: &str = "2";
/// CoderHelm's commits this recent are read.
pub const WINDOW_DAYS: i64 = 30;
/// Pull requests one sweep reads for each team.
pub const PER_TEAM: usize = 3;
/// The most pull requests one sweep reads, all teams together.
pub const MAX_PRS: usize = 15;
/// The most of a branch's commits one repair reads.
pub const MAX_COMMITS: usize = 30;
/// GitHub requests one repair may make (the pull request, its commits,
/// each own commit's files and trees, the write): one isn't started with
/// less than this left of the sweep's budget.
pub const REQUESTS: u64 = 60;

/// What one repair came to.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct Repaired {
    /// The restore commit, when one was pushed.
    pub commit: Option<String>,
    /// Each path given its mode back.
    pub restored: Vec<(String, GitEntry)>,
    /// Each path left as it is, with why.
    pub left: Vec<String>,
    /// The branch moved while the modes were being put back.
    pub raced: bool,
}

/// The run's pull request is CoderHelm's and still open, in the window:
/// the sweep's scan.
const FILTER: &str = "pr_number > :zero AND attribute_not_exists(pr_outcome) \
     AND updated_at >= :cut AND (attribute_not_exists(#m) OR #m <> :v)";

/// One commit read for the repair: its sha, whether CoderHelm made it, its
/// paths' entries at its first parent and at the commit.
pub type ReadCommit = (
    String,
    bool,
    HashMap<String, GitEntry>,
    HashMap<String, GitEntry>,
);

/// The paths each own commit dropped, in commit order, from `commits`
/// (oldest first): each commit's `(sha, author is CoderHelm, parent
/// entries, own entries)`.
pub fn drops_of(commits: &[ReadCommit]) -> Vec<Dropped> {
    commits
        .iter()
        .filter(|(_, own, _, _)| *own)
        .flat_map(|(sha, _, parent, after)| git_mode::dropped(sha, parent, after))
        .collect()
}

/// The plan for the head: `drops` (oldest first), the paths' entries at the
/// head, the branch's commits in order (`order`), and the paths each
/// person's commit touched (`people`, by commit).
pub fn plan(
    drops: Vec<Dropped>,
    head: &HashMap<String, GitEntry>,
    order: &[String],
    people: &HashMap<String, HashSet<String>>,
) -> Repaired {
    let mut out = Repaired::default();
    for (path, d) in git_mode::first_drops(drops) {
        let at = order.iter().position(|c| *c == d.commit).unwrap_or(0);
        let person_since = order[at + 1..]
            .iter()
            .any(|c| people.get(c).is_some_and(|ps| ps.contains(&path)));
        match git_mode::repair(&d, head.get(&path), person_since) {
            Repair::Restore(e) => out.restored.push((path, e)),
            Repair::Fine => {}
            Repair::Leave(why) => out.left.push(why),
        }
    }
    out
}

/// One pull request: its CoderHelm commits of the window read against their
/// parents, and what they dropped put back at the head.
pub async fn repair_one(
    github: &GitHubClient,
    c: &Candidate,
) -> Result<Repaired, Box<dyn std::error::Error + Send + Sync>> {
    let (owner, repo) = (c.owner.as_str(), c.repo.as_str());
    let pr = github.get_pull_request(owner, repo, c.pr).await?;
    if pr["state"].as_str() != Some("open") {
        return Ok(Repaired::default());
    }
    let same_repo = pr["head"]["repo"]["full_name"]
        .as_str()
        .is_some_and(|f| f.eq_ignore_ascii_case(&format!("{owner}/{repo}")));
    let (Some(head), Some(branch), Some(base)) = (
        pr["head"]["sha"].as_str(),
        pr["head"]["ref"].as_str(),
        pr["base"]["sha"].as_str(),
    ) else {
        return Ok(Repaired::default());
    };
    if !same_repo {
        return Ok(Repaired::default());
    }
    let bot = github.app_bot_login().await?;
    let cutoff = chrono::Utc::now() - chrono::Duration::days(WINDOW_DAYS);
    let all = github.compare_all_commits(owner, repo, base, head).await?;
    let listed: Vec<&serde_json::Value> = all
        .iter()
        .rev()
        .take(MAX_COMMITS)
        .collect::<Vec<_>>()
        .into_iter()
        .rev()
        .collect();
    let order: Vec<String> = listed
        .iter()
        .filter_map(|c| c["sha"].as_str().map(String::from))
        .collect();
    let mut read = Vec::new();
    let mut persons = Vec::new();
    for commit in &listed {
        let Some(sha) = commit["sha"].as_str() else {
            continue;
        };
        if commit["author"]["login"].as_str() != Some(bot.as_str()) {
            persons.push(sha.to_string());
            continue;
        }
        let recent = commit
            .pointer("/commit/committer/date")
            .and_then(|d| d.as_str())
            .and_then(|d| chrono::DateTime::parse_from_rfc3339(d).ok())
            .is_some_and(|d| d >= cutoff);
        let Some(parent) = commit["parents"][0]["sha"].as_str() else {
            continue;
        };
        if !recent {
            continue;
        }
        let files = github.commit_files(owner, repo, sha).await?;
        if files.is_empty() {
            continue;
        }
        let paths: Vec<&str> = files.iter().map(String::as_str).collect();
        let before = github.entries_at(owner, repo, parent, &paths).await?;
        let after = github.entries_at(owner, repo, sha, &paths).await?;
        read.push((sha.to_string(), true, before, after));
    }
    let drops = drops_of(&read);
    let mut out = Repaired::default();
    if !drops.is_empty() {
        // The paths a person's commit after the first drop touched: theirs
        // to decide.
        let first = drops
            .iter()
            .filter_map(|d| order.iter().position(|c| *c == d.commit))
            .min()
            .unwrap_or(0);
        let mut people: HashMap<String, HashSet<String>> = HashMap::new();
        for sha in persons {
            if order.iter().position(|c| *c == sha).unwrap_or(0) > first {
                let files = github.commit_files(owner, repo, &sha).await?;
                people.insert(sha, files.into_iter().collect());
            }
        }
        let paths: Vec<&str> = drops.iter().map(|d| d.path.as_str()).collect();
        let at_head = github.entries_at(owner, repo, head, &paths).await?;
        out = plan(drops, &at_head, &order, &people);
    }
    // What the commits hid (a script deleted by one commit and written
    // again by the next as a plain file) shows against the base.
    let (base_side, _) = against_base(github, owner, repo, &pr_base_ref(&pr), branch).await?;
    for (p, e) in base_side.restored {
        if !out.restored.iter().any(|(q, _)| *q == p) {
            out.restored.push((p, e));
        }
    }
    for why in base_side.left {
        if !out.left.contains(&why) {
            out.left.push(why);
        }
    }
    write_restore(github, owner, repo, branch, head, &mut out).await?;
    Ok(out)
}

/// The base branch a pull request merges into, as its JSON names it.
fn pr_base_ref(pr: &serde_json::Value) -> String {
    pr["base"]["ref"].as_str().unwrap_or("").to_string()
}

/// Puts `out.restored` back at `head` of `branch` in one commit named
/// [`git_mode::RESTORE_MESSAGE`] that changes nothing but modes, moved
/// only as a fast forward from `head`. When the branch moved meanwhile
/// nothing is pushed, `out.raced` is set, and the next look reads it again.
pub async fn write_restore(
    github: &GitHubClient,
    owner: &str,
    repo: &str,
    branch: &str,
    head: &str,
    out: &mut Repaired,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    if out.restored.is_empty() {
        return Ok(());
    }
    out.restored.sort_by(|a, b| a.0.cmp(&b.0));
    let (head_tree, _) = github.commit_tree_parents(owner, repo, head).await?;
    let changes: Vec<(String, Option<GitEntry>)> = out
        .restored
        .iter()
        .map(|(p, e)| (p.clone(), Some(e.clone())))
        .collect();
    let tree = github.put_tree(owner, repo, &head_tree, &changes).await?;
    let message = git_mode::restore_message(&out.restored);
    let commit = github
        .put_commit(owner, repo, &message, &tree, &[head.to_string()])
        .await?;
    // A fast forward from the head that was read, never a force push: when
    // someone pushed meanwhile, nothing moves and the next look reads it
    // again.
    if github
        .fast_forward(owner, repo, branch, head, &commit)
        .await?
    {
        out.commit = Some(commit);
    } else {
        out.left.push(format!(
            "the branch moved while the modes were being put back; nothing was pushed to `{branch}`"
        ));
        out.restored.clear();
        out.raced = true;
    }
    Ok(())
}

/// The plan from the base side: each path the pull request changes
/// (`changed`) with its entry at the merge base (`base`) and at the head
/// (`head`), and the paths a person's commit on the branch touched
/// (`people`). See `git_mode::against_base`.
pub fn base_plan(
    changed: &[String],
    base: &HashMap<String, GitEntry>,
    head: &HashMap<String, GitEntry>,
    people: &HashSet<String>,
) -> Repaired {
    let mut out = Repaired::default();
    let mut paths: Vec<&String> = changed.iter().collect();
    paths.sort();
    paths.dedup();
    for p in paths {
        match git_mode::against_base(p, base.get(p), head.get(p), people.contains(p)) {
            Repair::Restore(e) => out.restored.push((p.clone(), e)),
            Repair::Fine => {}
            Repair::Leave(why) => out.left.push(why),
        }
    }
    out
}

/// The paths a pull request's head lost a mode on against its merge base
/// with `base_branch`, read from GitHub: what [`base_plan`] makes of the
/// comparison, and the head it was read at. Nothing is written.
pub async fn against_base(
    github: &GitHubClient,
    owner: &str,
    repo: &str,
    base_branch: &str,
    branch: &str,
) -> Result<(Repaired, String), Box<dyn std::error::Error + Send + Sync>> {
    let head = github.get_ref(owner, repo, branch).await?;
    if base_branch.is_empty() {
        return Ok((Repaired::default(), head));
    }
    let (merge_base, changed) = github
        .merge_base_and_files(owner, repo, base_branch, &head)
        .await?;
    if changed.is_empty() {
        return Ok((Repaired::default(), head));
    }
    let paths: Vec<&str> = changed.iter().map(String::as_str).collect();
    let base = github.entries_at(owner, repo, &merge_base, &paths).await?;
    let at_head = github.entries_at(owner, repo, &head, &paths).await?;
    let lost: Vec<String> = changed
        .iter()
        .filter(|p| {
            !matches!(
                git_mode::against_base(p, base.get(*p), at_head.get(*p), false),
                Repair::Fine
            )
        })
        .cloned()
        .collect();
    if lost.is_empty() {
        return Ok((Repaired::default(), head));
    }
    // A person's commit that touched one of them makes it theirs.
    let bot = github.app_bot_login().await?;
    let mut people = HashSet::new();
    for c in github
        .compare_all_commits(owner, repo, &merge_base, &head)
        .await?
    {
        if c["author"]["login"].as_str() == Some(bot.as_str()) {
            continue;
        }
        let Some(sha) = c["sha"].as_str() else {
            continue;
        };
        for f in github.commit_files(owner, repo, sha).await? {
            if lost.contains(&f) {
                people.insert(f);
            }
        }
    }
    Ok((base_plan(&lost, &base, &at_head, &people), head))
}

/// What a red CI's mode diagnosis came to (see [`on_red`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ModeFix {
    /// No mode CoderHelm dropped on the branch.
    Nothing,
    /// The modes were put back in one commit: the run page's line.
    Fixed(String),
    /// CoderHelm dropped a mode and couldn't put it back yet: why, and the
    /// paths still to put back. Its own problem, tried again while the
    /// tries make progress ([`stuck_step`]); never a person's.
    Stuck { why: String, paths: Vec<String> },
}

/// The run attribute holding a stuck repair's tries ([`StuckState`]).
pub const STUCK_FIELD: &str = "mode_stuck";
/// Tries in a row without progress before a stuck repair stops retrying.
pub const MAX_STUCK_TRIES: u32 = 3;

/// A stuck repair's record on the run: tries in a row without progress,
/// the paths still to put back, the last why, and whether it stopped.
#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct StuckState {
    pub tries: u32,
    pub paths: Vec<String>,
    pub why: String,
    pub stopped: bool,
}

/// What the CI loop does with a stuck repair.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StuckStep {
    /// Try again later, with this record.
    Retry(StuckState),
    /// No progress in [`MAX_STUCK_TRIES`] tries: stop retrying, with this
    /// record. `first`: this is the stop (its own problem is recorded once).
    Stop { state: StuckState, first: bool },
}

/// The next step for a stuck repair from the run's record (`prev`) and
/// this try's paths and why. A try that leaves fewer paths to put back is
/// progress and starts the count again; otherwise the count goes on, and
/// past [`MAX_STUCK_TRIES`] the repair stops retrying, saying why.
pub fn stuck_step(prev: Option<&StuckState>, paths: Vec<String>, why: String) -> StuckStep {
    let progress = prev.is_none_or(|p| paths.len() < p.paths.len());
    let tries = if progress {
        1
    } else {
        prev.map_or(0, |p| p.tries) + 1
    };
    if tries <= MAX_STUCK_TRIES {
        return StuckStep::Retry(StuckState {
            tries,
            paths,
            why,
            stopped: false,
        });
    }
    let first = !prev.is_some_and(|p| p.stopped);
    StuckStep::Stop {
        state: StuckState {
            tries,
            paths,
            why,
            stopped: true,
        },
        first,
    }
}

/// The diagnosis a pull request red on a check that is green on its base
/// gets before any fix round: each file the pull request changes is
/// compared with the merge base, and an executable, a symbolic link or a
/// submodule CoderHelm's commits turned into a plain file is a known cause.
/// Its mode is put back in one commit with no model round.
pub async fn on_red(
    github: &GitHubClient,
    owner: &str,
    repo: &str,
    base_branch: &str,
    branch: &str,
) -> ModeFix {
    let (mut r, head) = match against_base(github, owner, repo, base_branch, branch).await {
        Ok(x) => x,
        Err(e) => {
            warn!(owner, repo, branch, error = %e, "Mode diagnosis: couldn't compare the branch with its base");
            return ModeFix::Nothing;
        }
    };
    if r.restored.is_empty() {
        return ModeFix::Nothing;
    }
    let paths: Vec<String> = r.restored.iter().map(|(p, _)| p.clone()).collect();
    let wanted = paths
        .iter()
        .map(|p| format!("`{p}`"))
        .collect::<Vec<_>>()
        .join(", ");
    if let Err(e) = write_restore(github, owner, repo, branch, &head, &mut r).await {
        return ModeFix::Stuck {
            why: format!(
                "CoderHelm's commits dropped the mode of {wanted}, and putting it back failed: {e}"
            ),
            paths,
        };
    }
    if r.raced {
        return ModeFix::Stuck {
            why: format!(
                "CoderHelm's commits dropped the mode of {wanted}; the branch moved while it was being put back"
            ),
            paths,
        };
    }
    match page_line(&r) {
        Some(line) if r.commit.is_some() => ModeFix::Fixed(format!(
            "CI failed on a check that passes on the base, and the branch had lost file modes \
             there: {line} CI runs again on the result."
        )),
        _ => ModeFix::Nothing,
    }
}

/// Whether the repair reads a run's pull request: every run whose pull
/// request can still be open and CoderHelm's (running, waiting, failed,
/// finished), never one a person cancelled or closed, nor one merged,
/// retried or archived. The description catch-up's own mark has no say:
/// the repair once took its picks from there, which skipped every run in
/// flight and every run whose description was already rebuilt.
pub fn reads(status: &str) -> bool {
    use common::run_status as rs;
    !(rs::ENDED_BY_PERSON.contains(&status)
        || [rs::MERGED, rs::RETRIED, rs::ARCHIVED].contains(&status))
}

/// The pull requests one sweep reads: at most `per_team` for each team and
/// `max` in all, runs that ended failed first (a person may be looking at
/// a red pull request now), then the most recently changed.
pub fn picks(all: Vec<Candidate>, per_team: usize, max: usize) -> Vec<Candidate> {
    let mut all: Vec<Candidate> = all.into_iter().filter(|c| reads(&c.status)).collect();
    all.sort_by(|a, b| {
        let failed = |c: &Candidate| c.status == common::run_status::FAILED;
        failed(b)
            .cmp(&failed(a))
            .then_with(|| b.updated_at.cmp(&a.updated_at))
            .then_with(|| a.run_id.cmp(&b.run_id))
    });
    let mut per: HashMap<String, usize> = HashMap::new();
    let mut out = Vec::new();
    for c in all {
        if out.len() >= max {
            break;
        }
        let n = per.entry(c.team_id.clone()).or_default();
        if *n >= per_team {
            continue;
        }
        *n += 1;
        out.push(c);
    }
    out
}

/// The run page's line for a repair.
pub fn page_line(r: &Repaired) -> Option<String> {
    let mut parts = Vec::new();
    if let Some(c) = &r.commit {
        parts.push(format!(
            "Put back the file modes an earlier CoderHelm commit dropped ({}): {}.",
            &c[..7.min(c.len())],
            r.restored
                .iter()
                .map(|(p, e)| format!("`{p}` is {} again", git_mode::named(&e.mode)))
                .collect::<Vec<_>>()
                .join(", ")
        ));
    }
    if !r.left.is_empty() {
        parts.push(format!(
            "File modes an earlier CoderHelm commit dropped, left as they are: {}.",
            r.left.join("; ")
        ));
    }
    (!parts.is_empty()).then(|| parts.join(" "))
}

/// Claims the repair of `c`'s pull request for this version: false when it
/// already was.
async fn claim(state: &WorkerState, c: &Candidate) -> bool {
    state
        .dynamo
        .update_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", attr_s(&c.team_id))
        .key("run_id", attr_s(&c.run_id))
        .update_expression("SET #f = :v")
        .condition_expression("attribute_exists(run_id) AND (attribute_not_exists(#f) OR #f <> :v)")
        .expression_attribute_names("#f", FIELD)
        .expression_attribute_values(":v", attr_s(VERSION))
        .send()
        .await
        .is_ok()
}

/// Gives the claim back when GitHub refused for a while, so a later sweep
/// reads it again.
async fn release(state: &WorkerState, c: &Candidate) {
    let _ = state
        .dynamo
        .update_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", attr_s(&c.team_id))
        .key("run_id", attr_s(&c.run_id))
        .update_expression("REMOVE #f")
        .condition_expression("#f = :v")
        .expression_attribute_names("#f", FIELD)
        .expression_attribute_values(":v", attr_s(VERSION))
        .send()
        .await;
}

/// The sweep's part: a few open pull requests per team each sweep, inside
/// its GitHub budget, each read once per [`VERSION`]. Returns
/// `owner/repo#pr` for each whose modes were put back.
pub async fn sweep(
    state: &WorkerState,
    budget: &mut crate::clients::github_budget::SweepGate,
    clients: &mut HashMap<u64, GitHubClient>,
) -> Vec<String> {
    let cutoff = (chrono::Utc::now() - chrono::Duration::days(WINDOW_DAYS)).to_rfc3339();
    let filter = super::team_runs::Filter {
        expr: FILTER,
        names: vec![("#m", FIELD)],
        values: vec![
            (":zero", attr_n(0)),
            (":cut", attr_s(&cutoff)),
            (":v", attr_s(VERSION)),
        ],
        projection: None,
    };
    let all: Vec<_> = super::team_runs::matching(state, "File mode repair", &filter)
        .await
        .iter()
        .filter_map(pr_watch::candidate_of)
        .collect();
    let mut repaired = Vec::new();
    let mut done: BTreeMap<String, ()> = BTreeMap::new();
    for c in picks(all, PER_TEAM, MAX_PRS) {
        // Two runs on one pull request: it is read once.
        let key = format!("{}/{}#{}", c.owner, c.repo, c.pr);
        if done.insert(key.clone(), ()).is_some() {
            continue;
        }
        if !budget.allows(state, c.installation_id, REQUESTS).await {
            continue;
        }
        if let std::collections::hash_map::Entry::Vacant(v) = clients.entry(c.installation_id) {
            match pr_watch::client(state, c.installation_id) {
                Some(g) => {
                    v.insert(g);
                }
                None => continue,
            }
        }
        if !claim(state, &c).await {
            continue;
        }
        let github = &clients[&c.installation_id];
        let r = match repair_one(github, &c).await {
            Ok(r) => r,
            Err(e) => {
                warn!(run_id = %c.run_id, pr = c.pr, error = %e, "File mode repair: could not read or write the pull request");
                if github.outside().is_some() {
                    release(state, &c).await;
                }
                continue;
            }
        };
        // A branch that moved while the modes were being put back is read
        // again by a later sweep: the claim is given back.
        if r.raced {
            release(state, &c).await;
            continue;
        }
        if let Some(line) = page_line(&r) {
            super::add_progress_note(state, &c.team_id, &c.run_id, &line).await;
        }
        if !r.left.is_empty() {
            super::own_problems::alert(
                state,
                &c.team_id,
                &c.run_id,
                "file_modes_left",
                &format!("{key}: {}", r.left.join("; ")),
            )
            .await;
        }
        if r.commit.is_some() {
            info!(pr = %key, restored = r.restored.len(), "File mode repair: modes put back");
            // A run that ended on red CI CoderHelm's own dropped modes
            // caused goes on: CI on the repaired head decides again.
            if c.status == common::run_status::FAILED
                && super::resume::resume_after_mode_repair(
                    state,
                    &c.team_id,
                    &c.run_id,
                    c.installation_id,
                )
                .await
            {
                info!(pr = %key, run_id = %c.run_id, "File mode repair: the run ended on red CI goes on");
            }
            repaired.push(key);
        }
    }
    repaired
}

/// The `set_mode` tool: a file's executable bit is a commit like any
/// other, made here. A `chmod` in the sandbox changes the sandbox's copy
/// only and never reaches the branch.
pub fn set_mode_tool() -> crate::agent::llm::ToolDefinition {
    crate::agent::llm::ToolDefinition {
        name: SET_MODE.to_string(),
        description: "Set a file's mode on the branch in a commit that changes nothing else. \
            `chmod` in the sandbox does NOT reach the commit: the sandbox works on a copy, so a \
            script made executable there is still a plain file on the branch. Use this instead. \
            Pass `executable` (true or false) to set the executable bit, or omit it to put back \
            the mode the file has at `from_ref` (default: this pull request's base branch), \
            which is how a script that lost its executable bit gets it back. Only a file's \
            executable bit is set: a symbolic link or a submodule is refused."
            .to_string(),
        input_schema: serde_json::json!({
            "type": "object",
            "properties": {
                "path": {"type": "string", "description": "File path relative to the repository root"},
                "executable": {"type": "boolean", "description": "true for an executable file, false for a plain one; omit to take the mode from from_ref"},
                "from_ref": {"type": "string", "description": "Optional commit SHA whose mode to take; omit for this pull request's base branch"}
            },
            "required": ["path"]
        }),
    }
}

/// The `set_mode` tool's name.
pub const SET_MODE: &str = "set_mode";

/// Runs a `set_mode` call on `branch`: what the model reads back. A
/// refusal (a symbolic link, a submodule, a ref other than the base or a
/// commit) is said, and nothing is written.
pub async fn set_mode_call(
    github: &GitHubClient,
    (owner, repo, branch, base_branch): (&str, &str, &str, &str),
    input: &serde_json::Value,
    message: &str,
) -> Result<String, String> {
    let path = input["path"]
        .as_str()
        .map(str::trim)
        .filter(|p| !p.is_empty())
        .ok_or("Missing path")?;
    let from_ref = input["from_ref"]
        .as_str()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or(base_branch);
    let want = match input["executable"].as_bool() {
        Some(x) => crate::clients::github::SetModeTo::Executable(x),
        None => {
            if let Some(no) = super::stack::restore_refusal(from_ref, base_branch) {
                return Err(no);
            }
            crate::clients::github::SetModeTo::Like(from_ref)
        }
    };
    match github
        .set_mode(owner, repo, branch, path, want, message, false)
        .await?
    {
        None => Ok(format!(
            "`{path}` already has that mode on the branch; nothing was committed."
        )),
        Some((commit, change)) => Ok(format!(
            "Committed {}: {}.",
            &commit[..7.min(commit.len())],
            change.line()
        )),
    }
}

/// After `restore_file` wrote `path`'s content from `from_ref`, its mode
/// from there too: an executable comes back executable, and a symbolic
/// link whose text was restored exactly is a link again. The words for the
/// model, or `None` when the mode already matched.
pub async fn restore_mode(
    github: &GitHubClient,
    (owner, repo, branch): (&str, &str, &str),
    path: &str,
    from_ref: &str,
    message: &str,
) -> Option<String> {
    match github
        .set_mode(
            owner,
            repo,
            branch,
            path,
            crate::clients::github::SetModeTo::Like(from_ref),
            message,
            true,
        )
        .await
    {
        Ok(None) => None,
        Ok(Some((_, change))) => Some(format!(" Its mode came back too: {}.", change.line())),
        Err(why) => {
            warn!(path, from_ref, why = %why, "restore_file: the mode wasn't restored");
            Some(format!(" Its mode wasn't restored: {why}."))
        }
    }
}
