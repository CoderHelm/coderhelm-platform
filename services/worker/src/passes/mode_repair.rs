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
//! compared with their first parents, and each path one of them turned from
//! an executable or a symbolic link into a plain file gets its mode back at
//! the branch's head, in one commit named [`git_mode::RESTORE_MESSAGE`]
//! that changes nothing but modes. GitHub signs a commit an app makes
//! through its API.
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
/// The repair's version: a pull request is read once per version.
pub const VERSION: &str = "1";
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
    if drops.is_empty() {
        return Ok(Repaired::default());
    }
    // The paths a person's commit after the first drop touched: theirs to
    // decide.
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
    let mut out = plan(drops, &at_head, &order, &people);
    if out.restored.is_empty() {
        return Ok(out);
    }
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
    // someone pushed meanwhile, nothing moves and the next version's look
    // reads it again.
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
    }
    Ok(out)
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
    for c in pr_watch::catch_up_picks(all, PER_TEAM, MAX_PRS) {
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
            repaired.push(key);
        }
    }
    repaired
}
