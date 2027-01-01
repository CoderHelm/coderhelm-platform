//! Landing a round a machine wrote (`WorkerMessage::LocalLand`).
//!
//! The gate accepted the round's final upload. CoderHelm takes the lease
//! for the landing (the machine's round is over from that moment), then
//! writes every commit again itself through the Git Data API: the files
//! and messages the machine sent, on the base the round started from, as
//! CoderHelm's App with the person as author. Nothing else of the
//! machine's is used. The commits go first to a hidden ref
//! (`refs/coderhelm/local/<run>`: no branch, no CI); the lockfiles the gate
//! dropped are written again in the sandbox; the repository's checks run
//! there on that commit with today's push gate; and only then does a
//! branch move. A first round goes on at the pull request gate, as a cloud
//! run does; a fix round lands on the pull request through `round::land`.

use std::collections::{BTreeMap, HashMap};

use aws_sdk_dynamodb::types::AttributeValue;
use base64::Engine;
use common::local_runs::api::machines::{Executor, LocalState, Moment, RouteReason};
use common::local_runs::api::run::{Brief, RoundKind};
use common::local_runs::api::upload::FileChange;
use common::local_runs::landing::{self, Pickup};
use common::local_runs::rounds;
use common::local_runs::store::{state_str, Tables, Write};
use common::local_runs::LandMessage;
use tracing::{info, warn};

use super::theirs::Marked;
use super::{check_there, machine_checks, n, now, s, tables};
use crate::clients::git_mode;
use crate::clients::github::{is_not_found, GitEntry, GitHubClient};
use crate::models::TicketMessage;
use crate::WorkerState;

type BoxError = Box<dyn std::error::Error + Send + Sync>;

/// Holds a landing's lease.
pub(super) use common::local_runs::landing::HOLDER as LAND_HOLDER;

/// A cloud step of the run starts: its landing is over.
pub(crate) async fn step_began(state: &WorkerState, team: &str, run_id: &str) {
    if let Err(e) = tables(state).step_began(team, run_id).await {
        warn!(run_id, error = %e, "Local runs: the landing's end wasn't written at the next step");
    }
}

/// How often a landing renews its lease: a lapsed one means nobody works on
/// it any more.
const RENEW_SECS: u64 = 45;
/// Waits between the tries of a write a landing can't do without.
pub(crate) const TRY_AGAIN_SECS: [u64; 2] = [1, 3];
/// When the landing that couldn't start is sent again.
const SEND_AGAIN_SECS: i64 = 60;
/// How often in a row a landing that can't start is sent again.
const SEND_AGAIN_MOST: u32 = 10;

/// Trust words on the run, for the run page and the pull request.
pub(crate) use common::local_runs::trust::{MACHINE_ONLY, NOT_TOGETHER, VERIFIED};

pub(crate) use common::local_runs::store::{Accepted, AcceptedCommit};

/// A file a commit writes (`Some((mode, bytes))`) or removes (`None`).
pub(crate) type Change = (String, Option<(String, Vec<u8>)>);

/// The machine's files as changes CoderHelm writes: plain and executable
/// files only, each path once (the last wins).
pub(crate) fn decode(files: &[FileChange]) -> Result<Vec<Change>, String> {
    let mut out: Vec<Change> = Vec::new();
    for f in files {
        let Some(path) = common::local_runs::api::paths::normal(&f.path) else {
            return Err(format!("`{}` is not a path CoderHelm writes", f.path));
        };
        let change = match &f.content_b64 {
            None => None,
            Some(b) => {
                if f.mode != git_mode::FILE && f.mode != git_mode::EXECUTABLE {
                    return Err(format!(
                        "`{path}` has mode {}, which is never written",
                        f.mode
                    ));
                }
                let bytes = base64::engine::general_purpose::STANDARD
                    .decode(b.trim())
                    .map_err(|e| format!("`{path}` is not base64 ({e})"))?;
                Some((f.mode.clone(), bytes))
            }
        };
        out.retain(|(p, _)| p != &path);
        out.push((path, change));
    }
    Ok(out)
}

/// A machine's commit message, as CoderHelm writes it: trailers that name
/// other people (co-authors, sign-offs) are dropped, and it is capped.
pub(crate) fn clean_message(message: &str) -> String {
    let kept: Vec<&str> = message
        .lines()
        .filter(|l| {
            let low = l.trim().to_ascii_lowercase();
            !(low.starts_with("co-authored-by:") || low.starts_with("signed-off-by:"))
        })
        .collect();
    let m = kept.join("\n").trim().to_string();
    if m.is_empty() {
        "Changes written on the assignee's machine".to_string()
    } else {
        common::truncate_str(&m, 5000).to_string()
    }
}

/// Someone's commit identity: `(name, email)`.
pub(crate) type Identity = (String, String);

/// The numeric GitHub id of a login.
async fn github_id(github: &GitHubClient, login: &str) -> Result<u64, String> {
    let path = format!("/users/{}", urlencoding::encode(login));
    github
        .get_api(&path)
        .await
        .map_err(|e| e.to_string())?
        .get("id")
        .and_then(|v| v.as_u64())
        .ok_or_else(|| format!("GitHub named no id for `{login}`"))
}

/// The person as a commit's author: their name and GitHub noreply address.
pub(crate) async fn person_identity(
    github: &GitHubClient,
    m: &super::Member,
) -> Result<Identity, String> {
    if m.github_login.is_empty() {
        return Err("the person has no linked GitHub login".into());
    }
    let id = github_id(github, &m.github_login).await?;
    Ok((super::person_label(m), super::noreply(id, &m.github_login)))
}

/// CoderHelm's App as a commit's committer.
pub(crate) async fn bot_identity(github: &GitHubClient) -> Result<Identity, String> {
    let login = github.app_bot_login().await.map_err(|e| e.to_string())?;
    let id = github_id(github, &login).await?;
    Ok((login.clone(), super::noreply(id, &login)))
}

/// What CoderHelm never writes from a machine's upload: a guarded path
/// (CI workflows, CODEOWNERS, git hooks), or a secret the change adds to
/// a file (`push_gate::outgoing`). `before` reads a path's text on the
/// base. `Err` names the path and why; the landing stops there.
pub(crate) fn outgoing_refusal(
    changes: &[Change],
    before: &dyn Fn(&str) -> Option<String>,
) -> Result<(), String> {
    use common::push_gate::outgoing;
    for (path, change) in changes {
        if let Some(g) = outgoing::guarded_path(path) {
            return Err(outgoing::PathRefused {
                path: path.clone(),
                guarded: g,
            }
            .to_string());
        }
        let Some((_, bytes)) = change else {
            continue;
        };
        let Ok(text) = std::str::from_utf8(bytes) else {
            continue;
        };
        let hits = outgoing::new_secret_hits(path, text, before(path).as_deref());
        if !hits.is_empty() {
            let said: Vec<String> = hits.iter().map(|h| h.said()).collect();
            return Err(format!(
                "{}the upload adds a secret: {}",
                outgoing::STOP_LEAD,
                said.join(", ")
            ));
        }
    }
    Ok(())
}

/// Writes `commits` again on `base_sha`, one by one, with `author` and
/// `committer`. Answers the last commit (the base when nothing changed).
pub(crate) async fn rebuild(
    github: &GitHubClient,
    owner: &str,
    repo: &str,
    base_sha: &str,
    commits: &[AcceptedCommit],
    author: &Identity,
    committer: &Identity,
) -> Result<String, String> {
    let (mut tree, _) = github
        .commit_tree_parents(owner, repo, base_sha)
        .await
        .map_err(|e| format!("the base commit wasn't read ({e})"))?;
    let mut head = base_sha.to_string();
    for c in commits {
        let changes = decode(&c.files)?;
        if changes.is_empty() {
            continue;
        }
        // The base's text of each file the commit writes, for the secret
        // scan (only what the change adds counts).
        let mut base_text: std::collections::HashMap<String, String> = Default::default();
        for (path, change) in &changes {
            if change.is_some() && common::push_gate::outgoing::guarded_path(path).is_none() {
                if let Ok(Some(t)) = github
                    .read_file_if_exists(owner, repo, path, base_sha)
                    .await
                {
                    base_text.insert(path.clone(), t);
                }
            }
        }
        outgoing_refusal(&changes, &|p| base_text.get(p).cloned())?;
        let mut entries: Vec<(String, Option<GitEntry>)> = Vec::new();
        for (path, ch) in changes {
            match ch {
                Some((mode, bytes)) => {
                    let sha = github
                        .put_blob(owner, repo, &bytes)
                        .await
                        .map_err(|e| format!("`{path}` wasn't written ({e})"))?;
                    entries.push((
                        path,
                        Some(GitEntry {
                            mode,
                            kind: "blob".into(),
                            sha,
                        }),
                    ));
                }
                None => entries.push((path, None)),
            }
        }
        tree = github
            .put_tree(owner, repo, &tree, &entries)
            .await
            .map_err(|e| format!("the tree wasn't written ({e})"))?;
        head = github
            .put_commit_as(
                owner,
                repo,
                &clean_message(&c.message),
                &tree,
                std::slice::from_ref(&head),
                (&author.0, &author.1),
                (&committer.0, &committer.1),
            )
            .await
            .map_err(|e| format!("the commit wasn't written ({e})"))?;
    }
    Ok(head)
}

/// [`rebuild`] for the branch the work goes to, without the files that would
/// take back a fix its pull request's checks needed: those stay as they are
/// there. Answers the new head and, when any was left out, the sentence
/// that says so.
pub(crate) async fn rebuild_kept(
    github: &GitHubClient,
    kind: RoundKind,
    (owner, repo, branch): (&str, &str, &str),
    base_sha: &str,
    commits: &[AcceptedCommit],
    (author, committer): (&Identity, &Identity),
) -> Result<(String, String), String> {
    use crate::passes::green_fix::{left_out, left_out_note, Hold};
    let sha = rebuild(github, owner, repo, base_sha, commits, author, committer).await?;
    let hold = match kind {
        // What a person asked for is theirs to decide.
        RoundKind::HumanReview => return Ok((sha, String::new())),
        RoundKind::CiFix => Hold::Tests,
        _ => Hold::Fixes,
    };
    if branch.is_empty() {
        return Ok((sha, String::new()));
    }
    let kept = left_out(github, hold, (owner, repo, branch), &sha).await?;
    if kept.is_empty() {
        return Ok((sha, String::new()));
    }
    let commits = with_files(commits, &kept);
    let sha = rebuild(github, owner, repo, base_sha, &commits, author, committer).await?;
    Ok((sha, left_out_note(&kept)))
}

/// `commits` with each of `files` as given wherever they write it, and in
/// the last one when none does.
fn with_files(commits: &[AcceptedCommit], files: &[(String, String)]) -> Vec<AcceptedCommit> {
    let mut out = commits.to_vec();
    for (path, text) in files {
        let text = base64::engine::general_purpose::STANDARD.encode(text);
        let mut there = false;
        for f in out.iter_mut().flat_map(|c| c.files.iter_mut()) {
            if f.path == *path {
                if f.mode.is_empty() {
                    f.mode = git_mode::FILE.to_string();
                }
                f.content_b64 = Some(text.clone());
                there = true;
            }
        }
        if let (false, Some(last)) = (there, out.last_mut()) {
            last.files
                .push(common::local_runs::api::upload::FileChange {
                    path: path.clone(),
                    mode: git_mode::FILE.to_string(),
                    content_b64: Some(text),
                });
        }
    }
    out
}

/// Every path the commits touch.
pub(crate) fn touched(commits: &[AcceptedCommit]) -> Vec<String> {
    let mut out: Vec<String> = Vec::new();
    for f in commits.iter().flat_map(|c| c.files.iter()) {
        if !out.contains(&f.path) {
            out.push(f.path.clone());
        }
    }
    out
}

/// The sandbox, as every check build of the run uses it.
async fn sandbox<'a>(
    state: &'a WorkerState,
    team: &str,
) -> crate::clients::sandbox::SandboxClient<'a> {
    crate::clients::sandbox::SandboxClient::new(
        &state.codebuild,
        &state.s3,
        &state.logs,
        &state.config.sandbox_bucket_name,
        &state.config.sandbox_project_name,
    )
    .with_egress(crate::agent::policy::sandbox_egress(state, team).await)
}

/// The team's agent permissions allow `cmd` for this run.
async fn allowed(
    state: &WorkerState,
    team: &str,
    repo: &str,
    run_id: &str,
    cmd: &str,
    why: &str,
) -> bool {
    let ctx = common::agent_policy::GateCtx::new(team, common::agent_policy::Agent::Coder)
        .repo(repo)
        .run(run_id);
    matches!(
        crate::agent::policy::gate(state, ctx, None)
            .check_command(cmd, why)
            .await,
        common::agent_policy::Outcome::Run { .. }
    )
}

/// The lockfiles the machine wrote for `tools`, once every line they add is
/// what the public registry publishes (`lock_check`): code and lookups, no
/// model and no sandbox. `Err` says why they are written again here.
async fn from_the_machine(
    state: &WorkerState,
    github: &GitHubClient,
    ticket: &TicketMessage,
    sha: &str,
    tools: &[common::upgrade_notes::LockTool],
    wrote: &BTreeMap<String, String>,
) -> Result<Vec<(String, String)>, String> {
    use common::local_runs::lock_check;
    let mut out = Vec::new();
    for t in tools {
        let new = wrote
            .get(&t.lockfile)
            .ok_or_else(|| format!("the machine didn't write {}", t.lockfile))?;
        let base = github
            .read_file(&ticket.repo_owner, &ticket.repo_name, &t.lockfile, sha)
            .await
            .map_err(|_| format!("{} couldn't be read", t.lockfile))?;
        let needs = lock_check::needs(&t.lockfile, &base, new)
            .map_err(|why| format!("{} can't be checked by code: {why}", t.lockfile))?;
        lock_check::verify(&state.http, &lock_check::Registries::default(), &needs)
            .await
            .map_err(|why| format!("{} wasn't taken: {why}", t.lockfile))?;
        if *new != base {
            out.push((t.lockfile.clone(), new.clone()));
        }
    }
    Ok(out)
}

/// The lockfiles of the manifests that changed in `folders`: the machine's
/// own when code can check them (`from_the_machine`), else written again by
/// their managers in the sandbox; committed by CoderHelm on `sha`. Answers
/// the new head (`sha` when nothing changed) and what happened, in a line.
#[allow(clippy::too_many_arguments)]
async fn regenerate(
    state: &WorkerState,
    github: &GitHubClient,
    ticket: &TicketMessage,
    run_id: &str,
    sha: &str,
    changed: &[String],
    folders: &[String],
    wrote: &BTreeMap<String, String>,
) -> (String, String) {
    let (owner, repo) = (&ticket.repo_owner, &ticket.repo_name);
    if folders.is_empty() {
        return (sha.to_string(), String::new());
    }
    let tree: Vec<String> = match github.get_tree(owner, repo, sha).await {
        Ok(t) => t
            .into_iter()
            .filter(|e| e.entry_type == "blob")
            .map(|e| e.path)
            .collect(),
        Err(e) => {
            return (
                sha.to_string(),
                format!("the lockfiles weren't written ({e})"),
            )
        }
    };
    let tools: Vec<_> = crate::passes::generators::lockfiles_to_repair(&tree, changed)
        .into_iter()
        .filter(|t| {
            folders
                .iter()
                .any(|f| common::local_runs::lock_check::covers(&t.lockfile, f))
        })
        .collect();
    if tools.is_empty() {
        return (sha.to_string(), String::new());
    }
    match from_the_machine(state, github, ticket, sha, &tools, wrote).await {
        Ok(files) if files.is_empty() => return (sha.to_string(), String::new()),
        Ok(files) => {
            let names: Vec<String> = files.iter().map(|(p, _)| format!("`{p}`")).collect();
            return commit_lockfiles(
                github,
                owner,
                repo,
                sha,
                files,
                &Default::default(),
                format!(
                    "{} from the machine, each new package checked against the public registry",
                    names.join(", ")
                ),
            )
            .await;
        }
        Err(why) => {
            in_the_cloud(
                state,
                &ticket.team_id,
                run_id,
                &format!("In CoderHelm's cloud: writing the lockfiles again, because {why}."),
            )
            .await;
        }
    }
    let cmd = common::lockfile_sync::repair_command(&tools);
    let full = format!("{owner}/{repo}");
    if !allowed(
        state,
        &ticket.team_id,
        &full,
        run_id,
        &cmd,
        "Write the lockfiles again",
    )
    .await
    {
        return (
            sha.to_string(),
            "the team's agent permissions hold the lockfile command".into(),
        );
    }
    let sb = sandbox(state, &ticket.team_id).await.with_generator_hosts(
        crate::passes::generators::lockfile_hosts(),
        vec![cmd.clone()],
    );
    if !sb.is_enabled() {
        return (sha.to_string(), "no sandbox is set up".into());
    }
    let source = match sb
        .ensure_source(run_id, sha, || github.download_tarball(owner, repo, sha))
        .await
    {
        Ok(s) => s,
        Err(e) => {
            return (
                sha.to_string(),
                format!("the commit wasn't snapshotted ({e})"),
            )
        }
    };
    let node = crate::passes::detect_node_version(github, owner, repo, sha).await;
    let o = match sb
        .run_codegen(run_id, 0, &source, &cmd, node.as_deref(), &[], None)
        .await
    {
        Ok(o) => o,
        Err(e) => {
            return (
                sha.to_string(),
                format!("the sandbox build didn't start ({e})"),
            )
        }
    };
    let (files, rep) = crate::passes::generators::read_lock_repair(&tools, &o);
    if files.is_empty() {
        return (sha.to_string(), rep.note());
    }
    // The modes the build left (`git_mode::archive_sources`): a file it
    // left executable is written executable.
    let modes = git_mode::archive_sources(&o.executable);
    commit_lockfiles(github, owner, repo, sha, files, &modes, rep.note()).await
}

/// Commits lockfiles on `sha` as CoderHelm; answers the new head with
/// `said`, or `sha` with why it wasn't written.
async fn commit_lockfiles(
    github: &GitHubClient,
    owner: &str,
    repo: &str,
    sha: &str,
    files: Vec<(String, String)>,
    modes: &HashMap<String, GitEntry>,
    said: String,
) -> (String, String) {
    let mut entries = Vec::new();
    for (path, content) in files {
        let mode = modes
            .get(&path)
            .map(|e| e.mode.clone())
            .unwrap_or_else(|| git_mode::FILE.to_string());
        match github.put_blob(owner, repo, content.as_bytes()).await {
            Ok(b) => entries.push((
                path,
                Some(GitEntry {
                    mode,
                    kind: "blob".into(),
                    sha: b,
                }),
            )),
            Err(e) => return (sha.to_string(), format!("a lockfile wasn't written ({e})")),
        }
    }
    let written = async {
        let (tree, _) = github.commit_tree_parents(owner, repo, sha).await?;
        let tree = github.put_tree(owner, repo, &tree, &entries).await?;
        github
            .put_commit(
                owner,
                repo,
                "Write the lockfiles again with their package managers",
                &tree,
                &[sha.to_string()],
            )
            .await
    }
    .await;
    match written {
        Ok(head) => (head, said),
        Err(e) => (
            sha.to_string(),
            format!("the lockfile commit wasn't written ({e})"),
        ),
    }
}

/// The repository's checks on `sha` in the sandbox, read by today's push
/// gate, with the output.
async fn check(
    state: &WorkerState,
    github: &GitHubClient,
    ticket: &TicketMessage,
    run_id: &str,
    sha: &str,
    changed: Vec<String>,
) -> (common::push_gate::Verdict, String) {
    use common::push_gate::{verdict, Checked};
    let (owner, repo) = (&ticket.repo_owner, &ticket.repo_name);
    let full = format!("{owner}/{repo}");
    let probe = crate::passes::dep_fix::probe_steps(github, ticket, sha, changed).await;
    let mut steps = Vec::new();
    for st in probe.steps {
        if allowed(
            state,
            &ticket.team_id,
            &full,
            run_id,
            &st.cmd,
            "Run the repository's checks",
        )
        .await
        {
            steps.push(st);
        }
    }
    let sb = sandbox(state, &ticket.team_id)
        .await
        .with_run_page(state, &ticket.team_id, run_id);
    let mut c = Checked {
        sandbox: sb.is_enabled(),
        ..Default::default()
    };
    if !c.sandbox {
        return (verdict(&c), String::new());
    }
    if steps.is_empty() {
        c.failure =
            Some("the repository has no check command CoderHelm may run in its sandbox".into());
        return (verdict(&c), String::new());
    }
    let source = match sb
        .ensure_source(run_id, sha, || github.download_tarball(owner, repo, sha))
        .await
    {
        Ok(s) => s,
        Err(e) => {
            c.failure = Some(format!("the commit wasn't snapshotted: {e}"));
            return (verdict(&c), String::new());
        }
    };
    let node = crate::passes::detect_node_version(github, owner, repo, sha).await;
    match sb
        .run_checks(
            &source,
            &crate::passes::checks::script(&steps),
            node.as_deref(),
            None,
            crate::clients::sandbox::step_deadline(None),
        )
        .await
    {
        Ok(o) if o.ran => {
            c.tests_ran = true;
            c.tests_passed = o.passed;
            c.types_ran = true;
            c.types_passed = o.passed;
            (verdict(&c), o.output)
        }
        Ok(o) => {
            c.failure = Some(o.reason);
            (verdict(&c), o.output)
        }
        Err(e) => {
            c.failure = Some(e.to_string());
            (verdict(&c), String::new())
        }
    }
}

/// The step of a machine's run the cloud still does, as the run's log says
/// it.
pub(crate) const CONFLICT_HERE: &str =
    "In CoderHelm's cloud: settling the conflict with the base branch, because no machine can take it now.";

pub(crate) async fn in_the_cloud(state: &WorkerState, team: &str, run_id: &str, line: &str) {
    crate::passes::add_progress_note(state, team, run_id, line).await;
}

/// Why the cloud runs the checks on landed work, or `None` when the
/// machine's own are enough.
pub(crate) fn cloud_checks(sent: bool, cloud_recheck: Option<bool>) -> Option<&'static str> {
    match (sent, cloud_recheck) {
        (false, _) => Some(
            "this runner doesn't check in a fresh copy yet, and an update does it on the machine",
        ),
        (true, Some(true)) => Some("your team has \"Check again in the cloud\" on"),
        (true, None) => Some("the team's settings couldn't be read"),
        (true, Some(false)) => None,
    }
}

async fn again_here(state: &WorkerState, team: &str, sent: bool) -> Option<&'static str> {
    let on = match sent {
        true => super::team_policy(state, team)
            .await
            .map(|p| p.local_runs.cloud_recheck),
        false => None,
    };
    cloud_checks(sent, on)
}

/// Why the machine's results don't stand for work that landed without some
/// of its changes (`rebuild_kept`), and `why` it didn't check again.
fn other_code(why: &str) -> String {
    format!(
        "some of the machine's changes were left out, so this isn't the code it checked, and {why}"
    )
}

/// The trust a verdict gives the landed work; `Err` with why when red.
pub(crate) fn trust_of(v: &common::push_gate::Verdict) -> Result<&'static str, String> {
    use common::push_gate::Verdict;
    match v {
        Verdict::Verified => Ok(VERIFIED),
        Verdict::Unverified(_) | Verdict::Owed => Ok(MACHINE_ONLY),
        Verdict::Red(why) => Err(why.clone()),
    }
}

/// A landing this worker holds: its lease, and what an earlier try left.
struct Hold {
    epoch: u64,
    /// It was started before and stopped halfway.
    again: bool,
    /// The commits written so far, by repository.
    built: BTreeMap<String, Built>,
}

/// A repository's work as CoderHelm wrote it.
#[derive(Debug, Clone, Default, serde::Serialize, serde::Deserialize)]
pub(super) struct Built {
    pub(super) sha: String,
    /// The commit it was written on.
    #[serde(default)]
    pub(super) base: String,
    /// What was left out of it, as the run says it. Empty: nothing was.
    #[serde(default)]
    pub(super) left: String,
    /// The trust each commit got from CoderHelm's checks: one that passed
    /// isn't checked again, so a landing with two checks in it goes on with
    /// the second.
    #[serde(default)]
    pub(super) checked: BTreeMap<String, String>,
}

/// The run's record of its own commits with `built` in it, unless a person
/// made the work at `key`.
pub(super) async fn own_commit(
    t: &Tables,
    (team, run_id): (&str, &str),
    key: &str,
    repo: &str,
    built: &Built,
) -> Result<Option<(&'static str, aws_sdk_dynamodb::types::AttributeValue)>, String> {
    if landing::is_a_persons(key) {
        return Ok(None);
    }
    let rec = t.run_local(team, run_id).await?.ok_or("no such run")?;
    let new = landing::Own {
        repo: repo.to_string(),
        base: built.base.clone(),
        tip: built.sha.clone(),
    };
    Ok(landing::with_own(&rec, new))
}

/// Tells `github` which commits on the run's branches CoderHelm wrote from a
/// machine's work, so no write is held for them as for a person's. When that
/// can't be read they count as their author's.
pub(crate) async fn knows_own_commits(
    state: &WorkerState,
    github: &GitHubClient,
    (team, run_id): (&str, &str),
) {
    match super::tables(state).run_local(team, run_id).await {
        Ok(rec) => {
            let own = rec.map(|r| r.own_commits).unwrap_or_default();
            github.set_own_commits(own).await
        }
        Err(e) => warn!(run_id, error = %e, "Local runs: the run's own commits weren't read"),
    }
}

/// The commits a landing wrote so far.
pub(super) async fn built(
    state: &WorkerState,
    team: &str,
    run_id: &str,
) -> Result<BTreeMap<String, Built>, String> {
    let kept = read_text(state, team, run_id, landing::BUILT).await?;
    Ok(serde_json::from_str(&kept).unwrap_or_default())
}

/// What a landing that arrived is to do.
enum Taken {
    Land(Box<common::local_runs::store::RunRecord>, Hold),
    /// The run stopped halfway to the cloud: it goes on there.
    Move,
}

impl Hold {
    /// Keeps the commit written for `repo`, before any branch moves to it.
    /// Only while the landing is still this worker's.
    async fn keep(
        &mut self,
        t: &Tables,
        m: &LandMessage,
        repo: &str,
        built: &Built,
    ) -> Result<(), String> {
        self.built.insert(repo.to_string(), built.clone());
        let text = serde_json::to_string(&self.built).unwrap_or_default();
        let mut sets = vec![(landing::BUILT, s(&text))];
        sets.extend(own_commit(t, (&m.team_id, &m.run_id), &m.upload_key, repo, built).await?);
        match t
            .fenced(&m.team_id, &m.run_id, LAND_HOLDER, self.epoch, &sets, None)
            .await?
        {
            Write::Done => Ok(()),
            Write::Refused => Err("the landing moved on".into()),
        }
    }
}

impl Hold {
    /// Just before a push: the landing is still this worker's. A person who
    /// took the run over meanwhile has its branch.
    async fn still_here(&self, t: &Tables, m: &LandMessage) -> Result<(), String> {
        let ask = || t.renew(&m.team_id, &m.run_id, LAND_HOLDER, self.epoch, now());
        let mut mine = ask().await;
        for secs in TRY_AGAIN_SECS {
            if mine.is_ok() {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_secs(secs)).await;
            mine = ask().await;
        }
        match mine? {
            Write::Done => Ok(()),
            Write::Refused => Err("the landing moved on".into()),
        }
    }
}

/// Runs the checks on `at` in `ticket`'s repository, or takes what they found
/// before. Red is an error, and is never kept.
#[allow(clippy::too_many_arguments)]
async fn check_once(
    state: &WorkerState,
    t: &Tables,
    m: &LandMessage,
    hold: &mut Hold,
    github: &GitHubClient,
    ticket: &TicketMessage,
    at: &str,
    changed: Vec<String>,
) -> Result<&'static str, String> {
    let repo = format!("{}/{}", ticket.repo_owner, ticket.repo_name);
    let mut built = hold.built.get(&repo).cloned().unwrap_or_default();
    match built.checked.get(at).map(String::as_str) {
        Some(VERIFIED) => return Ok(VERIFIED),
        Some(_) => return Ok(MACHINE_ONLY),
        None => {}
    }
    let (verdict, _output) = check(state, github, ticket, &m.run_id, at, changed).await;
    let trust = trust_of(&verdict)?;
    built.checked.insert(at.to_string(), trust.to_string());
    hold.keep(t, m, &repo, &built).await?;
    Ok(trust)
}

/// Takes the landing when nobody else has it: one that starts, or one that
/// stopped halfway. `None` when it isn't this worker's to land.
async fn take(t: &Tables, m: &LandMessage) -> Result<Option<Taken>, String> {
    let (team, run_id) = (m.team_id.as_str(), m.run_id.as_str());
    let Some(rec) = t.run_local(team, run_id).await? else {
        return Ok(None);
    };
    let at = now();
    let pickup = landing::pickup(&rec, m, at);
    if pickup == Pickup::Leave {
        info!(
            run_id,
            epoch = m.epoch,
            now_epoch = rec.lease.epoch,
            "Local runs: a landing that isn't waiting to be landed is left alone"
        );
        return Ok(None);
    }
    if pickup == Pickup::Move {
        return Ok(Some(Taken::Move));
    }
    let sets = [
        ("local_state", s(state_str(LocalState::Checking))),
        landing::taken_along(rec.lease.epoch + 1),
    ];
    match t
        .take_over(team, run_id, rec.lease.epoch, LAND_HOLDER, at, &sets)
        .await?
    {
        Write::Done => {}
        Write::Refused => {
            info!(run_id, "Local runs: the run moved on before its landing");
            return Ok(None);
        }
    }
    let again = pickup == Pickup::Again;
    let hold = Hold {
        epoch: rec.lease.epoch + 1,
        again,
        built: BTreeMap::new(),
    };
    Ok(Some(Taken::Land(Box::new(rec), hold)))
}

/// Renews the landing's lease for as long as it works. Ends only when the
/// lease is somebody else's.
async fn keep_lease(t: &Tables, m: &LandMessage, epoch: u64) {
    loop {
        tokio::time::sleep(std::time::Duration::from_secs(RENEW_SECS)).await;
        let renewed = t
            .renew(&m.team_id, &m.run_id, LAND_HOLDER, epoch, now())
            .await;
        if matches!(renewed, Ok(Write::Refused)) {
            return;
        }
    }
}

/// Takes the landing off the run and gives its lease back.
async fn end(t: &Tables, m: &LandMessage, epoch: u64, sets: &[(&str, AttributeValue)]) {
    end_as(t, &m.team_id, &m.run_id, (LAND_HOLDER, epoch), sets).await;
}

/// [`end`] for whoever holds the run's lease with its work.
pub(super) async fn end_as(
    t: &Tables,
    team: &str,
    run_id: &str,
    (holder, epoch): (&str, u64),
    sets: &[(&str, AttributeValue)],
) {
    for wait in TRY_AGAIN_SECS.into_iter().map(Some).chain([None]) {
        match t.release(team, run_id, holder, epoch, sets).await {
            Ok(_) => return,
            Err(e) => {
                warn!(run_id, error = %e, "Local runs: the landing's end wasn't written")
            }
        }
        if let Some(secs) = wait {
            tokio::time::sleep(std::time::Duration::from_secs(secs)).await;
        }
    }
}

/// How a landing that didn't fail ended.
enum Ended {
    /// On its branch.
    Landed,
    /// The machine was asked to check the code first.
    Asked,
}

/// Lands the work, or asks the machine to check the code that lands first.
async fn land_or_ask(
    state: &WorkerState,
    t: &Tables,
    m: &LandMessage,
    rec: &common::local_runs::store::RunRecord,
    hold: &mut Hold,
) -> Result<Ended, String> {
    let Some(ask) = land(state, t, m, rec, hold).await? else {
        return Ok(Ended::Landed);
    };
    let (team, run_id) = (m.team_id.as_str(), m.run_id.as_str());
    let _ = t.delete_work(team, &rec.person, run_id).await;
    let Err(e) = check_there::offer(state, t, m, rec, &ask, hold.epoch).await else {
        return Ok(Ended::Asked);
    };
    warn!(run_id, error = %e, "Local runs: the machine wasn't asked to check again");
    check_there::settled(t, team, run_id, m.round + 1).await;
    let here = LandMessage {
        cloud: "it couldn't be asked to check again".into(),
        ..m.clone()
    };
    land(state, t, &here, rec, hold).await?;
    Ok(Ended::Landed)
}

/// `LocalLand`.
pub(crate) async fn run(state: &WorkerState, mut m: LandMessage) -> Result<(), BoxError> {
    let t = tables(state);
    let (team, run_id) = (m.team_id.as_str(), m.run_id.as_str());
    let mut taken = take(&t, &m).await;
    for secs in TRY_AGAIN_SECS {
        let Err(e) = &taken else { break };
        warn!(run_id, error = %e, "Local runs: the landing couldn't start; trying again");
        tokio::time::sleep(std::time::Duration::from_secs(secs)).await;
        taken = take(&t, &m).await;
    }
    let (rec, mut hold) = match taken {
        Ok(Some(Taken::Land(rec, hold))) => (rec, hold),
        Ok(Some(Taken::Move)) => {
            super::tick::go_on_moving(state, &m).await;
            return Ok(());
        }
        Ok(None) => return Ok(()),
        // The work waits on the run; it is never dropped here.
        Err(e) => {
            warn!(run_id, error = %e, "Local runs: the landing couldn't start; it is sent again");
            send_again(state, &m).await;
            return Ok(());
        }
    };
    let epoch = hold.epoch;
    if hold.again {
        // Never guessed: without them the same work is written twice.
        hold.built = match built(state, team, run_id).await {
            Ok(b) => b,
            Err(e) => {
                warn!(run_id, error = %e, "Local runs: the landing can't go on now; it is sent again");
                end(&t, &m, epoch, &[]).await;
                send_again(state, &m).await;
                return Ok(());
            }
        };
        info!(
            run_id,
            "Local runs: going on with a landing that stopped halfway"
        );
    }
    // A round that only checked: what the gate flagged in the work it
    // checked still holds.
    let first = check_there::first_landing(&t, team, run_id, m.round).await;
    for f in first.iter().flat_map(|l| &l.flags) {
        if !m.flags.contains(f) {
            m.flags.push(f.clone());
        }
    }
    let (team, run_id) = (m.team_id.as_str(), m.run_id.as_str());
    let landed = tokio::select! {
        done = Box::pin(land_or_ask(state, &t, &m, &rec, &mut hold)) => done,
        _ = keep_lease(&t, &m, epoch) => {
            info!(run_id, "Local runs: the landing is somebody else's now");
            return Ok(());
        }
    };
    // Whatever stopped it, the run is somebody else's when the lease is.
    if landed.is_err()
        && matches!(
            t.renew(team, run_id, LAND_HOLDER, epoch, now()).await,
            Ok(Write::Refused)
        )
    {
        info!(run_id, "Local runs: the landing is somebody else's now");
        return Ok(());
    }
    // The machine checks the code that lands first: a round of its own now.
    if let Ok(Ended::Asked) = landed {
        end(&t, &m, epoch, &landing::done()).await;
        return Ok(());
    }
    // The landing's lease ends here, whatever happened. Work that landed
    // comes off the run in the same write; work that didn't stays on it
    // until the cloud has gone on from it.
    let sets = if landed.is_ok() {
        landing::done()
    } else {
        Vec::new()
    };
    end(&t, &m, epoch, &sets).await;
    let _ = t.delete_work(team, &rec.person, run_id).await;
    // What the round taught, from what the server recorded (spec 8.5): a
    // local hand-off skips the cloud's end-of-run extraction, so it happens
    // here once the work has passed CoderHelm's own checks.
    if landed.is_ok() {
        if let Some(l) = &first {
            super::brain::learn_from_round(state, &t, team, run_id, l.round).await;
        }
        super::brain::learn_from_round(state, &t, team, run_id, m.round).await;
        super::sent_work::is_in(&t, &m).await;
    }
    if first.is_some() {
        check_there::settled(&t, team, run_id, m.round).await;
    }
    if landed.is_ok() {
        // What came while the work was on its way.
        if let Err(e) = t.landed_after_all(team, run_id).await {
            warn!(run_id, error = %e, "Local runs: the run still says its round didn't finish");
        }
        super::fix_route::release_or_later(state, team, run_id, m.round).await;
    }
    if let Err(why) = landed {
        warn!(run_id, why = %why, "Local runs: the round didn't land; the cloud goes on");
        super::sent_work::didnt_land(&t, &m, &rec).await;
        super::notice(
            state,
            team,
            &rec.person,
            Moment::Failed,
            "check_failed",
            &rec.ticket_key,
            run_id,
            m.round,
            m.epoch,
        )
        .await;
        match left_alone(&why).or_else(|| crate::passes::round::no_room(&why)) {
            Some(line) => say_left_alone(state, team, run_id, &line).await,
            None => {
                let line = format!("The work from the machine didn't pass CoderHelm's checks ({why}). The round goes on in CoderHelm's cloud.");
                crate::passes::add_progress_note(state, team, run_id, &line).await;
            }
        }
        super::tick::to_cloud_after(state, &m).await;
    }
    Ok(())
}

/// Whether each of `paths` reads the same on `branch` as in `sha`: the
/// round's commit is on the pull request already.
async fn same_there(
    github: &GitHubClient,
    (owner, repo, branch): (&str, &str, &str),
    sha: &str,
    paths: &[String],
) -> bool {
    for path in paths {
        let ours = github.read_file_if_exists(owner, repo, path, sha).await;
        let theirs = github.read_file_if_exists(owner, repo, path, branch).await;
        match (ours, theirs) {
            (Ok(a), Ok(b)) if a == b => {}
            _ => return false,
        }
    }
    !paths.is_empty()
}

/// No commit message of the machine's quotes what people wrote to the run.
pub(crate) async fn in_own_words(
    state: &WorkerState,
    team: &str,
    run_id: &str,
    work: &mut Accepted,
) {
    use crate::passes::words;
    let told = words::told(state, team, run_id).await;
    for c in work.commits.iter_mut() {
        c.message = told.commit(&c.message, words::PLAIN_COMMIT);
    }
}

async fn land(
    state: &WorkerState,
    t: &Tables,
    m: &LandMessage,
    rec: &common::local_runs::store::RunRecord,
    hold: &mut Hold,
) -> Result<Option<check_there::Ask>, String> {
    let (team, run_id) = (m.team_id.as_str(), m.run_id.as_str());
    let mut accepted: Accepted = t
        .blob(&m.upload_key)
        .await?
        .ok_or("the accepted upload is gone")?;
    in_own_words(state, team, run_id, &mut accepted).await;
    let ticket: TicketMessage = t
        .blob(&Tables::blob_key(team, run_id, 0, "ticket"))
        .await?
        .ok_or("the run's ticket is gone")?;
    let brief: Brief = t
        .blob(&Tables::blob_key(team, run_id, m.round, "brief"))
        .await?
        .ok_or("the round's brief is gone")?;
    let github = GitHubClient::new(
        &state.secrets.github_app_id,
        &state.secrets.github_private_key,
        ticket.installation_id,
        &state.http,
    )
    .map_err(|e| e.to_string())?;
    let (owner, repo) = (ticket.repo_owner.clone(), ticket.repo_name.clone());
    let person = super::member(state, team, &accepted.person_id)
        .await
        .ok_or("the person is no longer a member")?;
    let author = person_identity(&github, &person).await?;
    let committer = bot_identity(&github).await?;
    let theirs = super::theirs::mark(t, (team, run_id), &accepted.person_id).await?;
    // A round across several repositories lands each of them.
    if !brief.parts.is_empty() {
        return land_parts(
            state, t, m, rec, hold, &ticket, &brief, accepted, &github, &person, &author,
            &committer, &theirs,
        )
        .await
        .map(|()| None);
    }
    if brief.kind == RoundKind::Conflict {
        return land_merge(
            state, t, m, hold, rec, &ticket, &brief, &accepted, &github, &person, &theirs,
        )
        .await
        .map(|()| None);
    }
    let base = if accepted.base_sha.is_empty() {
        brief.base_sha.clone()
    } else {
        accepted.base_sha.clone()
    };
    let to = match brief.kind {
        RoundKind::ReviewFix | RoundKind::HumanReview | RoundKind::CiFix => "local_pr_branch",
        _ => "local_branch",
    };
    let to = rec_text(state, team, run_id, to).await;
    let on = (owner.as_str(), repo.as_str(), to.as_str());
    let who = (&author, &committer);
    let hidden = format!("local/{run_id}");
    let changed = touched(&accepted.commits);
    let full = format!("{owner}/{repo}");
    let (Built { sha, left, .. }, lock_note) = match hold.built.get(&full) {
        // Written by the try that stopped: the same commits, never a second
        // copy of them.
        Some(b) => (b.clone(), String::new()),
        None => {
            let (sha, left) =
                rebuild_kept(&github, brief.kind, on, &base, &accepted.commits, who).await?;
            // Said once, at the first landing.
            if !left.is_empty() && m.cloud.is_empty() {
                crate::passes::add_progress_note(state, team, run_id, &left).await;
            }
            github
                .set_hidden_ref(&owner, &repo, &hidden, &sha)
                .await
                .map_err(|e| format!("the hidden ref wasn't written ({e})"))?;
            let (sha, note) = regenerate(
                state,
                &github,
                &ticket,
                run_id,
                &sha,
                &changed,
                &m.regenerate,
                &accepted.lockfiles,
            )
            .await;
            let built = Built {
                sha,
                base: base.to_string(),
                left,
                ..Default::default()
            };
            hold.keep(t, m, &full, &built).await?;
            (built, note)
        }
    };
    let _ = github.set_hidden_ref(&owner, &repo, &hidden, &sha).await;
    let label = super::person_label(&person);
    // Checked on the machine in a fresh copy: no sandbox here, the
    // repository's CI decides (`machine_checks`). The team's "Check again
    // in the cloud", or a runner that sent no re-check, runs it here.
    let mut again = again_here(state, team, accepted.recheck.is_some())
        .await
        .map(str::to_string);
    // The machine checked other code: it checks this first, when it can.
    if again.is_none() && !(left.is_empty() && m.cloud.is_empty()) {
        let there = match m.cloud.is_empty() {
            true => check_there::machine(state, t, team, rec, &brief).await,
            false => Err(m.cloud.as_str()),
        };
        match there {
            Ok(device) => {
                return Ok(Some(check_there::Ask {
                    commit: sha,
                    description: accepted.recheck.map(|r| r.description).unwrap_or_default(),
                    files: changed,
                    device,
                }))
            }
            Err(why) => again = Some(other_code(why)),
        }
    }
    let mut kept = accepted
        .recheck
        .clone()
        .filter(|_| again.is_none())
        .map(|recheck| machine_checks::Kept {
            person: label.clone(),
            recheck,
        });
    let trust = match &kept {
        Some(k) => {
            machine_checks::keep(state, team, run_id, k).await?;
            machine_checks::TRUST
        }
        None => {
            if let Some(why) = again {
                crate::passes::add_progress_note(
                    state,
                    team,
                    run_id,
                    &format!("In CoderHelm's cloud: running the checks, because {why}."),
                )
                .await;
            }
            check_once(state, t, m, hold, &github, &ticket, &sha, changed.clone()).await?
        }
    };
    let gate_json = serde_json::to_string(&m.flags).unwrap_or_default();
    let mut sets = vec![
        ("local_state", s(state_str(LocalState::Pushed))),
        ("local_trust", s(trust)),
        ("local_gate", s(&gate_json)),
        (
            "local_merge_hold",
            aws_sdk_dynamodb::types::AttributeValue::Bool(!m.flags.is_empty()),
        ),
        (
            "local_landed",
            aws_sdk_dynamodb::types::AttributeValue::Bool(true),
        ),
        ("local_written_by", s(&label)),
        ("local_landed_at", n(now())),
    ];
    sets.extend(rounds::done(rec, m.round));
    if !lock_note.is_empty() {
        crate::passes::add_progress_note(state, team, run_id, &format!("Lockfiles: {lock_note}"))
            .await;
    }
    match brief.kind {
        RoundKind::ReviewFix | RoundKind::HumanReview | RoundKind::CiFix => {
            let pr_branch = rec_text(state, team, run_id, "local_pr_branch").await;
            if pr_branch.is_empty() {
                return Err("the pull request's branch isn't on the run".into());
            }
            let wip = common::run_round::wip_branch(&pr_branch);
            let pr = crate::passes::round::Pr {
                state,
                run: (team, run_id),
                github: &github,
                owner: &owner,
                repo: &repo,
                branch: &pr_branch,
            };
            // A try that stopped after its push: the round is on the pull
            // request, and only what follows is still to do.
            let there = hold.again
                && same_there(&github, (&owner, &repo, &pr_branch), &sha, &changed).await;
            if !there {
                hold.still_here(t, m).await?;
                let has = rec.begun_from(&m.upload_key);
                crate::passes::round::make_room(&pr, &wip, &has).await?;
                let on = (owner.as_str(), repo.as_str(), wip.as_str());
                put_on_branch(&github, &theirs, on, &sha, Earlier::All, &changed).await?;
                super::sent_work::on_wip(t, team, run_id, &wip, &m.upload_key).await;
            }
            sets.extend(super::sent_work::after_landing(t, m).await?);
            let message = accepted
                .commits
                .last()
                .map(|c| clean_message(&c.message))
                .unwrap_or_else(|| clean_message(""));
            let landed = if there {
                crate::passes::round::Landed::Pushed {
                    files: changed.len(),
                }
            } else {
                hold.still_here(t, m).await?;
                crate::passes::round::land(&pr, &wip, &brief.base_sha, &message).await
            };
            match landed {
                crate::passes::round::Landed::Pushed { files } => {
                    sets.push(("local_fix_pending", s("")));
                    t.set_run(team, run_id, &sets).await?;
                    crate::passes::round::clear(state, team, run_id).await;
                    super::fix_route::note_round(
                        state,
                        team,
                        run_id,
                        m.round,
                        &label,
                        &format!("{files} files"),
                    )
                    .await;
                    // The round's evidence in the pull request: its clause
                    // after the where-and-why, and what only the machine saw.
                    // A CI fix a machine pushed is one of the run's CI fix
                    // cycles, as a cloud one is: the cycle cap follows the
                    // run across executors.
                    if brief.kind == RoundKind::CiFix {
                        crate::passes::resume::count_ci_cycle(state, team, run_id, m.round).await;
                    }
                    super::evidence::record_unverified(
                        state, &github, team, run_id, m.round, &owner, &repo,
                    )
                    .await;
                    super::notice(
                        state,
                        team,
                        &person.user_id,
                        Moment::Fixed,
                        "fixed",
                        &ticket.ticket_id,
                        run_id,
                        m.round,
                        m.epoch,
                    )
                    .await;
                    let head = github
                        .get_ref(&owner, &repo, &pr_branch)
                        .await
                        .unwrap_or_default();
                    wait_for_ci(state, team, run_id).await;
                    super::fix_route::landed(state, team, run_id, m.round, &label, &head, &message)
                        .await;
                    Ok(None)
                }
                crate::passes::round::Landed::Nothing => {
                    sets.push(("local_fix_pending", s("")));
                    t.set_run(team, run_id, &sets).await?;
                    crate::passes::round::clear(state, team, run_id).await;
                    wait_for_ci(state, team, run_id).await;
                    super::fix_route::landed(state, team, run_id, m.round, &label, "", "").await;
                    Ok(None)
                }
                crate::passes::round::Landed::Refused(why) => Err(why),
            }
        }
        _ => {
            let branch = {
                let b = rec_text(state, team, run_id, "local_branch").await;
                if b.is_empty() {
                    return Err("the run's branch isn't on the run".into());
                }
                b
            };
            let offered = read_text(state, team, run_id, super::hand_off::OFFERED_HEAD).await?;
            let on = (owner.as_str(), repo.as_str(), branch.as_str());
            let earlier = Earlier::UpTo(&offered);
            hold.still_here(t, m).await?;
            let put = put_on_branch(&github, &theirs, on, &sha, earlier, &changed).await?;
            if let Some(at) = put.unchecked(&sha) {
                kept = None;
                let on = (branch.as_str(), at);
                let trust =
                    trust_together(state, t, m, hold, &github, &ticket, on, changed.clone())
                        .await?;
                sets.retain(|(field, _)| *field != "local_trust");
                sets.push(("local_trust", s(trust)));
            }
            t.set_route(
                team,
                run_id,
                Executor::Local,
                rec.route_reason.unwrap_or(RouteReason::AssigneeRunner),
                Some(LocalState::Pushed),
            )
            .await?;
            sets.extend(super::sent_work::after_landing(t, m).await?);
            t.set_run(team, run_id, &sets).await?;
            let plan = crate::passes::plan_continue::repos_of(state, team, run_id).await;
            match plan.is_some_and(|p| p.parts.len() > 1) {
                true => {
                    let here = format!("{owner}/{repo}");
                    crate::passes::words::had_in(state, team, run_id, &here).await;
                }
                false => crate::passes::words::coded(state, team, run_id).await,
            }
            super::notice(
                state,
                team,
                &person.user_id,
                Moment::PrReady,
                "finished",
                &ticket.ticket_id,
                run_id,
                m.round,
                m.epoch,
            )
            .await;
            crate::passes::add_progress_note(
                state,
                team,
                run_id,
                &match &kept {
                    Some(k) => machine_checks::note(k),
                    None => format!("{label}'s machine finished the work; CoderHelm checked it again and opens the pull request."),
                },
            )
            .await;
            let usage = crate::models::TokenUsage::default();
            crate::passes::hand_off_at(
                state,
                &ticket,
                &github,
                run_id,
                &branch,
                crate::passes::steps::Gate::Checks,
                None,
                "The work from the machine is checked",
                &usage,
                true,
            )
            .await
            .map(|_| None)
            .map_err(|e| e.to_string())
        }
    }
}

/// Makes the merge commit of a conflict round and pushes it.
#[allow(clippy::too_many_arguments)]
async fn settle_merge(
    state: &WorkerState,
    ticket: &TicketMessage,
    github: &GitHubClient,
    brief: &Brief,
    accepted: &Accepted,
    ask: &common::local_runs::api::run::MergeAsk,
    (branch, head): (&str, &str),
    run_id: &str,
    _theirs: &Marked,
) -> Result<(), String> {
    use crate::passes::pr::{resolve_conflicts, Overlap, Settled};
    if head != brief.base_sha {
        return Err("the pull request got a new commit while the machine worked".into());
    }
    let mut files: Vec<Change> = Vec::new();
    for c in &accepted.commits {
        files.extend(decode(&c.files)?);
    }
    let mut msg = ticket.clone();
    msg.continuation_run_id = Some(run_id.to_string());
    // Never asked here; the merge's own bookkeeping names the run by it.
    let provider = crate::agent::provider::ModelProvider::load_for_team(
        &state.dynamo,
        &state.config.settings_table_name,
        &ticket.team_id,
    )
    .await
    .map_err(|e| e.to_string())?;
    let mut usage = crate::models::TokenUsage::default();
    resolve_conflicts(
        state,
        &msg,
        github,
        branch,
        &provider,
        &mut usage,
        Overlap::Settled(&Settled {
            base_sha: &ask.base_sha,
            files: &files,
            lockfiles: &accepted.lockfiles,
        }),
    )
    .await
    .map_err(|e| e.to_string())?;
    Ok(())
}

/// The landing of a conflict round: CoderHelm makes the merge commit
/// itself, from both sides and the files the machine settled, each held to
/// the checks any merge passes (`pr::Overlap::Settled`). No sandbox and no
/// model; the repository's CI runs on the new head.
#[allow(clippy::too_many_arguments)]
async fn land_merge(
    state: &WorkerState,
    t: &Tables,
    m: &LandMessage,
    hold: &Hold,
    rec: &common::local_runs::store::RunRecord,
    ticket: &TicketMessage,
    brief: &Brief,
    accepted: &Accepted,
    github: &GitHubClient,
    person: &super::Member,
    theirs: &Marked,
) -> Result<(), String> {
    let (team, run_id) = (m.team_id.as_str(), m.run_id.as_str());
    let ask = brief
        .fix
        .as_ref()
        .and_then(|f| f.merge.as_ref())
        .ok_or("the round's merge isn't in its brief")?;
    let branch = rec_text(state, team, run_id, "local_pr_branch").await;
    let (owner, repo) = (&ticket.repo_owner, &ticket.repo_name);
    let head = github
        .get_ref(owner, repo, &branch)
        .await
        .map_err(|e| format!("the pull request's branch wasn't read ({e})"))?;
    // A try that stopped after its push: the merge is on the branch, and only
    // what follows is still to do.
    let merged = match hold.again {
        true => github
            .compare_status(owner, repo, &ask.base_sha, &head)
            .await
            .map(|way| way == "ahead" || way == "identical")
            .map_err(|e| format!("`{branch}` wasn't compared ({e})"))?,
        false => false,
    };
    if !merged {
        hold.still_here(t, m).await?;
        settle_merge(
            state,
            ticket,
            github,
            brief,
            accepted,
            ask,
            (&branch, &head),
            run_id,
            theirs,
        )
        .await?;
    }
    let label = super::person_label(person);
    let mut sets = vec![
        ("local_state", s(state_str(LocalState::Pushed))),
        ("local_landed_at", n(now())),
        ("local_fix_pending", s("")),
    ];
    sets.extend(rounds::done(rec, m.round));
    t.set_run(team, run_id, &sets).await?;
    crate::passes::round::clear(state, team, run_id).await;
    wait_for_ci(state, team, run_id).await;
    let head = github
        .get_ref(owner, repo, &branch)
        .await
        .unwrap_or_default();
    super::fix_route::note_round(
        state,
        team,
        run_id,
        m.round,
        &label,
        &format!(
            "merged `{}` and settled {}",
            ticket.base_branch,
            ask.files.join(", ")
        ),
    )
    .await;
    super::fix_route::landed(
        state,
        team,
        run_id,
        m.round,
        &label,
        &head,
        "Merged the base branch",
    )
    .await;
    Ok(())
}

/// The landing of a round across several repositories: each repository's
/// commits are written again on its base, checked as any landing is, and
/// its branch moved there, with its own checkpoint (the cloud's
/// multi-repository step reads it and goes on from the branch). A
/// repository the machine changed nothing in is left to the cloud's next
/// step. Then the run goes on in the cloud, which opens one pull request
/// per repository. Any repository's check failing fails the landing: the
/// cloud goes on from what landed.
#[allow(clippy::too_many_arguments)]
async fn land_parts(
    state: &WorkerState,
    t: &Tables,
    m: &LandMessage,
    rec: &common::local_runs::store::RunRecord,
    hold: &mut Hold,
    ticket: &TicketMessage,
    brief: &Brief,
    own: Accepted,
    github: &GitHubClient,
    person: &super::Member,
    author: &Identity,
    committer: &Identity,
    theirs: &Marked,
) -> Result<(), String> {
    use common::local_runs::store::PartUpload;
    let (team, run_id) = (m.team_id.as_str(), m.run_id.as_str());
    let landings: Vec<super::multi::Landing> = t
        .blob(&super::multi::landings_key(team, run_id, m.round))
        .await?
        .ok_or("where each repository lands is gone")?;
    // Each repository's accepted work: the round's own, then each part's.
    let mut work: Vec<(
        Accepted,
        Vec<String>,
        Vec<common::local_runs::api::upload::GateNote>,
    )> = vec![(own, m.regenerate.clone(), m.flags.clone())];
    for p in &brief.parts {
        if let Some(mut up) = t
            .blob::<PartUpload>(&Tables::part_key(team, run_id, m.round, &p.repo))
            .await?
        {
            in_own_words(state, team, run_id, &mut up.accepted).await;
            work.push((up.accepted, up.regenerate, up.flags));
        }
    }
    let label = super::person_label(person);
    let mut landed: Vec<String> = Vec::new();
    let mut trusts: Vec<&'static str> = Vec::new();
    let mut flags: Vec<common::local_runs::api::upload::GateNote> = Vec::new();
    let usage = crate::models::TokenUsage::default();
    for (accepted, regen, fl) in work {
        if accepted.commits.is_empty() {
            continue;
        }
        let Some(l) = landings
            .iter()
            .find(|l| l.repo.eq_ignore_ascii_case(&accepted.repo))
        else {
            return Err(format!("{} isn't a repository of this run", accepted.repo));
        };
        let (owner, name) = l
            .repo
            .split_once('/')
            .ok_or_else(|| format!("`{}` isn't owner/name", l.repo))?;
        let repo_msg = super::multi::for_repo(ticket, owner, name, &l.base_branch);
        let on = (owner, name, l.branch.as_str());
        let who = (author, committer);
        let (from, commits) = (&accepted.base_sha, &accepted.commits);
        let hidden = format!("local/{run_id}");
        let changed = touched(&accepted.commits);
        let (Built { sha, left, .. }, lock_note) = match hold.built.get(&l.repo) {
            Some(b) => (b.clone(), String::new()),
            None => {
                let (sha, left) = rebuild_kept(github, brief.kind, on, from, commits, who).await?;
                if !left.is_empty() {
                    crate::passes::add_progress_note(state, team, run_id, &left).await;
                }
                github
                    .set_hidden_ref(owner, name, &hidden, &sha)
                    .await
                    .map_err(|e| format!("the hidden ref in {} wasn't written ({e})", l.repo))?;
                let (sha, note) = regenerate(
                    state,
                    github,
                    &repo_msg,
                    run_id,
                    &sha,
                    &changed,
                    &regen,
                    &accepted.lockfiles,
                )
                .await;
                let built = Built {
                    sha,
                    base: from.to_string(),
                    left,
                    ..Default::default()
                };
                hold.keep(t, m, &l.repo, &built).await?;
                (built, note)
            }
        };
        let _ = github.set_hidden_ref(owner, name, &hidden, &sha).await;
        // Checked on the machine in a fresh copy: no sandbox here
        // (`land`'s rule, for each repository).
        let again = again_here(state, team, accepted.recheck.is_some())
            .await
            .map(str::to_string)
            .or_else(|| (!left.is_empty()).then(|| other_code(check_there::SEVERAL)));
        let kept = accepted
            .recheck
            .clone()
            .filter(|_| again.is_none())
            .map(|recheck| machine_checks::Kept {
                person: label.clone(),
                recheck,
            });
        // Kept only once the branch holds what it is about.
        machine_checks::keep_in(state, team, run_id, &l.repo, None).await?;
        let mut trust = match &kept {
            Some(_) => machine_checks::TRUST,
            None => {
                if let Some(why) = again {
                    in_the_cloud(
                        state,
                        team,
                        run_id,
                        &format!(
                            "In CoderHelm's cloud: running the checks in {}, because {why}.",
                            l.repo
                        ),
                    )
                    .await;
                }
                check_once(state, t, m, hold, github, &repo_msg, &sha, changed.clone())
                    .await
                    .map_err(|why| format!("{}: {why}", l.repo))?
            }
        };
        hold.still_here(t, m).await?;
        let put = put_on_branch(github, theirs, on, &sha, Earlier::UpTo(&l.head), &changed)
            .await
            .map_err(|e| format!("in {}, {e}", l.repo))?;
        // The branch is the run's from here on, whatever its checks find: the
        // cloud goes on there, never on a second one.
        let save = crate::passes::save_repo_checkpoint;
        let started = "implement_started";
        save(state, team, run_id, owner, name, started, &l.branch, &usage).await;
        match put.unchecked(&sha) {
            Some(at) => {
                let on = (l.branch.as_str(), at);
                trust = trust_together(state, t, m, hold, github, &repo_msg, on, changed.clone())
                    .await
                    .map_err(|why| format!("{}: {why}", l.repo))?;
            }
            None => machine_checks::keep_in(state, team, run_id, &l.repo, kept.as_ref()).await?,
        }
        save(
            state,
            team,
            run_id,
            owner,
            name,
            "implement",
            &l.branch,
            &usage,
        )
        .await;
        // The plan's other repositories may still have to follow what was
        // written: `followed_in_all` says when each of them did.
        crate::passes::words::had_in(state, team, run_id, &l.repo).await;
        if !lock_note.is_empty() {
            crate::passes::add_progress_note(
                state,
                team,
                run_id,
                &format!("Lockfiles in {}: {lock_note}", l.repo),
            )
            .await;
        }
        trusts.push(trust);
        flags.extend(fl);
        landed.push(l.repo.clone());
    }
    if landed.is_empty() {
        return Err("the machine changed nothing in any of the run's repositories".into());
    }
    let trust = trust_of_all(&trusts);
    let gate_json = serde_json::to_string(&flags).unwrap_or_default();
    t.set_route(
        team,
        run_id,
        Executor::Local,
        rec.route_reason.unwrap_or(RouteReason::AssigneeRunner),
        Some(LocalState::Pushed),
    )
    .await?;
    t.set_run(
        team,
        run_id,
        &[
            ("local_state", s(state_str(LocalState::Pushed))),
            ("local_trust", s(trust)),
            ("local_gate", s(&gate_json)),
            (
                "local_merge_hold",
                aws_sdk_dynamodb::types::AttributeValue::Bool(!flags.is_empty()),
            ),
            (
                "local_landed",
                aws_sdk_dynamodb::types::AttributeValue::Bool(true),
            ),
            ("local_written_by", s(&label)),
            ("local_landed_at", n(now())),
        ]
        .into_iter()
        // On the branches now: nothing kept waits for them.
        .chain(super::sent_work::after_landing(t, m).await?)
        .chain(rounds::done(rec, m.round))
        .collect::<Vec<_>>(),
    )
    .await?;
    super::notice(
        state,
        team,
        &person.user_id,
        Moment::PrReady,
        "finished",
        &ticket.ticket_id,
        run_id,
        m.round,
        m.epoch,
    )
    .await;
    let note = format!(
        "{label}'s machine finished the work in {}; {} and opens one pull request per repository.",
        super::multi::names(&landed),
        if trust == machine_checks::TRUST {
            "it checked each in a fresh copy. CoderHelm scanned the change"
        } else {
            "CoderHelm checked the change"
        }
    );
    crate::passes::add_progress_note(state, team, run_id, &note).await;
    match crate::passes::send_next_step(
        state,
        ticket,
        run_id,
        "The work from the machine is checked in each repository",
        crate::passes::run_guard::NextStep::Work,
        5,
    )
    .await
    {
        crate::passes::Handoff::Continued => Ok(()),
        crate::passes::Handoff::Stopped(why) => Err(format!("the run couldn't go on ({why})")),
    }
}

/// The trust of a run across several repositories: the least any of its
/// repositories has.
fn trust_of_all(trusts: &[&'static str]) -> &'static str {
    if trusts.contains(&NOT_TOGETHER) {
        NOT_TOGETHER
    } else if trusts.contains(&MACHINE_ONLY) {
        MACHINE_ONLY
    } else if trusts.contains(&machine_checks::TRUST) {
        machine_checks::TRUST
    } else {
        VERIFIED
    }
}

/// Sends a landing that couldn't start again, a limited number of times in a
/// row. After those it waits on the run for the stuck run sweep, which has a
/// limit of its own and then ends the run.
async fn send_again(state: &WorkerState, m: &LandMessage) {
    let run_id = m.run_id.as_str();
    if m.tries >= SEND_AGAIN_MOST {
        tracing::error!(
            run_id,
            "Local runs: the landing never starts; it waits for the sweep"
        );
        return;
    }
    let again = crate::models::WorkerMessage::LocalLand(LandMessage {
        tries: m.tries + 1,
        ..m.clone()
    });
    super::send_later(state, run_id, &again, SEND_AGAIN_SECS).await;
}

/// A fix round is on the pull request of a run that was put back to work to
/// land it: the run waits for CI, as after any push.
async fn wait_for_ci(state: &WorkerState, team: &str, run_id: &str) {
    use common::run_ending::{self, Working};
    use common::run_status::{not_ended, EndedValues, AWAITING_CI, RUNNING};
    let done = state
        .dynamo
        .update_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", s(team))
        .key("run_id", s(run_id))
        .update_expression("SET #s = :s, current_pass = :s, status_run_id = :sri, updated_at = :t")
        .condition_expression(format!("#s = :running AND {}", not_ended("#s")))
        .expression_attribute_names("#s", "status")
        .ended_values()
        .expression_attribute_values(":s", s(AWAITING_CI))
        .expression_attribute_values(":running", s(RUNNING))
        .expression_attribute_values(
            ":sri",
            run_ending::working(Working::AwaitingCi, run_id).sri_attr(),
        )
        .expression_attribute_values(":t", s(&chrono::Utc::now().to_rfc3339()))
        .send()
        .await;
    match done {
        Err(e) if !common::run_fail::is_condition_failed(&e) => {
            warn!(run_id, error = %e, "Local runs: the run doesn't wait for CI")
        }
        _ => {}
    }
}

/// How the errors of [`put_on_branch`] start.
const NOT_PUT: &str = "the machine's work wasn't put on its branch: ";
/// How the one of a clash ends.
const CLASH: &str = "has commits CoderHelm didn't expect, which change the same lines";

/// Whether the work clashes with what somebody put on its branch: trying
/// again changes nothing.
pub(super) fn clashed(why: &str) -> bool {
    why.contains(CLASH)
}

/// The run's line when the landing or the move failed because
/// [`put_on_branch`] did; `None` for any other `why`.
pub(super) fn left_alone(why: &str) -> Option<String> {
    let (place, what) = why.split_once(NOT_PUT)?;
    // Only a clash says for sure how the branch is: an answer of GitHub's that
    // was lost may have moved it, and the work is tried again.
    Some(match clashed(what) {
        true => format!("The machine's work isn't on its branch: {place}{what}. The branch stays as it is, and CoderHelm's cloud goes on from there."),
        false => format!("CoderHelm couldn't see the machine's work land on its branch: {place}{what}. It tries again with the work it kept."),
    })
}

/// What [`say_left_alone`] said about the round.
pub(super) const LEFT_ALONE: &str = "local_left_alone";

/// Says [`left_alone`] on the run, once a round.
pub(super) async fn say_left_alone(state: &WorkerState, team: &str, run_id: &str, line: &str) {
    crate::passes::add_progress_note_once(state, team, run_id, LEFT_ALONE, line).await;
}

const INSTEAD: &str = "Put the new work in place of the earlier try";

/// Which commits on a branch a round's work takes the place of.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Earlier<'a> {
    /// Those up to this one, where the branch was when the round was offered.
    /// "" when that isn't known: then all, if they are CoderHelm's own.
    UpTo(&'a str),
    /// All of them: the branch is the round's own.
    All,
    /// None: whatever is there stays.
    Nothing,
}

/// How [`put_on_branch`] left the branch, with the commit it is at.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Put {
    /// It was made there.
    Made(String),
    /// It moved forward to the work.
    Forward(String),
    /// The work took the place of the earlier try.
    InPlace(String),
    /// Somebody's commits and the work, merged.
    Merged(String),
    /// The work was on it already, maybe with commits on top.
    There(String),
}

impl Put {
    /// The branch's commit when it may hold more than the work: what was
    /// checked is then not what is there.
    fn unchecked(&self, sha: &str) -> Option<&str> {
        match self {
            Put::Merged(at) => Some(at),
            Put::There(at) if at != sha => Some(at),
            _ => None,
        }
    }
}

/// Puts the work `sha` on `branch`: the only way a round from a machine moves
/// a branch, and only once the run says whose work it is. No commit ever leaves the branch, and a push made meanwhile makes
/// the move fail, since GitHub only ever moves it forward:
///
/// - no branch: it is made at `sha`;
/// - the branch has `sha`: it stays as it is;
/// - `sha` has everything on the branch: it moves there;
/// - it has only what the work takes the place of ([`Earlier`]): a commit on
///   top with the work's files;
/// - it has other commits: when it reads the same in each of `paths`, the work
///   is on it already and it stays as it is. Otherwise what came after the
///   earlier try is merged with the work, and when the two clash the branch is
///   left alone ([`left_alone`]).
pub(crate) async fn put_on_branch(
    github: &GitHubClient,
    _theirs: &Marked,
    on: (&str, &str, &str),
    sha: &str,
    earlier: Earlier<'_>,
    paths: &[String],
) -> Result<Put, String> {
    put(github, on, sha, earlier, paths)
        .await
        .map_err(|e| format!("{NOT_PUT}{e}"))
}

async fn put(
    github: &GitHubClient,
    (owner, repo, branch): (&str, &str, &str),
    sha: &str,
    earlier: Earlier<'_>,
    paths: &[String],
) -> Result<Put, String> {
    // The run says what happened; the log has GitHub's own words.
    let failed = |what: &str, e: BoxError| {
        warn!(branch, what, error = %e, "Local runs: the work wasn't put on its branch");
        format!("`{branch}` {what}")
    };
    let unread = |e| failed("couldn't be read", e);
    let unmoved = |e| failed("couldn't be moved", e);
    let meanwhile = || format!("`{branch}` moved meanwhile");
    let head = match github.get_ref(owner, repo, branch).await {
        Ok(h) => h,
        Err(e) if is_not_found(&*e) => {
            return match github.new_branch_at(owner, repo, branch, sha).await {
                Ok(true) => Ok(Put::Made(sha.to_string())),
                Ok(false) => Err(meanwhile()),
                Err(e) => Err(failed("couldn't be created", e)),
            }
        }
        Err(e) => return Err(unread(e)),
    };
    if head == sha {
        return Ok(Put::There(head));
    }
    let way = github.compare_status(owner, repo, &head, sha).await;
    match way.map_err(unread)?.as_str() {
        "behind" | "identical" => return Ok(Put::There(head)),
        "ahead" => {
            let moved = github.move_forward(owner, repo, branch, sha).await;
            return match moved.map_err(unmoved)? {
                true => Ok(Put::Forward(sha.to_string())),
                false => Err(meanwhile()),
            };
        }
        _ => {}
    }
    let ours = match earlier {
        Earlier::All => true,
        Earlier::UpTo("") => github
            .only_own(owner, repo, sha, &head)
            .await
            .map_err(unread)?,
        Earlier::UpTo(offered) => head == offered,
        Earlier::Nothing => false,
    };
    if ours {
        let made = github.in_place_of(owner, repo, &head, sha, INSTEAD).await;
        let made = made.map_err(unmoved)?;
        let moved = github.move_forward(owner, repo, branch, &made).await;
        return match moved.map_err(unmoved)? {
            true => Ok(Put::InPlace(made)),
            false => Err(meanwhile()),
        };
    }
    if same_there(github, (owner, repo, &head), sha, paths).await {
        return Ok(Put::There(head));
    }
    // Over the earlier try first, so that only what came after it can clash
    // with the work.
    let work = match earlier {
        Earlier::UpTo(o) if !o.is_empty() => {
            let since = github.compare_status(owner, repo, o, &head).await;
            match since.map_err(unread)?.as_str() {
                "ahead" => github
                    .in_place_of(owner, repo, o, sha, INSTEAD)
                    .await
                    .map_err(unmoved)?,
                _ => sha.to_string(),
            }
        }
        _ => sha.to_string(),
    };
    let message = "Merge the machine's work";
    match github
        .merge_commit(owner, repo, branch, &work, message)
        .await
    {
        Ok(true) => {}
        Ok(false) => return Err(format!("`{branch}` {CLASH}")),
        Err(e) => return Err(failed("couldn't be merged with it", e)),
    }
    let at = github.get_ref(owner, repo, branch).await;
    at.map(Put::Merged).map_err(unread)
}

/// The trust of a branch that got the work and holds somebody's commits too:
/// CoderHelm checks the two together, since nobody did.
#[allow(clippy::too_many_arguments)]
async fn trust_together(
    state: &WorkerState,
    t: &Tables,
    m: &LandMessage,
    hold: &mut Hold,
    github: &GitHubClient,
    ticket: &TicketMessage,
    (branch, at): (&str, &str),
    changed: Vec<String>,
) -> Result<&'static str, String> {
    let line = format!("`{branch}` has other commits beside the machine's work, so CoderHelm checks them together.");
    in_the_cloud(state, &ticket.team_id, &m.run_id, &line).await;
    match check_once(state, t, m, hold, github, ticket, at, changed).await {
        Ok(MACHINE_ONLY) => Ok(NOT_TOGETHER),
        Ok(trust) => Ok(trust),
        Err(why) => Err(format!(
            "together with the other commits on `{branch}`: {why}"
        )),
    }
}

/// A text field of the run record ("" when absent, or when it couldn't be
/// read: [`read_text`] tells the two apart).
pub(crate) async fn rec_text(state: &WorkerState, team: &str, run: &str, field: &str) -> String {
    read_text(state, team, run, field).await.unwrap_or_default()
}

/// A text field of the run record ("" when absent).
pub(crate) async fn read_text(
    state: &WorkerState,
    team: &str,
    run: &str,
    field: &str,
) -> Result<String, String> {
    let read = state
        .dynamo
        .get_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", s(team))
        .key("run_id", s(run))
        .projection_expression("#f")
        .expression_attribute_names("#f", field)
        .consistent_read(true)
        .send()
        .await
        .map_err(|e| aws_sdk_dynamodb::error::DisplayErrorContext(&e).to_string())?;
    let item = read.item.unwrap_or_default();
    Ok(item
        .get(field)
        .and_then(|v| v.as_s().ok())
        .cloned()
        .unwrap_or_default())
}

/// The `data` text of a settings item under the team ("" when absent).
pub(crate) async fn settings_text(state: &WorkerState, team: &str, sk: &str) -> String {
    state
        .dynamo
        .get_item()
        .table_name(&state.config.settings_table_name)
        .key("pk", s(team))
        .key("sk", s(sk))
        .send()
        .await
        .ok()
        .and_then(|r| r.item)
        .and_then(|i| i.get("data").and_then(|v| v.as_s().ok()).cloned())
        .unwrap_or_default()
}

/// Who wrote the run's work on their machine, and its trust, when it did.
pub(crate) async fn written_by(
    state: &WorkerState,
    team: &str,
    run: &str,
) -> Option<(String, String)> {
    if run.is_empty() {
        return None;
    }
    let who = rec_text(state, team, run, "local_written_by").await;
    if who.is_empty() {
        return None;
    }
    Some((who, rec_text(state, team, run, "local_trust").await))
}

/// The pull request's lead line for work written on a person's machine.
pub(crate) fn lead_line(person: &str) -> String {
    format!(
        "Written on {person}'s machine with their Claude account, then checked again by CoderHelm before push."
    )
}

/// The description with the lead line first, and an open item when a step
/// could only run on the machine.
pub(crate) fn with_lead(body: &str, person: &str, trust: &str) -> String {
    if trust == machine_checks::TRUST {
        return format!(
            "Written and checked on {person}'s machine with their Claude account.\n\n{body}"
        );
    }
    let (lead, item) = match trust {
        MACHINE_ONLY => (lead_line(person), Some("- The repository's checks could not run on CoderHelm for this work; they ran only on the machine it was written on.")),
        NOT_TOGETHER => (
            format!("Written on {person}'s machine with their Claude account."),
            Some("- This work was merged with commits somebody else made, and CoderHelm could not run the repository's checks on the two together."),
        ),
        _ => (lead_line(person), None),
    };
    let mut out = format!("{lead}\n\n{body}");
    if let Some(item) = item {
        let start = crate::passes::proof::UNVERIFIED_START;
        let end = crate::passes::proof::UNVERIFIED_END;
        out = match (out.find(start), out.find(end)) {
            (Some(_), Some(e)) => format!("{}{item}\n{}", &out[..e], &out[e..]),
            _ => format!("{out}\n\n{start}\n## Open items\n{item}\n{end}"),
        };
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use common::local_runs::api::upload::encode;
    use common::local_runs::lease::Lease;
    use common::local_runs::store::RunRecord;

    fn write(path: &str, text: &str) -> FileChange {
        FileChange {
            path: path.into(),
            mode: git_mode::FILE.into(),
            content_b64: Some(encode(text.as_bytes())),
        }
    }

    #[test]
    fn a_run_across_repositories_has_its_least_trust() {
        let there = machine_checks::TRUST;
        assert_eq!(trust_of_all(&[there, there]), there);
        assert_eq!(trust_of_all(&[VERIFIED, there]), there);
        assert_eq!(trust_of_all(&[MACHINE_ONLY, there]), MACHINE_ONLY);
        assert_eq!(
            trust_of_all(&[MACHINE_ONLY, NOT_TOGETHER, there]),
            NOT_TOGETHER
        );
        assert_eq!(trust_of_all(&[VERIFIED]), VERIFIED);
    }

    #[test]
    fn the_cloud_checks_again_only_for_an_older_runner_or_the_teams_switch() {
        assert_eq!(cloud_checks(true, Some(false)), None);
        assert!(cloud_checks(true, Some(true))
            .unwrap()
            .contains("Check again in the cloud"));
        assert!(cloud_checks(false, None).unwrap().contains("an update"));
        assert!(cloud_checks(true, None).is_some(), "unread is never a no");
    }

    #[test]
    fn a_landing_for_a_moved_epoch_or_round_is_refused() {
        let rec = RunRecord {
            round: 1,
            executor: Executor::Local,
            lease: Lease {
                epoch: 4,
                holder: "local:desk".into(),
                until: 0,
            },
            ..Default::default()
        };
        let m = |epoch, round| LandMessage {
            team_id: "TEAM#larkspur".into(),
            run_id: "run-1".into(),
            round,
            epoch,
            upload_key: String::new(),
            regenerate: vec![],
            flags: vec![],
            cloud: String::new(),
            tries: 0,
        };
        let of = |epoch, round| landing::pickup(&rec, &m(epoch, round), 0);
        assert_eq!(of(4, 1), Pickup::First);
        assert_eq!(of(3, 1), Pickup::Leave);
        assert_eq!(of(5, 1), Pickup::Leave);
        assert_eq!(of(4, 2), Pickup::Leave);
        // The cloud's checks of round 1 after the machine had round 2.
        let here = |epoch| LandMessage {
            cloud: "it was asleep".into(),
            ..m(epoch, 2)
        };
        assert_eq!(landing::pickup(&rec, &here(4), 0), Pickup::First);
        assert_eq!(landing::pickup(&rec, &here(3), 0), Pickup::Leave);
    }

    #[test]
    fn only_contents_and_plain_modes_are_taken_from_the_machine() {
        let files = vec![
            write("src/cart/total.ts", "export const a = 1;\n"),
            FileChange {
                path: "old.ts".into(),
                mode: String::new(),
                content_b64: None,
            },
            write("src/cart/total.ts", "export const a = 2;\n"),
        ];
        let d = decode(&files).unwrap();
        assert_eq!(d.len(), 2);
        assert_eq!(d[0], ("old.ts".to_string(), None));
        assert_eq!(
            d[1].1.as_ref().unwrap().1,
            b"export const a = 2;\n".to_vec()
        );
        let link = FileChange {
            path: "link".into(),
            mode: format!("120{}", "000"),
            content_b64: Some(encode(b"/etc/passwd")),
        };
        assert!(decode(&[link]).is_err());
        assert!(decode(&[write("../escape", "x")]).is_err());
    }

    #[test]
    fn trailers_that_name_other_people_are_dropped() {
        let m = clean_message(
            "Round the cart total once\n\nCo-authored-by: Someone <a@b.c>\nSigned-off-by: X <x@y.z>",
        );
        assert_eq!(m, "Round the cart total once");
        assert_eq!(
            clean_message("  "),
            "Changes written on the assignee's machine"
        );
    }

    #[test]
    fn the_trust_follows_the_push_gate() {
        use common::push_gate::Verdict;
        assert_eq!(trust_of(&Verdict::Verified), Ok(VERIFIED));
        assert_eq!(trust_of(&Verdict::Unverified("x".into())), Ok(MACHINE_ONLY));
        assert!(trust_of(&Verdict::Red("tests failed".into())).is_err());
    }

    #[test]
    fn the_lead_names_the_person_never_the_machine() {
        let b = with_lead("## Summary\nx", "Priya Raman", VERIFIED);
        assert!(b.starts_with(
            "Written on Priya Raman's machine with their Claude account, then checked again by CoderHelm before push."
        ));
        assert!(!b.contains("coderhelm:unverified"));
        let b = with_lead("## Summary\nx", "Priya Raman", MACHINE_ONLY);
        assert!(b.contains("<!-- coderhelm:unverified -->"));
        assert!(b.contains("ran only on the machine"));
        let with_open = format!(
            "x\n\n{}\n## Open items\n- one\n{}",
            crate::passes::proof::UNVERIFIED_START,
            crate::passes::proof::UNVERIFIED_END
        );
        let b = with_lead(&with_open, "Priya Raman", MACHINE_ONLY);
        assert_eq!(b.matches("## Open items").count(), 1);
        // Merged with somebody's commits: nobody checked that code.
        let b = with_lead("## Summary\nx", "Priya Raman", NOT_TOGETHER);
        assert!(b.contains("could not run the repository's checks on the two together"));
        assert!(!b.contains("ran only on the machine") && !b.contains("checked again"));
    }

    #[test]
    fn the_rebuilt_commit_is_the_persons_with_the_bot_as_committer() {
        let person = super::super::Member {
            user_id: "USER#priya".into(),
            name: "Priya Raman".into(),
            github_login: "priya-raman".into(),
            ..Default::default()
        };
        let author = (
            super::super::person_label(&person),
            super::super::noreply(4021, &person.github_login),
        );
        let bot = (
            "coderhelm[bot]".to_string(),
            super::super::noreply(77, "coderhelm[bot]"),
        );
        let body = crate::clients::github::commit_as_body(
            &clean_message("Round the cart total once\nCo-authored-by: X <x@y.z>"),
            "tree1",
            &["base1".to_string()],
            (&author.0, &author.1),
            (&bot.0, &bot.1),
        );
        assert_eq!(body["author"]["name"], "Priya Raman");
        assert_eq!(
            body["author"]["email"],
            "4021+priya-raman@users.noreply.github.com"
        );
        assert_eq!(body["committer"]["name"], "coderhelm[bot]");
        assert_eq!(body["message"], "Round the cart total once");
        assert_eq!(body["parents"][0], "base1");
    }

    #[test]
    fn guarded_paths_and_new_secrets_are_never_written() {
        let none = |_: &str| None;
        let w = |p: &str, t: &str| {
            (
                p.to_string(),
                Some((git_mode::FILE.to_string(), t.as_bytes().to_vec())),
            )
        };
        assert!(
            outgoing_refusal(&[w("src/cart/total.ts", "export const a = 1;\n")], &none).is_ok()
        );
        let e =
            outgoing_refusal(&[w(".github/workflows/ci.yml", "on: push\n")], &none).unwrap_err();
        assert!(e.contains(".github/workflows/ci.yml"));
        let removed = (".husky/pre-commit".to_string(), None);
        assert!(outgoing_refusal(&[removed], &none).is_err());
        let key = "const k = \"AKIAZ7QW3RTY5UIO9PLM\";\n";
        let e = outgoing_refusal(&[w("src/aws.ts", key)], &none).unwrap_err();
        assert!(e.contains("src/aws.ts") && !e.contains("AKIAZ7QW3RTY5UIO9PLM"));
        // A line the base already held is not the change's.
        let before = |_: &str| Some(key.to_string());
        assert!(outgoing_refusal(&[w("src/aws.ts", key)], &before).is_ok());
    }

    #[test]
    fn touched_paths_are_listed_once() {
        let c = vec![
            AcceptedCommit {
                message: "a".into(),
                files: vec![write("a.ts", "1"), write("b.ts", "2")],
            },
            AcceptedCommit {
                message: "b".into(),
                files: vec![write("a.ts", "3")],
            },
        ];
        assert_eq!(touched(&c), vec!["a.ts".to_string(), "b.ts".to_string()]);
    }
}
