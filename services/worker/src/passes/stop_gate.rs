//! The stop rules (`common::stop_rules`) where a run would stop.
//!
//! - [`diagnosis`]: what the ticket itself settles (root cause, fix plan,
//!   acceptance criteria), read once per run and given to every agent.
//! - [`screen_questions`]: the planner's questions held to the rules before
//!   any is asked: no tooling questions, no environment differences, and
//!   with a diagnosed ticket only contradictions backed by evidence that
//!   checks out.
//! - [`repair`]: a tooling failure gets the package's dependencies
//!   installed with its own manager and the command run again, in the
//!   sandbox; [`tooling_fields`] is what a tooling failure records on the run.
//! - [`existing_work`]: an open pull request that already does the work;
//!   `covering` decides what the run does about it.

use std::collections::{HashMap, HashSet};
use std::sync::{LazyLock, Mutex};

use aws_sdk_dynamodb::types::AttributeValue;
use common::e2e::test_package;
use common::run_questions::Question;
use common::stop_rules::existing_work::{self, Covered, OpenPr};
use common::stop_rules::screen::{self, Citation, Screened, TicketDiagnosis};
use common::stop_rules::tooling::{self, Repair, ToolingFailure};
use tracing::{info, warn};

use crate::agent::provider::ModelProvider;
use crate::clients::github::GitHubClient;
use crate::models::{TicketMessage, TokenUsage};
use crate::WorkerState;

use super::attr_s;

/// Diagnoses read this process, by run.
static DIAGNOSES: LazyLock<Mutex<HashMap<String, TicketDiagnosis>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

/// The heading of the diagnosis block in the run's instructions.
const DIAGNOSIS_HEAD: &str = "## The ticket's own diagnosis (follow it)";

/// The ticket's own diagnosis for the run, read once (a model quotes it;
/// quotes not in the ticket's text or thread are dropped).
pub async fn diagnosis(
    state: &WorkerState,
    provider: &ModelProvider,
    msg: &TicketMessage,
    run_id: &str,
    thread: &str,
    usage: &mut TokenUsage,
) -> TicketDiagnosis {
    if let Some(d) = cached_diagnosis(run_id) {
        return d;
    }
    // The planner on the person's machine reads the ticket's diagnosis
    // itself (`plan_here::BEFORE_PLANNING`). Never kept: the cloud reads it
    // when that machine goes away.
    if provider.on_machine() {
        return TicketDiagnosis::default();
    }
    let text = format!("{}\n{}\n{}", msg.title, msg.body, thread);
    let d = match crate::agent::anthropic::converse_json(
        &provider.client(),
        &state.config.light_model_id,
        screen::DIAGNOSIS_SYSTEM,
        &screen::diagnosis_prompt(&msg.title, &msg.body, thread),
        &screen::diagnosis_schema(),
        true,
        "low",
        1024,
        usage,
    )
    .await
    {
        Ok(v) => screen::parse_diagnosis(&v, &text),
        Err(e) => {
            warn!(run_id, error = %e, "Could not read the ticket's own diagnosis");
            TicketDiagnosis::default()
        }
    };
    info!(
        run_id,
        complete = d.complete(),
        separate = d.asks_separate_change(),
        "Ticket diagnosis read"
    );
    if let Ok(mut m) = DIAGNOSES.lock() {
        if m.len() > 500 {
            m.clear();
        }
        m.insert(run_id.to_string(), d.clone());
    }
    d
}

/// The diagnosis read for `run_id` in this process, if any.
pub fn cached_diagnosis(run_id: &str) -> Option<TicketDiagnosis> {
    DIAGNOSES.lock().ok()?.get(run_id).cloned()
}

/// The run's instructions with the diagnosis block once (replacing an
/// earlier one); unchanged when the ticket doesn't state a full diagnosis.
pub fn with_diagnosis(instructions: &str, d: &TicketDiagnosis) -> String {
    let block = d.markdown();
    if block.is_empty() {
        return instructions.to_string();
    }
    let base = match instructions.find(DIAGNOSIS_HEAD) {
        Some(i) => {
            let rest = &instructions[i + DIAGNOSIS_HEAD.len()..];
            let end = rest.find("\n## ").map(|j| i + DIAGNOSIS_HEAD.len() + j);
            let mut s = instructions[..i].trim_end().to_string();
            if let Some(e) = end {
                s.push_str("\n\n");
                s.push_str(instructions[e..].trim_start());
            }
            s
        }
        None => instructions.trim_end().to_string(),
    };
    if base.is_empty() {
        block
    } else {
        format!("{base}\n\n{block}")
    }
}

/// The "Where the tests run" section of the run's instructions, if any.
pub fn environment_section(instructions: &str) -> String {
    let head = "## Where the tests run";
    let Some(i) = instructions.find(head) else {
        return String::new();
    };
    let rest = &instructions[i..];
    let end = rest[head.len()..]
        .find("\n## ")
        .map(|j| j + head.len())
        .unwrap_or(rest.len());
    rest[..end].trim().to_string()
}

/// Whether a lookup citation names a lookup the run made (its id, or words
/// from its entry).
fn lookup_made(cited: &str, lookups: &[String]) -> bool {
    let c = cited.trim();
    if c.is_empty() {
        return false;
    }
    let id = format!("[{}]", c.to_uppercase());
    lookups
        .iter()
        .any(|l| l.contains(&id) || (c.len() >= 8 && l.to_lowercase().contains(&c.to_lowercase())))
}

/// What the run could read itself when it asks: the team's repositories
/// (a citation `owner/repo:path:line` in one of them is checked there) and
/// its data sources and tools, by name, so a question one of them answers is
/// never asked.
#[derive(Debug, Clone, Default)]
pub struct CanRead {
    pub repos: Vec<String>,
    pub sources: Vec<String>,
}

impl CanRead {
    /// One line per thing, for the question reader.
    pub fn lines(&self) -> Vec<String> {
        self.repos
            .iter()
            .map(|r| format!("repository {r} (code search and file reads)"))
            .chain(self.sources.iter().cloned())
            .collect()
    }
}

/// Where a cited file lives: `owner/repo:path` in one of the team's
/// repositories, else the run's own repository.
fn cited_file<'a>(path: &'a str, own: (&str, &str), repos: &[String]) -> (String, String, &'a str) {
    if let Some((repo, file)) = path.split_once(':') {
        if let Some((owner, name)) = repo.split_once('/') {
            if repos.iter().any(|r| r.eq_ignore_ascii_case(repo)) {
                return (owner.to_string(), name.to_string(), file);
            }
        }
    }
    (own.0.to_string(), own.1.to_string(), path)
}

/// The planner's questions held to the stop rules. A model reads what
/// kind of stop each one is; citations are checked against the repository
/// (the file exists and has that line) and the lookups the planner made.
#[allow(clippy::too_many_arguments)]
pub async fn screen_questions(
    state: &WorkerState,
    provider: &ModelProvider,
    usage: &mut TokenUsage,
    msg: &TicketMessage,
    github: &GitHubClient,
    run_id: &str,
    questions: &[Question],
    lookups: &[String],
    can_read: &CanRead,
    form: screen::Form,
) -> Screened {
    if questions.is_empty() {
        return Screened::default();
    }
    let d = cached_diagnosis(run_id).unwrap_or_default();
    let env = environment_section(&msg.team_instructions);
    let reads = match crate::agent::anthropic::converse_json(
        &provider.client(),
        provider.judgment_model_id(),
        screen::QUESTIONS_SYSTEM,
        &screen::questions_prompt(Some(&d), &env, &can_read.lines(), questions),
        &screen::questions_schema(),
        true,
        common::stop_judge::JUDGMENT_EFFORT,
        8192,
        usage,
    )
    .await
    {
        Ok(v) => screen::parse_reads(&v, questions),
        Err(e) => {
            warn!(run_id, error = %e, "Could not read the planner's questions");
            screen::parse_reads(&serde_json::Value::Null, questions)
        }
    };
    // Each cited file read once: does it have that line?
    let mut files: HashMap<String, usize> = HashMap::new();
    let cited: Vec<Citation> = questions
        .iter()
        .flat_map(|q| q.evidence.iter().chain(q.written_at.iter()))
        .chain(reads.iter().flat_map(|r| r.evidence.iter()))
        .filter_map(|e| screen::citation(e))
        .collect();
    for c in &cited {
        if let Citation::File { path, .. } = c {
            if files.contains_key(path) || files.len() >= 10 {
                continue;
            }
            let (owner, name, file) =
                cited_file(path, (&msg.repo_owner, &msg.repo_name), &can_read.repos);
            // Another repository is read at its own default branch.
            let git_ref = if owner == msg.repo_owner && name == msg.repo_name {
                msg.base_branch.clone()
            } else {
                github
                    .get_default_branch(&owner, &name)
                    .await
                    .unwrap_or_else(|_| "main".to_string())
            };
            let lines = github
                .read_file(&owner, &name, file, &git_ref)
                .await
                .map(|t| t.lines().count())
                .unwrap_or(0);
            files.insert(path.clone(), lines);
        }
    }
    let real: HashSet<String> = cited
        .iter()
        .filter(|c| match c {
            Citation::File { path, line } => files.get(path).is_some_and(|n| *line as usize <= *n),
            Citation::Lookup(what) => lookup_made(what, lookups),
        })
        .map(|c| format!("{c:?}"))
        .collect();
    let s = screen::screen(questions, &reads, d.complete(), form, &|c| {
        real.contains(&format!("{c:?}"))
    });
    if s.changed() {
        info!(
            run_id,
            asked = s.ask.len(),
            dropped = s.dropped.len(),
            tooling = s.tooling.len(),
            "Stop rules held questions back"
        );
        for n in s.person_notes() {
            super::add_progress_note(state, &msg.team_id, run_id, &n).await;
        }
    }
    s
}

/// Installs the dependencies of the package the failed command runs in,
/// with its own manager, and runs the command again in the sandbox, at
/// `git_ref`. `Fixed` when it passes now; otherwise the failure to end the
/// run with, naming what was tried.
pub async fn repair(
    state: &WorkerState,
    github: &GitHubClient,
    msg: &TicketMessage,
    provider: &ModelProvider,
    run_id: &str,
    git_ref: &str,
    failure: &ToolingFailure,
) -> Repair {
    let give_up = |why: &str| {
        let mut f = failure.clone();
        f.tried.push(why.to_string());
        Repair::Failed(f)
    };
    if state.config.sandbox_bucket_name.is_empty() || state.config.sandbox_project_name.is_empty() {
        return give_up("no sandbox is set up to install and retry in");
    }
    let (owner, repo) = (&msg.repo_owner, &msg.repo_name);
    let Ok(tree) = github.get_tree(owner, repo, git_ref).await else {
        return give_up("the branch's files couldn't be listed");
    };
    let tree: Vec<String> = tree.into_iter().map(|e| e.path).collect();
    let dir = tooling::command_dir(&failure.command).unwrap_or_default();
    let manifest = if dir.is_empty() {
        "package.json".to_string()
    } else {
        format!("{dir}/package.json")
    };
    let mut texts: HashMap<String, String> = HashMap::new();
    for p in [manifest.clone(), "package.json".to_string()] {
        if tree.contains(&p) && !texts.contains_key(&p) {
            if let Ok(t) = github.read_file(owner, repo, &p, git_ref).await {
                texts.insert(p, t);
            }
        }
    }
    let Some(pkg) = test_package::package_of(&tree, &manifest, &|p| texts.get(p).cloned()) else {
        return give_up("no package.json was found for the command's folder");
    };
    let steps = tooling::repair_steps(&pkg, &failure.command);
    let gate = crate::agent::policy::gate(
        state,
        provider.scope.ctx(common::agent_policy::Agent::Coder),
        None,
    );
    for s in &steps {
        match gate.check_command(&s.cmd, "Repair the run's tooling").await {
            common::agent_policy::Outcome::Run { .. } => {}
            common::agent_policy::Outcome::Refused { message, .. }
            | common::agent_policy::Outcome::Pending { message, .. } => {
                return give_up(&format!("`{}` not run ({message})", s.cmd));
            }
            common::agent_policy::Outcome::Stop(_) => {
                return give_up("the team's agent permissions stopped the run");
            }
        }
    }
    let head = github
        .get_ref(owner, repo, git_ref)
        .await
        .unwrap_or_else(|_| git_ref.to_string());
    let sandbox = crate::clients::sandbox::SandboxClient::new(
        &state.codebuild,
        &state.s3,
        &state.logs,
        &state.config.sandbox_bucket_name,
        &state.config.sandbox_project_name,
    )
    .with_egress(crate::agent::policy::sandbox_egress(state, &msg.team_id).await)
    .with_run_page(state, &msg.team_id, run_id);
    let source = match sandbox
        .ensure_source(run_id, &head, || {
            github.download_tarball(owner, repo, &head)
        })
        .await
    {
        Ok(k) => k,
        Err(e) => {
            return give_up(&format!(
                "the branch couldn't be prepared in the sandbox ({e})"
            ))
        }
    };
    let script = test_package::sandbox_script(&steps, None);
    let node = super::detect_node_version(github, owner, repo, git_ref).await;
    super::add_progress_note(
        state,
        &msg.team_id,
        run_id,
        &format!(
            "Tooling failure on `{}`: installing the package's dependencies with its own manager and trying again",
            failure.command
        ),
    )
    .await;
    match sandbox
        .run_checks(
            &source,
            &script,
            node.as_deref(),
            None,
            crate::clients::sandbox::step_deadline(None),
        )
        .await
    {
        Ok(o) if o.ran => {
            let r = tooling::repair_result(&steps, &o.output, failure);
            info!(
                run_id,
                fixed = matches!(r, Repair::Fixed { .. }),
                "Tooling repair ran"
            );
            r
        }
        Ok(o) => give_up(&format!("the sandbox gave no result ({})", o.reason)),
        Err(e) => give_up(&format!("the sandbox couldn't run ({e})")),
    }
}

/// What a tooling failure records on the run, beside the failed status and
/// its reason.
pub fn tooling_fields(reason: &str) -> Vec<(&'static str, AttributeValue)> {
    match ToolingFailure::from_reason(reason) {
        Some(f) => vec![
            ("stop_kind", attr_s(tooling::STOP_KIND)),
            (
                "tooling_failure",
                attr_s(&serde_json::to_string(&f).unwrap_or_default()),
            ),
        ],
        None => Vec::new(),
    }
}

/// An open pull request (any author) that already does the run's work.
/// `own_files` are the run's changed files (empty before it has any).
/// PRs on `own_branch`, CoderHelm's own earlier PRs for the ticket
/// (`own_prs`) and PRs a person already decided about (`decided`, as
/// `owner/name#n`) are left out; the ticket asking for a separate change
/// skips the check.
#[allow(clippy::too_many_arguments)]
pub async fn existing_work(
    _state: &WorkerState,
    provider: &ModelProvider,
    usage: &mut TokenUsage,
    msg: &TicketMessage,
    github: &GitHubClient,
    run_id: &str,
    own_branch: &str,
    own_prs: &[u64],
    decided: &[String],
    tests: &[String],
    spec_files: &[String],
    own_files: &[String],
    failure: &str,
) -> Option<Covered> {
    if msg.person_direction.is_some() {
        return None;
    }
    if cached_diagnosis(run_id).is_some_and(|d| d.asks_separate_change()) {
        info!(
            run_id,
            "The ticket asks for a separate change: open PRs not checked"
        );
        return None;
    }
    let (owner, repo) = (&msg.repo_owner, &msg.repo_name);
    let full = format!("{owner}/{repo}");
    let list = github.list_open_pulls(owner, repo).await.ok()?;
    let mut prs: Vec<OpenPr> = list
        .as_array()?
        .iter()
        .filter_map(|p| OpenPr::from_github(&full, p))
        .take(60)
        .collect();
    let skip = |p: &OpenPr| {
        (!own_branch.is_empty() && p.head == own_branch) || own_prs.contains(&p.number)
    };
    // Changed files are read only when they can matter.
    let need_files = !spec_files.is_empty() || !own_files.is_empty();
    let mut patches: HashMap<u64, String> = HashMap::new();
    if need_files {
        for p in prs.iter_mut().filter(|p| !skip(p)).take(20) {
            if let Ok(files) = github.list_pull_files(owner, repo, p.number).await {
                let patch: String = files
                    .iter()
                    .filter(|(f, _)| {
                        spec_files
                            .iter()
                            .chain(own_files)
                            .any(|s| s.ends_with(f.as_str()) || f.ends_with(s.as_str()))
                    })
                    .map(|(f, patch)| format!("--- {f}\n{patch}\n"))
                    .collect();
                patches.insert(p.number, patch);
                p.files = files.into_iter().map(|(f, _)| f).collect();
            }
        }
    }
    let found =
        existing_work::candidates(&prs, &skip, &msg.ticket_id, tests, spec_files, own_files, 3);
    if found.is_empty() {
        return None;
    }
    // The person's machine decides whether one of these does the work: they
    // are named in its request (`open_work_note`).
    if provider.on_machine() {
        return None;
    }
    let mut read = Vec::new();
    for (pr, signals) in found {
        let v = match crate::agent::anthropic::converse_json(
            &provider.client(),
            provider.judgment_model_id(),
            existing_work::SYSTEM,
            &existing_work::prompt(
                &msg.title,
                &msg.body,
                failure,
                &pr,
                &signals,
                patches.get(&pr.number).map(String::as_str).unwrap_or(""),
            ),
            &existing_work::schema(),
            true,
            common::stop_judge::JUDGMENT_EFFORT,
            512,
            usage,
        )
        .await
        {
            Ok(v) => existing_work::parse_verdict(&v),
            Err(e) => {
                warn!(run_id, pr = pr.number, error = %e, "Could not compare an open PR with the ticket");
                continue;
            }
        };
        info!(run_id, pr = pr.number, addresses = v.addresses, reason = %v.reason, "Open PR compared with the ticket");
        read.push((pr, signals, v));
    }
    existing_work::decide(&read, false, &|p| decided.contains(&p.subject()))
}

/// The open pull requests that may already do the ticket's work, named for
/// the planner on a person's machine: it reads them and decides, where a run
/// planned here compares them with a model ([`existing_work`]).
pub async fn open_work_note(msg: &TicketMessage, github: &GitHubClient) -> String {
    let (owner, repo) = (&msg.repo_owner, &msg.repo_name);
    let full = format!("{owner}/{repo}");
    let Ok(list) = github.list_open_pulls(owner, repo).await else {
        return String::new();
    };
    let prs: Vec<OpenPr> = list
        .as_array()
        .map(|a| {
            a.iter()
                .filter_map(|p| OpenPr::from_github(&full, p))
                .take(60)
                .collect()
        })
        .unwrap_or_default();
    let found = existing_work::candidates(&prs, &|_| false, &msg.ticket_id, &[], &[], &[], 3);
    open_work_lines(&found.into_iter().map(|(p, _)| p).collect::<Vec<_>>())
}

/// Pure: the planner's lines for open pull requests near the ticket.
fn open_work_lines(prs: &[OpenPr]) -> String {
    if prs.is_empty() {
        return String::new();
    }
    let lines: Vec<String> = prs
        .iter()
        .map(|p| {
            format!(
                "- {}#{} \"{}\" by {}, branch `{}`",
                p.repo,
                p.number,
                common::truncate_str(p.title.trim(), 200),
                p.author,
                p.head
            )
        })
        .collect();
    format!(
        "\n\n## Open pull requests near this ticket\nRead each one's branch before you plan. When one \
         already does all of this ticket's work, set tasks.md to EXACTLY `NO_CHANGES_NEEDED: \
         <reason>` and name it. When it does part, plan only what it lacks.\n{}\n",
        lines.join("\n")
    )
}

/// The coverage verdict on the pull requests for the ticket that already
/// merged (`common::merged_ticket::blocking`, newest first), read together
/// in one call and asked the way an open one is ([`existing_work`]): each
/// pull request as the ticket history read it (or read now), its changed
/// files and part of its diff; an older one that can't be read is left
/// out. `None` when the verdict or the newest pull request couldn't be read.
pub async fn merged_verdict(
    provider: &ModelProvider,
    usage: &mut TokenUsage,
    msg: &TicketMessage,
    github: &GitHubClient,
    run_id: &str,
    prs: &[common::merged_ticket::MergedPr],
    history: &super::ticket_history::TicketHistory,
) -> Option<existing_work::Verdict> {
    let mut read = Vec::with_capacity(prs.len());
    for (i, pr) in prs.iter().enumerate() {
        let fetched;
        let earlier = match history
            .prs
            .iter()
            .find(|p| p.number == pr.number && p.repo.eq_ignore_ascii_case(&pr.repo))
        {
            Some(e) => e,
            None => match super::ticket_history::read_pr(github, &pr.repo, pr.number).await {
                Some(r) => {
                    fetched = r;
                    &fetched
                }
                None if i == 0 => return None,
                None => {
                    warn!(run_id, pr = %pr.subject(), "Could not read an earlier merged PR: judging the others");
                    continue;
                }
            },
        };
        let mut open = OpenPr {
            repo: pr.repo.clone(),
            number: pr.number,
            title: earlier.title.clone(),
            body: earlier.body.clone(),
            head: earlier.branch.clone(),
            author: earlier.author.clone(),
            url: format!("https://github.com/{}/pull/{}", pr.repo, pr.number),
            files: Vec::new(),
        };
        let mut patch = String::new();
        if let Some((owner, name)) = pr.repo.split_once('/') {
            match github.list_pull_files(owner, name, pr.number).await {
                Ok(files) => {
                    for (f, p) in &files {
                        patch.push_str(&format!("--- {f}\n{p}\n"));
                    }
                    open.files = files.into_iter().map(|(f, _)| f).collect();
                }
                Err(e) => {
                    warn!(run_id, pr = pr.number, error = %e, "Could not read the merged PR's files")
                }
            }
        }
        read.push((open, patch));
    }
    // They count for the ticket (`ticket_history::merged_prs`): each names
    // it, closes it, or an earlier run opened it.
    let signals = existing_work::Signals {
        ticket_key: true,
        ..Default::default()
    };
    let subjects: Vec<String> = prs.iter().map(|p| p.subject()).collect();
    match crate::agent::anthropic::converse_json(
        &provider.client(),
        provider.judgment_model_id(),
        existing_work::SYSTEM_MERGED,
        &existing_work::merged_prompt(&msg.title, &msg.body, &read, &signals),
        &existing_work::schema(),
        true,
        common::stop_judge::JUDGMENT_EFFORT,
        512,
        usage,
    )
    .await
    {
        Ok(v) => {
            let v = existing_work::parse_verdict(&v);
            info!(run_id, prs = ?subjects, addresses = v.addresses, missing = v.missing.len(), reason = %v.reason, "Merged PRs compared with the ticket");
            Some(v)
        }
        Err(e) => {
            warn!(run_id, prs = ?subjects, error = %e, "Could not compare the merged PRs with the ticket");
            None
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_citation_in_another_team_repository_is_read_there() {
        let repos = vec!["acme/web".to_string(), "acme/pipelines".to_string()];
        assert_eq!(
            cited_file("acme/pipelines:indexer/build.py", ("acme", "web"), &repos),
            ("acme".into(), "pipelines".into(), "indexer/build.py")
        );
        // A repository the team didn't connect is never read: the path
        // stays the run repository's own.
        assert_eq!(
            cited_file("other/repo:a.py", ("acme", "web"), &repos),
            ("acme".into(), "web".into(), "other/repo:a.py")
        );
        assert_eq!(
            cited_file("src/list.ts", ("acme", "web"), &repos),
            ("acme".into(), "web".into(), "src/list.ts")
        );
        let lines = CanRead {
            repos: vec!["acme/pipelines".into()],
            sources: vec!["data source: app database".into()],
        }
        .lines();
        assert_eq!(
            lines[0],
            "repository acme/pipelines (code search and file reads)"
        );
        assert_eq!(lines[1], "data source: app database");
    }

    fn complete() -> TicketDiagnosis {
        TicketDiagnosis {
            root_cause: "test bug, not code bug".into(),
            fix_plan: "select by name".into(),
            acceptance: "passes 20 times".into(),
            separate_change: String::new(),
        }
    }

    #[test]
    fn the_diagnosis_goes_in_the_instructions_once() {
        let once = with_diagnosis("Team rules.", &complete());
        assert!(once.starts_with("Team rules.\n\n## The ticket's own diagnosis"));
        let twice = with_diagnosis(&format!("{once}\n\n## Other\nkept"), &complete());
        assert_eq!(twice.matches(DIAGNOSIS_HEAD).count(), 1);
        assert!(twice.contains("## Other\nkept"));
        assert_eq!(
            with_diagnosis("Team rules.", &TicketDiagnosis::default()),
            "Team rules."
        );
    }

    #[test]
    fn the_environment_section_is_cut_from_the_instructions() {
        let text = "x\n\n## Where the tests run\n- Base address: https://staging.example.test\n\nrule\n## Next\ny";
        assert_eq!(
            environment_section(text),
            "## Where the tests run\n- Base address: https://staging.example.test\n\nrule"
        );
        assert_eq!(environment_section("nothing"), "");
    }

    #[test]
    fn lookups_are_matched_by_id_or_words() {
        let made = vec!["- [L2] cards where name = 'Mine' → 0 rows".to_string()];
        assert!(lookup_made("L2", &made));
        assert!(lookup_made("cards where name = 'Mine'", &made));
        assert!(!lookup_made("L3", &made));
        assert!(!lookup_made("", &made));
    }

    #[test]
    fn a_failing_test_run_gives_the_existing_work_check_its_tests_and_specs() {
        use common::e2e::failure::FailureExtract;
        let ev = super::super::test_fix::Evidence {
            read: common::e2e::fix_ticket::TicketRead {
                about_tests: true,
                flaky: false,
                tests: vec![
                    "shows the card it created".into(),
                    "e2e/tests/cards.spec.ts".into(),
                ],
            },
            failures: vec![FailureExtract {
                test: "cards list › shows the card it created".into(),
                file: "tests/cards.spec.ts".into(),
                error: "Expected: 'Mine'".into(),
                ..Default::default()
            }],
            spec_files: vec!["e2e/tests/cards.spec.ts".into()],
            ..Default::default()
        };
        let (tests, specs, failure) = super::super::existing_work_inputs(Some(&ev));
        assert_eq!(
            tests,
            vec![
                "shows the card it created".to_string(),
                "cards list › shows the card it created".to_string()
            ]
        );
        assert_eq!(
            specs,
            vec![
                "e2e/tests/cards.spec.ts".to_string(),
                "tests/cards.spec.ts".to_string()
            ]
        );
        assert_eq!(failure, "Expected: 'Mine'");
        assert_eq!(
            super::super::existing_work_inputs(None),
            (Vec::new(), Vec::new(), String::new())
        );
    }

    #[test]
    fn a_tooling_reason_records_its_kind_and_command() {
        let f = ToolingFailure::new("cd 'e2e' && npx --no-install tsc", "sh: 1: tsc: not found");
        let fields = tooling_fields(&f.reason());
        assert_eq!(fields[0].0, "stop_kind");
        assert_eq!(fields[0].1.as_s().unwrap(), "tooling");
        assert!(fields[1].1.as_s().unwrap().contains("tsc: not found"));
        assert!(tooling_fields("The plan failed").is_empty());
    }
}
