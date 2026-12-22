//! Formatting is written by the repository's formatter, never by a model.
//!
//! A repository whose CI ran Prettier over the changed files got a pull
//! request with a file CI said wasn't formatted. Every fix round tried to
//! format it, one edit at a time, and spent its attempts there. A formatter
//! has one right answer, so code gets it, the way it writes a lockfile
//! (`generators::repair_lockfiles`): the formatter CI checks with runs in
//! the sandbox in its writing form, on the files the change is in, and what
//! it wrote is one commit.
//!
//! It runs before a pull request opens wherever CI checks formatting, when
//! the sandbox's own format step fails, and when CI is red on formatting,
//! before any model round and without using an attempt.

use common::format_check;

use super::checks::{self, CiCommand};
use super::generators::{LockJob, LockWork};
use crate::clients::github::{FileOp, GitHubClient};
use crate::clients::sandbox::CodegenOutcome;

/// The line each formatter's exit code is reported under.
const MARK: &str = "CODERHELM_FORMAT";

/// The formatters to run and the files they may change.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Plan {
    pub cmd: String,
    pub files: Vec<String>,
}

/// What a format repair came to.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Formatted {
    /// Files the formatter changed, committed on the branch.
    pub written: Vec<String>,
    /// Why nothing ran, when nothing did.
    pub not_run: Option<String>,
}

impl Formatted {
    fn not_run(why: impl Into<String>) -> Self {
        Formatted {
            written: Vec::new(),
            not_run: Some(why.into()),
        }
    }

    /// One line for the run page and the next round.
    pub fn note(&self) -> String {
        if let Some(why) = &self.not_run {
            return format!("the formatter couldn't run here ({why})");
        }
        if self.written.is_empty() {
            return "ran the repository's formatter, and it changed nothing".into();
        }
        let shown: Vec<String> = self
            .written
            .iter()
            .take(6)
            .map(|f| format!("`{f}`"))
            .collect();
        let more = match self.written.len() - shown.len() {
            0 => String::new(),
            n => format!(" and {n} more"),
        };
        format!(
            "formatted {}{more} with the repository's formatter",
            shown.join(", ")
        )
    }
}

/// The formatter a check runs, in its writing form and without its files:
/// `npx prettier --check src` writes with `npx prettier --write`. The second
/// value: whether it takes the files to write (`cargo fmt` writes its whole
/// package). `None` for a check with no writing form known here.
fn write_form(c: &CiCommand) -> Option<(String, bool)> {
    let cmd = checks::runnable(&c.cmd)?;
    let words: Vec<&str> = cmd.split_whitespace().collect();
    let upto = |tool: &str| -> Option<String> {
        let at = words
            .iter()
            .position(|w| *w == tool || w.ends_with(&format!("/{tool}")))?;
        Some(words[..=at].join(" "))
    };
    // A setting the check runs with (`--config x`) decides the format too.
    let mut settings = String::new();
    for (i, w) in words.iter().enumerate() {
        let known = [
            "--config",
            "--ignore-path",
            "--line-length",
            "--settings-path",
        ]
        .iter()
        .any(|f| *w == *f || w.starts_with(&format!("{f}=")));
        if known {
            settings.push(' ');
            settings.push_str(w);
            if !w.contains('=') {
                settings.push(' ');
                settings.push_str(words.get(i + 1)?);
            }
        }
    }
    let form =
        |tool: &str, flags: &str| upto(tool).map(|head| (format!("{head}{flags}{settings}"), true));
    match c.tool.as_str() {
        "prettier" => form("prettier", " --write --ignore-unknown"),
        // A package script that checks formatting (`pnpm format:check`).
        "format script" => Some(("npx prettier --write --ignore-unknown".into(), true)),
        "biome" => form("biome", " format --write"),
        "black" => form("black", " --quiet"),
        "isort" => form("isort", ""),
        "ruff format" => form("ruff", " format"),
        "gofmt" => Some(("gofmt -w".into(), true)),
        "terraform fmt" => Some(("terraform fmt".into(), true)),
        "cargo fmt" => {
            let all = if words.contains(&"--all") {
                " --all"
            } else {
                ""
            };
            Some((format!("cargo fmt{all}"), false))
        }
        _ => None,
    }
}

/// Files a package manager or a generator owns: a formatter never writes
/// them.
fn owned_elsewhere(path: &str) -> bool {
    common::lockfile_sync::commits(path) || super::implement::is_protected_path(path)
}

/// The formatters CI checks `changed` with, in their writing form, each on
/// the changed files it covers. `tree`: the branch's files, for the install
/// the formatter comes from. `None` when CI checks none of them.
pub fn plan(ci: &[CiCommand], changed: &[String], tree: &[String]) -> Option<Plan> {
    let mut parts: Vec<String> = Vec::new();
    let mut files: Vec<String> = Vec::new();
    let mut installs: Vec<String> = Vec::new();
    for c in ci
        .iter()
        .filter(|c| c.kind == checks::CheckKind::Format || c.tool == "biome")
    {
        let (Some(placed), Some((write, takes_files))) = (checks::placed(c), write_form(c)) else {
            continue;
        };
        let covered: Vec<String> = changed
            .iter()
            .filter(|p| !owned_elsewhere(p) && tree.contains(p))
            .filter(|p| common::diff_shape::ci_formats(std::slice::from_ref(&placed), p))
            .cloned()
            .collect();
        if covered.is_empty() {
            continue;
        }
        let dir = c.dir.as_deref().filter(|d| checks::is_plain_path(d));
        let run = if takes_files {
            let fed = format!("{write} {}", checks::CHANGED_FILES);
            match checks::for_files(&fed, dir, &covered) {
                Some(r) => r,
                None => continue,
            }
        } else {
            write
        };
        let run = dir.map_or(run.clone(), |d| format!("(cd '{d}' && {run})"));
        if parts.contains(&run) {
            continue;
        }
        parts.push(run);
        for f in covered {
            if !files.contains(&f) {
                files.push(f);
            }
        }
        if let Some(i) = install(dir, tree).filter(|i| !installs.contains(i)) {
            installs.push(i);
        }
    }
    if parts.is_empty() {
        return None;
    }
    let mut cmd: Vec<String> = installs
        .iter()
        // The formatter's own version comes with the install; a failed one
        // is said by the formatter that then can't start.
        .map(|i| format!("({i}) > /tmp/coderhelm_format_install.log 2>&1"))
        .collect();
    for (i, p) in parts.iter().enumerate() {
        cmd.push(format!(
            "{p} > /tmp/coderhelm_format_{i}.log 2>&1; c=$?; echo \"{MARK} {i} $c\"; \
             if [ $c -ne 0 ]; then tail -n 12 /tmp/coderhelm_format_{i}.log; fi"
        ));
    }
    cmd.push("true".into());
    Some(Plan {
        cmd: cmd.join("; "),
        files,
    })
}

/// The install the formatter of `dir` comes from: that folder's when it has
/// a lockfile of its own, the root's otherwise.
fn install(dir: Option<&str>, tree: &[String]) -> Option<String> {
    let repo = |under: &str| super::check_plan::Repo {
        tree: tree
            .iter()
            .filter_map(|p| p.strip_prefix(under))
            .map(str::to_string)
            .collect(),
        ..Default::default()
    };
    if let Some(d) = dir {
        let under = format!("{}/", d.trim_end_matches('/'));
        let own = ["package-lock.json", "pnpm-lock.yaml", "yarn.lock"]
            .iter()
            .any(|l| tree.contains(&format!("{under}{l}")));
        if own {
            return repo(&under)
                .root_install()
                .map(|i| format!("cd '{d}' && {i}"));
        }
    }
    repo("").root_install()
}

/// A formatter build's outcome as the files to commit: the change's own
/// files it changed, and nothing else.
pub fn read(plan: &Plan, o: &CodegenOutcome) -> (Vec<(String, String)>, Formatted) {
    if !o.ran {
        return (
            Vec::new(),
            Formatted::not_run(common::truncate_str(o.output.trim(), 300)),
        );
    }
    let files: Vec<(String, String)> = o
        .changed
        .iter()
        .filter(|(p, _)| plan.files.contains(p))
        .cloned()
        .collect();
    let marks: Vec<bool> = o
        .output
        .lines()
        .filter_map(|l| l.trim().strip_prefix(MARK))
        .map(|r| r.trim().ends_with(" 0"))
        .collect();
    if files.is_empty() && !marks.iter().any(|ok| *ok) {
        let said = common::tail_str(o.output.trim(), 300);
        return (
            Vec::new(),
            Formatted::not_run(format!("it gave no result: {said}")),
        );
    }
    let written = files.iter().map(|(p, _)| p.clone()).collect();
    (
        files,
        Formatted {
            written,
            not_run: None,
        },
    )
}

/// The formatter's check among the commands of the step that failed.
fn format_command(log: &str) -> Option<String> {
    format_check::failing_script(log)
        .iter()
        .flat_map(|l| checks::script_commands(l))
        .find(|c| checks::classify_command(c).is_some_and(|m| m.kind == checks::CheckKind::Format))
}

/// What fails, for the pull request and the run page, when it is
/// formatting: the command and the files.
pub fn cause(log: &str) -> Option<String> {
    let command = format_command(log).and_then(|c| {
        checks::runnable(&c).map(|c| c.replace(checks::CHANGED_FILES, "").trim().to_string())
    });
    match format_check::unformatted(log) {
        Some(u) => Some(u.cause(command.as_deref())),
        None => command.map(|c| format!("the formatting check failed (`{c}`)")),
    }
}

/// The run page's line for a format repair of a red check.
pub fn repair_note(cause: &str, done: &Formatted) -> String {
    let then = if done.written.is_empty() {
        "The fix round goes on from there"
    } else {
        "CI decides again"
    };
    format!(
        "CI is failing because {cause}. CoderHelm {}. {then}.",
        done.note()
    )
}

/// Reads what [`plan`] needs from GitHub.
pub(crate) async fn plan_on(
    github: &GitHubClient,
    (owner, repo): (&str, &str),
    base: &str,
    branch: &str,
    ci: &[CiCommand],
) -> Option<Plan> {
    if !ci
        .iter()
        .any(|c| c.kind == checks::CheckKind::Format || c.tool == "biome")
    {
        return None;
    }
    let changed = super::plan_coverage::changed_files(github, owner, repo, base, branch).await?;
    let tree: Vec<String> = github
        .get_tree(owner, repo, branch)
        .await
        .ok()?
        .into_iter()
        .filter(|e| e.entry_type == "blob")
        .map(|e| e.path)
        .collect();
    plan(ci, &changed, &tree)
}

/// Runs the formatters in the sandbox and commits what they changed, as one
/// commit on the job's branch.
pub(crate) async fn run(job: &LockJob<'_>, plan: &Plan) -> Formatted {
    if !job.sandbox.has_time(job.deadline) {
        return Formatted::not_run("this step has too little time left for a sandbox build");
    }
    let head = match job.github.get_ref(job.owner, job.repo, job.branch).await {
        Ok(h) => h,
        Err(e) => return Formatted::not_run(format!("the branch head couldn't be read: {e}")),
    };
    let source = match job
        .sandbox
        .ensure_source(job.run_id, &head, || {
            job.github.download_tarball(job.owner, job.repo, &head)
        })
        .await
    {
        Ok(s) => s,
        Err(e) => return Formatted::not_run(format!("the branch couldn't be snapshotted: {e}")),
    };
    let o = match job
        .sandbox
        .run_codegen(
            job.run_id,
            job.nonce,
            &source,
            &plan.cmd,
            job.node,
            &[],
            job.deadline,
        )
        .await
    {
        Ok(o) => o,
        Err(e) => return Formatted::not_run(format!("the sandbox build didn't start: {e}")),
    };
    let (files, done) = read(plan, &o);
    if files.is_empty() {
        return done;
    }
    let ops: Vec<FileOp> = files
        .into_iter()
        .map(|(path, content)| FileOp::Write { path, content })
        .collect();
    let sources = crate::clients::git_mode::archive_sources(&o.executable);
    match job
        .github
        .batch_write_from(job.owner, job.repo, job.branch, job.message, &ops, &sources)
        .await
    {
        Ok(_) => done,
        Err(e) => Formatted::not_run(format!("its commit was refused: {e}")),
    }
}

/// Formats the branch's changed files the way CI checks them. The default
/// (nothing written, nothing to say) when CI checks none of them.
pub(crate) async fn repair(w: &LockWork<'_>, nonce: usize) -> Formatted {
    let state = w.state;
    if state.config.sandbox_bucket_name.is_empty() || state.config.sandbox_project_name.is_empty() {
        return Formatted::not_run("no sandbox is set up");
    }
    let (owner, repo) = (w.msg.repo_owner.as_str(), w.msg.repo_name.as_str());
    let ci = checks::detect_ci(w.github, owner, repo, &w.msg.base_branch).await;
    let Some(plan) = plan_on(w.github, (owner, repo), &w.msg.base_branch, w.branch, &ci).await
    else {
        return Formatted::not_run("CI checks the formatting of no file this branch changes");
    };
    let gate = crate::agent::policy::gate(
        state,
        w.provider.scope.ctx(common::agent_policy::Agent::Coder),
        w.deadline,
    );
    match gate
        .check_command(
            &plan.cmd,
            "Format the changed files with the repository's formatter",
        )
        .await
    {
        common::agent_policy::Outcome::Run { .. } => {}
        _ => return Formatted::not_run("the team's agent permissions hold this command"),
    }
    let sandbox = crate::clients::sandbox::SandboxClient::new(
        &state.codebuild,
        &state.s3,
        &state.logs,
        &state.config.sandbox_bucket_name,
        &state.config.sandbox_project_name,
    )
    .with_egress(crate::agent::policy::sandbox_egress(state, &w.msg.team_id).await)
    .with_generator_hosts(super::generators::lockfile_hosts(), vec![plan.cmd.clone()]);
    let node = super::detect_node_version(w.github, owner, repo, w.branch).await;
    let conventions = super::load_git_conventions(state, &w.msg.team_id, &w.msg.ticket_id).await;
    let message = conventions.commit_message(
        &super::ticket_tokens(w.msg),
        "Format the changed files with the repository's formatter",
    );
    let done = run(
        &LockJob {
            github: w.github,
            owner,
            repo,
            branch: w.branch,
            run_id: w.run_id,
            sandbox: &sandbox,
            node: node.as_deref(),
            deadline: w.deadline,
            nonce: 900 + nonce,
            message: &message,
        },
        &plan,
    )
    .await;
    tracing::info!(
        run_id = w.run_id,
        written = done.written.len(),
        not_run = done.not_run.as_deref().unwrap_or(""),
        "Format repair"
    );
    done
}

/// The step before a pull request opens: the changed files formatted the way
/// CI checks them. Its line for the run page, when it wrote something.
pub(crate) async fn before_pr(w: &super::plan_coverage::Work<'_>) -> Option<String> {
    let done = repair(&super::generators::sandbox_work(w), 0).await;
    (!done.written.is_empty()).then(|| format!("Before the pull request: {}", done.note()))
}
