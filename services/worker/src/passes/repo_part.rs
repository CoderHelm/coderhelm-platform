//! A plan across repositories can give one of them tasks without naming a
//! file to change. Nothing can be built from that, so the planner is asked
//! once more, for that repository only, with what it already knows: which
//! files change, or why none has to. The answer is kept in the plan. A
//! repository with files is built like any other; one without a change is
//! left out, and the pull request and the ticket say why. A repository the
//! planner still names no file for is named as not finished on the pull
//! request. It never holds up the others.

use std::collections::HashSet;

use common::plan_repos::Elsewhere;
use serde_json::{json, Value};
use tracing::{info, warn};

use super::plan::{PlanResult, RepoTasks};
use super::plan_coverage::plan_tasks;
use crate::agent::provider::ModelProvider;
use crate::clients::github::GitHubClient;
use crate::models::TokenUsage;

/// The line of a repository's part that says why nothing changes in it.
const NOTHING: &str = "Nothing to change in this repository: ";
/// The line of a part whose planner was asked and still named no file.
const UNNAMED: &str = "No file was named for this repository: ";
/// Characters of the repository's file list the planner is shown.
const FILE_LIST_CHARS: usize = 40_000;

/// The planner's answer for one repository.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Answer {
    /// Its task lines, one per file.
    Files(Vec<String>),
    /// Why nothing changes there.
    Nothing(String),
    /// Neither: no usable file and no reason.
    Unclear,
}

pub const SYSTEM: &str = "You planned a change across several repositories. For one of them the \
     plan has tasks but names no file to change, so nothing can be built there. Settle that one \
     repository now. Read the plan, its part and the repository's file list. If something there \
     must change, answer files: every file to edit (its exact path from the list) or to create \
     (new: true, in the folder where such files are kept), each with the concrete change to \
     make. If nothing there has to change, because another part of the plan already covers it or \
     the repository already does it, answer nothing and give the reason in one plain sentence a \
     person on the team understands. Never answer nothing because the tasks are vague: work out \
     the files from the list.";

pub fn schema() -> Value {
    json!({
        "type": "object",
        "properties": {
            "answer": {"type": "string", "enum": ["files", "nothing"]},
            "files": {
                "type": "array",
                "items": {
                    "type": "object",
                    "properties": {
                        "path": {"type": "string"},
                        "new": {"type": "boolean"},
                        "change": {"type": "string"}
                    },
                    "required": ["path", "new", "change"],
                    "additionalProperties": false
                }
            },
            "reason": {"type": "string"}
        },
        "required": ["answer", "files", "reason"],
        "additionalProperties": false
    })
}

/// Reads the answer against the repository's files: a path that isn't there
/// counts only as a new file.
pub fn parse(v: &Value, files: &[String]) -> Answer {
    let there: HashSet<&str> = files.iter().map(String::as_str).collect();
    let one_line = |s: &str| s.split_whitespace().collect::<Vec<_>>().join(" ");
    let reason = one_line(v["reason"].as_str().unwrap_or(""));
    if v["answer"].as_str() == Some("nothing") {
        return if reason.is_empty() {
            Answer::Unclear
        } else {
            Answer::Nothing(common::truncate_str(&reason, 400).to_string())
        };
    }
    let lines: Vec<String> = v["files"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|f| {
            let path = f["path"].as_str()?.trim().trim_start_matches("./");
            let change = one_line(f["change"].as_str().unwrap_or(""));
            let exists = there.contains(path);
            if change.is_empty() || !(exists || f["new"].as_bool() == Some(true)) {
                return None;
            }
            let tag = if exists { "modify" } else { "create" };
            Some(format!("- [ ] {path}: [{tag}] {change}"))
        })
        .filter(|l| !plan_tasks(l).is_empty())
        .collect();
    if lines.is_empty() {
        Answer::Unclear
    } else {
        Answer::Files(lines)
    }
}

/// The part's own tasks, without their checkboxes: what the plan wanted
/// there, for the coder to read beside the files.
fn wanted(tasks: &str) -> Vec<String> {
    tasks
        .lines()
        .map(str::trim)
        .filter_map(|l| {
            l.strip_prefix("- [ ]")
                .or_else(|| l.strip_prefix("- [x]"))
                .or_else(|| l.strip_prefix("* [ ]"))
        })
        .map(|l| l.trim().to_string())
        .filter(|l| !l.is_empty())
        .collect()
}

/// A part with `answer` written into it.
pub fn settled(tasks: &str, answer: &Answer) -> String {
    let mut out: Vec<String> = tasks
        .lines()
        .map(|l| match l.trim_start().strip_prefix("- [ ]") {
            Some(rest) => format!("- {}", rest.trim()),
            None => l.to_string(),
        })
        .collect();
    out.push(String::new());
    match answer {
        Answer::Files(lines) => out.extend(lines.iter().cloned()),
        Answer::Nothing(why) => out.push(format!("{NOTHING}{why}")),
        Answer::Unclear => out.push(format!(
            "{UNNAMED}{}",
            common::truncate_str(&wanted(tasks).join("; "), 400)
        )),
    }
    out.join("\n").trim().to_string()
}

/// Why nothing changes in a repository, from its part of the plan.
pub fn reason(tasks: &str) -> Option<&str> {
    tasks.lines().find_map(|l| l.trim().strip_prefix(NOTHING))
}

/// Whether the planner was asked about this part already.
pub fn asked(tasks: &str) -> bool {
    reason(tasks).is_some() || tasks.lines().any(|l| l.trim().starts_with(UNNAMED))
}

/// Whether a part must still be asked about.
pub fn needs_files(rt: &RepoTasks) -> bool {
    plan_tasks(&rt.tasks).is_empty() && !asked(&rt.tasks)
}

/// The repositories nothing changes in, each with its reason.
pub fn unchanged(parts: &[RepoTasks]) -> Vec<(String, String)> {
    parts
        .iter()
        .filter_map(|rt| {
            reason(&rt.tasks).map(|r| (format!("{}/{}", rt.owner, rt.name), r.to_string()))
        })
        .collect()
}

/// The repositories whose part still names no file and has no reason.
pub fn unnamed(parts: &[RepoTasks]) -> Vec<Elsewhere> {
    parts
        .iter()
        .filter(|rt| plan_tasks(&rt.tasks).is_empty() && reason(&rt.tasks).is_none())
        .map(|rt| {
            let kept = rt
                .tasks
                .lines()
                .find_map(|l| l.trim().strip_prefix(UNNAMED))
                .map(str::to_string);
            let change = kept.unwrap_or_else(|| wanted(&rt.tasks).join("; "));
            Elsewhere {
                repo: format!("{}/{}", rt.owner, rt.name),
                change: if change.trim().is_empty() {
                    "its part of the plan".into()
                } else {
                    change
                },
            }
        })
        .collect()
}

/// The plan's tasks (`md`) with every repository's part as `parts` has it.
pub fn tasks_md(md: &str, parts: &[RepoTasks]) -> String {
    let intro: String = md
        .lines()
        .take_while(|l| !l.starts_with("## "))
        .map(|l| format!("{l}\n"))
        .collect();
    let sections = parts
        .iter()
        .map(|rt| format!("## {}/{}\n{}\n", rt.owner, rt.name, rt.tasks.trim()))
        .collect::<Vec<_>>()
        .join("\n");
    format!("{intro}{sections}")
}

/// The block a pull request carries about the repositories left out.
pub fn unchanged_section(unchanged: &[(String, String)]) -> String {
    if unchanged.is_empty() {
        return String::new();
    }
    let lines: Vec<String> = unchanged
        .iter()
        .map(|(repo, why)| format!("- {repo}: {why}"))
        .collect();
    format!("## Repositories without a change\n{}\n", lines.join("\n"))
}

/// What the ticket hears about the parts: empty when every one is built.
pub fn ticket_note(parts: &[RepoTasks]) -> String {
    let mut lines: Vec<String> = unchanged(parts)
        .iter()
        .map(|(repo, why)| format!("Nothing changes in {repo}: {why}"))
        .collect();
    lines.extend(unnamed(parts).iter().map(|e| {
        format!(
            "{} The pull request says so too, and the other repositories are built.",
            e.line()
        )
    }));
    lines.join("\n\n")
}

/// The repository's files, the ones the plan's words name first, as many as
/// fit.
fn file_list(files: &[String], words: &str) -> String {
    let words: HashSet<String> = words
        .split(|c: char| !c.is_alphanumeric())
        .filter(|w| w.len() > 3)
        .map(str::to_lowercase)
        .collect();
    let mut ranked: Vec<(usize, &String)> = files
        .iter()
        .map(|f| {
            let hits = f
                .split(|c: char| !c.is_alphanumeric())
                .filter(|p| words.contains(&p.to_lowercase()))
                .count();
            (hits, f)
        })
        .collect();
    ranked.sort_by(|a, b| b.0.cmp(&a.0).then(a.1.cmp(b.1)));
    let mut out = String::new();
    for (_, f) in ranked {
        if out.len() + f.len() > FILE_LIST_CHARS {
            out.push_str("(more files not shown)\n");
            break;
        }
        out.push_str(f);
        out.push('\n');
    }
    out
}

pub fn prompt(plan: &PlanResult, repo: &str, part: &str, files: &[String]) -> String {
    format!(
        "## The plan\n{}\n\n{}\n\n## Every repository's tasks\n{}\n\n## The repository to settle: \
         {repo}\nIts tasks now:\n{part}\n\n## Files in {repo}\n{}",
        common::truncate_str(&plan.proposal, 8_000),
        common::truncate_str(&plan.design, 16_000),
        common::truncate_str(&plan.tasks, 12_000),
        file_list(files, &format!("{part} {}", plan.proposal)),
    )
}

/// Asks the planner about every part that names no file and writes each
/// answer into `plan`. True when the plan changed. A part whose question
/// failed (GitHub or the model didn't answer) stays as it is: the run's next
/// step asks it, and the others are built meanwhile.
pub async fn settle(
    github: &GitHubClient,
    provider: &ModelProvider,
    run_id: &str,
    plan: &mut PlanResult,
    usage: &mut TokenUsage,
) -> bool {
    let mut parts = plan.repo_tasks.clone();
    let mut changed = false;
    for rt in parts.iter_mut().filter(|rt| needs_files(rt)) {
        let repo = format!("{}/{}", rt.owner, rt.name);
        let files = match files_of(github, &rt.owner, &rt.name).await {
            Ok(f) => f,
            Err(e) => {
                warn!(run_id, %repo, error = %e, "Could not list the files of a repository the plan names none for");
                continue;
            }
        };
        let reply = Box::pin(crate::agent::anthropic::converse_json(
            &provider.client(),
            provider.plan_model_id(),
            SYSTEM,
            &prompt(plan, &repo, &rt.tasks, &files),
            &schema(),
            true,
            common::stop_judge::JUDGMENT_EFFORT,
            8_192,
            usage,
        ))
        .await;
        match reply {
            Ok(v) => {
                let answer = parse(&v, &files);
                info!(run_id, %repo, ?answer, "The planner was asked about a repository without a planned file");
                rt.tasks = settled(&rt.tasks, &answer);
                changed = true;
            }
            Err(e) => {
                warn!(run_id, %repo, error = %e, "The planner couldn't be asked about a repository without a planned file");
            }
        }
    }
    if changed {
        plan.tasks = tasks_md(&plan.tasks, &parts);
        plan.repo_tasks = parts;
        nothing_anywhere(plan);
    }
    changed
}

/// A plan with nothing to change in any repository is a plan that needs no
/// change: it ends as one, with the reasons.
pub fn nothing_anywhere(plan: &mut PlanResult) {
    let reasons = unchanged(&plan.repo_tasks);
    if reasons.is_empty() || reasons.len() < plan.repo_tasks.len() {
        return;
    }
    let why: Vec<String> = reasons.iter().map(|(r, w)| format!("{r}: {w}")).collect();
    plan.tasks = format!("{} {}", super::no_change::SENTINEL, why.join(" "));
    plan.repo_tasks.clear();
}

async fn files_of(
    github: &GitHubClient,
    owner: &str,
    name: &str,
) -> Result<Vec<String>, Box<dyn std::error::Error + Send + Sync>> {
    let base = github.get_default_branch(owner, name).await?;
    Ok(github
        .get_tree(owner, name, &base)
        .await?
        .into_iter()
        .filter(|t| t.entry_type == "blob")
        .map(|t| t.path)
        .collect())
}
