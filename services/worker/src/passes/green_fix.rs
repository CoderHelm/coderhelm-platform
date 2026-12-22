//! A fix a failing check needed, and that turned it green, stays.
//!
//! A CI fix round changed one value because a check measured the ticket's
//! value and refused it, and every check passed. The check of the plan then
//! called the changed value planned work not done, a planned-work round put
//! the ticket's value back, and took the new test's limit out so the test
//! would pass. Every step followed its own rule, and the pull request ended
//! where it began, with a test that measured nothing.
//!
//! What holds now, read from the pull request's own commits and their
//! checks ([`standing`]), so it holds for any run on that branch:
//!
//! - The check of the plan is told each such fix, the error before it and
//!   that the checks passed after it ([`Kept::for_judge`]). An item that asks
//!   for what the fix replaced is not work left ([`Kept::conflict`]).
//! - When the ticket itself asks for the replaced value, its owner is asked
//!   once on the pull request ([`question`]). The version that passes stays
//!   and nothing waits for the answer; an answer is a person's comment and
//!   is worked like any other.
//! - No round of CoderHelm's own takes such a fix back, whatever its account
//!   says ([`refusal`]): only a person's comment or a later fix for a failing
//!   check does. Those rounds may add checks to a test, never loosen one
//!   ([`loosened`]).
//! - A branch where a round already did that gets the fix back, with its
//!   test, in one commit and with no model call ([`Undone`]).

use std::collections::BTreeSet;

use common::e2e::integrity::{loosened_checks, Weakening};
use common::e2e::triage::is_test_file;

use super::round_agree::{self, fixes_checks, Undo, UNDO_MARK};
use crate::clients::github::GitHubClient;
use crate::models::TicketMessage;
use crate::WorkerState;

/// In every refusal to take back a fix the checks passed with.
pub(crate) const GREEN_MARK: &str = "the checks passed because of it";
/// In every refusal to loosen a test.
pub(crate) const LOOSEN_MARK: &str = "it loosens a test the checks passed with";

/// A file's path and its patch in one commit.
type Patch = (String, String);

/// One commit on the pull request, oldest first in a list of them.
#[derive(Debug, Clone, Default, PartialEq)]
pub(crate) struct Commit {
    pub sha: String,
    pub parent: String,
    pub message: String,
    pub files: Vec<Patch>,
    /// Every check on this commit passed. Read for CI fixes only.
    pub green: bool,
}

/// A CI fix the checks passed with.
#[derive(Debug, Clone, Default, PartialEq)]
pub(crate) struct GreenFix {
    pub sha: String,
    pub parent: String,
    pub files: Vec<Patch>,
    /// What CI said before it, in CI's words. Empty when that isn't known.
    pub before: String,
}

/// A green fix that one of CoderHelm's own rounds took back.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Undone {
    pub fix: GreenFix,
    /// The round's commit, and the commit before it: where the files still
    /// are as the checks passed them.
    pub by: String,
    pub from: String,
    pub paths: Vec<String>,
}

/// The green fixes on a pull request: those that still hold, and those a
/// round took back.
#[derive(Debug, Clone, Default, PartialEq)]
pub(crate) struct Standing {
    pub fixes: Vec<GreenFix>,
    pub undone: Vec<Undone>,
}

/// Whether every check on a commit finished and none failed or was cut
/// short, with at least one that passed.
pub(crate) fn all_passed(checks: &serde_json::Value) -> bool {
    let runs = checks["check_runs"].as_array();
    let runs = runs.map_or(&[][..], |r| &r[..]);
    let ended = |r: &serde_json::Value| r["conclusion"].as_str().unwrap_or("").to_string();
    !runs.is_empty()
        && runs.iter().all(|r| {
            r["status"].as_str() == Some("completed")
                && !matches!(ended(r).as_str(), "failure" | "timed_out" | "cancelled")
        })
        && runs.iter().any(|r| ended(r) == "success")
}

/// Whether a commit is one of CoderHelm's own rounds, none of them asked for
/// by a person: planned work, its review's findings, its security check's
/// (`round::round_message`).
pub(crate) fn own_round(message: &str) -> bool {
    let first = message.lines().next().unwrap_or("");
    first.contains("Finish the planned work still not done")
        || first.contains("Fix the security issues the check found")
        || (first.contains("Address the review") && !first.contains("Address the review comments"))
}

/// Whether a round's commit may loosen no test: it builds planned work or a
/// security fix. A review may ask for a smaller test (`round_agree`).
fn adds_checks_only(message: &str) -> bool {
    own_round(message) && !round_agree::answers_review(message)
}

/// The words and values of a code line.
fn tokens(line: &str) -> BTreeSet<&str> {
    line.split(|c: char| !(c.is_alphanumeric() || "%._-#".contains(c)))
        .map(|t| t.trim_matches(['.', '-', '_']))
        .filter(|t| t.len() > 1)
        .collect()
}

/// A patch's added (`'+'`) or removed (`'-'`) code lines, comments left out.
fn lines(patch: &str, sign: char) -> Vec<&str> {
    patch
        .lines()
        .filter(|l| !l.starts_with("+++") && !l.starts_with("---"))
        .filter_map(|l| l.strip_prefix(sign))
        .map(str::trim)
        .filter(|l| {
            !["//", "/*", "*", "# ", "<!--"]
                .iter()
                .any(|c| l.starts_with(c))
        })
        .filter(|l| l.len() > 3)
        .collect()
}

/// The values a patch put in (`'+'`) or took out (`'-'`): on one side of it
/// only.
fn changed(patch: &str, sign: char) -> BTreeSet<&str> {
    let other = if sign == '+' { '-' } else { '+' };
    let there: BTreeSet<&str> = lines(patch, other).into_iter().flat_map(tokens).collect();
    lines(patch, sign)
        .into_iter()
        .flat_map(tokens)
        .filter(|t| !there.contains(t))
        .collect()
}

/// What `ours` takes back of `fix`: its lines undone
/// (`round_agree::undoes`), or a value it put into the code replaced, also
/// by one that was never there. A line only extended keeps the fix.
pub(crate) fn taken_back(fix: &GreenFix, ours: &[Patch]) -> Vec<Undo> {
    let mut out = round_agree::undoes(&[(fix.sha.clone(), fix.files.clone())], ours);
    for (path, patch) in fix.files.iter().filter(|(p, _)| !is_test_file(p)) {
        if out.iter().any(|u| u.path == *path) {
            continue;
        }
        let Some((_, our)) = ours.iter().find(|(p, _)| p == path) else {
            continue;
        };
        let put_in = changed(patch, '+');
        let now: BTreeSet<&str> = lines(our, '+').into_iter().flat_map(tokens).collect();
        let removed = lines(our, '-');
        let gone: Vec<String> = lines(patch, '+')
            .into_iter()
            .filter(|l| removed.contains(l))
            .filter(|l| {
                let values: Vec<&str> = tokens(l)
                    .into_iter()
                    .filter(|t| put_in.contains(t))
                    .collect();
                let lost = values.iter().filter(|t| !now.contains(*t)).count();
                lost > 0 && lost * 2 >= values.len()
            })
            .map(str::to_string)
            .collect();
        if !gone.is_empty() {
            out.push(Undo {
                sha: fix.sha.clone(),
                path: path.clone(),
                lines: gone,
            });
        }
    }
    out
}

/// The checks `ours` loosens in the repository's tests.
pub(crate) fn loosened(ours: &[Patch]) -> Vec<Weakening> {
    let files: Vec<(String, String, String)> = ours
        .iter()
        .map(|(p, patch)| (p.clone(), "modified".to_string(), patch.clone()))
        .collect();
    loosened_checks(&files)
}

/// The green CI fixes among `commits` (oldest first). Fixes in a row count
/// together: the last one's green result is all of theirs. A fix a later
/// commit took back no longer holds; when one of CoderHelm's own rounds did
/// that, and nothing changed those files since, it can be put back.
pub(crate) fn standing(commits: &[Commit]) -> Standing {
    let mut green: Vec<(usize, GreenFix)> = Vec::new();
    let mut row: Vec<(usize, GreenFix)> = Vec::new();
    for (i, c) in commits.iter().enumerate() {
        if !fixes_checks(&c.message) {
            row.clear();
            continue;
        }
        row.push((
            i,
            GreenFix {
                sha: c.sha.clone(),
                parent: c.parent.clone(),
                files: c.files.clone(),
                before: String::new(),
            },
        ));
        if c.green {
            green.append(&mut row);
        }
    }
    let mut out = Standing::default();
    for (i, fix) in green {
        let later = &commits[i + 1..];
        let Some((n, back)) = later.iter().enumerate().find_map(|(n, c)| {
            let back = taken_back(&fix, &c.files);
            (!back.is_empty()).then_some((n, back))
        }) else {
            out.fixes.push(fix);
            continue;
        };
        let by = &later[n];
        if !own_round(&by.message) {
            continue;
        }
        let mut paths: Vec<String> = back.into_iter().map(|u| u.path).collect();
        paths.extend(loosened(&by.files).into_iter().map(|w| w.path));
        paths.sort();
        paths.dedup();
        let since = |p: &String| {
            later[n + 1..]
                .iter()
                .any(|c| c.files.iter().any(|(f, _)| f == p))
        };
        if paths.iter().any(since) {
            continue;
        }
        out.undone.push(Undone {
            fix,
            by: by.sha.clone(),
            from: by.parent.clone(),
            paths,
        });
    }
    out
}

/// The green fixes that hold on a pull request.
#[derive(Debug, Clone, Default, PartialEq)]
pub(crate) struct Kept {
    pub number: u64,
    pub fixes: Vec<GreenFix>,
}

impl Kept {
    /// What the check of the plan is told, one line per fix.
    pub fn for_judge(&self) -> Vec<String> {
        self.fixes
            .iter()
            .map(|f| {
                let paths: Vec<String> = f.files.iter().map(|(p, _)| format!("`{p}`")).collect();
                let swap = match f.swap("") {
                    Some((was, now)) => format!(", `{was}` became `{now}`"),
                    None => String::new(),
                };
                let before = if f.before.is_empty() {
                    String::new()
                } else {
                    format!(" CI before it: `{}`.", f.before)
                };
                format!(
                    "- {} in {}{swap}.{before} Every check passed after it.",
                    common::truncate_str(&f.sha, 7),
                    paths.join(", "),
                )
            })
            .collect()
    }

    /// The fix `item` would take back: the item names a file the fix changed
    /// and a value the fix put in or took out there. An item about something
    /// else in that file is still work.
    pub fn conflict(&self, item: &str) -> Option<&GreenFix> {
        let paths = super::stack::named_paths(item);
        let said = tokens(item);
        let quoted: Vec<&str> = item
            .split('`')
            .skip(1)
            .step_by(2)
            .map(str::trim)
            .filter(|q| q.len() > 2 && super::stack::named_paths(q).is_empty())
            .collect();
        self.fixes.iter().find(|f| {
            f.files
                .iter()
                .filter(|(p, _)| paths.contains(p) && !is_test_file(p))
                .any(|(_, patch)| {
                    let mut values = changed(patch, '-');
                    values.extend(changed(patch, '+'));
                    let number =
                        |t: &&&str| t.contains(|c: char| c.is_ascii_digit()) && t.len() > 1;
                    let both: Vec<&str> = [lines(patch, '-'), lines(patch, '+')].concat();
                    values.iter().filter(number).any(|v| said.contains(v))
                        || quoted.iter().any(|q| {
                            both.iter().any(|l| l.contains(q))
                                && tokens(q).iter().any(|t| values.contains(t))
                        })
                })
        })
    }
}

impl GreenFix {
    /// The code line the fix replaced and the one it put there, in the file
    /// `item` names, else in its first file that is no test.
    fn swap(&self, item: &str) -> Option<(String, String)> {
        let paths = super::stack::named_paths(item);
        let code = || self.files.iter().filter(|(p, _)| !is_test_file(p));
        let (_, patch) = code()
            .find(|(p, _)| paths.contains(p))
            .or_else(|| code().next())?;
        let of = |sign| {
            let values = changed(patch, sign);
            lines(patch, sign)
                .into_iter()
                .find(|l| tokens(l).iter().any(|t| values.contains(t)))
                .map(|l| common::truncate_str(l, 160).replace('`', "'"))
        };
        Some((of('-')?, of('+')?))
    }

    /// The ticket's own line that asks for what the fix replaced: one with a
    /// value the fix took out, else the acceptance criterion `item` serves.
    fn asked_by(&self, ticket: &str, item: &str) -> Option<String> {
        let gone: BTreeSet<&str> = self
            .files
            .iter()
            .filter(|(p, _)| !is_test_file(p))
            .flat_map(|(_, patch)| changed(patch, '-'))
            .filter(|t| t.contains(|c: char| c.is_ascii_digit()))
            .collect();
        ticket
            .lines()
            .map(str::trim)
            .find(|l| tokens(l).iter().any(|t| gone.contains(t)))
            .map(str::to_string)
            .or_else(|| {
                let criteria = super::stop_judge::acceptance(ticket);
                round_agree::criterion_for(item, &criteria).cloned()
            })
            .map(|l| {
                let l = l.trim_start_matches(['-', '*', ' ']).replace('`', "'");
                common::truncate_str(&l, 240).to_string()
            })
    }
}

/// The one question on the pull request, or `None` when the ticket doesn't
/// ask for what the fix replaced (the plan alone did: nothing to ask).
/// Only what CI printed is given as a measurement.
pub(crate) fn question(fix: &GreenFix, ticket: &str, item: &str, who: &str) -> Option<String> {
    let asked = fix.asked_by(ticket, item)?;
    let (was, now) = fix.swap(item)?;
    let before = if fix.before.is_empty() {
        "a check failed".to_string()
    } else {
        format!("a check failed: `{}`", fix.before)
    };
    Some(format!(
        "{who}, one question. The ticket says \"{asked}\". With `{was}`, {before}. With `{now}` \
         every check passes, so this pull request keeps that and doesn't wait for an answer.\n\n\
         To have the ticket's exact value, reply \"Use the ticket's value and drop the check that \
         refuses it\". CoderHelm then changes both here. To keep the version that passes, no \
         reply is needed."
    ))
}

/// Who is asked: the ticket's owner by GitHub login, else by name.
fn owner_of(msg: &TicketMessage) -> String {
    let known = msg.requester.as_ref().filter(|r| !r.is_coderhelm());
    match known {
        Some(r) => match r.key.strip_prefix("github:") {
            Some(login) => format!("@{login}"),
            None if !r.name.trim().is_empty() => r.name.trim().to_string(),
            None => "For the ticket's owner".to_string(),
        },
        None => "For the ticket's owner".to_string(),
    }
}

/// Asks [`question`] on pull request `number`, once per fix, and says on the
/// run what stays.
async fn ask(
    state: &WorkerState,
    github: &GitHubClient,
    msg: &TicketMessage,
    (run_id, number): (&str, u64),
    fix: &GreenFix,
    item: &str,
) {
    let short = common::truncate_str(&fix.sha, 7);
    let mut note = format!(
        "The fix in {short} stays: a check failed without it and every check passes with it"
    );
    if let Some(body) = question(fix, &msg.body, item, &owner_of(msg)) {
        let say = common::conversation::Say::note(&format!("green_fix_{short}"), body.clone())
            .gist("The version that passes the checks stays; one question for the ticket's owner")
            .meaning(format!("green fix {}", fix.sha))
            .asks(vec![body]);
        match super::conversation::github(github, &msg.repo_owner, &msg.repo_name, number, say)
            .await
        {
            Ok(_) => note.push_str(
                ". The ticket asks for the value it replaced, so its owner is asked on the pull \
                 request; nothing waits for the answer",
            ),
            Err(e) => {
                tracing::warn!(run_id, number, error = %e, "Could not ask about the ticket's value")
            }
        }
    }
    let field = format!("green_fix_{short}");
    super::add_progress_note_once(state, &msg.team_id, run_id, &field, &note).await;
}

/// The newest commits read at most.
const MAX_COMMITS: usize = 30;

/// The green fixes on pull request `number`. An error when GitHub didn't
/// say: that is never "there are none", which would let a round take one
/// back unseen.
pub(crate) async fn read(
    github: &GitHubClient,
    owner: &str,
    repo: &str,
    number: u64,
) -> Result<Standing, String> {
    let unread = |what: &str, e: &dyn std::fmt::Display| {
        tracing::warn!(owner, repo, number, error = %e, "Could not read {what} for the fixes the checks passed with");
        format!("{what} couldn't be read from GitHub ({e})")
    };
    let listed = github
        .list_pr_commits(owner, repo, number)
        .await
        .map_err(|e| unread("the pull request's commits", &e))?;
    let text = |v: &serde_json::Value| v.as_str().unwrap_or("").to_string();
    // Nothing before the first CI fix matters, and most have none.
    let from = listed
        .iter()
        .position(|c| fixes_checks(c["commit"]["message"].as_str().unwrap_or("")));
    let Some(from) = from.map(|f| f.max(listed.len().saturating_sub(MAX_COMMITS))) else {
        return Ok(Standing::default());
    };
    let mut commits = Vec::new();
    for c in &listed[from..] {
        // A merge brings in the base branch's changes, none of this work.
        if c["parents"].as_array().is_some_and(|p| p.len() > 1) {
            continue;
        }
        let (sha, message) = (text(&c["sha"]), text(&c["commit"]["message"]));
        let files = github
            .commit_changes(owner, repo, &sha)
            .await
            .map_err(|e| unread("a commit's files", &e))?;
        let green = fixes_checks(&message)
            && all_passed(
                &github
                    .list_ci_for_ref(owner, repo, &sha)
                    .await
                    .map_err(|e| unread("a commit's checks", &e))?,
            );
        commits.push(Commit {
            parent: text(&c["parents"][0]["sha"]),
            files: files.into_iter().map(|f| (f.path, f.patch)).collect(),
            green,
            sha,
            message,
        });
    }
    Ok(standing(&commits))
}

/// CI's own words before `fix`: what the run kept, else the error GitHub
/// shows on the commit before it.
async fn before(
    state: &WorkerState,
    github: &GitHubClient,
    msg: &TicketMessage,
    run_id: &str,
    fix: &GreenFix,
) -> String {
    let held = super::held_fix::load(state, &msg.team_id, run_id).await;
    if let Some(g) = held.green.iter().find(|g| g.sha == fix.sha) {
        if !g.before.trim().is_empty() {
            return said(&g.before);
        }
    }
    github
        .get_check_run_annotations(&msg.repo_owner, &msg.repo_name, &fix.parent)
        .await
        .map(|t| said(&t))
        .unwrap_or_default()
}

/// The first line of a CI error that says something, short enough to quote.
pub(crate) fn said(text: &str) -> String {
    let lines: Vec<&str> = text
        .lines()
        .map(str::trim)
        .filter(|l| {
            !["---", "#", "warning:", "notice:"]
                .iter()
                .any(|s| l.starts_with(s))
        })
        // GitHub's annotation: `failure: path:line: the error`.
        .map(|l| match l.strip_prefix("failure: ") {
            Some(rest) => rest.split_once(": ").map_or(rest, |(_, error)| error),
            None => l,
        })
        .map(|l| l.trim_start_matches(['-', '*', ' ']))
        .filter(|l| !l.is_empty() && !l.contains("exit code"))
        .collect();
    lines
        .iter()
        .find(|l| l.contains(|c: char| c.is_ascii_digit()))
        .or(lines.first())
        .map(|l| common::truncate_str(l, 240).replace('`', "'"))
        .unwrap_or_default()
}

/// The green fixes that hold on `branch`'s open pull request, with CI's
/// words before each. `None` when there are none, an error when GitHub
/// didn't say ([`read`]).
pub(crate) async fn for_branch(
    state: &WorkerState,
    github: &GitHubClient,
    msg: &TicketMessage,
    run_id: &str,
    branch: &str,
) -> Result<Option<Kept>, String> {
    let (owner, repo) = (&msg.repo_owner, &msg.repo_name);
    let pr = github
        .find_open_pr_for_branch(owner, repo, branch)
        .await
        .map_err(|e| {
            tracing::warn!(run_id, branch, error = %e, "Could not read the branch's pull request");
            format!("the branch's pull request couldn't be read from GitHub ({e})")
        })?;
    let Some(number) = pr.and_then(|p| p["number"].as_u64()) else {
        return Ok(None);
    };
    let mut fixes = read(github, owner, repo, number).await?.fixes;
    for f in &mut fixes {
        f.before = before(state, github, msg, run_id, f).await;
    }
    Ok((!fixes.is_empty()).then_some(Kept { number, fixes }))
}

/// The check's findings without the planned work a green fix replaced; the
/// ticket's owner is asked about it once.
pub(crate) async fn settle(
    state: &WorkerState,
    github: &GitHubClient,
    msg: &TicketMessage,
    run_id: &str,
    kept: &Kept,
    findings: Vec<super::proof::Finding>,
) -> Vec<super::proof::Finding> {
    let mut left = Vec::new();
    for f in findings {
        let item = format!("{} {}", f.detail, f.settle);
        match kept.conflict(&item) {
            Some(fix) if f.point.trim() == "planned_work" => {
                ask(state, github, msg, (run_id, kept.number), fix, &item).await;
            }
            _ => left.push(f),
        }
    }
    left
}

/// Why a round's change can't land: it takes back a green fix, or loosens a
/// test. `None` when it may. `green`: the checks passed on the commit the
/// round started from.
pub(crate) fn refusal(
    message: &str,
    fixes: &[GreenFix],
    ours: &[Patch],
    green: bool,
) -> Option<String> {
    if !own_round(message) {
        return None;
    }
    let undos: Vec<Undo> = fixes.iter().flat_map(|f| taken_back(f, ours)).collect();
    if !undos.is_empty() {
        let each: Vec<String> = undos
            .iter()
            .map(|u| {
                format!(
                    "`{}` in {} ({} lines)",
                    u.path,
                    common::truncate_str(&u.sha, 7),
                    u.lines.len()
                )
            })
            .collect();
        return Some(format!(
            "{UNDO_MARK}: {}. Keep that fix: {GREEN_MARK}, so only a person's comment or a \
             later fix for a failing check takes it back",
            each.join("; ")
        ));
    }
    let weak: Vec<Weakening> = loosened(ours)
        .into_iter()
        .filter(|w| {
            // A review may ask for less of a test, but never of one a fix
            // for the checks changed.
            let of_a_fix = fixes
                .iter()
                .any(|f| f.files.iter().any(|(p, _)| *p == w.path));
            of_a_fix || (green && adds_checks_only(message))
        })
        .collect();
    (!weak.is_empty()).then(|| {
        let each: Vec<String> = weak.iter().map(Weakening::sentence).collect();
        format!(
            "{LOOSEN_MARK}: {}. Put each of them back as it was. New checks may be added; \
             only a person's comment takes one out",
            each.join("; ")
        )
    })
}

/// The seconds before each further read when GitHub didn't answer.
const REREAD_SECS: [u64; 2] = [3, 10];

/// [`refusal`], read from GitHub for a round that would land `ours` on pull
/// request `number`, started from `base_sha`. When GitHub doesn't say what
/// holds, it is asked twice more after a few seconds, with no model call;
/// then the round doesn't land on a guess. The refusal carries GitHub's own
/// error, so an outage or its limit is waited out (`round::github_wait_of`,
/// a bounded number of waits), any other error takes one of the round's
/// bounded steps, and the last one says on the run what couldn't be read.
pub(crate) async fn refuses(
    github: &GitHubClient,
    (owner, repo, number): (&str, &str, u64),
    base_sha: &str,
    message: &str,
    ours: &[Patch],
) -> Option<String> {
    if !own_round(message) {
        return None;
    }
    let mut found = read(github, owner, repo, number).await;
    for wait in REREAD_SECS {
        if found.is_ok() {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_secs(wait)).await;
        found = read(github, owner, repo, number).await;
    }
    let fixes = match found {
        Ok(s) => s.fixes,
        Err(why) => return Some(why),
    };
    let green = if adds_checks_only(message) && !loosened(ours).is_empty() {
        match github.list_ci_for_ref(owner, repo, base_sha).await {
            Ok(v) => all_passed(&v),
            Err(e) => return Some(format!("the checks couldn't be read from GitHub ({e})")),
        }
    } else {
        false
    };
    refusal(message, &fixes, ours, green)
}

/// A round was refused for taking back a green fix (`why`): the owner is
/// asked about it, as when the check of the plan meets it.
pub(crate) async fn after_refusal(
    state: &WorkerState,
    github: &GitHubClient,
    msg: &TicketMessage,
    run_id: &str,
    branch: &str,
    why: &str,
) {
    let Ok(Some(kept)) = for_branch(state, github, msg, run_id, branch).await else {
        return;
    };
    for f in &kept.fixes {
        if why.contains(common::truncate_str(&f.sha, 7)) {
            ask(state, github, msg, (run_id, kept.number), f, "").await;
        }
    }
}

/// Puts back every green fix one of CoderHelm's own rounds took back, with
/// the tests that round loosened: those files as they were before it, in one
/// commit. `Some(files)` when a commit was pushed.
pub(crate) async fn put_back(
    state: &WorkerState,
    github: &GitHubClient,
    msg: &TicketMessage,
    (run_id, number, branch): (&str, u64, &str),
) -> Option<usize> {
    use crate::clients::github::FileOp;
    let (owner, repo) = (msg.repo_owner.as_str(), msg.repo_name.as_str());
    let undone = read(github, owner, repo, number).await.ok()?.undone;
    let mut ops: Vec<FileOp> = Vec::new();
    for u in &undone {
        for path in &u.paths {
            let there = |o: &FileOp| matches!(o, FileOp::Write { path: p, .. } if p == path);
            if ops.iter().any(there) {
                continue;
            }
            match github.read_file_live(owner, repo, path, &u.from).await {
                Ok(content) => ops.push(FileOp::Write {
                    path: path.clone(),
                    content,
                }),
                Err(e) => {
                    tracing::warn!(run_id, path, error = %e, "Could not read a file to put back");
                    return None;
                }
            }
        }
    }
    if ops.is_empty() {
        return None;
    }
    let round = common::run_round::Round::start(
        common::run_round::Kind::CiFix,
        1,
        "",
        "",
        true,
        chrono::Utc::now(),
    );
    let title = super::round::round_message(state, &msg.team_id, msg, &round).await;
    let list: Vec<String> = undone
        .iter()
        .map(|u| {
            format!(
                "{} took back the fix in {}, which the checks passed with. It is back, with its test.",
                common::truncate_str(&u.by, 7),
                common::truncate_str(&u.fix.sha, 7)
            )
        })
        .collect();
    let message = format!("{title}\n\n{}", list.join("\n"));
    if let Err(e) = github
        .batch_write(owner, repo, branch, &message, &ops)
        .await
    {
        tracing::warn!(run_id, error = %e, "Could not put the fix back");
        return None;
    }
    super::add_progress_note(state, &msg.team_id, run_id, &list.join(" ")).await;
    for u in &undone {
        let mut fix = u.fix.clone();
        fix.before = before(state, github, msg, run_id, &fix).await;
        ask(state, github, msg, (run_id, number), &fix, "").await;
    }
    Some(ops.len())
}
