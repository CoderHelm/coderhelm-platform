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
//!   test, in one commit and with no model call ([`Undone`]), before
//!   anything else a run does there: a new run as it takes up its pull
//!   request ([`at_start`]), one that waits on its checks as it looks again
//!   ([`before_resume`]). From then on it is held like any other green fix,
//!   also before the checks passed on it once more.
//! - What a round writes straight to the branch is held the same way
//!   ([`refuses_write`]). A machine's work lands without the files that
//!   would take one back, and the run says which ([`left_out`]).
//! - The history isn't squashed or folded while such a fix stands
//!   (`GitHubClient::squash_branch`): its commit is what is read here.
//! - Merging the base in keeps them too ([`InMerge`]): a file settled by a
//!   model or on a machine still has the fix and its test, put back line by
//!   line or by a coding step where the merge left them out. A value the base
//!   changed itself is the base's, and the merge says which fix gave way.
//! - A failing check can always get another fix, never a looser test
//!   ([`Hold::Tests`]), and what a person's own commit took out stays out.

use std::collections::BTreeSet;

use common::e2e::integrity::{loosened_checks, Weakening};
use common::e2e::triage::is_test_file;

use super::round_agree::{self, fixes_checks, Undo, UNDO_MARK};
use crate::clients::github::GitHubClient;
use crate::models::TicketMessage;
use crate::WorkerState;

/// In every refusal to take back a fix the checks passed with.
pub(crate) const GREEN_MARK: &str = "the checks passed because of it";
/// In the message of every commit that puts green fixes back, one line per
/// fix that ends with it.
const BACK_MARK: &str = "which the checks passed with. It is back, with its test.";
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
    /// A person made it, whatever its title says.
    pub person: bool,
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

/// Whether every check on a commit finished and none failed, with at least
/// one that passed. A run that was cut short counts only when no run of the
/// same check passed.
pub(crate) fn all_passed(checks: &serde_json::Value) -> bool {
    let runs = checks["check_runs"].as_array();
    let runs = runs.map_or(&[][..], |r| &r[..]);
    let ended = |r: &serde_json::Value| r["conclusion"].as_str().unwrap_or("").to_string();
    let passed = |name: &serde_json::Value| {
        runs.iter()
            .any(|r| ended(r) == "success" && r["name"] == *name)
    };
    runs.iter().all(|r| {
        r["status"].as_str() == Some("completed")
            && match ended(r).as_str() {
                "failure" | "timed_out" => false,
                "cancelled" => passed(&r["name"]),
                _ => true,
            }
    }) && runs.iter().any(|r| ended(r) == "success")
}

/// The line in a merge of the base for each file whose version there stays
/// over a fix, and what [`gave_way_in`] reads back.
const GAVE_WAY: (&str, &str) = ("The base's `", "` stays over the fix in ");

/// The files a merge's message says the base has the last word on, each
/// with the start of the fix's sha.
fn gave_way_in(message: &str) -> Vec<(String, String)> {
    message
        .lines()
        .filter_map(|l| l.strip_prefix(GAVE_WAY.0)?.split_once(GAVE_WAY.1))
        .map(|(path, sha)| (sha.trim_end_matches('.').to_string(), path.to_string()))
        .collect()
}

/// The fixes a commit put back ([`put_back`]), by the start of their sha.
fn put_back_by(message: &str) -> Vec<&str> {
    message
        .lines()
        .filter_map(|l| l.strip_suffix(BACK_MARK))
        .filter_map(|l| l.trim_end_matches([',', ' ']).rsplit(' ').next())
        .collect()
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
/// that, and nothing changed those files since, it can be put back. One that
/// was put back holds again from there, with the tests that came back. What a
/// person's own commit took out is theirs and stays out.
pub(crate) fn standing(commits: &[Commit]) -> Standing {
    let mut green: Vec<(usize, GreenFix)> = Vec::new();
    let mut row: Vec<(usize, GreenFix)> = Vec::new();
    for (i, c) in commits.iter().enumerate() {
        if c.person || !fixes_checks(&c.message) || !put_back_by(&c.message).is_empty() {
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
    for (i, mut fix) in green {
        let again = commits.iter().rposition(|c| {
            let back = put_back_by(&c.message);
            let of = |s: &&str| s.len() > 1 && fix.sha.starts_with(s);
            !c.person && back.iter().any(of)
        });
        if let Some(again) = again {
            for f in &commits[again].files {
                if !fix.files.iter().any(|(p, _)| *p == f.0) {
                    fix.files.push(f.clone());
                }
            }
        }
        let later = &commits[again.unwrap_or(i) + 1..];
        let Some((n, back)) = later.iter().enumerate().find_map(|(n, c)| {
            let back = taken_back(&fix, &c.files);
            (!back.is_empty()).then_some((n, back))
        }) else {
            out.fixes.push(fix);
            continue;
        };
        let by = &later[n];
        if by.person {
            continue;
        }
        if !own_round(&by.message) {
            // A later fix for a failing check chose something else. The
            // test the first one passed still holds.
            fix.files.retain(|(p, _)| is_test_file(p));
            if fixes_checks(&by.message) && !fix.files.is_empty() {
                out.fixes.push(fix);
            }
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
    let mut gave_way = Vec::new();
    for c in &listed[from..] {
        let (sha, message) = (text(&c["sha"]), text(&c["commit"]["message"]));
        // A merge brings in the base branch's changes, none of this work.
        if c["parents"].as_array().is_some_and(|p| p.len() > 1) {
            if is_ours(c) {
                gave_way.extend(gave_way_in(&message));
            }
            continue;
        }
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
            person: !is_ours(c),
        });
    }
    let mut found = standing(&commits);
    for f in &mut found.fixes {
        let gone = |p: &str| gave_way.iter().any(|(s, g)| f.sha.starts_with(s) && g == p);
        f.files.retain(|(p, _)| !gone(p));
    }
    found.fixes.retain(|f| !f.files.is_empty());
    Ok(found)
}

/// Whether CoderHelm made a commit, also one it wrote for a person whose
/// machine did the work (theirs as its author, ours as its committer).
fn is_ours(c: &serde_json::Value) -> bool {
    common::person_lines::is_bot_commit(c, None) || c["committer"]["type"].as_str() == Some("Bot")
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
    kept_from(fixes, ours, green && adds_checks_only(message))
}

/// [`refusal`] for a change that isn't a person's nor for a failing check.
/// `every_test`: no test may be loosened, not only those of a green fix.
fn kept_from(fixes: &[GreenFix], ours: &[Patch], every_test: bool) -> Option<String> {
    let (undos, weak) = breaks(fixes, ours, every_test);
    words(&undos, &weak)
}

/// What was taken back or loosened, as a refusal says it.
fn words(undos: &[Undo], weak: &[Weakening]) -> Option<String> {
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
    (!weak.is_empty()).then(|| {
        let each: Vec<String> = weak.iter().map(Weakening::sentence).collect();
        format!(
            "{LOOSEN_MARK}: {}. Put each of them back as it was. New checks may be added; \
             only a person's comment takes one out",
            each.join("; ")
        )
    })
}

/// What `ours` takes back of the fixes, and the checks it loosens in their
/// tests (in any test with `every_test`: a review may ask for less of a
/// test, but never of one a fix for the checks changed).
fn breaks(fixes: &[GreenFix], ours: &[Patch], every_test: bool) -> (Vec<Undo>, Vec<Weakening>) {
    let undos = fixes.iter().flat_map(|f| taken_back(f, ours)).collect();
    let of_a_fix = |w: &Weakening| {
        let mut files = fixes.iter().flat_map(|f| &f.files);
        files.any(|(p, _)| *p == w.path)
    };
    let weak = loosened(ours)
        .into_iter()
        .filter(|w| every_test || of_a_fix(w))
        .collect();
    (undos, weak)
}

/// The seconds before each further read when GitHub didn't answer.
const REREAD_SECS: [u64; 2] = [3, 10];

/// [`read`], asked twice more after a few seconds when GitHub didn't answer.
async fn read_again(
    github: &GitHubClient,
    owner: &str,
    repo: &str,
    number: u64,
) -> Result<Standing, String> {
    let mut found = read(github, owner, repo, number).await;
    for wait in REREAD_SECS {
        if found.is_ok() {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_secs(wait)).await;
        found = read(github, owner, repo, number).await;
    }
    found
}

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
    let fixes = match read_again(github, owner, repo, number).await {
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

/// A file at `at`, empty when it isn't there.
async fn text_at(
    github: &GitHubClient,
    (owner, repo, at): (&str, &str, &str),
    path: &str,
) -> Result<String, String> {
    match github.read_file_live(owner, repo, path, at).await {
        Ok(c) => Ok(c),
        Err(e) if crate::clients::github::is_not_found(&*e) => Ok(String::new()),
        Err(e) => Err(format!("`{path}` couldn't be read from GitHub ({e})")),
    }
}

/// The files of an undone fix as they were before the round, or `None` when
/// one isn't as the round left it any more (a merge, a person): what came
/// since stays.
async fn before_the_round(
    github: &GitHubClient,
    owner: &str,
    repo: &str,
    branch: &str,
    u: &Undone,
) -> Result<Option<Vec<Patch>>, String> {
    let mut files = Vec::new();
    for path in &u.paths {
        let now = text_at(github, (owner, repo, branch), path).await?;
        if now != text_at(github, (owner, repo, &u.by), path).await? {
            return Ok(None);
        }
        let then = text_at(github, (owner, repo, &u.from), path).await?;
        files.push((path.clone(), then));
    }
    Ok(Some(files))
}

/// Puts back every green fix one of CoderHelm's own rounds took back, with
/// the tests that round loosened: those files as they were before it, in one
/// commit. The fixes that were put back; empty when there was nothing to do
/// or the commit couldn't be made.
pub(crate) async fn put_back(
    state: &WorkerState,
    github: &GitHubClient,
    msg: &TicketMessage,
    (run_id, number, branch): (&str, u64, &str),
    undone: &[Undone],
) -> Vec<GreenFix> {
    use crate::clients::github::FileOp;
    let (owner, repo) = (msg.repo_owner.as_str(), msg.repo_name.as_str());
    let mut ops: Vec<FileOp> = Vec::new();
    let mut back: Vec<&Undone> = Vec::new();
    for u in undone {
        match before_the_round(github, owner, repo, branch, u).await {
            Ok(Some(files)) => {
                back.push(u);
                for (path, content) in files {
                    let there =
                        |o: &FileOp| matches!(o, FileOp::Write { path: p, .. } if *p == path);
                    if !ops.iter().any(there) {
                        ops.push(FileOp::Write { path, content });
                    }
                }
            }
            Ok(None) => {}
            Err(why) => {
                tracing::warn!(run_id, why, "Could not read a file to put back");
                return Vec::new();
            }
        }
    }
    if ops.is_empty() {
        return Vec::new();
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
    let list: Vec<String> = back
        .iter()
        .map(|u| {
            format!(
                "{} took back the fix in {}, {BACK_MARK}",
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
        return Vec::new();
    }
    super::add_progress_note(state, &msg.team_id, run_id, &list.join(" ")).await;
    let mut fixes = Vec::new();
    for u in back {
        let mut fix = u.fix.clone();
        fix.before = before(state, github, msg, run_id, &fix).await;
        ask(state, github, msg, (run_id, number), &fix, "").await;
        fixes.push(fix);
    }
    fixes
}

/// The first thing a run does on the open pull request it takes up, before
/// any model reads or writes there: the green fixes a round took back come
/// back. What the run's agents are told of the fixes that stay, empty when
/// there are none.
pub(crate) async fn at_start(
    state: &WorkerState,
    github: &GitHubClient,
    msg: &TicketMessage,
    (run_id, number, branch): (&str, u64, &str),
) -> String {
    let found = match read_again(github, &msg.repo_owner, &msg.repo_name, number).await {
        Ok(s) => s,
        Err(why) => {
            let note = format!("Fixes the checks passed with weren't looked for: {why}");
            super::add_progress_note(state, &msg.team_id, run_id, &note).await;
            return String::new();
        }
    };
    let mut fixes = found.fixes;
    fixes.extend(put_back(state, github, msg, (run_id, number, branch), &found.undone).await);
    if fixes.is_empty() {
        return String::new();
    }
    format!(
        "## Fixes a failing check needed\nEach of these made this pull request's checks pass, \
         so it stays, also where the plan names another value. Only a person's comment, or a \
         fix for a check that fails now, changes one, and never by loosening its test.\n{}",
        Kept { number, fixes }.for_judge().join("\n")
    )
}

/// The same for a run that waits on its pull request's checks, before it
/// reads them, fixes one or goes on with a round. True when a fix was put
/// back: the checks run on that first.
pub(crate) async fn before_resume(
    state: &WorkerState,
    resume: &common::messages::ResumeMessage,
    record: &std::collections::HashMap<String, aws_sdk_dynamodb::types::AttributeValue>,
) -> bool {
    let text = |k: &str| {
        record
            .get(k)
            .and_then(|v| v.as_s().ok())
            .cloned()
            .unwrap_or_default()
    };
    let number = record
        .get("pr_number")
        .and_then(|v| v.as_n().ok())
        .and_then(|n| n.parse::<u64>().ok())
        .unwrap_or(0);
    let (repo, branch) = (text("repo"), text("branch"));
    let Some((owner, name)) = repo.split_once('/').filter(|_| number > 0) else {
        return false;
    };
    let Ok(github) = GitHubClient::new(
        &state.secrets.github_app_id,
        &state.secrets.github_private_key,
        resume.installation_id,
        &state.http,
    ) else {
        return false;
    };
    // GitHub not answering is met again by what this resume does next.
    let Ok(found) = read(&github, owner, name, number).await else {
        return false;
    };
    if branch.is_empty() || found.undone.is_empty() {
        return false;
    }
    let msg = TicketMessage {
        team_id: resume.team_id.clone(),
        installation_id: resume.installation_id,
        ticket_id: text("ticket_id"),
        title: text("title"),
        body: text("ticket_body"),
        repo_owner: owner.to_string(),
        repo_name: name.to_string(),
        ..Default::default()
    };
    let on = (resume.run_id.as_str(), number, branch.as_str());
    !put_back(state, &github, &msg, on, &found.undone)
        .await
        .is_empty()
}

/// The green fixes of a branch, and its files as they were when a round of
/// this client first wrote one.
#[derive(Debug, Default)]
pub(crate) struct Held {
    fixes: Vec<GreenFix>,
    files: std::collections::HashMap<String, String>,
}

/// What a round may not write while it runs (`GitHubClient::holding`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Hold {
    /// A round of CoderHelm's own: the fixes stay, with their tests.
    Fixes,
    /// A fix for a failing check: it may choose another fix, never a looser
    /// test.
    Tests,
}

/// Refuses what a round would write to a pull request's branch and that
/// `hold` keeps. Read against the files as they were first, so a fix taken
/// out in two steps is seen as well. What an own round writes on its WIP
/// branch is read when it lands ([`refuses`]).
pub(crate) async fn refuses_write(
    github: &GitHubClient,
    hold: Hold,
    (owner, repo, branch): (&str, &str, &str),
    ops: &[crate::clients::github::FileOp],
) -> Result<(), String> {
    use crate::clients::github::FileOp;
    use std::collections::hash_map::Entry;
    let branch = match common::run_round::pr_branch_of(branch) {
        Some(_) if hold == Hold::Fixes => return Ok(()),
        Some(pr_branch) => pr_branch,
        None => branch,
    };
    let mut all = github.green_fixes.lock().await;
    let held = match all.entry(format!("{owner}/{repo}:{branch}")) {
        Entry::Occupied(e) => e.into_mut(),
        Entry::Vacant(e) => e.insert(Held {
            fixes: on_branch(github, owner, repo, branch).await?,
            ..Default::default()
        }),
    };
    let mut ours: Vec<Patch> = Vec::new();
    for op in ops {
        let (path, new) = match op {
            FileOp::Write { path, content } => (path, content.as_str()),
            FileOp::Delete { path } => (path, ""),
        };
        let of_a_fix = |f: &GreenFix| f.files.iter().any(|(p, _)| p == path);
        if !held.fixes.iter().any(of_a_fix) {
            continue;
        }
        let old = match held.files.entry(path.clone()) {
            Entry::Occupied(e) => e.into_mut(),
            Entry::Vacant(e) => e.insert(text_at(github, (owner, repo, branch), path).await?),
        };
        ours.push((path.clone(), crate::clients::kept::patch(path, old, new)));
    }
    let why = match hold {
        Hold::Fixes => kept_from(&held.fixes, &ours, false),
        Hold::Tests => {
            let (_, weak) = breaks(&held.fixes, &ours, false);
            let each: Vec<String> = weak.iter().map(Weakening::sentence).collect();
            (!weak.is_empty()).then(|| {
                format!(
                    "{LOOSEN_MARK}: {}. Leave that check as it is and change the code until it \
                     passes; another value than the last fix chose is fine",
                    each.join("; ")
                )
            })
        }
    };
    why.map_or(Ok(()), |why| Err(format!("Not written: {why}")))
}

/// The green fixes that hold on `branch`'s open pull request.
pub(crate) async fn on_branch(
    github: &GitHubClient,
    owner: &str,
    repo: &str,
    branch: &str,
) -> Result<Vec<GreenFix>, String> {
    let pr = github
        .find_open_pr_for_branch(owner, repo, branch)
        .await
        .map_err(|e| format!("the branch's pull request couldn't be read from GitHub ({e})"))?;
    match pr.and_then(|p| p["number"].as_u64()) {
        Some(number) => Ok(read_again(github, owner, repo, number).await?.fixes),
        None => Ok(Vec::new()),
    }
}

/// The files of a machine's work, the commit `sha`, that would take back
/// what `hold` keeps on `branch`, each as it is on the branch. The work
/// lands with those instead. Compared file by file with the branch, so the
/// commit the machine started from doesn't matter.
pub(crate) async fn left_out(
    github: &GitHubClient,
    hold: Hold,
    (owner, repo, branch): (&str, &str, &str),
    sha: &str,
) -> Result<Vec<Patch>, String> {
    let fixes = on_branch(github, owner, repo, branch).await?;
    let files = fixes.iter().flat_map(|f| &f.files);
    let paths: BTreeSet<&String> = files.map(|(p, _)| p).collect();
    let mut here: Vec<Patch> = Vec::new();
    let mut ours: Vec<Patch> = Vec::new();
    for path in paths {
        let now = text_at(github, (owner, repo, branch), path).await?;
        let theirs = text_at(github, (owner, repo, sha), path).await?;
        if now != theirs {
            let patch = crate::clients::kept::patch(path, &now, &theirs);
            ours.push((path.clone(), patch));
            here.push((path.clone(), now));
        }
    }
    let (undos, weak) = breaks(&fixes, &ours, false);
    let undone = |p: &String| hold == Hold::Fixes && undos.iter().any(|u| u.path == *p);
    here.retain(|(p, _)| undone(p) || weak.iter().any(|w| w.path == *p));
    Ok(here)
}

/// The green fixes of a pull request while the base branch is merged into
/// it and the files both changed are settled, by a model or on a machine.
/// The base has the last word on a value it changed itself; anything else a
/// fix needed is still there after the merge, or the merge is refused.
#[derive(Debug, Clone, Default)]
pub(crate) struct InMerge {
    fixes: Vec<GreenFix>,
    /// The start of a fix's sha and the file where it gave way to the base.
    gave_way: BTreeSet<(String, String)>,
}

/// The versions of one file a merge starts from.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Sides<'a> {
    /// Where the two parted; the lines both share when there is none.
    pub ancestor: &'a str,
    pub base: &'a str,
    pub branch: &'a str,
}

impl InMerge {
    /// The fixes that hold on `branch`, or why GitHub didn't say.
    pub(crate) async fn read(
        github: &GitHubClient,
        owner: &str,
        repo: &str,
        branch: &str,
    ) -> Result<InMerge, String> {
        Ok(InMerge::of(on_branch(github, owner, repo, branch).await?))
    }

    pub(crate) fn of(fixes: Vec<GreenFix>) -> InMerge {
        InMerge {
            fixes,
            ..Default::default()
        }
    }

    /// The branch's version to merge: a fix's line whose value the base
    /// changed too is as before the branch, so the base's stands there.
    pub(crate) fn ours(&mut self, path: &str, s: Sides<'_>) -> String {
        let mut text = s.branch.to_string();
        for f in &self.fixes {
            let Some((_, patch)) = f.files.iter().find(|(p, _)| p == path) else {
                continue;
            };
            let put_in = lines(patch, '+');
            let mut gave_way = false;
            text = super::merge3::step_back(s.ancestor, &text, s.base, |was, ours, base| {
                let mut code = ours.iter().map(|l| l.trim()).filter(|l| l.len() > 3);
                let of_the_fix = code.clone().next().is_some() && code.all(|l| put_in.contains(&l));
                let yes = of_the_fix && base_decided(was, ours, base);
                gave_way |= yes;
                yes
            });
            if gave_way {
                self.gave_way
                    .insert((common::truncate_str(&f.sha, 7).to_string(), path.into()));
            }
        }
        text
    }

    /// Whether `merged` may stand for `path`, with `s.branch` as [`ours`]
    /// gave it. What the base itself took out or loosened is the base's.
    ///
    /// [`ours`]: InMerge::ours
    pub(crate) fn keeps(&self, path: &str, s: Sides<'_>, merged: &str) -> Result<(), String> {
        let (undos, weak) = self.lost(path, s, merged);
        words(&undos, &weak).map_or(Ok(()), Err)
    }

    /// `settled`, a finished merge of `path`, with the fix and its test in
    /// it: as it is when nothing is missing, else with the missing lines at
    /// their place again. No model is asked. Why it can't be done otherwise,
    /// with the lines that are missing.
    pub(crate) fn put_back(
        &self,
        path: &str,
        s: Sides<'_>,
        settled: &str,
    ) -> Result<String, String> {
        let Err(why) = self.keeps(path, s, settled) else {
            return Ok(settled.to_string());
        };
        let lost = self.lost_lines(path, s, settled);
        let lines: Vec<&str> = lost.iter().map(String::as_str).collect();
        super::merge3::put_back(s.ancestor, s.branch, settled, &lines)
            .filter(|text| self.keeps(path, s, text).is_ok())
            .ok_or_else(|| {
                let each: Vec<String> = lines.iter().map(|l| format!("`{l}`")).collect();
                format!(
                    "{why}. In `{path}` there is no clear place for {} any more",
                    each.join(", ")
                )
            })
    }

    /// The lines of a fix or its test that `merged` lacks, as the branch has
    /// them.
    pub(crate) fn lost_lines(&self, path: &str, s: Sides<'_>, merged: &str) -> Vec<String> {
        let (undos, weak) = self.lost(path, s, merged);
        let gone = undos.into_iter().flat_map(|u| u.lines);
        let mut all: Vec<String> = gone.chain(weak.into_iter().map(|w| w.line)).collect();
        all.retain(|l| s.branch.lines().any(|b| b.trim() == l.trim()));
        all.dedup();
        all
    }

    fn lost(&self, path: &str, s: Sides<'_>, merged: &str) -> (Vec<Undo>, Vec<Weakening>) {
        if self.fixes.is_empty() {
            return Default::default();
        }
        let change = |from: &str, to: &str| {
            let patch = crate::clients::kept::patch(path, from, to);
            breaks(&self.fixes, &[(path.to_string(), patch)], true)
        };
        let (mut undos, mut weak) = change(s.branch, merged);
        let (base_undos, base_weak) = change(s.ancestor, s.base);
        undos.retain(|u| {
            let theirs = base_undos.iter().filter(|b| b.sha == u.sha);
            let theirs: Vec<&String> = theirs.flat_map(|b| &b.lines).collect();
            !u.lines.iter().all(|l| theirs.contains(&l))
        });
        weak.retain(|w| !base_weak.iter().any(|b| b.kind == w.kind));
        (undos, weak)
    }

    /// For the merge's message, one line per file where a fix gave way:
    /// nothing holds that fix there from then on.
    pub(crate) fn message(&self) -> String {
        let line =
            |(sha, path): &(String, String)| format!("\n{}{path}{}{sha}.", GAVE_WAY.0, GAVE_WAY.1);
        let lines: String = self.gave_way.iter().map(line).collect();
        if lines.is_empty() {
            lines
        } else {
            format!("\n{lines}")
        }
    }

    /// The same for the run, empty when no fix gave way.
    pub(crate) fn note(&self, base: &str) -> String {
        let each: Vec<String> = self
            .gave_way
            .iter()
            .map(|(sha, path)| format!("`{path}` (the fix in {sha})"))
            .collect();
        if each.is_empty() {
            return String::new();
        }
        format!(
            "`{base}` changed a value that a fix for a failing check had changed here, so \
             `{base}`'s version stays: {}. The checks run on it again.",
            each.join(", ")
        )
    }
}

/// One file of such a merge, with the branch's side as [`InMerge::ours`]
/// gave it.
pub(crate) struct FileInMerge<'a> {
    pub fixes: &'a InMerge,
    pub path: &'a str,
    pub sides: Sides<'a>,
    /// The last merge of it that only lacked the fix.
    pub lacking: std::sync::Mutex<Option<String>>,
}

impl super::merge3::Keeps for FileInMerge<'_> {
    fn check(&self, merged: &str) -> Result<(), String> {
        let kept = self.fixes.keeps(self.path, self.sides, merged);
        if kept.is_err() {
            *self.lacking.lock().unwrap() = Some(merged.to_string());
        }
        kept
    }

    fn put_back(&self, merged: &str) -> Option<String> {
        self.fixes.put_back(self.path, self.sides, merged).ok()
    }
}

/// Whether the base settled what a fix's line is about: the words the fix
/// took out are mostly gone there too, and it didn't put in the same ones.
/// A line it only wrote another way, with the old value in it, isn't that.
fn base_decided(was: &[&str], ours: &[&str], base: &[&str]) -> bool {
    let words = |ls: &[&'_ str]| -> BTreeSet<String> {
        let all = ls.iter().flat_map(|l| tokens(l));
        all.map(str::to_string).collect()
    };
    let (was, ours, base) = (words(was), words(ours), words(base));
    let mut put_in = ours.difference(&was).peekable();
    if put_in.peek().is_some() && put_in.all(|t| base.contains(t)) {
        return false;
    }
    let took: BTreeSet<&String> = was.difference(&ours).collect();
    let about = if took.is_empty() {
        was.iter().collect()
    } else {
        took
    };
    let lost = about.iter().filter(|t| !base.contains(**t)).count();
    lost > 0 && lost * 2 >= about.len()
}

/// Drops what a client remembers of a branch's fixes: a merge changed it.
pub(crate) async fn look_again(github: &GitHubClient, owner: &str, repo: &str, branch: &str) {
    let mut all = github.green_fixes.lock().await;
    all.remove(&format!("{owner}/{repo}:{branch}"));
}

/// What the run says about files left out of a machine's work.
pub(crate) fn left_out_note(files: &[Patch]) -> String {
    let names: Vec<String> = files.iter().map(|(p, _)| format!("`{p}`")).collect();
    format!(
        "Kept the machine's work except its changes to {}: they took back a fix this pull \
         request's checks needed, or asked less of its test. A comment on the pull request \
         changes that.",
        names.join(", ")
    )
}
