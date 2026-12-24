//! The rounds on one pull request agree: a planned-work round never builds
//! again what a review took out, unless the ticket asks for it.
//!
//! The check before the pull request compares the branch with the plan. A
//! review round (CoderHelm's own review, or a person's review comments)
//! may take out something the plan put in. The next check then lists that
//! task as planned work not done, a planned-work round builds it again,
//! the review asks for it to be taken out again, and so on. One pull
//! request went build, take out, build, take out in four commits; seven of
//! the week's branches had the same back and forth.
//!
//! A senior engineer settles it once, by the ticket:
//!
//! - A planned item whose work a review commit on the pull request took out
//!   ([`taken_out`]) is not built again ([`Sorted::skipped`]), and the run
//!   says which commit took it out.
//! - When an acceptance criterion of the ticket asks for that item, the
//!   ticket wins: it is built, and the item carries the criterion, so the
//!   round's reply to the review says why it stays ([`Sorted::build`]).
//! - No later round undoes a review fix without saying why ([`undoes`]): a
//!   round whose change takes back what a review fix added, or puts back
//!   what one took out, lands only with a line `Undoes <sha>: <why>` in its
//!   account. Rounds once undid each other's commits on a pull request
//!   while the review raised the same finding again each time.
//! - A CI fix is settled the same way ([`fixes_checks`]): what the fix for
//!   the failing checks changed is not planned work left, and no later round
//!   takes it back without saying why. A planned-work round once put a
//!   plan's first reading back over the CI fix that had turned the
//!   pull request's own end-to-end test green, and the same test went red
//!   again. Once the checks passed with a CI fix, saying why is not enough
//!   either: only a person's comment or a later CI fix takes it back
//!   (`green_fix`). A CI fix is often one line (a class, an expected text), so the
//!   round that reverses all of a fix in a file is caught however short it
//!   is ([`undoes`]).

use std::collections::HashMap;

/// What a review commit removed that earlier commits on the pull request
/// had added, in one file.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TakenOut {
    pub path: String,
    /// The review commit.
    pub sha: String,
    /// The removed lines, trimmed.
    pub lines: Vec<String>,
    /// The review settled the file as a whole (it asked for less there, or
    /// a later round was refused for undoing its fix): any planned work in
    /// the file is the review's, whatever code it quotes.
    pub whole_file: bool,
    /// Taken out by the fix for the failing checks ([`fixes_checks`]), not
    /// a review.
    pub by_checks: bool,
}

/// Fewer removed lines than this in a file is a trim, not taking work out.
pub const MIN_LINES: usize = 3;

/// Whether a commit is CoderHelm answering a review: its own review's fix
/// round or a person's review comments (`round::round_message`).
pub fn answers_review(message: &str) -> bool {
    message
        .lines()
        .next()
        .is_some_and(|l| l.contains("Address the review"))
}

/// Whether a commit is CoderHelm's fix for the failing checks: a CI fix
/// round's one commit (`round::round_message`).
pub fn fixes_checks(message: &str) -> bool {
    message
        .lines()
        .next()
        .is_some_and(|l| l.contains("Fix the failing checks"))
}

/// Whether a commit is a fix later rounds keep: a review's
/// ([`answers_review`]) or the failing checks' ([`fixes_checks`]).
pub fn settled_fix(message: &str) -> bool {
    answers_review(message) || fixes_checks(message)
}

/// The lines a patch adds (`'+'`) or removes (`'-'`), trimmed, short ones
/// (a lone brace) left out.
fn patch_lines(patch: &str, sign: char) -> Vec<String> {
    patch
        .lines()
        .filter(|l| !l.starts_with("+++") && !l.starts_with("---"))
        .filter_map(|l| l.strip_prefix(sign))
        .map(str::trim)
        .filter(|l| l.len() > 3)
        .map(str::to_string)
        .collect()
}

/// What a review commit took out: `before` is the pull request's change up
/// to the commit's parent and `review` the commit, each `(path, patch)`. A
/// file counts when the commit removed at least [`MIN_LINES`] lines the
/// pull request had added there.
pub fn taken_out(
    before: &[(String, String)],
    review: &[(String, String)],
    sha: &str,
) -> Vec<TakenOut> {
    taken_out_at(before, review, sha, MIN_LINES, false)
}

/// What a fix for the failing checks took out ([`taken_out`]): a CI fix is
/// often one line, so any line it removed of the pull request's own counts.
pub fn taken_out_by_checks(
    before: &[(String, String)],
    fix: &[(String, String)],
    sha: &str,
) -> Vec<TakenOut> {
    taken_out_at(before, fix, sha, 1, true)
}

fn taken_out_at(
    before: &[(String, String)],
    review: &[(String, String)],
    sha: &str,
    min: usize,
    by_checks: bool,
) -> Vec<TakenOut> {
    let mut added: HashMap<&str, Vec<String>> = HashMap::new();
    for (path, patch) in before {
        added
            .entry(path.as_str())
            .or_default()
            .extend(patch_lines(patch, '+'));
    }
    let mut out = Vec::new();
    for (path, patch) in review {
        let Some(had) = added.get(path.as_str()) else {
            continue;
        };
        let mut pool = had.clone();
        let mut lines = Vec::new();
        for r in patch_lines(patch, '-') {
            if let Some(i) = pool.iter().position(|a| *a == r) {
                pool.swap_remove(i);
                lines.push(r);
            }
        }
        if lines.len() >= min {
            out.push(TakenOut {
                path: path.clone(),
                sha: sha.to_string(),
                lines,
                whole_file: false,
                by_checks,
            });
        }
    }
    out
}

/// The code an item quotes in backticks that is no file path: what the
/// item asks to add (`h-svh!`, `frameFitsWindow`).
fn quoted_code(item: &str) -> Vec<String> {
    item.split('`')
        .skip(1)
        .step_by(2)
        .map(str::trim)
        .filter(|q| q.len() >= 3 && super::stack::named_paths(q).is_empty())
        .map(|q| q.trim_matches(|c| c == '"' || c == '\'').to_string())
        .filter(|q| !q.is_empty())
        .collect()
}

/// The review take-out an item asks to build again: one in a file the item
/// names that removed what the item quotes (or, when it quotes no code,
/// any take-out in that file).
pub fn undone_by_review<'a>(item: &str, taken: &'a [TakenOut]) -> Option<&'a TakenOut> {
    let paths = super::stack::named_paths(item);
    let code = quoted_code(item);
    taken.iter().find(|t| {
        paths.contains(&t.path)
            && (t.whole_file
                || code.is_empty()
                || code.iter().any(|c| t.lines.iter().any(|l| l.contains(c))))
    })
}

/// The acceptance criterion an item serves: the one it shares the most
/// words with, at least two.
pub fn criterion_for<'a>(item: &str, criteria: &'a [String]) -> Option<&'a String> {
    let words = super::minimal_change::stems(item);
    criteria
        .iter()
        .map(|c| {
            let mut cw = super::minimal_change::stems(c);
            cw.sort();
            cw.dedup();
            (cw.iter().filter(|w| words.contains(w)).count(), c)
        })
        .filter(|(n, _)| *n >= 2)
        .max_by_key(|(n, _)| *n)
        .map(|(_, c)| c)
}

/// The planned items, sorted against what the reviews took out.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Sorted {
    /// Built by the next planned-work round. An item a review took out
    /// that a criterion asks for carries the criterion.
    pub build: Vec<String>,
    /// Not built again, with the commit that took it out (for the run's
    /// note).
    pub skipped: Vec<(String, String)>,
}

/// The line added to an item the ticket keeps over a review's take-out.
pub fn kept_line(sha: &str, criterion: &str) -> String {
    format!(
        "(A review took this out {}; the ticket's acceptance criterion \"{}\" asks for it, so it stays. Say so in the reply to that review finding.)",
        by_review(sha),
        common::truncate_str(criterion.trim(), 160)
    )
}

/// The line added to an item whose code the fix for the failing checks
/// changed, when a criterion still asks for the item: it is built so the
/// checks stay green, never by putting back what that fix replaced.
pub fn checks_kept_line(sha: &str, criterion: &str) -> String {
    let short = common::truncate_str(sha, 7);
    format!(
        "(The fix for the failing checks in {short} changed this, and CI passed with it; the ticket's acceptance criterion \"{}\" still asks for it. Keep that fix: meet the criterion without putting back what {short} replaced.)",
        common::truncate_str(criterion.trim(), 160)
    )
}

/// The line an item a take-out matched carries when a criterion keeps it.
fn kept_for(t: &TakenOut, criterion: &str) -> String {
    if t.by_checks {
        checks_kept_line(&t.sha, criterion)
    } else {
        kept_line(&t.sha, criterion)
    }
}

/// Where an item not built again was taken out, for the note.
fn skipped_by(t: &TakenOut) -> String {
    if t.by_checks {
        format!(
            "by the fix for the failing checks in {}",
            common::truncate_str(&t.sha, 7)
        )
    } else {
        t.sha.clone()
    }
}

/// Sorts the items a planned-work round would build.
pub fn sort(items: &[String], taken: &[TakenOut], criteria: &[String]) -> Sorted {
    let mut out = Sorted::default();
    for item in items {
        match undone_by_review(item, taken) {
            None => out.build.push(item.clone()),
            Some(t) => match criterion_for(item, criteria) {
                Some(c) => out.build.push(format!("{item} {}", kept_for(t, c))),
                None => out.skipped.push((item.clone(), skipped_by(t))),
            },
        }
    }
    out
}

/// [`sort`] on the check's findings: planned work a review took out is
/// dropped (returned with its commit), and an item a criterion keeps
/// carries [`kept_line`]. Other findings pass as they are.
pub fn sort_findings(
    findings: Vec<super::proof::Finding>,
    taken: &[TakenOut],
    criteria: &[String],
) -> (Vec<super::proof::Finding>, Vec<(String, String)>) {
    if taken.is_empty() {
        return (findings, Vec::new());
    }
    let mut keep = Vec::new();
    let mut skipped = Vec::new();
    for mut f in findings {
        if f.point.trim() != "planned_work" {
            keep.push(f);
            continue;
        }
        let item = format!("{} {}", f.detail, f.settle);
        match undone_by_review(&item, taken) {
            None => keep.push(f),
            Some(t) => match criterion_for(&item, criteria) {
                Some(c) => {
                    f.detail = format!("{} {}", f.detail.trim(), kept_for(t, c));
                    keep.push(f);
                }
                None => skipped.push((f.detail.clone(), skipped_by(t))),
            },
        }
    }
    (keep, skipped)
}

/// Who took an item out, for the run's note: the review commit
/// (`by the review in <short sha>`), or the words a take-out carries.
fn taken_by(sha: &str) -> String {
    if sha.contains(' ') {
        sha.to_string()
    } else {
        format!("by the review in {}", common::truncate_str(sha, 7))
    }
}

/// Where a take-out came from, for a note: `in <short sha>` for a review
/// commit, or the words of a review that settled a whole file.
fn by_review(sha: &str) -> String {
    if sha.contains(' ') {
        sha.to_string()
    } else {
        format!("in {}", common::truncate_str(sha, 7))
    }
}

/// What CoderHelm's own review settled as a whole file, from the findings
/// it raised (`Title (`path:line`)`): a finding that asks for less there (a
/// test out of proportion, a change wider than the ticket) decides that
/// file's size, so the plan's fuller version of it is not built again. A
/// review once cut a planned test down to one case; the planned-work check
/// asked for the plan's three cases again, the round that tried was refused
/// for undoing the review's fix, and the run stopped after two rounds with
/// no progress.
pub fn settled_by_review(findings: &[String]) -> Vec<TakenOut> {
    let mut out: Vec<TakenOut> = Vec::new();
    for f in findings {
        let Some((title, at)) = f.rsplit_once("(`") else {
            continue;
        };
        let title = title.trim();
        if !super::review_fix::scope::asks_for_less(title) {
            continue;
        }
        let at = at.trim_end().trim_end_matches(')').trim_end_matches('`');
        let path = at.split(':').next().unwrap_or(at).trim().to_string();
        if path.is_empty() || out.iter().any(|t| t.path == path) {
            continue;
        }
        out.push(TakenOut {
            path,
            sha: format!("by CoderHelm's review (\"{title}\")"),
            lines: Vec::new(),
            whole_file: true,
            by_checks: false,
        });
    }
    out
}

/// The files a round's landing was refused for undoing a review fix in
/// (`undo_refusal`'s words): the review settled them, so planned work in
/// them is not asked for again.
pub fn undone_files(refusal: &str) -> Vec<TakenOut> {
    let Some(at) = refusal.find(UNDO_MARK) else {
        return Vec::new();
    };
    let rest = &refusal[at + UNDO_MARK.len()..];
    let rest = rest.split(". Keep that fix").next().unwrap_or(rest);
    let mut out: Vec<TakenOut> = Vec::new();
    for part in rest.split("; ") {
        let mut ticks = part.split('`');
        let (Some(_), Some(path)) = (ticks.next(), ticks.next()) else {
            continue;
        };
        let sha = part
            .split(" in ")
            .nth(1)
            .and_then(|x| x.split_whitespace().next())
            .unwrap_or("")
            .to_string();
        if path.trim().is_empty() || out.iter().any(|t| t.path == path) {
            continue;
        }
        out.push(TakenOut {
            path: path.trim().to_string(),
            sha: if sha.is_empty() {
                "by an earlier review fix".to_string()
            } else {
                sha
            },
            lines: Vec::new(),
            whole_file: true,
            by_checks: false,
        });
    }
    out
}

/// The run's note for the items not built again.
pub fn skipped_note(skipped: &[(String, String)]) -> String {
    let list: Vec<String> = skipped
        .iter()
        .map(|(i, sha)| {
            format!(
                "- {} (taken out {})",
                common::truncate_str(i, 200),
                taken_by(sha)
            )
        })
        .collect();
    format!(
        "Not built again: a review or the fix for the failing checks took this planned work out, and no acceptance criterion asks for it:\n{}",
        list.join("\n")
    )
}

/// What the reviews on pull request `number` took out: each review commit
/// against the pull request's change up to its parent. Empty when GitHub
/// can't say (nothing is skipped then).
pub async fn read(
    github: &crate::clients::github::GitHubClient,
    owner: &str,
    repo: &str,
    number: u64,
    base_branch: &str,
) -> Vec<TakenOut> {
    let Ok(commits) = github.list_pr_commits(owner, repo, number).await else {
        return Vec::new();
    };
    let files_of = |v: &serde_json::Value| -> Vec<(String, String)> {
        v["files"]
            .as_array()
            .map(|fs| {
                fs.iter()
                    .map(|f| {
                        (
                            f["filename"].as_str().unwrap_or("").to_string(),
                            f["patch"].as_str().unwrap_or("").to_string(),
                        )
                    })
                    .collect()
            })
            .unwrap_or_default()
    };
    let mut out = Vec::new();
    for c in commits
        .iter()
        .filter(|c| settled_fix(c["commit"]["message"].as_str().unwrap_or("")))
    {
        let checks = fixes_checks(c["commit"]["message"].as_str().unwrap_or(""));
        let sha = c["sha"].as_str().unwrap_or("");
        let parent = c["parents"][0]["sha"].as_str().unwrap_or("");
        if sha.is_empty() || parent.is_empty() {
            continue;
        }
        let (Ok(before), Ok(own)) = (
            github.get_diff(owner, repo, base_branch, parent).await,
            github.commit_changes(owner, repo, sha).await,
        ) else {
            continue;
        };
        let own: Vec<(String, String)> = own.into_iter().map(|f| (f.path, f.patch)).collect();
        out.extend(if checks {
            taken_out_by_checks(&files_of(&before), &own, sha)
        } else {
            taken_out(&files_of(&before), &own, sha)
        });
    }
    out
}

/// What a round's change takes back of one review fix, in one file.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Undo {
    pub sha: String,
    pub path: String,
    pub lines: Vec<String>,
}

/// What `ours` (the round's change, `(path, patch)`) undoes of each review
/// or CI fix (`(sha, its files)`): lines it removes that the fix added, or
/// adds back that the fix removed, at least [`MIN_LINES`] in a file, or
/// every line the fix changed there (a one-line fix put back is undone).
pub fn undoes(fixes: &[(String, Vec<(String, String)>)], ours: &[(String, String)]) -> Vec<Undo> {
    let mut out = Vec::new();
    for (sha, files) in fixes {
        for (path, fix_patch) in files {
            let Some((_, our_patch)) = ours.iter().find(|(p, _)| p == path) else {
                continue;
            };
            let mut lines = Vec::new();
            let mut fix_lines = 0;
            for (fix_sign, our_sign) in [('+', '-'), ('-', '+')] {
                let mut pool = patch_lines(fix_patch, fix_sign);
                fix_lines += pool.len();
                for l in patch_lines(our_patch, our_sign) {
                    if let Some(i) = pool.iter().position(|x| *x == l) {
                        pool.swap_remove(i);
                        lines.push(l);
                    }
                }
            }
            let whole_fix = !lines.is_empty() && lines.len() == fix_lines;
            if lines.len() >= MIN_LINES || whole_fix {
                out.push(Undo {
                    sha: sha.clone(),
                    path: path.clone(),
                    lines,
                });
            }
        }
    }
    out
}

/// Whether a round's account says why it undoes the review fix `sha`: a
/// line `Undoes <sha>: <why>` (the short sha is enough) with a reason.
pub fn says_why(account: &str, sha: &str) -> bool {
    let short: String = sha.chars().take(7).collect();
    account.lines().any(|l| {
        let l = l.trim().trim_start_matches(['-', '*', ' ']);
        l.strip_prefix("Undoes ")
            .and_then(|rest| rest.split_once(':'))
            .is_some_and(|(who, why)| {
                !short.is_empty()
                    && who.trim().trim_matches('`').starts_with(&short)
                    && why.trim().len() >= 12
            })
    })
}

/// Whether what CI said (`said`, a failing check's error lines) names the
/// file `path`: a word of it is the path, or the end of it as a tool run in
/// a package folder prints it (`src/form.test.tsx(11,3)`), or an absolute
/// path to it.
pub fn named_by(said: &str, path: &str) -> bool {
    // GitHub prints its marker right against the path.
    said.replace("##[error]", " ")
        .replace("##[warning]", " ")
        .split(|c: char| {
            c.is_whitespace() || matches!(c, '`' | '"' | '\'' | '(' | ')' | ':' | ',' | ';')
        })
        .map(|w| w.trim_start_matches("./"))
        .filter(|w| w.contains('/'))
        .any(|w| w == path || path.ends_with(&format!("/{w}")) || w.ends_with(&format!("/{path}")))
}

/// The words every undo refusal carries.
pub const UNDO_MARK: &str = "it undoes an earlier review fix";

/// What a round is told when it would undo a review fix without saying why.
pub fn undo_refusal(undos: &[Undo]) -> String {
    let each: Vec<String> = undos
        .iter()
        .map(|u| {
            format!(
                "`{}` in {} ({} lines, e.g. `{}`)",
                u.path,
                common::truncate_str(&u.sha, 7),
                u.lines.len(),
                common::truncate_str(&u.lines[0], 80)
            )
        })
        .collect();
    format!(
        "{UNDO_MARK}: {}. Keep that fix and make this change another way, \
         or, only when the fix was wrong, say why on a line `Undoes <sha>: <why>` in your account",
        each.join("; ")
    )
}

/// The review fixes on pull request `number`, and its CI fixes when
/// `with_checks` ([`settled_fix`]), newest last: each one's own files and
/// patches (at most the last five). A CI fix round revises the CI fixes
/// before it freely (CI decides), so it asks without them.
pub async fn review_fixes(
    github: &crate::clients::github::GitHubClient,
    owner: &str,
    repo: &str,
    number: u64,
    with_checks: bool,
) -> Vec<(String, Vec<(String, String)>)> {
    let Ok(commits) = github.list_pr_commits(owner, repo, number).await else {
        return Vec::new();
    };
    let shas: Vec<String> = commits
        .iter()
        .filter(|c| {
            let m = c["commit"]["message"].as_str().unwrap_or("");
            if with_checks {
                settled_fix(m)
            } else {
                answers_review(m)
            }
        })
        .filter_map(|c| c["sha"].as_str().map(str::to_string))
        .collect();
    let mut out = Vec::new();
    for sha in shas.iter().rev().take(5).rev() {
        if let Ok(files) = github.commit_changes(owner, repo, sha).await {
            out.push((
                sha.clone(),
                files.into_iter().map(|f| (f.path, f.patch)).collect(),
            ));
        }
    }
    out
}

#[cfg(test)]
mod undo_tests {
    use super::*;

    #[test]
    fn a_file_ci_says_is_broken_is_read_from_its_error_lines() {
        let path = "apps/web/src/test/form-block.test.tsx";
        for said in [
            "##[error]src/test/form-block.test.tsx(11,3): error TS1117: An object literal",
            "/home/runner/work/shop/shop/apps/web/src/test/form-block.test.tsx",
            "FAIL ./apps/web/src/test/form-block.test.tsx > renders",
            "##[error]./src/test/form-block.test.tsx:11:3 no-dupe-keys",
        ] {
            assert!(named_by(said, path), "{said}");
        }
        for said in [
            "",
            "src/test/other-form-block.test.tsx(1,1): error",
            "form-block.test.tsx failed",
            "##[error]app/[id]/page.tsx(4,1): error",
            "web#check-types: ERROR command exited (2)",
        ] {
            assert!(!named_by(said, path), "{said}");
        }
    }

    #[test]
    fn a_round_that_takes_back_a_review_fix_must_say_why() {
        let fix = vec![(
            "a7185a8aaaa".to_string(),
            vec![(
                "src/drawer.tsx".to_string(),
                "@@\n-document.addEventListener('visibilitychange', onHide);\n-return () => off();\n-const gone = true;\n+window.addEventListener('visibilitychange', onHide, true);\n+return () => offCapture();\n+const gone = isHidden();\n".to_string(),
            )],
        )];
        let ours = vec![(
            "src/drawer.tsx".to_string(),
            "@@\n-window.addEventListener('visibilitychange', onHide, true);\n-return () => offCapture();\n-const gone = isHidden();\n+document.addEventListener('visibilitychange', onHide);\n+return () => off();\n+const gone = true;\n".to_string(),
        )];
        let u = undoes(&fix, &ours);
        assert_eq!(u.len(), 1);
        assert_eq!(u[0].lines.len(), 6);
        assert!(undo_refusal(&u).contains("Undoes <sha>"));
        assert!(!says_why("I moved the listener back.", "a7185a8aaaa"));
        assert!(says_why(
            "- Undoes a7185a8: the capture listener fires after the page is frozen, so the ticket's document listener is right",
            "a7185a8aaaa"
        ));
        // A change elsewhere undoes nothing.
        let other = vec![("src/other.tsx".to_string(), ours[0].1.clone())];
        assert!(undoes(&fix, &other).is_empty());
    }

    /// The review asked for a smaller test: the plan's fuller test in that
    /// file is not asked for again, whatever code the check quotes.
    #[test]
    fn a_review_that_asked_for_less_settles_the_file() {
        let taken = settled_by_review(&[
            "A test out of proportion to the change (`e2e/theme.spec.ts:1`)".to_string(),
            "A missing null check (`src/page.tsx:12`)".to_string(),
        ]);
        assert_eq!(taken.len(), 1);
        assert_eq!(taken[0].path, "e2e/theme.spec.ts");
        let item = "The task for e2e/theme.spec.ts is only partly done: not Test 2 \
                    (`?theme=dark` turns on Dark)";
        let sorted = sort(
            &[item.to_string(), "`src/page.tsx` is not written".into()],
            &taken,
            &[],
        );
        assert_eq!(sorted.skipped.len(), 1);
        assert_eq!(
            sorted.build,
            vec!["`src/page.tsx` is not written".to_string()]
        );
        assert!(skipped_note(&sorted.skipped).contains("by CoderHelm's review"));
    }
}
