//! How much of a pull request a push needs reviewed, and what a re-review is
//! told about the commits since the previous one.
//!
//! Every review judges the whole pull request: its merge-base diff with the
//! base branch (base...head), every file, every commit, against its stated
//! purpose and its ticket. A re-review once read only the hunks changed
//! since CoderHelm's previous review: its overview described only the newest
//! commit, its findings sat only on the newest lines, and an approval could
//! rest on the newest commits alone. Now what changed since the previous
//! review is a highlight ([`since_last_review_section`]), never the scope.
//!
//! A push that leaves the pull request's own change as it was reviewed in
//! full (merges of the base branch, a rebase onto it), or after an approval
//! changes no code or data (docs, comments, whitespace), isn't reviewed
//! again: that full review's verdict is carried (`review_pr::carry_approval`).
//! What keeps a re-review's cost down is not a narrower scope but reuse: a
//! part of a review read in parts whose files are byte for byte the ones an
//! earlier review of the pull request read is not read again
//! (`common::review_parts::Checkpoint::reuse_unchanged`).
//!
//! A push after a review that did not approve is re-reviewed incrementally
//! ([`incremental_scope`]): the files whose own change moved since that
//! review, and the files CoderHelm's open findings sit on, each still read
//! as its whole base...head change, with the earlier findings carried in to
//! be checked at the new head. Such a review may ask for changes; it never
//! approves. When it would, the whole pull request is reviewed in full in
//! the same job ([`widen_to_full`]), so an approval, the gate to merging,
//! always rests on a full review that checks effects across files.
//!
//! What a pull request changes is always its merge-base diff with the base
//! branch, never the diff from a commit CoderHelm reviewed. A pull request
//! once had the base branch merged in after an approval; the diff from the
//! approved commit then carried another pull request's file (already on the
//! base branch, not in this one's change), and the review called it an
//! unrelated change. The files named as changed since the previous review
//! are only those whose own change moved ([`own_files_moved`]), and a
//! finding that calls a file the pull request doesn't change unrelated or
//! out of scope is dropped ([`drop_outside_claims`]).

use serde_json::Value;

use super::review_sweep::ReviewRecord;

/// The webhook trigger of a review started by a push.
pub const TRIGGER_PUSH: &str = "synchronize";

/// The commit CoderHelm approved in its latest review, when a push moved
/// the head past it. The push is still reviewed in full; this commit decides
/// only whether the approval can be carried unreviewed (nothing but docs,
/// comments or whitespace changed, or only the base branch came in) and what
/// the "Since the last review" highlight names. `None`: not a push, a
/// person's question, no earlier review, or the latest review didn't approve.
pub fn approved_base(
    trigger: &str,
    is_question: bool,
    records_newest_first: &[ReviewRecord],
    head: &str,
) -> Option<String> {
    if trigger != TRIGGER_PUSH || is_question {
        return None;
    }
    let latest = records_newest_first
        .iter()
        .find(|r| r.is_review() && !r.failed())?;
    (latest.verdict == "APPROVE" && !latest.head_sha.is_empty() && latest.head_sha != head)
        .then(|| latest.head_sha.clone())
}

/// The commit of CoderHelm's latest review of an earlier commit when that
/// review did not approve (it asked for changes, or left questions). The
/// push is still reviewed in full; this commit decides only whether the
/// verdict can be carried (only the base branch came in) and what the
/// "Since the last review" highlight names. `None` for anything but a push,
/// a person's question, a forced full review, the same head, or no earlier
/// review. An approved latest review is [`approved_base`]'s.
pub fn reviewed_base(
    trigger: &str,
    is_question: bool,
    full_review: bool,
    records_newest_first: &[ReviewRecord],
    head: &str,
) -> Option<String> {
    if trigger != TRIGGER_PUSH || is_question || full_review {
        return None;
    }
    let latest = records_newest_first
        .iter()
        .find(|r| r.is_review() && !r.failed())?;
    (latest.verdict != "APPROVE" && !latest.head_sha.is_empty() && latest.head_sha != head)
        .then(|| latest.head_sha.clone())
}

/// What changed since CoderHelm's previous review of an earlier commit.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SinceLastReview {
    /// The commit that review read.
    pub reviewed: String,
    /// That review approved.
    pub approved: bool,
    /// The files whose own change moved since ([`own_files_moved`]).
    pub moved: Vec<String>,
    /// Every commit since only brings in the base branch.
    pub only_base: bool,
}

/// The words every re-review is held to, whatever changed since.
pub const WHOLE_PR_PASS: &str = "This is a highlight, never the scope. Review the WHOLE pull \
     request again: every file in the diff below, every commit, against its title, its \
     description and its ticket, exactly as a first review would. Write the overview for the \
     whole pull request, never only for these commits. Check every earlier finding against the \
     code at this head: one still true stays open, one the code now fixes is reported fixed. \
     The verdict is on the whole pull request: never approve on the strength of the newest \
     commits alone.";

/// The "Since the last review" section a re-review's prompt carries: which
/// files moved since the commit CoderHelm reviewed, as a highlight, and
/// [`WHOLE_PR_PASS`]. Empty for a first review.
pub fn since_last_review_section(since: Option<&SinceLastReview>) -> String {
    let Some(s) = since else {
        return String::new();
    };
    let short = &s.reviewed[..s.reviewed.len().min(7)];
    let verdict = if s.approved {
        "approved it"
    } else {
        "did not approve it"
    };
    let what = if s.only_base {
        "Every commit since only brings in the base branch: the pull request's own change is \
         the one reviewed then."
            .to_string()
    } else if s.moved.is_empty() {
        "The pull request's own change moved since then; the files are in the diff below."
            .to_string()
    } else {
        let shown = 30;
        let mut list: Vec<String> = s
            .moved
            .iter()
            .take(shown)
            .map(|f| format!("`{f}`"))
            .collect();
        if s.moved.len() > shown {
            list.push(format!("and {} more", s.moved.len() - shown));
        }
        format!(
            "Since then the pull request's own change moved in: {}.",
            list.join(", ")
        )
    };
    format!(
        "\n## Since the last review\nCoderHelm reviewed `{short}` earlier and {verdict}. {what} \
         {WHOLE_PR_PASS}\n"
    )
}

/// The files an incremental re-review reads: `None` (a full review) for
/// anything but a push after a review that didn't approve and moved some of
/// the pull request's own change, a person's question, or a forced full
/// review. Else the moved files and the changed files the open findings
/// sit on (`finding_paths`), in the order of `changed` (the PR's files).
pub fn incremental_scope(
    trigger: &str,
    is_question: bool,
    full_review: bool,
    since: Option<&SinceLastReview>,
    finding_paths: &[String],
    changed: &[String],
) -> Option<Vec<String>> {
    if trigger != TRIGGER_PUSH || is_question || full_review {
        return None;
    }
    let s = since.filter(|s| !s.approved && !s.only_base && !s.moved.is_empty())?;
    let scope: Vec<String> = changed
        .iter()
        .filter(|f| s.moved.contains(f) || finding_paths.contains(f))
        .cloned()
        .collect();
    (!scope.is_empty() && scope.len() < changed.len()).then_some(scope)
}

/// The words an incremental re-review is held to.
pub const INCREMENTAL_PASS: &str = "This review reads only these files: each one's whole change \
     in the pull request is in the diff below. Check every earlier finding against the code at \
     this head: one still true stays open, one the code now fixes is reported fixed. Raise a new \
     problem only on these files. If nothing here holds the merge, say so: the whole pull \
     request is then reviewed in full before any approval.";

/// The "Since the last review" section of an incremental re-review: which
/// files it reads and why, and [`INCREMENTAL_PASS`].
pub fn incremental_section(since: &SinceLastReview, scope: &[String]) -> String {
    let short = &since.reviewed[..since.reviewed.len().min(7)];
    let list: Vec<String> = scope.iter().take(30).map(|f| format!("`{f}`")).collect();
    let more = if scope.len() > 30 {
        format!(" and {} more", scope.len() - 30)
    } else {
        String::new()
    };
    format!(
        "\n## Since the last review\nCoderHelm reviewed `{short}` earlier and did not approve it. \
         This is an incremental re-review of the files changed since then and the files its open \
         findings sit on: {}{more}. {INCREMENTAL_PASS}\n",
        list.join(", ")
    )
}

/// An incremental re-review that would approve reviews the whole pull
/// request in full first: an approval always rests on a full review.
pub fn widen_to_full(incremental: bool, verdict: &str) -> bool {
    incremental && verdict == "APPROVE"
}

/// The full review an incremental one hands over to: the same head, the
/// whole pull request.
pub fn full_review_message(
    msg: &crate::models::ReviewMessage,
    head: &str,
) -> crate::models::ReviewMessage {
    let mut next = msg.clone();
    if !head.is_empty() {
        next.head_sha = head.to_string();
    }
    next.full_review = true;
    next.dedup_key = format!("full#{}", msg.dedup_key);
    next.review_checkpoint = None;
    next.wait_secs = 0;
    next
}

/// The pull request's commits, oldest first, one headline each, from its
/// base...head compare: what the overview describes together.
pub fn commits_section(compare: &Value) -> String {
    let Some(commits) = compare["commits"].as_array().filter(|c| !c.is_empty()) else {
        return String::new();
    };
    let shown = 40;
    let mut s = String::from(
        "\n## The pull request's commits (oldest first)\nThe overview says what all of them do \
         together, as one change; it never narrates only the newest one.\n",
    );
    for c in commits.iter().take(shown) {
        let sha = c["sha"].as_str().unwrap_or("");
        let headline = c["commit"]["message"]
            .as_str()
            .unwrap_or("")
            .lines()
            .next()
            .unwrap_or("")
            .trim();
        s.push_str(&format!(
            "- `{}` {}\n",
            &sha[..sha.len().min(7)],
            common::truncate_str(headline, 120)
        ));
    }
    if commits.len() > shown {
        s.push_str(&format!("- and {} more\n", commits.len() - shown));
    }
    s
}

/// CoderHelm's own PR, a push made by CoderHelm, while the run that owns
/// the PR is still in its own review and fix loop (`running` or
/// `awaiting_ci`): the run asks the PR reviewer for its verdict itself once
/// CI is green (`review_pr::review_for_run`), and a run that ends without
/// it hands the PR over for review ([`HANDOFF_TRIGGER`]). Reviewing each of
/// its intermediate pushes as well paid twice for the same code. A person's
/// push, or a run that has ended, is reviewed as always.
pub fn own_loop_holds_push(
    trigger: &str,
    self_authored: bool,
    head_by_coderhelm: bool,
    run_status: Option<&str>,
) -> bool {
    trigger == TRIGGER_PUSH
        && self_authored
        && head_by_coderhelm
        && matches!(
            run_status,
            Some(common::run_status::RUNNING) | Some(common::run_status::AWAITING_CI)
        )
}

/// The trigger of the review a run asks for when it hands its PR over
/// without the PR reviewer's verdict on the last head.
pub const HANDOFF_TRIGGER: &str = "handoff";

/// The author login of `head` in a PR's commit list (oldest first), when the
/// list holds it.
pub fn head_commit_login<'a>(commits: &'a [Value], head: &str) -> Option<&'a str> {
    commits
        .iter()
        .rev()
        .find(|c| c["sha"].as_str() == Some(head))
        .map(|c| {
            c["author"]["login"]
                .as_str()
                .or_else(|| c["committer"]["login"].as_str())
                .unwrap_or("")
        })
}

/// The approved commit is an ancestor of the head (the compare is `ahead`).
/// After a force-push or rebase it isn't, and the diff since it means
/// nothing: review the whole PR.
pub fn builds_on(since: &Value) -> bool {
    since["status"].as_str() == Some("ahead")
}

/// Whether the diff `since` changes code or data. Prose docs never do; a
/// lockfile always does; any other file does unless every changed line is a
/// comment or whitespace in its language. A file whose patch GitHub didn't
/// send (binary, too large), or that was added, removed or renamed, counts as
/// a change.
pub fn touches_code(since: &Value) -> bool {
    match since["files"].as_array() {
        Some(files) => files.iter().any(file_touches_code),
        None => true,
    }
}

/// Paths that changed code or data in `since`, for the log.
#[cfg(test)]
pub fn code_files(since: &Value) -> Vec<String> {
    since["files"]
        .as_array()
        .map(|files| {
            files
                .iter()
                .filter(|f| file_touches_code(f))
                .filter_map(|f| f["filename"].as_str().map(str::to_string))
                .collect()
        })
        .unwrap_or_default()
}

/// The most files GitHub lists in one compare.
const COMPARE_FILES_MAX: usize = 300;

/// Whether the PR's own change (its base...head compare) is the same at two
/// heads: the same files, each with the same status and the same added and
/// removed lines. After pushes that only merge the base branch in (work
/// already merged there), the PR's change is the one approved even though
/// the commits since the approval change code. Line numbers and context
/// lines may move with the base and don't count. A file whose patch GitHub
/// didn't send (an image, a large lockfile) is the same only when its
/// content is: the same blob. A compare without its file list, or with as
/// many files as GitHub lists at most (the rest is cut off), is never the
/// same.
pub fn same_own_change(at_approval: &Value, now: &Value) -> bool {
    fn changes(compare: &Value) -> Option<Vec<(String, String, Vec<String>)>> {
        let files = compare["files"].as_array()?;
        if files.len() >= COMPARE_FILES_MAX {
            return None;
        }
        let mut out = Vec::new();
        for f in files {
            let (name, status, lines) = own_file_change(f);
            let blob = || {
                f["sha"]
                    .as_str()
                    .filter(|s| !s.is_empty())
                    .map(|s| vec![format!("blob {s}")])
            };
            let lines = lines.or_else(blob);
            out.push((name?, status, lines?));
        }
        out.sort();
        Some(out)
    }
    match (changes(at_approval), changes(now)) {
        (Some(a), Some(b)) => !a.is_empty() && a == b,
        _ => false,
    }
}

/// One file of a merge-base compare: its path, status and added and
/// removed lines (`None` when GitHub sent no patch).
fn own_file_change(f: &Value) -> (Option<String>, String, Option<Vec<String>>) {
    let lines = f["patch"].as_str().map(|patch| {
        patch
            .lines()
            .filter(|l| l.starts_with('+') || l.starts_with('-'))
            .map(str::to_string)
            .collect()
    });
    (
        f["filename"].as_str().map(str::to_string),
        f["status"].as_str().unwrap_or("").to_string(),
        lines,
    )
}

/// The paths a compare lists.
pub fn compare_paths(compare: &Value) -> Vec<String> {
    compare["files"]
        .as_array()
        .map(|a| {
            a.iter()
                .filter_map(|f| f["filename"].as_str().map(str::to_string))
                .collect()
        })
        .unwrap_or_default()
}

/// The files of the pull request's own change now (its merge-base compare,
/// `now`) whose change differs from the one at an earlier reviewed commit
/// (`at_review`, that commit's merge-base compare): new to the pull
/// request, or with other added or removed lines. A file only the base
/// branch changed in between is in neither compare, so it is never here. A
/// file whose patch GitHub didn't send counts as moved.
pub fn own_files_moved(at_review: &Value, now: &Value) -> Vec<String> {
    let before: Vec<(Option<String>, String, Option<Vec<String>>)> = at_review["files"]
        .as_array()
        .map(|a| a.iter().map(own_file_change).collect())
        .unwrap_or_default();
    let mut out = Vec::new();
    for f in now["files"].as_array().into_iter().flatten() {
        let (Some(name), status, lines) = own_file_change(f) else {
            continue;
        };
        let same = lines.is_some()
            && before.iter().any(|(n, s, l)| {
                n.as_deref() == Some(name.as_str()) && *s == status && *l == lines
            });
        if !same {
            out.push(name);
        }
    }
    out
}

/// Words that say a file's change doesn't belong in the pull request.
const OUTSIDE_WORDS: &[&str] = &[
    "unrelated",
    "out of scope",
    "outside the scope",
    "outside this ticket",
    "not part of this",
    "doesn't belong",
    "does not belong",
    "not related to",
    "another pull request",
    "another pr",
    "scope creep",
    "drive-by",
    "revert this file",
    "revert the change to",
];

/// Drops the findings on a file the pull request doesn't change (`pr_files`,
/// its merge-base compare's paths) that call the file's change unrelated,
/// out of scope or another pull request's: there is no such change in this
/// one. A finding about a file outside the diff that the change breaks (a
/// caller, a config) is kept. Returns the dropped findings' titles.
pub fn drop_outside_claims(
    findings: &mut Vec<super::review_agent::Finding>,
    pr_files: &[String],
) -> Vec<String> {
    let mut dropped = Vec::new();
    findings.retain(|f| {
        let holds = holds_on_diff(f, pr_files);
        if !holds {
            dropped.push(format!("{} ({})", f.title, f.file));
        }
        holds
    });
    dropped
}

/// Whether a finding still holds against a pull request's merge-base diff
/// at a head (`pr_files`, [`compare_paths`] of its base...head compare):
/// false for one that calls a file the pull request doesn't change
/// unrelated, out of scope or another pull request's. Pure, so the thread
/// cleanup can ask it of an earlier finding at a later head.
pub fn holds_on_diff(f: &super::review_agent::Finding, pr_files: &[String]) -> bool {
    let file = f.file.trim().trim_start_matches("./");
    if file.is_empty() || pr_files.iter().any(|p| p == file) {
        return true;
    }
    let text = format!("{} {}", f.title, f.body).to_ascii_lowercase();
    !(OUTSIDE_WORDS.iter().any(|w| text.contains(w)) || f.category.eq_ignore_ascii_case("scope"))
}

fn file_touches_code(f: &Value) -> bool {
    let name = f["filename"].as_str().unwrap_or("");
    if name.is_empty() || is_lockfile(name) {
        return true;
    }
    let previous = f["previous_filename"].as_str().unwrap_or(name);
    if is_doc(name) && is_doc(previous) {
        return false;
    }
    if f["status"].as_str() != Some("modified") {
        return true;
    }
    match f["patch"].as_str() {
        Some(patch) => patch_changes_code(patch, comment_style(name)),
        None => true,
    }
}

/// Files that hold dependency versions: their change is a change in what runs.
fn is_lockfile(path: &str) -> bool {
    const LOCKFILES: &[&str] = &[
        "Cargo.lock",
        "package-lock.json",
        "npm-shrinkwrap.json",
        "yarn.lock",
        "pnpm-lock.yaml",
        "bun.lockb",
        "poetry.lock",
        "Pipfile.lock",
        "uv.lock",
        "Gemfile.lock",
        "composer.lock",
        "go.sum",
        "flake.lock",
    ];
    LOCKFILES.contains(&basename(path))
}

/// Prose a person reads. Files that steer tools or agents (anything under
/// `.github/` or `.claude/`, `AGENTS.md`, `CLAUDE.md`) are not prose here.
fn is_doc(path: &str) -> bool {
    const DOC_EXTENSIONS: &[&str] = &["md", "mdx", "markdown", "rst", "adoc"];
    const DOC_NAMES: &[&str] = &["LICENSE", "NOTICE", "AUTHORS", "CHANGELOG"];
    const STEERING: &[&str] = &["AGENTS.md", "CLAUDE.md"];
    if path.starts_with(".github/")
        || path.starts_with(".claude/")
        || path.contains("/.claude/")
        || STEERING.contains(&basename(path))
    {
        return false;
    }
    DOC_NAMES.contains(&basename(path))
        || DOC_EXTENSIONS.contains(&extension(path).to_ascii_lowercase().as_str())
}

fn basename(path: &str) -> &str {
    path.rsplit('/').next().unwrap_or(path)
}

fn extension(path: &str) -> &str {
    let base = basename(path);
    match base.rsplit_once('.') {
        Some((stem, ext)) if !stem.is_empty() => ext,
        _ => "",
    }
}

/// How a language writes a whole-line comment.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CommentStyle {
    /// `// …` and a one-line `/* … */`.
    Slashes,
    /// `# …`.
    Hash,
    /// `-- …`.
    Dashes,
    /// A one-line `<!-- … -->`.
    Markup,
}

fn comment_style(path: &str) -> Option<CommentStyle> {
    let ext = extension(path).to_ascii_lowercase();
    let style = match ext.as_str() {
        "rs" | "ts" | "tsx" | "js" | "jsx" | "mjs" | "cjs" | "go" | "java" | "kt" | "kts"
        | "swift" | "c" | "h" | "cc" | "cpp" | "hpp" | "cs" | "scala" | "dart" | "php"
        | "groovy" | "proto" => CommentStyle::Slashes,
        "py" | "rb" | "sh" | "bash" | "zsh" | "yaml" | "yml" | "toml" | "r" | "pl" | "ex"
        | "exs" | "tf" | "hcl" => CommentStyle::Hash,
        "sql" | "lua" | "hs" => CommentStyle::Dashes,
        "html" | "htm" | "xml" | "vue" | "svelte" => CommentStyle::Markup,
        _ if basename(path) == "Dockerfile" => CommentStyle::Hash,
        _ => return None,
    };
    Some(style)
}

fn is_comment(line: &str, style: Option<CommentStyle>) -> bool {
    let one_block = |open: &str, close: &str| {
        line.len() >= open.len() + close.len()
            && line.starts_with(open)
            && line.ends_with(close)
            && !line[open.len()..line.len() - close.len()].contains(close)
    };
    match style {
        Some(CommentStyle::Slashes) => line.starts_with("//") || one_block("/*", "*/"),
        Some(CommentStyle::Hash) => line.starts_with('#'),
        Some(CommentStyle::Dashes) => line.starts_with("--"),
        Some(CommentStyle::Markup) => one_block("<!--", "-->"),
        None => false,
    }
}

/// Whether a unified-diff patch changes anything but comments and
/// whitespace: the removed and the added lines, with comment lines dropped
/// and all whitespace taken out, must read the same.
fn patch_changes_code(patch: &str, style: Option<CommentStyle>) -> bool {
    let mut removed = String::new();
    let mut added = String::new();
    for line in patch.lines() {
        let (side, text) = if let Some(t) = line.strip_prefix('+') {
            (&mut added, t)
        } else if let Some(t) = line.strip_prefix('-') {
            (&mut removed, t)
        } else {
            continue;
        };
        let t = text.trim();
        if t.is_empty() || is_comment(t, style) {
            continue;
        }
        side.extend(t.chars().filter(|c| !c.is_whitespace()));
    }
    removed != added
}

#[cfg(test)]
mod tests {
    fn since_review(approved: bool, moved: &[&str]) -> SinceLastReview {
        SinceLastReview {
            reviewed: "1f2e3d4c5b6a7980".into(),
            approved,
            moved: moved.iter().map(|m| m.to_string()).collect(),
            only_base: false,
        }
    }

    #[test]
    fn a_push_after_changes_were_asked_reads_what_moved_and_what_findings_cite() {
        let changed: Vec<String> = ["api/cart.ts", "api/tax.ts", "web/Cart.tsx", "docs/cart.md"]
            .iter()
            .map(|s| s.to_string())
            .collect();
        let s = since_review(false, &["web/Cart.tsx"]);
        let cited = vec!["api/tax.ts".to_string()];
        assert_eq!(
            incremental_scope(TRIGGER_PUSH, false, false, Some(&s), &cited, &changed),
            Some(vec!["api/tax.ts".to_string(), "web/Cart.tsx".to_string()])
        );
        // After an approval, a question, a forced full review, another
        // trigger, nothing moved, or everything moved: a full review.
        let a = since_review(true, &["web/Cart.tsx"]);
        assert_eq!(
            incremental_scope(TRIGGER_PUSH, false, false, Some(&a), &cited, &changed),
            None
        );
        assert_eq!(
            incremental_scope(TRIGGER_PUSH, true, false, Some(&s), &cited, &changed),
            None
        );
        assert_eq!(
            incremental_scope(TRIGGER_PUSH, false, true, Some(&s), &cited, &changed),
            None
        );
        assert_eq!(
            incremental_scope("labeled", false, false, Some(&s), &cited, &changed),
            None
        );
        assert_eq!(
            incremental_scope(TRIGGER_PUSH, false, false, None, &cited, &changed),
            None
        );
        let all = since_review(
            false,
            &["api/cart.ts", "api/tax.ts", "web/Cart.tsx", "docs/cart.md"],
        );
        assert_eq!(
            incremental_scope(TRIGGER_PUSH, false, false, Some(&all), &[], &changed),
            None
        );
    }

    #[test]
    fn an_incremental_review_carries_the_findings_and_never_approves_alone() {
        let s = since_review(false, &["web/Cart.tsx"]);
        let sec = incremental_section(&s, &["web/Cart.tsx".to_string()]);
        assert!(sec.contains("`1f2e3d4`") && sec.contains("`web/Cart.tsx`"));
        assert!(sec.contains("Check every earlier finding"));
        assert!(sec.contains("reviewed in full before any approval"));
        assert!(widen_to_full(true, "APPROVE"));
        assert!(!widen_to_full(true, "REQUEST_CHANGES"));
        assert!(!widen_to_full(false, "APPROVE"));
        let msg = crate::models::ReviewMessage {
            trigger: TRIGGER_PUSH.into(),
            dedup_key: "head#abc".into(),
            ..Default::default()
        };
        let full = full_review_message(&msg, "abc");
        assert!(full.full_review);
        assert_eq!(full.head_sha, "abc");
        assert_eq!(full.dedup_key, "full#head#abc");
        // The full review is never incremental again.
        assert_eq!(
            incremental_scope(
                &full.trigger,
                false,
                full.full_review,
                Some(&s),
                &[],
                &["web/Cart.tsx".into(), "x".into()]
            ),
            None
        );
    }

    use super::*;
    use serde_json::json;

    fn record(verdict: &str, posted_as: &str, head: &str) -> ReviewRecord {
        ReviewRecord {
            verdict: verdict.into(),
            posted_as: posted_as.into(),
            head_sha: head.into(),
            created_at: String::new(),
            body: "Looks good.".into(),
            fingerprint: None,
            holding: Vec::new(),
            posted_body: String::new(),
            reviewer_build: crate::passes::review_build::REVIEWER_BUILD.into(),
        }
    }

    fn file(name: &str, status: &str, patch: Option<&str>) -> Value {
        let mut f = json!({"filename": name, "status": status});
        if let Some(p) = patch {
            f["patch"] = json!(p);
        }
        f
    }

    fn since(files: Vec<Value>) -> Value {
        json!({"status": "ahead", "files": files})
    }

    #[test]
    fn a_push_after_an_approval_is_reviewed_from_the_approved_commit() {
        let approved = [record("APPROVE", "APPROVE", "aaa")];
        assert_eq!(
            approved_base(TRIGGER_PUSH, false, &approved, "bbb"),
            Some("aaa".into())
        );
        // CoderHelm's own PR records its approval as a COMMENT on GitHub.
        let own = [record("APPROVE", "COMMENT", "aaa")];
        assert_eq!(
            approved_base(TRIGGER_PUSH, false, &own, "bbb"),
            Some("aaa".into())
        );
        // The same commit, a question, or another trigger: a full review.
        assert_eq!(approved_base(TRIGGER_PUSH, false, &approved, "aaa"), None);
        assert_eq!(approved_base(TRIGGER_PUSH, true, &approved, "bbb"), None);
        assert_eq!(approved_base("rerequest", false, &approved, "bbb"), None);
        assert_eq!(approved_base(TRIGGER_PUSH, false, &[], "bbb"), None);
    }

    #[test]
    fn a_push_after_a_change_request_or_questions_gets_a_full_review() {
        let requested = [
            record("REQUEST_CHANGES", "REQUEST_CHANGES", "ccc"),
            record("APPROVE", "APPROVE", "aaa"),
        ];
        assert_eq!(approved_base(TRIGGER_PUSH, false, &requested, "ddd"), None);
        // A COMMENT (questions, or facts left unconfirmed) after an approval
        // is the latest word: the push is reviewed in full.
        let questions = [
            record("COMMENT", "COMMENT", "ccc"),
            record("APPROVE", "APPROVE", "aaa"),
        ];
        assert_eq!(approved_base(TRIGGER_PUSH, false, &questions, "ddd"), None);
        // An answer to a question isn't a review; an old error review isn't a
        // verdict on the code.
        let mut failed = record("REQUEST_CHANGES", "REQUEST_CHANGES", "ccc");
        failed.body = format!(
            "{} the service failed",
            crate::passes::review_sweep::LEGACY_FAILED_PREFIX
        );
        let skipped_over = [
            record("QUESTION", "COMMENT", "eee"),
            failed,
            record("APPROVE", "APPROVE", "aaa"),
        ];
        assert_eq!(
            approved_base(TRIGGER_PUSH, false, &skipped_over, "fff"),
            Some("aaa".into())
        );
    }

    #[test]
    fn a_rebased_branch_is_reviewed_in_full() {
        assert!(builds_on(&json!({"status": "ahead"})));
        assert!(!builds_on(&json!({"status": "diverged"})));
        assert!(!builds_on(&json!({})));
    }

    #[test]
    fn docs_comments_and_whitespace_are_not_code() {
        let docs = since(vec![
            file(
                "README.md",
                "modified",
                Some("@@ -1 +1 @@\n-Old\n+New words"),
            ),
            file("docs/guide.rst", "added", None),
        ]);
        assert!(!touches_code(&docs));
        let comments = since(vec![
            file(
                "src/sync.rs",
                "modified",
                Some("@@ -3,3 +3,4 @@\n fn sync() {\n-    // old note\n+    // Clearer note\n+    /* and another */\n     run();"),
            ),
            file(
                "app/jobs.py",
                "modified",
                Some("@@ -1,2 +1,2 @@\n-# reads the vendor's orders\n+# Reads the vendor's order lines\n import x"),
            ),
        ]);
        assert!(!touches_code(&comments), "{:?}", code_files(&comments));
        let formatting = since(vec![file(
            "web/app.ts",
            "modified",
            Some("@@ -1,2 +1,3 @@\n-const a = f(x,y);\n+const a = f(\n+  x, y);"),
        )]);
        assert!(!touches_code(&formatting));
        assert!(!touches_code(&since(vec![])));
    }

    #[test]
    fn code_data_lockfiles_and_unknowns_are_code() {
        let code = since(vec![
            file("README.md", "modified", Some("@@\n-a\n+b")),
            file(
                "src/sync.rs",
                "modified",
                Some("@@\n-    run(1);\n+    run(2);"),
            ),
        ]);
        assert!(touches_code(&code));
        assert_eq!(code_files(&code), vec!["src/sync.rs".to_string()]);
        // A trailing comment changed on a code line is still a code line.
        assert!(touches_code(&since(vec![file(
            "src/a.rs",
            "modified",
            Some("@@\n-let x = 1; // a\n+let x = 1; // b"),
        )])));
        // Rust attributes and C preprocessor lines aren't `#` comments.
        assert!(touches_code(&since(vec![file(
            "src/a.rs",
            "modified",
            Some("@@\n-#[derive(Debug)]\n+#[derive(Debug, Clone)]"),
        )])));
        // A lockfile's formatting is a change in what gets installed.
        assert!(touches_code(&since(vec![file(
            "Cargo.lock",
            "modified",
            Some("@@\n-version = \"1\"\n+version  =  \"1\""),
        )])));
        // Data and config, a file with no patch, a new or renamed code file.
        assert!(touches_code(&since(vec![file(
            "config/prices.json",
            "modified",
            Some("@@\n-  \"fee\": 1\n+  \"fee\": 2"),
        )])));
        assert!(touches_code(&since(vec![file(
            "logo.png", "modified", None
        )])));
        assert!(touches_code(&since(vec![file(
            "src/new.rs",
            "added",
            None
        )])));
        let mut renamed = file("docs/old.md", "renamed", None);
        renamed["previous_filename"] = json!("src/old.rs");
        assert!(touches_code(&since(vec![renamed])));
        // Files that steer agents and CI are not prose.
        assert!(touches_code(&since(vec![file(
            "AGENTS.md",
            "modified",
            Some("@@\n-a\n+b")
        )])));
        assert!(touches_code(&since(vec![file(
            ".github/pull_request_template.md",
            "modified",
            Some("@@\n-a\n+b")
        )])));
        assert!(touches_code(&json!({"status": "ahead"})));
    }

    #[test]
    fn merging_the_base_branch_in_leaves_the_prs_own_change_as_approved() {
        // The PR's change when it was approved.
        let at_approval = since(vec![file(
            "src/orders.rs",
            "modified",
            Some("@@ -10,3 +10,3 @@ fn total()\n let a = 1;\n-let fee = 2;\n+let fee = 3;\n let b = 2;"),
        )]);
        // Two merges of the base branch later: other work moved the lines
        // and the context, the PR's own lines are the same.
        let after_merges = since(vec![file(
            "src/orders.rs",
            "modified",
            Some("@@ -42,3 +42,3 @@ fn total_with_tax()\n let a = 10;\n-let fee = 2;\n+let fee = 3;\n let c = 4;"),
        )]);
        assert!(same_own_change(&at_approval, &after_merges));
        // A conflict resolved differently, or one more file, is a new change.
        let resolved = since(vec![file(
            "src/orders.rs",
            "modified",
            Some("@@ -42,3 +42,3 @@\n-let fee = 2;\n+let fee = 4;"),
        )]);
        assert!(!same_own_change(&at_approval, &resolved));
        let mut more = after_merges.clone();
        more["files"].as_array_mut().unwrap().push(file(
            "src/tax.rs",
            "modified",
            Some("@@\n-a\n+b"),
        ));
        assert!(!same_own_change(&at_approval, &more));
        // A file GitHub sent no patch for can't be shown to be the same.
        let no_patch = since(vec![file("src/orders.rs", "modified", None)]);
        assert!(!same_own_change(&no_patch, &no_patch));
        assert!(!same_own_change(&json!({}), &json!({})));
        // Unless its content is the same.
        let picture = |blob: &str| {
            let mut f = file("logo.png", "modified", None);
            f["sha"] = json!(blob);
            since(vec![f])
        };
        assert!(same_own_change(&picture("b1"), &picture("b1")));
        assert!(!same_own_change(&picture("b1"), &picture("b2")));
        // A list as long as GitHub gives at most hides what comes after it.
        let many = |n: usize| {
            since(
                (0..n)
                    .map(|i| file(&format!("src/f{i}.rs"), "modified", Some("@@\n-a\n+b")))
                    .collect(),
            )
        };
        assert!(same_own_change(&many(299), &many(299)));
        assert!(!same_own_change(&many(300), &many(300)));
    }

    #[test]
    fn a_push_after_a_change_request_is_reviewed_from_the_reviewed_commit() {
        let requested = [
            record("REQUEST_CHANGES", "REQUEST_CHANGES", "ccc"),
            record("APPROVE", "APPROVE", "aaa"),
        ];
        assert_eq!(
            reviewed_base(TRIGGER_PUSH, false, false, &requested, "ddd"),
            Some("ccc".into())
        );
        // Questions left: the same.
        let questions = [record("COMMENT", "COMMENT", "ccc")];
        assert_eq!(
            reviewed_base(TRIGGER_PUSH, false, false, &questions, "ddd"),
            Some("ccc".into())
        );
        // An approval is approved_base's; a forced full review, a question,
        // another trigger, the same head or no review: none.
        let approved = [record("APPROVE", "APPROVE", "aaa")];
        assert_eq!(
            reviewed_base(TRIGGER_PUSH, false, false, &approved, "bbb"),
            None
        );
        assert_eq!(
            reviewed_base(TRIGGER_PUSH, false, true, &requested, "ddd"),
            None
        );
        assert_eq!(
            reviewed_base(TRIGGER_PUSH, true, false, &requested, "ddd"),
            None
        );
        assert_eq!(
            reviewed_base("ready_for_review", false, false, &requested, "ddd"),
            None
        );
        assert_eq!(
            reviewed_base(TRIGGER_PUSH, false, false, &requested, "ccc"),
            None
        );
        assert_eq!(reviewed_base(TRIGGER_PUSH, false, false, &[], "ddd"), None);
    }

    #[test]
    fn what_changed_since_is_a_highlight_and_the_pass_stays_whole() {
        assert_eq!(since_last_review_section(None), "");
        let s = since_last_review_section(Some(&SinceLastReview {
            reviewed: "ccc1234567".into(),
            approved: false,
            moved: vec!["src/shelf.rs".into()],
            only_base: false,
        }));
        assert!(s.contains("## Since the last review"), "{s}");
        assert!(
            s.contains("`ccc1234`") && s.contains("`src/shelf.rs`"),
            "{s}"
        );
        assert!(s.contains(WHOLE_PR_PASS));
        assert!(!s.contains("covers only"), "{s}");
        let base = since_last_review_section(Some(&SinceLastReview {
            reviewed: "aaa1234567".into(),
            approved: true,
            moved: Vec::new(),
            only_base: true,
        }));
        assert!(base.contains("only brings in the base branch") && base.contains(WHOLE_PR_PASS));
    }

    #[test]
    fn the_commits_section_lists_every_commit_oldest_first() {
        let compare = json!({"commits": [
            {"sha": "1111111aaaa", "commit": {"message": "Add the shelf filter\n\nbody"}},
            {"sha": "2222222bbbb", "commit": {"message": "Name the filter's tests"}},
        ]});
        let s = commits_section(&compare);
        let one = s.find("`1111111` Add the shelf filter").unwrap();
        let two = s.find("`2222222` Name the filter's tests").unwrap();
        assert!(one < two, "{s}");
        assert!(!s.contains("body"));
        assert_eq!(commits_section(&json!({})), "");
    }

    #[test]
    fn coderhelms_own_pushes_wait_while_its_run_is_in_its_loop() {
        use common::run_status::*;
        // Its own push while the run fixes and waits on CI: not reviewed.
        assert!(own_loop_holds_push(TRIGGER_PUSH, true, true, Some(RUNNING)));
        assert!(own_loop_holds_push(
            TRIGGER_PUSH,
            true,
            true,
            Some(AWAITING_CI)
        ));
        // A person's push to the same PR is reviewed.
        assert!(!own_loop_holds_push(
            TRIGGER_PUSH,
            true,
            false,
            Some(RUNNING)
        ));
        // The run ended (handed over, waiting on a person) or no run: reviewed.
        for s in [COMPLETED, NEEDS_INPUT, FAILED, CANCELLED, CLOSED] {
            assert!(!own_loop_holds_push(TRIGGER_PUSH, true, true, Some(s)));
        }
        assert!(!own_loop_holds_push(TRIGGER_PUSH, true, true, None));
        // A person's PR, or another trigger (marked ready, a handoff): reviewed.
        assert!(!own_loop_holds_push(
            TRIGGER_PUSH,
            false,
            true,
            Some(RUNNING)
        ));
        assert!(!own_loop_holds_push(
            "ready_for_review",
            true,
            true,
            Some(RUNNING)
        ));
        assert!(!own_loop_holds_push(
            HANDOFF_TRIGGER,
            true,
            true,
            Some(RUNNING)
        ));
    }

    #[test]
    fn the_head_commits_author_is_read_from_the_commit_list() {
        let commits = vec![
            json!({"sha": "a", "author": {"login": "acme-dev"}}),
            json!({"sha": "b", "author": null, "committer": {"login": "coderhelm[bot]"}}),
        ];
        assert_eq!(head_commit_login(&commits, "a"), Some("acme-dev"));
        assert_eq!(head_commit_login(&commits, "b"), Some("coderhelm[bot]"));
        assert_eq!(head_commit_login(&commits, "zzz"), None);
    }

    /// The reviewer uses all of it: its own pushes wait during the run's
    /// loop, and a push after any earlier review is reviewed in full, with
    /// what changed since as a highlight.
    #[test]
    fn the_reviewer_wires_the_scopes_in() {
        let src = include_str!("review_pr.rs");
        assert!(src.contains("own_loop_hold(state, &github, &msg, &head_sha).await"));
        assert!(src.contains("super::review_scope::reviewed_base("));
        assert!(src.contains("super::review_scope::since_last_review_section("));
        assert!(src.contains("super::review_scope::commits_section(&compare)"));
        assert!(include_str!("resume.rs").contains("super::review_pr::review_on_handoff("));
    }
}
