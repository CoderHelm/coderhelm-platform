//! A person's lines on a CoderHelm branch stay theirs.
//!
//! The failure this was written for: a person pushed a fixed end-to-end
//! spec to CoderHelm's pull request (30 of 30 passing on staging). The next
//! fix round read the spec, looked at an older version of it, and wrote the
//! assertions the person had taken out back in, in two commits. Nine of ten
//! tests broke. Nothing stopped it: the branch guards stop resets and force
//! pushes, and the snapshot check stops writes over commits the pass never
//! read, but this pass had read the person's commit. It simply disagreed
//! with it and wrote over it.
//!
//! Now every write CoderHelm commits to a branch is held against the
//! commits people made on it ([`PersonEdit`], read from each commit's
//! patch). A change that takes out a line a person added, or puts back a
//! line a person removed, is not committed ([`guard`]), the coder reads
//! every line in its way, and the pull request gets one short note that
//! says what CoderHelm disagrees with and asks the person ([`note`]). The
//! person's work wins until they answer; a round a person asked for is
//! their answer.
//!
//! A write is committed whole or not at all. Committing the part that
//! undid nothing left a person's old line in the middle of a rewritten
//! block: a file nobody wrote, which didn't parse, which the coder was told
//! had been written as it asked, and which the next rounds then repaired
//! and broke again.
//!
//! Lines that carry no meaning on their own (`}`, `return null;`, blank
//! lines) and imports are never counted: they appear everywhere and would
//! block every edit.

use std::collections::HashSet;

/// A commit CoderHelm (or another app) made: its GitHub author is a bot
/// (an app's `name[bot]`), or, with no linked account, its author email is
/// a bot's noreply address. Every other commit is a person's.
///
/// `app`: only that one app's bot counts (its login, e.g.
/// `acme-coderhelm[bot]`), as the author or the committer; `None` counts
/// any app.
pub fn is_bot_commit(c: &serde_json::Value, app: Option<&str>) -> bool {
    let a = &c["author"];
    let email = c["commit"]["author"]["email"].as_str();
    if let Some(login) = app {
        return ["/author/login", "/committer/login"]
            .iter()
            .any(|p| c.pointer(p).and_then(|v| v.as_str()) == Some(login))
            || (a.is_null()
                && email
                    .is_some_and(|e| e.ends_with(&format!("+{login}@users.noreply.github.com"))));
    }
    if a["type"].as_str() == Some("Bot")
        || a["login"].as_str().is_some_and(|l| l.ends_with("[bot]"))
    {
        return true;
    }
    a.is_null() && email.is_some_and(|e| e.ends_with("[bot]@users.noreply.github.com"))
}

/// The marker of the one note on a pull request about a person's lines
/// CoderHelm left alone; the note is edited in place.
pub const NOTE_MARKER: &str = "<!-- coderhelm:person-lines -->";

/// What one commit a person made did to one file.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PersonEdit {
    /// The commit.
    pub sha: String,
    /// Who made it (their login, else their name).
    pub author: String,
    pub path: String,
    /// The lines the commit added (without the `+`).
    pub added: Vec<String>,
    /// The lines the commit removed (without the `-`).
    pub removed: Vec<String>,
}

impl PersonEdit {
    /// The edit a commit's file entry describes, from its unified `patch`.
    pub fn from_patch(sha: &str, author: &str, path: &str, patch: &str) -> PersonEdit {
        let (added, removed) = patch_lines(patch);
        PersonEdit {
            sha: sha.to_string(),
            author: author.to_string(),
            path: path.to_string(),
            added,
            removed,
        }
    }
}

/// The added and removed lines of a unified diff hunk list (GitHub's
/// `files[].patch`): no file headers, no "no newline" markers.
pub fn patch_lines(patch: &str) -> (Vec<String>, Vec<String>) {
    let mut added = Vec::new();
    let mut removed = Vec::new();
    for line in patch.lines() {
        if line.starts_with("+++") || line.starts_with("---") {
            continue;
        }
        if let Some(l) = line.strip_prefix('+') {
            added.push(l.to_string());
        } else if let Some(l) = line.strip_prefix('-') {
            removed.push(l.to_string());
        }
    }
    (added, removed)
}

/// Words every file is full of: a line with nothing else in it
/// (`return null;`, `import {`, `<div`) says nothing about whose it is.
const COMMON_WORDS: &[&str] = &[
    "async",
    "await",
    "break",
    "case",
    "class",
    "const",
    "continue",
    "default",
    "def",
    "div",
    "elif",
    "else",
    "end",
    "export",
    "false",
    "finally",
    "for",
    "from",
    "function",
    "import",
    "let",
    "mut",
    "new",
    "nil",
    "none",
    "null",
    "pass",
    "pub",
    "return",
    "self",
    "span",
    "static",
    "super",
    "switch",
    "then",
    "this",
    "true",
    "try",
    "undefined",
    "use",
    "var",
    "void",
    "while",
];

/// Whether a line means something on its own: it holds a word or number of
/// at least three letters or digits that isn't one of [`COMMON_WORDS`].
/// Braces, blank lines and lone keywords are in every file and never mark
/// whose a change is.
pub fn significant(line: &str) -> bool {
    line.split(|c: char| !c.is_alphanumeric())
        .any(|w| w.chars().count() >= 3 && !COMMON_WORDS.contains(&w.to_ascii_lowercase().as_str()))
}

/// A line that only brings a name in. What a file imports follows the code
/// under it, so changing one is never undoing a person's work: what they
/// wrote with it is held by its own lines.
fn is_import(line: &str) -> bool {
    let l = line.trim();
    [
        "import ", "from ", "use ", "#include", "require ", "require(",
    ]
    .iter()
    .any(|p| l.starts_with(p))
        || (l.contains("= require(") && l.starts_with("const "))
}

/// Whether a person's line is held at all.
fn counts(line: &str) -> bool {
    significant(line) && !is_import(line)
}

fn key(line: &str) -> String {
    line.trim().to_string()
}

/// What a write would have done to a person's line.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Undo {
    /// Taken out a line the person added.
    RemovesTheirLine,
    /// Put back a line the person removed.
    RestoresWhatTheyRemoved,
    /// Deleted a file the person changed.
    DeletesTheirFile,
}

/// One part of a write that was not committed because it would undo a
/// person's change.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Kept {
    pub path: String,
    pub sha: String,
    pub author: String,
    pub undo: Undo,
    /// The person's line in question (trimmed).
    pub line: String,
}

impl Kept {
    /// One line on what was kept and why.
    pub fn sentence(&self) -> String {
        let short: String = self.sha.chars().take(7).collect();
        let line = crate::truncate_str(&self.line, 90);
        match self.undo {
            Undo::RemovesTheirLine => format!(
                "`{}`: CoderHelm's change would take out `{line}`, which {} added in {short}",
                self.path, self.author
            ),
            Undo::RestoresWhatTheyRemoved => format!(
                "`{}`: CoderHelm's change would put back `{line}`, which {} removed in {short}",
                self.path, self.author
            ),
            Undo::DeletesTheirFile => format!(
                "`{}`: CoderHelm's change would delete the file {} changed in {short}",
                self.path, self.author
            ),
        }
    }
}

/// The person's lines of `path`: what they added that is still meant to be
/// there, and what they removed.
struct Theirs<'a> {
    added: Vec<(String, &'a PersonEdit)>,
    removed: Vec<(String, &'a PersonEdit)>,
}

fn theirs<'a>(path: &str, edits: &'a [PersonEdit]) -> Theirs<'a> {
    let mut t = Theirs {
        added: Vec::new(),
        removed: Vec::new(),
    };
    for e in edits.iter().filter(|e| e.path == path) {
        let added: HashSet<String> = e.added.iter().map(|l| key(l)).collect();
        let removed: HashSet<String> = e.removed.iter().map(|l| key(l)).collect();
        for l in e.added.iter().filter(|l| counts(l)) {
            // A line moved within the commit is neither added nor removed.
            if !removed.contains(&key(l)) {
                t.added.push((key(l), e));
            }
        }
        for l in e.removed.iter().filter(|l| counts(l)) {
            if !added.contains(&key(l)) {
                t.removed.push((key(l), e));
            }
        }
    }
    t
}

/// The most lines a formatter is read to have broken one line into.
const MAX_WRAP: usize = 16;

/// `text` with no whitespace and no trailing comma before a closing
/// bracket: what stays the same when a formatter breaks a line up.
fn squash(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    for c in text.chars().filter(|c| !c.is_whitespace()) {
        if matches!(c, ')' | ']' | '}') && out.ends_with(',') {
            out.pop();
        }
        out.push(c);
    }
    out
}

/// Whether `line` is in `lines` broken over several of them.
fn wrapped_in(line: &str, lines: &[String]) -> bool {
    let want = squash(line);
    (0..lines.len()).any(|i| {
        let mut run = String::new();
        for l in lines.iter().skip(i).take(MAX_WRAP) {
            run.push_str(l);
            let got = squash(&run);
            if got == want {
                return true;
            }
            if got.len() > want.len() + 1 {
                return false;
            }
        }
        false
    })
}

/// What a write of `proposed` over `current` (what the branch has now;
/// `None` when the file doesn't exist) would undo of the people's `edits`.
/// Empty: the write may go through exactly as proposed. Otherwise none of
/// it may: the write is one piece of work, and a file made of half of it
/// and half of what was there is neither (a person's old line inside a
/// rewritten block doesn't even parse).
///
/// A line a person added is undone when the file had it and no longer
/// does, and a line they removed when the file didn't have it and now
/// does. A line that moved, was broken up by a formatter, or still stands
/// elsewhere in the file isn't undone.
pub fn guard(path: &str, current: Option<&str>, proposed: &str, edits: &[PersonEdit]) -> Vec<Kept> {
    let t = theirs(path, edits);
    if t.added.is_empty() && t.removed.is_empty() {
        return Vec::new();
    }
    let keys = |text: &str| -> Vec<String> { text.lines().map(key).collect() };
    let after = keys(proposed);
    let had: HashSet<String> = keys(current.unwrap_or("")).into_iter().collect();
    let has: HashSet<&str> = after.iter().map(String::as_str).collect();
    let mut seen: HashSet<(String, Undo)> = HashSet::new();
    let mut kept = Vec::new();
    let mut keep = |line: &str, e: &PersonEdit, undo: Undo| {
        if seen.insert((line.to_string(), undo)) {
            kept.push(Kept {
                path: path.to_string(),
                sha: e.sha.clone(),
                author: e.author.clone(),
                undo,
                line: line.to_string(),
            });
        }
    };
    for (l, e) in &t.added {
        if had.contains(l) && !has.contains(l.as_str()) && !wrapped_in(l, &after) {
            keep(l, e, Undo::RemovesTheirLine);
        }
    }
    for (l, e) in &t.removed {
        if !had.contains(l) && has.contains(l.as_str()) {
            keep(l, e, Undo::RestoresWhatTheyRemoved);
        }
    }
    kept
}

/// Holds deleting `path` (content `current`) against the people's edits:
/// the file stays when a line a person added is still in it.
pub fn guard_delete(path: &str, current: &str, edits: &[PersonEdit]) -> Option<Kept> {
    let t = theirs(path, edits);
    let now: HashSet<String> = current.lines().map(key).collect();
    t.added
        .iter()
        .find(|(l, _)| now.contains(l))
        .map(|(_, e)| Kept {
            path: path.to_string(),
            sha: e.sha.clone(),
            author: e.author.clone(),
            undo: Undo::DeletesTheirFile,
            line: String::new(),
        })
}

/// The most kept parts a note or refusal lists.
const MAX_LISTED: usize = 4;

fn listed(kept: &[Kept]) -> Vec<String> {
    let mut seen = HashSet::new();
    kept.iter()
        .filter(|k| seen.insert((k.path.clone(), k.sha.clone(), k.undo)))
        .take(MAX_LISTED)
        .map(Kept::sentence)
        .collect()
}

/// The pull request's note about the parts CoderHelm left as a person had
/// them: short, says what it disagrees with, and asks.
pub fn note(kept: &[Kept]) -> String {
    let mut who: Vec<&str> = kept.iter().map(|k| k.author.as_str()).collect();
    who.sort();
    who.dedup();
    let mut out = format!(
        "{NOTE_MARKER}\nCoderHelm kept {}'s version and committed none of these:\n",
        who.join(", ")
    );
    for l in listed(kept) {
        out.push_str(&format!("- {l}\n"));
    }
    out.push_str(
        "Reply here if CoderHelm's version should replace yours; until then your lines stay.",
    );
    out
}

/// The most lines a refusal names: the coder has to see every one it must
/// leave alone, or it finds them out one refused write at a time.
const MAX_REFUSED: usize = 20;

/// What the coder reads when its write would undo a person's change:
/// nothing of it was written, every line in the way, and what to do.
pub fn refusal(kept: &[Kept]) -> String {
    let mut lines: Vec<String> = kept
        .iter()
        .take(MAX_REFUSED)
        .map(|k| format!("- {}", k.sentence()))
        .collect();
    if kept.len() > MAX_REFUSED {
        lines.push(format!("- and {} more", kept.len() - MAX_REFUSED));
    }
    format!(
        "Not committed: this change would undo a person's commit on this branch. Nothing of it \
         was written, so every file in it is as it was before.\n{}\n\
         Their version stays, and the same change is refused every time. Write yours again with \
         those lines left as they are; if you think their change is wrong, say why in your \
         Evidence, and the pull request asks them.",
        lines.join("\n")
    )
}

/// The parts of `kept` of one note, merged with what an earlier note
/// listed (`earlier`), newest last, without repeats.
pub fn merge(earlier: &[Kept], new: &[Kept]) -> Vec<Kept> {
    let mut out: Vec<Kept> = earlier.to_vec();
    for k in new {
        if !out.contains(k) {
            out.push(k.clone());
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn edit(path: &str, patch: &str) -> PersonEdit {
        PersonEdit::from_patch("abc1234def", "dana", path, patch)
    }

    #[test]
    fn one_apps_commits_are_told_from_other_bots_and_people() {
        let app = "acme-coderhelm[bot]";
        let by_app = serde_json::json!({"author": {"login": app, "type": "Bot"}});
        let committed = serde_json::json!({
            "author": {"login": "pat", "type": "User"},
            "committer": {"login": app}
        });
        let unlinked = serde_json::json!({
            "author": null,
            "commit": {"author": {"email": "123+acme-coderhelm[bot]@users.noreply.github.com"}}
        });
        let other = serde_json::json!({"author": {"login": "dependabot[bot]", "type": "Bot"}});
        let person = serde_json::json!({"author": {"login": "pat", "type": "User"}});
        for c in [&by_app, &committed, &unlinked] {
            assert!(is_bot_commit(c, Some(app)), "{c}");
        }
        assert!(!is_bot_commit(&other, Some(app)));
        assert!(!is_bot_commit(&person, Some(app)));
        // Any app at all.
        assert!(is_bot_commit(&other, None) && is_bot_commit(&unlinked, None));
        assert!(!is_bot_commit(&person, None));
    }

    #[test]
    fn patch_lines_skip_headers() {
        let (a, r) = patch_lines("--- a/x\n+++ b/x\n@@ -1,2 +1,2 @@\n ctx\n-old line\n+new line\n");
        assert_eq!(a, vec!["new line"]);
        assert_eq!(r, vec!["old line"]);
    }

    #[test]
    fn a_file_no_person_touched_is_written_as_proposed() {
        assert!(guard("a.ts", Some("one\ntwo\n"), "one\nthree\n", &[]).is_empty());
    }

    #[test]
    fn putting_back_a_removed_assertion_refuses_the_write() {
        // The person took a failing assertion out and fixed a selector.
        let person = edit(
            "e2e/tests/signup.spec.ts",
            "@@ -3,4 +3,3 @@\n   await page.goto('/signup');\n-  await expect(page.getByRole('heading', { name: 'Price' })).toBeVisible();\n-  await page.getByText('Old label').click();\n+  await page.getByText('New label').click();\n",
        );
        let current = "test('signup', async ({ page }) => {\n  await page.goto('/signup');\n  await page.getByText('New label').click();\n});\n\nconst timeout = 1000;\n";
        // CoderHelm's round writes the assertion back and also changes an
        // unrelated constant.
        let proposed = "test('signup', async ({ page }) => {\n  await page.goto('/signup');\n  await expect(page.getByRole('heading', { name: 'Price' })).toBeVisible();\n  await page.getByText('New label').click();\n});\n\nconst timeout = 5000;\n";
        let g = guard(
            "e2e/tests/signup.spec.ts",
            Some(current),
            proposed,
            &[person],
        );
        assert_eq!(g.len(), 1);
        assert_eq!(g[0].undo, Undo::RestoresWhatTheyRemoved);
        assert!(g[0].line.contains("name: 'Price'"));
    }

    #[test]
    fn taking_out_a_line_the_person_added_is_kept_out() {
        let person = edit(
            "src/a.ts",
            "@@ -1 +1,2 @@\n export const a = 1;\n+export const fixedByPerson = true;\n",
        );
        let current = "export const a = 1;\nexport const fixedByPerson = true;\n";
        let proposed = "export const a = 2;\n";
        let g = guard("src/a.ts", Some(current), proposed, &[person]);
        assert_eq!(g.len(), 1);
        assert_eq!(g[0].undo, Undo::RemovesTheirLine);
    }

    #[test]
    fn braces_and_blank_lines_never_count() {
        let person = edit("src/a.ts", "@@ -1 +1,3 @@\n+}\n+\n+});\n");
        let g = guard("src/a.ts", Some("x\n}\n\n});\n"), "x\n", &[person]);
        assert!(g.is_empty());
    }

    #[test]
    fn a_reindent_of_their_line_is_not_an_undo() {
        let person = edit("src/a.ts", "@@ -1 +1 @@\n+  callThePersonsFix();\n");
        let g = guard(
            "src/a.ts",
            Some("  callThePersonsFix();\n"),
            "    callThePersonsFix();\n",
            &[person],
        );
        assert!(g.is_empty());
    }

    #[test]
    fn a_line_that_moved_was_wrapped_or_stands_elsewhere_is_not_undone() {
        let person = edit(
            "src/a.ts",
            "@@ -1,2 +1,2 @@\n-  retries: 3,\n+  sendTheReceipt(order, customer);\n",
        );
        let current = "start();\n  sendTheReceipt(order, customer);\nstop();\n  retries: 3,\n";
        for proposed in [
            "start();\nstop();\n  sendTheReceipt(order, customer);\n",
            "start();\n  sendTheReceipt(\n    order,\n    customer,\n  );\nstop();\n",
            // The file still has the line they took out of another place.
            "  sendTheReceipt(order, customer);\n  retries: 3,\n  retries: 3,\n",
        ] {
            let g = guard(
                "src/a.ts",
                Some(current),
                proposed,
                std::slice::from_ref(&person),
            );
            assert!(g.is_empty(), "{proposed}: {g:?}");
        }
        // A changed value, or the line commented out, is a change to it.
        for proposed in [
            "start();\n  sendTheReceipt(order, customers);\n",
            "start();\n  // sendTheReceipt(order, customer);\n",
        ] {
            let g = guard(
                "src/a.ts",
                Some(current),
                proposed,
                std::slice::from_ref(&person),
            );
            assert_eq!(g.len(), 1, "{proposed}");
        }
    }

    #[test]
    fn imports_and_lone_keywords_belong_to_nobody() {
        let person = edit(
            "src/a.test.tsx",
            "@@ -1,4 +1,4 @@\n-import { render, screen } from \"@testing-library/react\";\n+import { describe, expect, it } from \"vitest\";\n+    return null;\n+<div\n",
        );
        let current = "import { describe, expect, it } from \"vitest\";\n    return null;\n<div\n";
        let proposed = "import { render, screen } from \"@testing-library/react\";\nimport { describe, expect, it, vi } from \"vitest\";\n";
        assert!(guard("src/a.test.tsx", Some(current), proposed, &[person]).is_empty());
    }

    #[test]
    fn a_refusal_names_every_line_in_the_way_and_says_nothing_was_written() {
        let person = edit(
            "src/a.ts",
            "@@ -1 +1,3 @@\n+const firstOfTheirs = 1;\n+const secondOfTheirs = 2;\n+const thirdOfTheirs = 3;\n",
        );
        let g = guard(
            "src/a.ts",
            Some("const firstOfTheirs = 1;\nconst secondOfTheirs = 2;\nconst thirdOfTheirs = 3;\n"),
            "const mine = 1;\n",
            &[person],
        );
        let why = refusal(&g);
        for l in [
            "firstOfTheirs",
            "secondOfTheirs",
            "thirdOfTheirs",
            "Nothing of it was written",
        ] {
            assert!(why.contains(l), "{l}: {why}");
        }
    }

    #[test]
    fn deleting_a_file_with_their_lines_is_kept_out() {
        let person = edit("src/a.ts", "@@ -0,0 +1 @@\n+export const keepMe = 1;\n");
        assert!(guard_delete(
            "src/a.ts",
            "export const keepMe = 1;\n",
            std::slice::from_ref(&person)
        )
        .is_some());
        assert!(guard_delete("src/a.ts", "something else\n", &[person]).is_none());
    }

    #[test]
    fn the_note_is_short_and_asks() {
        let k = Kept {
            path: "e2e/x.spec.ts".into(),
            sha: "abcdef1234".into(),
            author: "dana".into(),
            undo: Undo::RestoresWhatTheyRemoved,
            line: "await expect(a).toBeVisible();".into(),
        };
        let n = note(&[k.clone(), k]);
        assert!(n.starts_with(NOTE_MARKER));
        assert_eq!(n.lines().count(), 4, "{n}");
        assert!(n.contains("abcdef1"));
        assert!(n.contains("Reply here"));
    }
}
