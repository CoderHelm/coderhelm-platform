//! Lines of a change worth a close look, marked by a scan of the diff with
//! no model.
//!
//! Some changes are easy to read past: event text a person writes (an
//! issue's title, a branch name) expanded straight into a workflow's
//! script, a trigger that runs with the repository's secrets on other
//! people's pull requests, an action moved off a pinned commit, a test
//! skipped or focused, assertions taken out of a test, a type checker or
//! linter told to look away. Each fits in one added or removed line, and a
//! broad read of a large diff skims it.
//!
//! [`scan`] reads the patch line by line and [`section`] puts what it
//! marked in front of the reviewer, each with the file, the line and what
//! to check there. A mark is never a finding: the reviewer reads the line
//! and raises one only when the code shows a problem, held to the same
//! four reasons as anything else. Most pull requests have no mark, and the
//! section is then empty; it never lists more than [`MAX_MARKS`].

use regex::Regex;
use std::sync::OnceLock;

/// At most this many marks reach the prompt.
pub const MAX_MARKS: usize = 12;
/// At most this many marks of one kind on one file.
const PER_FILE_KIND: usize = 2;

/// What a mark is about.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    WorkflowInput,
    WorkflowTrigger,
    ActionUnpinned,
    TestSkipped,
    AssertionsRemoved,
    CheckerSilenced,
}

impl Kind {
    fn what(self) -> &'static str {
        match self {
            Kind::WorkflowInput => "text a person controls (a title, a body, a branch name) is expanded inside a script: check it reaches the shell through `env:`, not `${{ }}`",
            Kind::WorkflowTrigger => "a trigger that runs with this repository's secrets on pull requests from others: check it never checks out or runs the pull request's own code",
            Kind::ActionUnpinned => "an action moved from a pinned commit to a tag or branch that can change under it",
            Kind::TestSkipped => "a test skipped or focused: check nothing this change touches lost the test that covered it",
            Kind::AssertionsRemoved => "assertions removed from a test file: check none covered behaviour this change alters",
            Kind::CheckerSilenced => "a type checker or linter told to look away: check the value really can't be what it warned about",
        }
    }
}

/// One marked line.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Mark {
    pub file: String,
    /// The line on the head (or, for removed lines, on the base).
    pub line: u64,
    pub removed: bool,
    pub kind: Kind,
    /// For removed assertions: how many went and how many came.
    pub count: Option<(usize, usize)>,
}

/// Every changed file's path and patch from GitHub's compare.
pub fn files_of(compare: &serde_json::Value) -> Vec<(String, String)> {
    compare["files"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|f| {
            Some((
                f["filename"].as_str()?.to_string(),
                f["patch"].as_str()?.to_string(),
            ))
        })
        .collect()
}

/// A patch's lines with their side and line number.
struct Line<'a> {
    added: bool,
    removed: bool,
    no: u64,
    text: &'a str,
}

fn lines(patch: &str) -> Vec<Line<'_>> {
    static HUNK: OnceLock<Regex> = OnceLock::new();
    let hunk = HUNK.get_or_init(|| Regex::new(r"^@@ -(\d+)(?:,\d+)? \+(\d+)").unwrap());
    let (mut old, mut new) = (0u64, 0u64);
    let mut out = Vec::new();
    for l in patch.lines() {
        if let Some(c) = hunk.captures(l) {
            old = c[1].parse().unwrap_or(0);
            new = c[2].parse().unwrap_or(0);
            continue;
        }
        if l.starts_with("+++") || l.starts_with("---") || l.starts_with('\\') {
            continue;
        }
        let (added, removed) = (l.starts_with('+'), l.starts_with('-'));
        let no = if removed { old } else { new };
        out.push(Line {
            added,
            removed,
            no,
            text: l.get(1..).unwrap_or(""),
        });
        if !added {
            old += 1;
        }
        if !removed {
            new += 1;
        }
    }
    out
}

fn is_workflow(path: &str) -> bool {
    path.starts_with(".github/workflows/") && (path.ends_with(".yml") || path.ends_with(".yaml"))
}

/// A test file, by its name or folder.
pub fn is_test_file(path: &str) -> bool {
    let p = path.to_ascii_lowercase();
    let name = p.rsplit('/').next().unwrap_or(&p);
    p.contains("/tests/")
        || p.starts_with("tests/")
        || p.contains("/test/")
        || p.starts_with("test/")
        || p.contains("__tests__/")
        || p.contains("/e2e/")
        || p.starts_with("e2e/")
        || name.contains(".test.")
        || name.contains(".spec.")
        || name.contains("_test.")
        || name.starts_with("test_")
        || name.ends_with("test.java")
        || name.ends_with("tests.cs")
}

/// Event text anyone can write: titles, bodies, branch names, commit
/// messages and authors.
fn untrusted(expr: &str) -> bool {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| {
        Regex::new(
            r"github\.head_ref|github\.event\.[\w.\[\]*]*\.(title|body|message|head_branch|label)\b|github\.event\.[\w.\[\]*]*\.head\.ref\b|github\.event\.[\w.\[\]*]*\.author\.(name|email)\b",
        )
        .unwrap()
    })
    .is_match(expr)
}

/// An added workflow line that expands untrusted event text where a shell
/// reads it: not as the value of an `env:`, `with:` or `if:` key.
fn workflow_input(line: &str) -> bool {
    static EXPR: OnceLock<Regex> = OnceLock::new();
    static KEY: OnceLock<Regex> = OnceLock::new();
    let expr = EXPR.get_or_init(|| Regex::new(r"\$\{\{([^}]*)\}\}").unwrap());
    if !expr.captures_iter(line).any(|c| untrusted(&c[1])) {
        return false;
    }
    let key = KEY.get_or_init(|| Regex::new(r#"^\s*(?:-\s*)?([\w.-]+):\s*(['"]?)(.*)$"#).unwrap());
    match key.captures(line) {
        Some(c) => {
            let k = &c[1];
            let value = c[3].trim_start();
            if k == "if" {
                return false;
            }
            !(k != "run" && k != "script" && value.starts_with("${{"))
        }
        None => true,
    }
}

fn workflow_trigger(line: &str) -> bool {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| {
        Regex::new(r"(^|[\s\[,])(pull_request_target|workflow_run)\s*(:|,|\]|$)").unwrap()
    })
    .is_match(line.trim_end())
}

/// `owner/action` and its ref, from a `uses:` line.
fn uses(line: &str) -> Option<(String, String)> {
    static RE: OnceLock<Regex> = OnceLock::new();
    let c = RE
        .get_or_init(|| {
            Regex::new(r##"^\s*(?:-\s*)?uses:\s*['"]?([^@\s'"]+)@([^\s'"#]+)"##).unwrap()
        })
        .captures(line)?;
    Some((c[1].to_string(), c[2].to_string()))
}

fn pinned(r: &str) -> bool {
    r.len() == 40 && r.chars().all(|c| c.is_ascii_hexdigit())
}

fn skipped(line: &str) -> bool {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| {
        Regex::new(
            r"\b(it|test|describe|context|suite)\.(skip|only|todo)\s*\(|\b(xit|xtest|xdescribe|fit|fdescribe)\s*\(|#\[ignore\b|@pytest\.mark\.(skip|xfail)|@unittest\.skip|\bt\.Skip(Now|f)?\(|@Disabled\b|@Ignore\b",
        )
        .unwrap()
    })
    .is_match(line)
}

fn assertion(line: &str) -> bool {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| {
        Regex::new(
            r"\bexpect\s*\(|\bassert(_eq|_ne|_matches)?!\s*\(|\bassert\w*\s*[\(\s]|\.should\b|\bt\.(Error|Fatal)f?\(|\brequire\.\w+\(",
        )
        .unwrap()
    })
    .is_match(line)
}

fn silenced(path: &str, line: &str) -> bool {
    static RE: OnceLock<Regex> = OnceLock::new();
    static ANY: OnceLock<Regex> = OnceLock::new();
    let hit = RE
        .get_or_init(|| {
            Regex::new(
                r"@ts-ignore|@ts-expect-error|@ts-nocheck|eslint-disable|#\s*type:\s*ignore|#\s*noqa|//\s*nolint|#\[allow\(|#!\[allow\(|@SuppressWarnings|pylint:\s*disable|rubocop:disable",
            )
            .unwrap()
        })
        .is_match(line);
    let ts = [".ts", ".tsx", ".mts", ".cts"]
        .iter()
        .any(|e| path.ends_with(e));
    hit || (ts
        && ANY
            .get_or_init(|| Regex::new(r"\bas\s+any\b|\bas\s+unknown\s+as\b").unwrap())
            .is_match(line))
}

/// The marks in a change, in file order, capped per file and kind.
pub fn scan(files: &[(String, String)]) -> Vec<Mark> {
    let mut out = Vec::new();
    for (path, patch) in files {
        let ls = lines(patch);
        let push = |out: &mut Vec<Mark>, m: Mark| {
            let same = out
                .iter()
                .filter(|o: &&Mark| o.file == m.file && o.kind == m.kind)
                .count();
            if same < PER_FILE_KIND {
                out.push(m);
            }
        };
        let mark = |line: &Line<'_>, kind| Mark {
            file: path.clone(),
            line: line.no,
            removed: line.removed,
            kind,
            count: None,
        };
        if is_workflow(path) {
            let removed_pins: Vec<(String, String)> = ls
                .iter()
                .filter(|l| l.removed)
                .filter_map(|l| uses(l.text))
                .filter(|(_, r)| pinned(r))
                .collect();
            for l in ls.iter().filter(|l| l.added) {
                if workflow_input(l.text) {
                    push(&mut out, mark(l, Kind::WorkflowInput));
                }
                if workflow_trigger(l.text) {
                    push(&mut out, mark(l, Kind::WorkflowTrigger));
                }
                if let Some((action, r)) = uses(l.text) {
                    if !pinned(&r) && removed_pins.iter().any(|(a, _)| *a == action) {
                        push(&mut out, mark(l, Kind::ActionUnpinned));
                    }
                }
            }
            continue;
        }
        let test = is_test_file(path);
        for l in ls.iter().filter(|l| l.added) {
            if test && skipped(l.text) {
                push(&mut out, mark(l, Kind::TestSkipped));
            }
            if silenced(path, l.text) {
                push(&mut out, mark(l, Kind::CheckerSilenced));
            }
        }
        if test {
            let gone: Vec<&Line<'_>> = ls
                .iter()
                .filter(|l| l.removed && assertion(l.text))
                .collect();
            let came = ls.iter().filter(|l| l.added && assertion(l.text)).count();
            if let Some(first) = gone.first().filter(|_| gone.len() > came) {
                push(
                    &mut out,
                    Mark {
                        count: Some((gone.len(), came)),
                        ..mark(first, Kind::AssertionsRemoved)
                    },
                );
            }
        }
    }
    out
}

/// The prompt's section for the marks; empty when there are none.
pub fn section(marks: &[Mark]) -> String {
    if marks.is_empty() {
        return String::new();
    }
    let mut s = String::from(
        "\n## Look closely\nA scan of the diff (no model) marked these lines. Each is a place to \
         read, not a finding: raise one only when the code shows a problem, under WHAT BLOCKS.\n",
    );
    for m in marks.iter().take(MAX_MARKS) {
        let side = if m.removed { " (removed)" } else { "" };
        let count = m
            .count
            .map(|(gone, came)| format!(" ({gone} removed, {came} added)"))
            .unwrap_or_default();
        s.push_str(&format!(
            "- `{}:{}`{side} — {}{count}\n",
            m.file,
            m.line,
            m.kind.what()
        ));
    }
    if marks.len() > MAX_MARKS {
        s.push_str(&format!(
            "- and {} more of the same kinds\n",
            marks.len() - MAX_MARKS
        ));
    }
    s
}

#[cfg(test)]
mod tests {
    use super::*;

    fn file(path: &str, patch: &str) -> (String, String) {
        (path.to_string(), patch.to_string())
    }

    #[test]
    fn untrusted_event_text_in_a_script_is_marked_and_through_env_is_not() {
        let patch = "@@ -1,3 +1,9 @@\n on:\n   issues:\n jobs:\n+  greet:\n+    steps:\n+      - run: echo \"New: ${{ github.event.issue.title }}\"\n+      - env:\n+          TITLE: ${{ github.event.issue.title }}\n+        run: echo \"$TITLE\"\n";
        let marks = scan(&[file(".github/workflows/greet.yml", patch)]);
        assert_eq!(marks.len(), 1, "{marks:?}");
        assert_eq!(marks[0].kind, Kind::WorkflowInput);
        assert_eq!(marks[0].line, 6);
    }

    #[test]
    fn a_multi_line_script_and_a_branch_name_are_marked() {
        let patch = "@@ -4,2 +4,5 @@\n     steps:\n-      - run: make\n+      - run: |\n+          git checkout ${{ github.head_ref }}\n+          make\n";
        let marks = scan(&[file(".github/workflows/ci.yaml", patch)]);
        assert_eq!(marks.len(), 1, "{marks:?}");
        assert_eq!(marks[0].line, 6);
        // An `if:` reading a title is not a script.
        let cond =
            "@@ -1,1 +1,2 @@\n jobs:\n+    if: contains(github.event.pull_request.title, 'wip')\n";
        assert!(scan(&[file(".github/workflows/a.yml", cond)]).is_empty());
        // The pull request's number is not text a person writes.
        let num = "@@ -1,1 +1,2 @@\n jobs:\n+      - run: echo ${{ github.event.number }}\n";
        assert!(scan(&[file(".github/workflows/a.yml", num)]).is_empty());
        let repo =
            "@@ -1,1 +1,2 @@\n jobs:\n+      - run: echo ${{ github.event.repository.name }}\n";
        assert!(scan(&[file(".github/workflows/a.yml", repo)]).is_empty());
        let head = "@@ -1,1 +1,2 @@\n jobs:\n+      - run: git fetch origin ${{ github.event.pull_request.head.ref }}\n";
        assert_eq!(scan(&[file(".github/workflows/a.yml", head)]).len(), 1);
    }

    #[test]
    fn a_secrets_trigger_and_an_unpinned_action_are_marked() {
        let sha = "8f4b7f84864484a7bf31766abe9204da3cbe65b3";
        let patch = format!(
            "@@ -1,6 +1,6 @@\n on:\n-  pull_request:\n+  pull_request_target:\n jobs:\n   build:\n     steps:\n-      - uses: actions/checkout@{sha}\n+      - uses: actions/checkout@v4\n"
        );
        let marks = scan(&[file(".github/workflows/build.yml", &patch)]);
        let kinds: Vec<Kind> = marks.iter().map(|m| m.kind).collect();
        assert_eq!(kinds, vec![Kind::WorkflowTrigger, Kind::ActionUnpinned]);
        assert_eq!(marks[0].line, 2);
        assert_eq!(marks[1].line, 6);
        // A tag that was a tag before is not a move off a pin.
        let tag = "@@ -1,1 +1,1 @@\n-      - uses: actions/checkout@v3\n+      - uses: actions/checkout@v4\n";
        assert!(scan(&[file(".github/workflows/b.yml", tag)]).is_empty());
    }

    #[test]
    fn skipped_tests_and_removed_assertions_are_marked_in_test_files_only() {
        let patch = "@@ -10,6 +10,5 @@ describe('total', () => {\n-  it('rejects an empty order', () => {\n+  it.skip('rejects an empty order', () => {\n     const r = total([]);\n-    expect(r.ok).toBe(false);\n-    expect(r.error).toBe('empty');\n+    expect(r).toBeTruthy();\n   });\n";
        let marks = scan(&[file("web/src/__tests__/total.test.ts", patch)]);
        let kinds: Vec<Kind> = marks.iter().map(|m| m.kind).collect();
        assert_eq!(kinds, vec![Kind::TestSkipped, Kind::AssertionsRemoved]);
        assert_eq!((marks[0].line, marks[0].removed), (10, false));
        assert_eq!((marks[1].line, marks[1].removed), (12, true));
        assert_eq!(marks[1].count, Some((2, 1)));
        // The same words outside a test file mark nothing.
        assert!(scan(&[file("web/src/total.ts", patch)]).is_empty());
        // Rust's ignore and Python's skip count too.
        let rs = "@@ -1,1 +1,2 @@\n+#[ignore]\n fn charges_once() {}\n";
        assert_eq!(
            scan(&[file("api/tests/charge.rs", rs)])[0].kind,
            Kind::TestSkipped
        );
        let py = "@@ -1,1 +1,2 @@\n+@pytest.mark.skip(reason='flaky')\n def test_refund():\n";
        assert_eq!(
            scan(&[file("api/test_refund.py", py)])[0].kind,
            Kind::TestSkipped
        );
    }

    #[test]
    fn a_silenced_checker_is_marked() {
        let patch = "@@ -3,2 +3,4 @@\n const a = 1;\n+// @ts-ignore\n+const user = payload as any;\n const b = 2;\n";
        let marks = scan(&[file("web/src/user.ts", patch)]);
        assert_eq!(marks.len(), 2);
        assert!(marks.iter().all(|m| m.kind == Kind::CheckerSilenced));
        assert_eq!(marks[0].line, 4);
        // `as any` is TypeScript's; in prose or Python it is nothing.
        let py = "@@ -1,1 +1,2 @@\n+label = 'counts as any other'\n";
        assert!(scan(&[file("api/labels.py", py)]).is_empty());
        let noqa = "@@ -1,1 +1,2 @@\n+import os  # noqa: F401\n";
        assert_eq!(scan(&[file("api/x.py", noqa)]).len(), 1);
    }

    #[test]
    fn the_section_is_empty_without_marks_and_capped_with_many() {
        assert_eq!(section(&[]), "");
        let many: Vec<(String, String)> = (0..20)
            .map(|i| {
                file(
                    &format!("web/src/m{i}.ts"),
                    "@@ -1,1 +1,2 @@\n+// @ts-ignore\n",
                )
            })
            .collect();
        let marks = scan(&many);
        assert_eq!(marks.len(), 20);
        let s = section(&marks);
        assert_eq!(s.matches("\n- `").count(), MAX_MARKS);
        assert!(s.contains("and 8 more"), "{s}");
        assert!(s.contains("not a finding"), "{s}");
        // Two of a kind per file at most.
        let one = "@@ -1,1 +1,4 @@\n+// @ts-ignore\n+// @ts-ignore\n+// @ts-ignore\n";
        assert_eq!(scan(&[file("web/src/a.ts", one)]).len(), 2);
    }

    #[test]
    fn the_compare_gives_each_file_its_patch() {
        let compare = serde_json::json!({"files": [
            {"filename": "a.ts", "patch": "@@ -1 +1 @@\n-x\n+y\n"},
            {"filename": "logo.png"}
        ]});
        assert_eq!(files_of(&compare).len(), 1);
    }
}
