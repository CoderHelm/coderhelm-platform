//! The code outside the diff each finding rests on, shown to the critic.
//!
//! The reviewer walks the repository at the head: a finding that the change
//! breaks a caller names that caller's file and line. The critic used to see
//! only the diff and the first part of each finding's text, so it could not
//! tell a traced cross-file break from a guess, and weakened every such
//! finding to an unverified concern.
//!
//! Each finding's citations (`reads`, the `path:line` references in its text,
//! a file it names next to a symbol it uses) are read here at the head, and
//! the lines they point at go to the critic beside the finding. The text is
//! the repository's, never the reviewer's account of it, so the critic judges
//! the claim against the code. A finding that cites nothing readable gets no
//! excerpt and is judged on the diff alone, as before.
//!
//! Everything is bounded: a few excerpts per finding, a few lines each, a
//! cap on the files read and on the text in all.

use super::review_agent::Finding;
use regex::Regex;
use std::collections::{BTreeSet, HashMap};
use std::sync::LazyLock;

/// The excerpts each finding gets, by its index among the critic's
/// candidates. Empty when none cites code that could be read.
pub type Excerpts = HashMap<usize, String>;

/// Citations one finding may have read.
const PER_FINDING: usize = 3;
/// Distinct files read for one review.
pub const MAX_FILES: usize = 12;
/// Lines shown on each side of a single cited line.
const AROUND: usize = 4;
/// Lines one cited range shows at most.
const MAX_LINES: usize = 24;
/// Characters of one source line.
const LINE_CHARS: usize = 200;
/// Characters of excerpts for one finding.
const FINDING_CHARS: usize = 2_400;
/// Characters of excerpts for the whole review.
const TOTAL_CHARS: usize = 16_000;

/// A place in a file a finding cites.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Cite {
    pub path: String,
    /// The cited lines (1-indexed, inclusive); `None` when only the file is
    /// named, and the line is found by the symbols the finding uses.
    pub lines: Option<(usize, usize)>,
}

static PATH_LINE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"([A-Za-z0-9_@.\-/]+\.[A-Za-z0-9]{1,8}):(\d{1,6})(?:\s*-\s*(\d{1,6}))?").unwrap()
});
static PATH_AROUND: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(
        r"([A-Za-z0-9_@.\-/]+/[A-Za-z0-9_@.\-]+\.[A-Za-z0-9]{1,8})`?\s*\((?:at |around |near )?lines? (\d{1,6})(?:\s*-\s*(\d{1,6}))?",
    )
    .unwrap()
});
static PATH_ONLY: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"([A-Za-z0-9_@.\-]+(?:/[A-Za-z0-9_@.\-]+)+\.[A-Za-z0-9]{1,8})").unwrap()
});
static TICKED: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"`([^`\n]{3,80})`").unwrap());
static IDENT: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"\b([A-Za-z_][A-Za-z0-9_]{5,})\b").unwrap());

fn lines_of(start: &str, end: Option<regex::Match<'_>>) -> Option<(usize, usize)> {
    let s: usize = start.parse().ok().filter(|n| *n > 0)?;
    let e = end
        .and_then(|m| m.as_str().parse::<usize>().ok())
        .filter(|e| *e >= s)
        .unwrap_or(s);
    Some((s, e))
}

/// What one finding cites, outside-the-diff files first, at most
/// [`PER_FINDING`]. `changed` is the pull request's changed files.
pub fn cites(f: &Finding, changed: &[String]) -> Vec<Cite> {
    let mut out: Vec<Cite> = Vec::new();
    let mut push = |c: Cite| {
        if c.path.is_empty() || c.path.contains("://") {
            return;
        }
        if !out.contains(&c) {
            out.push(c);
        }
    };
    for r in &f.reads {
        if let Some(m) = PATH_LINE.captures(r) {
            push(Cite {
                path: clean(&m[1]),
                lines: lines_of(&m[2], m.get(3)),
            });
        } else if let Some(m) = PATH_ONLY.captures(r) {
            push(Cite {
                path: clean(&m[1]),
                lines: None,
            });
        }
    }
    let text = format!(
        "{}\n{}",
        f.body,
        f.failing_input.as_deref().unwrap_or_default()
    );
    let mut located: BTreeSet<String> = BTreeSet::new();
    for re in [&*PATH_LINE, &*PATH_AROUND] {
        for m in re.captures_iter(&text) {
            let path = clean(&m[1]);
            located.insert(path.clone());
            push(Cite {
                path,
                lines: lines_of(&m[2], m.get(3)),
            });
        }
    }
    for m in PATH_ONLY.captures_iter(&text) {
        let path = clean(&m[1]);
        if !located.contains(&path) {
            push(Cite { path, lines: None });
        }
    }
    // A bare file name (`sessions.ts:849`) is the full path the finding
    // names elsewhere, or a changed file, when exactly one ends with it.
    let known: Vec<String> = out
        .iter()
        .map(|c| c.path.clone())
        .filter(|p| p.contains('/'))
        .chain(changed.iter().cloned())
        .chain(std::iter::once(f.file.clone()))
        .collect();
    for c in out.iter_mut().filter(|c| !c.path.contains('/')) {
        let tail = format!("/{}", c.path);
        let hits: BTreeSet<&String> = known.iter().filter(|k| k.ends_with(&tail)).collect();
        if hits.len() == 1 {
            c.path = hits.into_iter().next().cloned().unwrap_or_default();
        }
    }
    let mut seen = Vec::new();
    out.retain(|c| {
        if seen.contains(c) {
            return false;
        }
        seen.push(c.clone());
        true
    });
    // Code outside the diff first: the diff is already in front of the
    // critic.
    out.sort_by_key(|c| changed.iter().any(|p| p == &c.path));
    out.truncate(PER_FINDING);
    out
}

fn clean(p: &str) -> String {
    let p = p.trim_matches('`').trim_start_matches("./");
    p.trim_end_matches(['.', '/']).to_string()
}

/// The symbols a finding names: what it puts in backticks, and longer
/// identifiers in its text. Used to find the line in a file it names
/// without one.
fn symbols(f: &Finding) -> Vec<String> {
    let text = format!("{} {}", f.title, f.body);
    let mut out: Vec<String> = Vec::new();
    for m in TICKED.captures_iter(&text) {
        let t = m[1].trim().trim_end_matches("()").to_string();
        if t.len() >= 3 && !t.contains('/') && !out.contains(&t) {
            out.push(t);
        }
    }
    for m in IDENT.captures_iter(&text) {
        let t = m[1].to_string();
        let looks_like_code = t.contains('_') || t.chars().skip(1).any(|c| c.is_ascii_uppercase());
        if looks_like_code && !out.contains(&t) {
            out.push(t);
        }
    }
    out.sort_by_key(|s| std::cmp::Reverse(s.len()));
    out
}

/// The lines of `text` a citation points at, numbered as in the file, as
/// many as fit in `room` characters.
fn excerpt(
    text: &str,
    cite: &Cite,
    symbols: &[String],
    room: usize,
) -> Option<(usize, usize, String)> {
    let lines: Vec<&str> = text.lines().collect();
    if lines.is_empty() {
        return None;
    }
    let (from, to) = match cite.lines {
        Some((s, e)) if s <= lines.len() => {
            if s == e {
                (
                    s.saturating_sub(AROUND).max(1),
                    (s + AROUND).min(lines.len()),
                )
            } else {
                (s, e.min(lines.len()).min(s + MAX_LINES - 1))
            }
        }
        Some(_) => return None,
        None => {
            let at = symbols.iter().find_map(|sym| {
                lines
                    .iter()
                    .position(|l| l.contains(sym.as_str()))
                    .map(|i| i + 1)
            })?;
            (
                at.saturating_sub(AROUND).max(1),
                (at + AROUND).min(lines.len()),
            )
        }
    };
    let mut body = String::new();
    let mut last = 0;
    for n in from..=to {
        let line = format!(
            "{n:>5} | {}\n",
            common::truncate_str(lines[n - 1], LINE_CHARS)
        );
        if body.len() + line.len() > room {
            break;
        }
        body.push_str(&line);
        last = n;
    }
    (last > 0).then_some((from, last, body))
}

/// The files the findings cite, at most [`MAX_FILES`], in order.
pub fn paths_to_read(findings: &[Finding], changed: &[String]) -> Vec<String> {
    let mut out: Vec<String> = Vec::new();
    for f in findings {
        for c in cites(f, changed) {
            if out.len() < MAX_FILES && !out.contains(&c.path) {
                out.push(c.path);
            }
        }
    }
    out
}

/// Each finding's excerpts, from the files as `read` returns them at the
/// head (`None` for a file that couldn't be read).
pub fn build<'a>(
    findings: &[Finding],
    changed: &[String],
    read: impl Fn(&str) -> Option<&'a str>,
) -> Excerpts {
    let mut out = Excerpts::new();
    let mut total = 0usize;
    for (i, f) in findings.iter().enumerate() {
        let syms = symbols(f);
        let mut block = String::new();
        for c in cites(f, changed) {
            let Some(text) = read(&c.path) else {
                continue;
            };
            let head = c.path.len() + 32;
            let room = FINDING_CHARS
                .saturating_sub(block.len())
                .min(TOTAL_CHARS.saturating_sub(total + block.len()))
                .saturating_sub(head);
            let Some((from, to, lines)) = excerpt(text, &c, &syms, room) else {
                continue;
            };
            block.push_str(&format!("`{}` lines {from}-{to}:\n{lines}", c.path));
        }
        if !block.is_empty() {
            total += block.len();
            out.insert(i, block);
        }
    }
    out
}

/// Reads the files the findings cite at the head and builds their excerpts.
pub async fn gather(
    github: &crate::clients::github::GitHubClient,
    owner: &str,
    repo: &str,
    head: &str,
    findings: &[Finding],
    changed: &[String],
) -> Excerpts {
    let mut texts: HashMap<String, String> = HashMap::new();
    for path in paths_to_read(findings, changed) {
        if let Ok(text) = github.read_file(owner, repo, &path, head).await {
            texts.insert(path, text);
        }
    }
    build(findings, changed, |p| texts.get(p).map(String::as_str))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn finding(file: &str, body: &str) -> Finding {
        Finding {
            file: file.into(),
            line: 3,
            severity: "high".into(),
            category: "bug".into(),
            title: "t".into(),
            body: body.into(),
            ..Default::default()
        }
    }

    fn numbered(n: usize, at: usize, line: &str) -> String {
        (1..=n)
            .map(|i| {
                if i == at {
                    format!("{line}\n")
                } else {
                    format!("// filler {i}\n")
                }
            })
            .collect()
    }

    #[test]
    fn a_cited_path_and_line_is_read_around_the_line() {
        let f = finding(
            "lib/names.ts",
            "The caller in web/branches/upsert.ts:40 rejects the stored name.",
        );
        let files: HashMap<String, String> = [(
            "web/branches/upsert.ts".to_string(),
            numbered(
                60,
                40,
                "  if (!isValidName(name)) throw new Error(\"bad\");",
            ),
        )]
        .into();
        let ex = build(&[f], &["lib/names.ts".into()], |p| {
            files.get(p).map(String::as_str)
        });
        let block = &ex[&0];
        assert!(
            block.contains("`web/branches/upsert.ts` lines 36-44"),
            "{block}"
        );
        assert!(
            block.contains("   40 |   if (!isValidName(name))"),
            "{block}"
        );
    }

    #[test]
    fn reads_a_bare_file_name_resolves_to_the_full_path() {
        let mut f = finding(
            "agents/engine.py",
            "the next turn sends the old id (engine.py:7) through `prev_id`",
        );
        f.reads = vec!["agents/llm/state.py:2-4".into()];
        let c = cites(&f, &["agents/engine.py".into()]);
        assert_eq!(
            c,
            vec![
                Cite {
                    path: "agents/llm/state.py".into(),
                    lines: Some((2, 4))
                },
                Cite {
                    path: "agents/engine.py".into(),
                    lines: Some((7, 7))
                },
            ]
        );
    }

    #[test]
    fn a_file_named_without_a_line_is_read_where_the_finding_s_symbol_is() {
        let f = finding(
            "lib/names.ts",
            "ArchivePolicy (web/utils/archive.ts) refines every saved branch with `isValidName`.",
        );
        let files: HashMap<String, String> = [(
            "web/utils/archive.ts".to_string(),
            numbered(
                30,
                20,
                "  excluded: z.array(z.string().refine(isValidName)),",
            ),
        )]
        .into();
        let ex = build(&[f], &[], |p| files.get(p).map(String::as_str));
        assert!(ex[&0].contains("   20 |   excluded: z.array"), "{}", ex[&0]);
    }

    #[test]
    fn a_finding_citing_nothing_readable_gets_no_excerpt() {
        let f = finding("lib/names.ts", "This might break some caller somewhere.");
        let g = finding(
            "lib/names.ts",
            "See web/gone.ts:12, which no longer exists.",
        );
        let ex = build(&[f, g], &[], |_| None);
        assert!(ex.is_empty());
    }

    #[test]
    fn excerpts_are_bounded() {
        let mut f = finding("a.ts", "x");
        f.reads = (0..6).map(|i| format!("pkg/f{i}.ts:1-500")).collect();
        assert_eq!(cites(&f, &[]).len(), PER_FINDING);
        let long = "y".repeat(1_000);
        let text: String = (0..600).map(|_| format!("{long}\n")).collect();
        let ex = build(&[f], &[], |_| Some(text.as_str()));
        assert!(ex[&0].len() <= FINDING_CHARS, "{}", ex[&0].len());
        assert!(ex[&0].lines().all(|l| l.len() <= LINE_CHARS + 16));
        let many: Vec<Finding> = (0..40)
            .map(|i| finding("a.ts", &format!("see pkg/m{i}.ts:10")))
            .collect();
        assert!(paths_to_read(&many, &[]).len() <= MAX_FILES);
        let ex = build(&many, &[], |_| Some(text.as_str()));
        assert!(ex.values().map(String::len).sum::<usize>() <= TOTAL_CHARS);
    }

    #[test]
    fn code_outside_the_diff_comes_first() {
        let f = finding(
            "lib/names.ts",
            "lib/names.ts:3 now rejects it, and web/caller.ts:9 passes stored names.",
        );
        let c = cites(&f, &["lib/names.ts".into()]);
        assert_eq!(c[0].path, "web/caller.ts");
    }
}
