//! Code a pull request moved from one file to another without changing it,
//! found by a scan of the diff with no model.
//!
//! GitHub shows a moved function as a deletion in one file and an addition
//! in another. A reader then reads the same lines twice, and the reviewer
//! reads the addition as new code and can raise findings on lines that
//! were already in the repository, unchanged. [`detect`] matches runs of
//! removed lines against runs of added lines in other files, after
//! trimming indentation, so a function moved into a module one level
//! deeper still counts. Only whole windows of [`WINDOW`] meaningful lines
//! match, so a stray `}` or a common import never makes a move.
//!
//! A move inside one file is left out: a block wrapped in a new `if` or
//! re-indented looks the same as a reorder, and calling it "moved" would
//! hide a real change. Code copied without being removed is left out too:
//! a copy is new code and is reviewed as new code.
//!
//! The overview lists the moves ([`crate::review_overview`]), and the
//! reviewer is told the moved line ranges ([`prompt_section`]) so it reviews
//! the move (the imports and callers it needs, what it can still reach),
//! not the moved code as if it were new.

use std::collections::{BTreeMap, HashMap};

/// Lines a match needs, after blank lines are skipped.
pub const WINDOW: usize = 6;
/// Of a window's lines, how many must carry real code (four or more
/// letters or digits) for the window to count.
const MEANINGFUL: usize = 3;
/// Most moves kept, largest first.
pub const MAX_MOVES: usize = 20;
/// Most line ranges named per move in the reviewer's prompt.
const MAX_RANGES: usize = 3;

/// Code moved unchanged from one file to another.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Move {
    /// The file the lines were removed from.
    pub from: String,
    /// The file they were added to.
    pub to: String,
    /// How many added lines in `to` match removed lines in `from`.
    pub lines: usize,
    /// The matching line ranges in `to`, first and last line, in order.
    pub ranges: Vec<(u64, u64)>,
}

/// One changed line of a patch.
struct Changed {
    /// Line number on its side (old for removed, new for added).
    no: u64,
    /// Trimmed, inner whitespace collapsed.
    text: String,
}

/// A run of consecutive removed lines, or of consecutive added lines, in
/// one hunk. Blank lines are skipped and do not end a run.
type Run = Vec<Changed>;

fn norm(line: &str) -> String {
    line.split_whitespace().collect::<Vec<_>>().join(" ")
}

/// Pure: a patch's runs of removed lines and runs of added lines.
fn runs(patch: &str) -> (Vec<Run>, Vec<Run>) {
    let (mut removed, mut added) = (Vec::new(), Vec::new());
    let (mut cur_removed, mut cur_added): (Run, Run) = (Vec::new(), Vec::new());
    let (mut old, mut new) = (0u64, 0u64);
    let mut in_hunk = false;
    let flush = |run: &mut Run, into: &mut Vec<Run>| {
        if !run.is_empty() {
            into.push(std::mem::take(run));
        }
    };
    for l in patch.lines() {
        if let Some(rest) = l.strip_prefix("@@ -") {
            flush(&mut cur_removed, &mut removed);
            flush(&mut cur_added, &mut added);
            let mut parts = rest.split(' ');
            let start = |p: Option<&str>| {
                p.and_then(|s| s.trim_start_matches('+').split(',').next())
                    .and_then(|n| n.parse().ok())
                    .unwrap_or(0)
            };
            old = start(parts.next());
            new = start(parts.next());
            in_hunk = true;
            continue;
        }
        // Header lines before the first hunk, and "\ No newline at end of file".
        if !in_hunk || l.starts_with('\\') {
            continue;
        }
        if let Some(text) = l.strip_prefix('-') {
            let text = norm(text);
            if !text.is_empty() {
                cur_removed.push(Changed { no: old, text });
            }
            old += 1;
        } else if let Some(text) = l.strip_prefix('+') {
            let text = norm(text);
            if !text.is_empty() {
                cur_added.push(Changed { no: new, text });
            }
            new += 1;
        } else {
            // A context line ends both runs.
            flush(&mut cur_removed, &mut removed);
            flush(&mut cur_added, &mut added);
            old += 1;
            new += 1;
        }
    }
    flush(&mut cur_removed, &mut removed);
    flush(&mut cur_added, &mut added);
    (removed, added)
}

fn meaningful(window: &[Changed]) -> bool {
    window
        .iter()
        .filter(|c| c.text.chars().filter(|ch| ch.is_alphanumeric()).count() >= 4)
        .count()
        >= MEANINGFUL
}

fn key(window: &[Changed]) -> String {
    window
        .iter()
        .map(|c| c.text.as_str())
        .collect::<Vec<_>>()
        .join("\n")
}

/// Pure: the moves in a diff, given each changed file's name and patch
/// (`review_marks::files_of` shape). Largest first, at most [`MAX_MOVES`].
pub fn detect(files: &[(String, String)]) -> Vec<Move> {
    let parsed: Vec<(&str, Vec<Run>, Vec<Run>)> = files
        .iter()
        .map(|(path, patch)| {
            let (r, a) = runs(patch);
            (path.as_str(), r, a)
        })
        .collect();
    // Every meaningful window of removed lines, and the files it came from.
    let mut removed: HashMap<String, Vec<&str>> = HashMap::new();
    for (path, runs, _) in &parsed {
        for run in runs {
            for w in run.windows(WINDOW).filter(|w| meaningful(w)) {
                let from = removed.entry(key(w)).or_default();
                if !from.contains(path) {
                    from.push(path);
                }
            }
        }
    }
    if removed.is_empty() {
        return Vec::new();
    }
    // Added lines covered by a window removed from another file, per pair.
    let mut moved: BTreeMap<(&str, &str), Vec<u64>> = BTreeMap::new();
    for (to, _, runs) in &parsed {
        for run in runs {
            let mut from_of: Vec<Option<&str>> = vec![None; run.len()];
            for (i, w) in run.windows(WINDOW).enumerate() {
                if !meaningful(w) {
                    continue;
                }
                let Some(from) = removed
                    .get(&key(w))
                    .and_then(|fs| fs.iter().find(|f| *f != to))
                else {
                    continue;
                };
                for slot in &mut from_of[i..i + WINDOW] {
                    slot.get_or_insert(from);
                }
            }
            for (c, from) in run.iter().zip(from_of) {
                if let Some(from) = from {
                    moved.entry((from, to)).or_default().push(c.no);
                }
            }
        }
    }
    let mut out: Vec<Move> = moved
        .into_iter()
        .filter(|(_, lines)| lines.len() >= WINDOW)
        .map(|((from, to), mut lines)| {
            lines.sort_unstable();
            lines.dedup();
            Move {
                from: from.to_string(),
                to: to.to_string(),
                lines: lines.len(),
                ranges: ranges(&lines),
            }
        })
        .collect();
    out.sort_by(|a, b| b.lines.cmp(&a.lines).then_with(|| a.to.cmp(&b.to)));
    out.truncate(MAX_MOVES);
    out
}

/// Pure: sorted line numbers as ranges. Blank lines were skipped, so a gap
/// of up to two lines still joins a range.
fn ranges(lines: &[u64]) -> Vec<(u64, u64)> {
    let mut out: Vec<(u64, u64)> = Vec::new();
    for &n in lines {
        match out.last_mut() {
            Some((_, end)) if n <= *end + 3 => *end = n,
            _ => out.push((n, n)),
        }
    }
    out
}

/// Pure: the moves as a section of the reviewer's prompt. Empty when there
/// are none.
pub fn prompt_section(moves: &[Move]) -> String {
    if moves.is_empty() {
        return String::new();
    }
    let mut s = String::from(
        "\n## Moved code\nA scan of the diff (no model) found these lines moved from one file to \
         another with only indentation changed. They were already in the repository. Review the \
         move: what the code needs at its new place (imports, visibility, callers that still point \
         at the old place) and anything the move changes. Do not raise findings on the moved lines \
         themselves as if they were new code.\n",
    );
    for m in moves {
        let at = m
            .ranges
            .iter()
            .take(MAX_RANGES)
            .map(|(a, b)| {
                if a == b {
                    format!("{a}")
                } else {
                    format!("{a}-{b}")
                }
            })
            .collect::<Vec<_>>()
            .join(", ");
        s.push_str(&format!(
            "- {} lines from `{}` to `{}` (lines {at})\n",
            m.lines, m.from, m.to
        ));
    }
    s
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A function long enough to count as a move.
    const BODY: [&str; 7] = [
        "fn total(items: &[Item]) -> u64 {",
        "    let mut sum = 0;",
        "",
        "    for item in items {",
        "        sum += item.price * item.count;",
        "    }",
        "    sum",
    ];

    fn patch(start: u64, sign: char, lines: &[&str], indent: &str) -> String {
        let n = lines.len();
        let header = if sign == '-' {
            format!("@@ -{start},{n} +{start},0 @@")
        } else {
            format!("@@ -{start},0 +{start},{n} @@")
        };
        let mut p = header;
        for l in lines {
            p.push_str(&format!("\n{sign}{indent}{l}"));
        }
        p
    }

    fn files(list: &[(&str, String)]) -> Vec<(String, String)> {
        list.iter()
            .map(|(p, s)| (p.to_string(), s.clone()))
            .collect()
    }

    #[test]
    fn a_function_moved_to_another_file_is_found() {
        let diff = files(&[
            ("src/cart.rs", patch(10, '-', &BODY, "")),
            ("src/pricing/total.rs", patch(1, '+', &BODY, "    ")),
        ]);
        let moves = detect(&diff);
        assert_eq!(
            moves,
            vec![Move {
                from: "src/cart.rs".into(),
                to: "src/pricing/total.rs".into(),
                lines: 6,
                ranges: vec![(1, 7)],
            }]
        );
        let section = prompt_section(&moves);
        assert!(
            section.contains("- 6 lines from `src/cart.rs` to `src/pricing/total.rs` (lines 1-7)")
        );
        assert!(section.contains("Do not raise findings on the moved lines"));
    }

    #[test]
    fn a_changed_line_in_the_moved_code_is_not_part_of_the_move() {
        let mut changed = BODY.to_vec();
        changed.push("}");
        changed.push("fn tax(sum: u64) -> u64 { sum / 5 }");
        changed.push("fn shipping(weight: u64) -> u64 { weight * 3 }");
        let diff = files(&[
            ("a.rs", patch(1, '-', &BODY, "")),
            ("b.rs", patch(1, '+', &changed, "")),
        ]);
        let moves = detect(&diff);
        assert_eq!(moves.len(), 1);
        assert_eq!(moves[0].lines, 6, "{moves:?}");
    }

    #[test]
    fn short_or_trivial_blocks_and_moves_inside_one_file_are_left_out() {
        // Fewer than a window of lines.
        let short = &BODY[..4];
        assert!(detect(&files(&[
            ("a.rs", patch(1, '-', short, "")),
            ("b.rs", patch(1, '+', short, "")),
        ]))
        .is_empty());
        // Braces and one-word lines only.
        let braces = ["}", "}", "]);", "{", "end", "})"];
        assert!(detect(&files(&[
            ("a.rs", patch(1, '-', &braces, "")),
            ("b.rs", patch(1, '+', &braces, "")),
        ]))
        .is_empty());
        // A block re-indented in the same file.
        let one = format!(
            "{}\n{}",
            patch(10, '-', &BODY, ""),
            patch(10, '+', &BODY, "    ")
        );
        assert!(detect(&files(&[("a.rs", one)])).is_empty());
        // Added with nothing removed: a copy is new code.
        assert!(detect(&files(&[("b.rs", patch(1, '+', &BODY, ""))])).is_empty());
    }

    #[test]
    fn context_lines_split_runs_and_headers_are_ignored() {
        let p = "diff --git a/x b/x\n--- a/x\n+++ b/x\n@@ -3,4 +3,4 @@\n-one two three\n keep this\n-four five six\n\\ No newline at end of file";
        let (removed, added) = runs(p);
        assert_eq!(removed.len(), 2);
        assert_eq!(removed[0][0].no, 3);
        assert_eq!(removed[1][0].no, 5);
        assert!(added.is_empty());
    }

    #[test]
    fn ranges_join_small_gaps() {
        assert_eq!(ranges(&[1, 2, 4, 5, 20, 21]), vec![(1, 5), (20, 21)]);
        assert!(prompt_section(&[]).is_empty());
    }
}
