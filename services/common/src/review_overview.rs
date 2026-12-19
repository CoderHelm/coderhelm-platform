//! The "PR Overview" a review leads with: one sentence on what the pull
//! request does, a few bullets of what it changes, and one short line per
//! changed file. The reviewer writes it with its findings
//! ([`ModelOverview`]); [`build`] holds it to the diff (only files the diff
//! changed, in its order, each with a line even when the model left one
//! out), [`markdown`] renders it for the GitHub review, and the session
//! record keeps it for the dashboard ([`to_attr`], [`of_item`]).
//!
//! GitHub lists a pull request's files by name, so a reader meets a test
//! before the code it tests and a helper before the change that needed
//! it. The reviewer also sorts the files into a few groups in the order a
//! person should read them ([`ModelGroup`]): the core of the change first,
//! then what it touches, then tests and configuration. [`build`] holds the
//! groups to the diff too: every changed file sits in exactly one group,
//! a file the model left out goes to a last "Other changes" group, and a
//! path the diff didn't change is dropped. With no groups the overview is
//! the file table it always was.
//!
//! Code moved between files unchanged ([`crate::review_moves`]) is listed
//! on its own, so a reader knows those lines were already there.

use std::collections::HashMap;

use aws_sdk_dynamodb::types::AttributeValue;
use serde::Deserialize;

/// Longest overview sentence, in bytes.
pub const MAX_SUMMARY: usize = 300;
/// Most "Changes" bullets.
pub const MAX_CHANGES: usize = 8;
/// Longest bullet, in bytes.
pub const MAX_CHANGE: usize = 200;
/// Longest file description, in bytes.
pub const MAX_DESCRIPTION: usize = 140;
/// Longest path kept, in bytes.
pub const MAX_PATH: usize = 300;
/// Most file rows kept (the rest are counted in `files_total`).
pub const MAX_FILES: usize = 100;
/// Above this many rows the table is folded in a `<details>`.
pub const FOLD_AFTER: usize = 15;

/// What the model wrote, as it wrote it.
#[derive(Debug, Clone, Default, Deserialize)]
pub struct ModelOverview {
    #[serde(default)]
    pub summary: String,
    #[serde(default)]
    pub changes: Vec<String>,
    #[serde(default)]
    pub files: Vec<ModelFile>,
    /// The changed files in reading order, a few groups.
    #[serde(default)]
    pub groups: Vec<ModelGroup>,
}

/// One group of the reading order, as the model wrote it.
#[derive(Debug, Clone, Default, Deserialize)]
pub struct ModelGroup {
    #[serde(default)]
    pub title: String,
    /// Why these files go together, or why to read them here.
    #[serde(default)]
    pub why: String,
    #[serde(default)]
    pub files: Vec<String>,
}

#[derive(Debug, Clone, Default, Deserialize)]
pub struct ModelFile {
    #[serde(default)]
    pub path: String,
    #[serde(default)]
    pub description: String,
}

/// One file the diff changed.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ChangedFile {
    pub path: String,
    /// GitHub's word: added, removed, modified, renamed.
    pub status: String,
    pub additions: u64,
    pub deletions: u64,
}

/// Pure: the changed files of a compare (`files[]` of GitHub's compare API).
pub fn changed_files(compare: &serde_json::Value) -> Vec<ChangedFile> {
    compare["files"]
        .as_array()
        .map(|files| {
            files
                .iter()
                .filter_map(|f| {
                    let path = f["filename"].as_str()?;
                    Some(ChangedFile {
                        path: path.to_string(),
                        status: f["status"].as_str().unwrap_or("").to_string(),
                        additions: f["additions"].as_u64().unwrap_or(0),
                        deletions: f["deletions"].as_u64().unwrap_or(0),
                    })
                })
                .collect()
        })
        .unwrap_or_default()
}

/// Most groups in the reading order; more fold into "Other changes".
pub const MAX_GROUPS: usize = 8;
/// Longest group title, in bytes.
pub const MAX_GROUP_TITLE: usize = 80;
/// Longest "why" line of a group, in bytes.
pub const MAX_GROUP_WHY: usize = 200;
/// The last group's title: files the model put in no group.
pub const OTHER_GROUP: &str = "Other changes";

/// One group of the reading order, held to the diff.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Group {
    pub title: String,
    pub why: String,
    /// Paths of changed files, each in one group only.
    pub files: Vec<String>,
}

/// Code moved from one file to another unchanged.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Moved {
    pub from: String,
    pub to: String,
    pub lines: usize,
}

impl From<&crate::review_moves::Move> for Moved {
    fn from(m: &crate::review_moves::Move) -> Self {
        Moved {
            from: line(&m.from, MAX_PATH),
            to: line(&m.to, MAX_PATH),
            lines: m.lines,
        }
    }
}

/// One row of the "Reviewed Changes" table.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FileRow {
    pub path: String,
    pub description: String,
}

/// The overview as posted and shown.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Overview {
    pub summary: String,
    pub changes: Vec<String>,
    /// At most [`MAX_FILES`], in the diff's order.
    pub files: Vec<FileRow>,
    /// How many files the diff changed.
    pub files_total: usize,
    /// The kept files in reading order; empty when the reviewer gave none.
    pub groups: Vec<Group>,
    /// Code moved between files unchanged, largest first.
    pub moves: Vec<Moved>,
}

impl Overview {
    pub fn is_empty(&self) -> bool {
        self.summary.is_empty() && self.changes.is_empty() && self.files.is_empty()
    }
}

/// Pure: one line, at most `max` bytes, cut on a char boundary.
fn line(text: &str, max: usize) -> String {
    let one = text.split_whitespace().collect::<Vec<_>>().join(" ");
    if one.len() <= max {
        return one;
    }
    crate::rendered::clip_bytes(&one, max)
}

/// Pure: what a file's row says when the model wrote nothing for it.
pub fn fallback_description(f: &ChangedFile) -> String {
    match f.status.as_str() {
        "added" => format!("New file (+{})", f.additions),
        "removed" => "Removed".into(),
        "renamed" if f.additions + f.deletions == 0 => "Renamed".into(),
        "renamed" => format!("Renamed and changed (+{}/-{})", f.additions, f.deletions),
        _ => format!("Changed (+{}/-{})", f.additions, f.deletions),
    }
}

/// Pure: the overview held to the diff. The summary is its first sentence;
/// a file the model described that the diff didn't change is dropped; a
/// changed file it didn't describe gets [`fallback_description`].
pub fn build(model: &ModelOverview, changed: &[ChangedFile]) -> Overview {
    let summary = {
        let prose = model
            .summary
            .split_whitespace()
            .collect::<Vec<_>>()
            .join(" ");
        let first = crate::prose::first_sentences(&prose, 1, MAX_SUMMARY);
        line(if first.is_empty() { &prose } else { first }, MAX_SUMMARY)
    };
    let changes = model
        .changes
        .iter()
        .map(|c| line(c.trim().trim_start_matches(['-', '*']).trim(), MAX_CHANGE))
        .filter(|c| !c.is_empty())
        .take(MAX_CHANGES)
        .collect();
    let described: HashMap<&str, &str> = model
        .files
        .iter()
        .map(|f| (f.path.trim().trim_matches('`'), f.description.trim()))
        .filter(|(p, d)| !p.is_empty() && !d.is_empty())
        .collect();
    let files: Vec<FileRow> = changed
        .iter()
        .take(MAX_FILES)
        .map(|f| FileRow {
            path: line(&f.path, MAX_PATH),
            description: match described.get(f.path.as_str()) {
                Some(d) => line(d, MAX_DESCRIPTION),
                None => fallback_description(f),
            },
        })
        .collect();
    let groups = groups(&model.groups, &files);
    Overview {
        summary,
        changes,
        files,
        files_total: changed.len(),
        groups,
        moves: Vec::new(),
    }
}

/// Pure: the model's groups held to the kept file rows. Each row's path
/// lands in one group (the first that names it); a path no row has is
/// dropped; a group left with no files is dropped; rows no group named go,
/// in the diff's order, to a last [`OTHER_GROUP`]. No groups from the model
/// (or none naming a changed file) gives none.
fn groups(model: &[ModelGroup], rows: &[FileRow]) -> Vec<Group> {
    let mut placed: std::collections::HashSet<&str> = std::collections::HashSet::new();
    let mut out: Vec<Group> = Vec::new();
    for g in model {
        let files: Vec<String> = g
            .files
            .iter()
            .map(|p| p.trim().trim_matches('`'))
            .filter_map(|p| rows.iter().find(|r| r.path == p))
            .filter(|r| placed.insert(r.path.as_str()))
            .map(|r| r.path.clone())
            .collect();
        if files.is_empty() {
            continue;
        }
        if out.len() == MAX_GROUPS {
            // Past the cap: back to the pool for "Other changes".
            for f in &files {
                placed.remove(f.as_str());
            }
            continue;
        }
        let title = line(g.title.trim(), MAX_GROUP_TITLE);
        out.push(Group {
            title: if title.is_empty() {
                format!("Part {}", out.len() + 1)
            } else {
                title
            },
            why: line(g.why.trim(), MAX_GROUP_WHY),
            files,
        });
    }
    if out.is_empty() {
        return out;
    }
    let rest: Vec<String> = rows
        .iter()
        .filter(|r| !placed.contains(r.path.as_str()))
        .map(|r| r.path.clone())
        .collect();
    if !rest.is_empty() {
        out.push(Group {
            title: OTHER_GROUP.to_string(),
            why: String::new(),
            files: rest,
        });
    }
    out
}

/// Pure: text safe inside a markdown table cell.
fn cell(text: &str) -> String {
    text.replace('\\', "\\\\")
        .replace('|', "\\|")
        .replace(['\n', '\r'], " ")
}

/// Pure: a path as inline code, whatever backticks it holds.
fn code(path: &str) -> String {
    format!("`{}`", cell(&path.replace('`', "'")))
}

/// Pure: the overview as the GitHub review's opening section. Empty when the
/// overview is.
pub fn markdown(o: &Overview) -> String {
    if o.is_empty() {
        return String::new();
    }
    let mut out = String::from("## PR Overview\n");
    if !o.summary.is_empty() {
        out.push_str(&format!("\n{}\n", o.summary));
    }
    if !o.changes.is_empty() {
        out.push_str("\n**Changes**\n");
        for c in &o.changes {
            out.push_str(&format!("- {c}\n"));
        }
    }
    if !o.moves.is_empty() {
        out.push_str("\n**Moved without changes**\n");
        for m in &o.moves {
            out.push_str(&format!(
                "- {} {} from {} to {}\n",
                m.lines,
                if m.lines == 1 { "line" } else { "lines" },
                code(&m.from),
                code(&m.to)
            ));
        }
    }
    if !o.files.is_empty() {
        let count = if o.files_total == 1 {
            "1 changed file".to_string()
        } else {
            format!("{} changed files", o.files_total)
        };
        let mut table = if o.groups.is_empty() {
            out.push_str(&format!("\n**Reviewed Changes**\n\n{count}.\n"));
            let mut table = String::from("\n| File | Description |\n| --- | --- |\n");
            for f in &o.files {
                table.push_str(&format!(
                    "| {} | {} |\n",
                    code(&f.path),
                    cell(&f.description)
                ));
            }
            table
        } else {
            out.push_str(&format!(
                "\n**Read in this order**\n\n{count}, in {} {}.\n",
                o.groups.len(),
                if o.groups.len() == 1 {
                    "group"
                } else {
                    "groups"
                }
            ));
            reading_order(o)
        };
        let more = o.files_total.saturating_sub(o.files.len());
        if more > 0 {
            table.push_str(&format!(
                "\nAnd {more} more {}.\n",
                if more == 1 { "file" } else { "files" }
            ));
        }
        if o.files.len() > FOLD_AFTER {
            out.push_str(&format!(
                "\n<details>\n<summary>Show a summary per file</summary>\n{table}\n</details>\n"
            ));
        } else {
            out.push_str(&table);
        }
    }
    out
}

/// Pure: the groups as a numbered list, each file with its line.
fn reading_order(o: &Overview) -> String {
    let described: HashMap<&str, &str> = o
        .files
        .iter()
        .map(|f| (f.path.as_str(), f.description.as_str()))
        .collect();
    let mut out = String::from("\n");
    for (i, g) in o.groups.iter().enumerate() {
        let title = cell(&g.title);
        if g.why.is_empty() {
            out.push_str(&format!("{}. **{title}**\n", i + 1));
        } else {
            out.push_str(&format!("{}. **{title}**: {}\n", i + 1, cell(&g.why)));
        }
        for f in &g.files {
            let d = described.get(f.as_str()).copied().unwrap_or("");
            out.push_str(&format!("   - {}: {}\n", code(f), cell(d)));
        }
    }
    out
}

fn s(v: &str) -> AttributeValue {
    AttributeValue::S(v.to_string())
}

/// The overview as one session-record attribute.
pub fn to_attr(o: &Overview) -> AttributeValue {
    let files = o
        .files
        .iter()
        .map(|f| {
            AttributeValue::M(HashMap::from([
                ("path".to_string(), s(&f.path)),
                ("description".to_string(), s(&f.description)),
            ]))
        })
        .collect();
    AttributeValue::M(HashMap::from([
        ("summary".to_string(), s(&o.summary)),
        (
            "changes".to_string(),
            AttributeValue::L(o.changes.iter().map(|c| s(c)).collect()),
        ),
        ("files".to_string(), AttributeValue::L(files)),
        (
            "files_total".to_string(),
            AttributeValue::N(o.files_total.to_string()),
        ),
        (
            "groups".to_string(),
            AttributeValue::L(
                o.groups
                    .iter()
                    .map(|g| {
                        AttributeValue::M(HashMap::from([
                            ("title".to_string(), s(&g.title)),
                            ("why".to_string(), s(&g.why)),
                            (
                                "files".to_string(),
                                AttributeValue::L(g.files.iter().map(|f| s(f)).collect()),
                            ),
                        ]))
                    })
                    .collect(),
            ),
        ),
        (
            "moves".to_string(),
            AttributeValue::L(
                o.moves
                    .iter()
                    .map(|m| {
                        AttributeValue::M(HashMap::from([
                            ("from".to_string(), s(&m.from)),
                            ("to".to_string(), s(&m.to)),
                            ("lines".to_string(), AttributeValue::N(m.lines.to_string())),
                        ]))
                    })
                    .collect(),
            ),
        ),
    ]))
}

/// Pure: the overview a session record holds, if any. Read back with the
/// same caps it was written with.
pub fn of_item(item: &HashMap<String, AttributeValue>) -> Option<Overview> {
    let m = item.get("overview")?.as_m().ok()?;
    let text =
        |v: Option<&AttributeValue>| v.and_then(|v| v.as_s().ok()).cloned().unwrap_or_default();
    let list = |k: &str| {
        m.get(k)
            .and_then(|v| v.as_l().ok())
            .cloned()
            .unwrap_or_default()
    };
    let changes: Vec<String> = list("changes")
        .iter()
        .filter_map(|v| v.as_s().ok().cloned())
        .take(MAX_CHANGES)
        .collect();
    let files: Vec<FileRow> = list("files")
        .iter()
        .filter_map(|v| v.as_m().ok())
        .map(|f| FileRow {
            path: text(f.get("path")),
            description: text(f.get("description")),
        })
        .take(MAX_FILES)
        .collect();
    let files_total = m
        .get("files_total")
        .and_then(|v| v.as_n().ok())
        .and_then(|n| n.parse().ok())
        .unwrap_or(files.len())
        .max(files.len());
    let groups: Vec<Group> = list("groups")
        .iter()
        .filter_map(|v| v.as_m().ok())
        .map(|g| Group {
            title: text(g.get("title")),
            why: text(g.get("why")),
            files: g
                .get("files")
                .and_then(|v| v.as_l().ok())
                .map(|l| l.iter().filter_map(|v| v.as_s().ok().cloned()).collect())
                .unwrap_or_default(),
        })
        .filter(|g| !g.files.is_empty())
        .take(MAX_GROUPS + 1)
        .collect();
    let moves: Vec<Moved> = list("moves")
        .iter()
        .filter_map(|v| v.as_m().ok())
        .map(|m| Moved {
            from: text(m.get("from")),
            to: text(m.get("to")),
            lines: m
                .get("lines")
                .and_then(|v| v.as_n().ok())
                .and_then(|n| n.parse().ok())
                .unwrap_or(0),
        })
        .filter(|m| !m.from.is_empty() && !m.to.is_empty())
        .take(crate::review_moves::MAX_MOVES)
        .collect();
    let o = Overview {
        summary: text(m.get("summary")),
        changes,
        files,
        files_total,
        groups,
        moves,
    };
    (!o.is_empty()).then_some(o)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn changed(path: &str, status: &str) -> ChangedFile {
        ChangedFile {
            path: path.into(),
            status: status.into(),
            additions: 4,
            deletions: 1,
        }
    }

    fn model(files: &[(&str, &str)]) -> ModelOverview {
        ModelOverview {
            summary: "Sorts orders before filtering them. It also renames a helper.".into(),
            changes: vec!["- Sort first".into(), "".into(), "Rename `helper`".into()],
            files: files
                .iter()
                .map(|(p, d)| ModelFile {
                    path: p.to_string(),
                    description: d.to_string(),
                })
                .collect(),
            groups: Vec::new(),
        }
    }

    fn group(title: &str, why: &str, files: &[&str]) -> ModelGroup {
        ModelGroup {
            title: title.into(),
            why: why.into(),
            files: files.iter().map(|f| f.to_string()).collect(),
        }
    }

    #[test]
    fn groups_hold_every_changed_file_once_in_reading_order() {
        let diff = vec![
            changed("src/a_test.rs", "modified"),
            changed("src/sort.rs", "modified"),
            changed("src/list.rs", "modified"),
            changed("README.md", "modified"),
        ];
        let mut m = model(&[("src/sort.rs", "Sorts first")]);
        m.groups = vec![
            group(
                "Sorting",
                "The change itself",
                &["`src/sort.rs`", "src/invented.rs"],
            ),
            group("Callers", "", &["src/list.rs", "src/sort.rs"]),
            group("Nothing real", "dropped", &["src/invented.rs"]),
            group("", "Proves it", &["src/a_test.rs"]),
        ];
        let o = build(&m, &diff);
        assert_eq!(
            o.groups,
            vec![
                Group {
                    title: "Sorting".into(),
                    why: "The change itself".into(),
                    files: vec!["src/sort.rs".into()],
                },
                Group {
                    title: "Callers".into(),
                    why: "".into(),
                    files: vec!["src/list.rs".into()],
                },
                Group {
                    title: "Part 3".into(),
                    why: "Proves it".into(),
                    files: vec!["src/a_test.rs".into()],
                },
                Group {
                    title: OTHER_GROUP.into(),
                    why: "".into(),
                    files: vec!["README.md".into()],
                },
            ]
        );
        let md = markdown(&o);
        assert!(
            md.contains("**Read in this order**\n\n4 changed files, in 4 groups.\n"),
            "{md}"
        );
        assert!(
            md.contains("1. **Sorting**: The change itself\n   - `src/sort.rs`: Sorts first\n"),
            "{md}"
        );
        assert!(
            md.contains("4. **Other changes**\n   - `README.md`: Changed (+4/-1)\n"),
            "{md}"
        );
        assert!(!md.contains("| File | Description |"), "{md}");
        // The order is the reader's, not the diff's.
        assert!(md.find("src/sort.rs").unwrap() < md.find("src/a_test.rs").unwrap());
    }

    #[test]
    fn no_usable_groups_keeps_the_table_and_extra_groups_fold_into_other() {
        let diff = vec![changed("a.rs", "modified"), changed("b.rs", "modified")];
        let mut m = model(&[]);
        m.groups = vec![group("Invented", "", &["c.rs"])];
        let o = build(&m, &diff);
        assert!(o.groups.is_empty());
        assert!(markdown(&o).contains("| File | Description |"));

        let diff: Vec<ChangedFile> = (0..(MAX_GROUPS + 3))
            .map(|i| changed(&format!("f{i}.rs"), "modified"))
            .collect();
        m.groups = (0..(MAX_GROUPS + 3))
            .map(|i| group(&format!("g{i}"), "", &[&format!("f{i}.rs")]))
            .collect();
        let o = build(&m, &diff);
        assert_eq!(o.groups.len(), MAX_GROUPS + 1);
        assert_eq!(o.groups[MAX_GROUPS].title, OTHER_GROUP);
        assert_eq!(o.groups[MAX_GROUPS].files.len(), 3);
        let placed: usize = o.groups.iter().map(|g| g.files.len()).sum();
        assert_eq!(placed, diff.len());
    }

    #[test]
    fn moves_render_and_everything_survives_the_record() {
        let diff = vec![
            changed("src/a.rs", "modified"),
            changed("src/b.rs", "added"),
        ];
        let mut m = model(&[]);
        m.groups = vec![group("Move", "Moves the total", &["src/b.rs"])];
        let mut o = build(&m, &diff);
        o.moves = vec![Moved::from(&crate::review_moves::Move {
            from: "src/a.rs".into(),
            to: "src/b.rs".into(),
            lines: 12,
            ranges: vec![(1, 14)],
        })];
        let md = markdown(&o);
        assert!(
            md.contains("**Moved without changes**\n- 12 lines from `src/a.rs` to `src/b.rs`\n"),
            "{md}"
        );
        let item = HashMap::from([("overview".to_string(), to_attr(&o))]);
        assert_eq!(of_item(&item), Some(o));
        // A record written before groups and moves still reads.
        let old = Overview {
            summary: "x".into(),
            files_total: 0,
            ..Default::default()
        };
        let mut attr = to_attr(&old);
        if let AttributeValue::M(map) = &mut attr {
            map.remove("groups");
            map.remove("moves");
        }
        let item = HashMap::from([("overview".to_string(), attr)]);
        assert_eq!(of_item(&item), Some(old));
    }

    #[test]
    fn the_overview_is_held_to_the_diff() {
        let diff = vec![
            changed("src/a.rs", "modified"),
            changed("src/new.rs", "added"),
        ];
        let o = build(
            &model(&[
                ("src/a.rs", "Sorts before the filter"),
                ("src/invented.rs", "Not in the diff"),
            ]),
            &diff,
        );
        assert_eq!(o.summary, "Sorts orders before filtering them.");
        assert_eq!(o.changes, vec!["Sort first", "Rename `helper`"]);
        assert_eq!(
            o.files,
            vec![
                FileRow {
                    path: "src/a.rs".into(),
                    description: "Sorts before the filter".into()
                },
                FileRow {
                    path: "src/new.rs".into(),
                    description: "New file (+4)".into()
                },
            ]
        );
        assert_eq!(o.files_total, 2);
        assert!(build(&ModelOverview::default(), &[]).is_empty());
    }

    #[test]
    fn caps_hold() {
        let diff: Vec<ChangedFile> = (0..(MAX_FILES + 7))
            .map(|i| changed(&format!("f{i}.rs"), "modified"))
            .collect();
        let mut m = model(&[("f0.rs", &"long words ".repeat(100))]);
        m.changes = (0..20).map(|i| format!("change {i}")).collect();
        m.summary = "x".repeat(2_000);
        let o = build(&m, &diff);
        assert_eq!(o.files.len(), MAX_FILES);
        assert_eq!(o.files_total, MAX_FILES + 7);
        assert_eq!(o.changes.len(), MAX_CHANGES);
        assert!(o.summary.len() <= MAX_SUMMARY);
        assert!(o.files[0].description.len() <= MAX_DESCRIPTION);
        let md = markdown(&o);
        assert!(md.contains("And 7 more files."), "{md}");
    }

    #[test]
    fn a_small_pr_renders_an_open_table() {
        let o = build(
            &model(&[("src/a.rs", "Sorts | filters")]),
            &[changed("src/a.rs", "modified")],
        );
        let md = markdown(&o);
        assert_eq!(
            md,
            "## PR Overview\n\nSorts orders before filtering them.\n\n**Changes**\n- Sort first\n\
             - Rename `helper`\n\n**Reviewed Changes**\n\n1 changed file.\n\n\
             | File | Description |\n| --- | --- |\n| `src/a.rs` | Sorts \\| filters |\n"
        );
        assert!(!md.contains("<details>"));
    }

    #[test]
    fn a_large_pr_folds_the_table() {
        let diff: Vec<ChangedFile> = (0..(FOLD_AFTER + 1))
            .map(|i| changed(&format!("f{i}.rs"), "modified"))
            .collect();
        let md = markdown(&build(&model(&[]), &diff));
        assert!(md.contains("<details>\n<summary>Show a summary per file</summary>"));
        assert!(md.trim_end().ends_with("</details>"));
        assert!(md.contains("| `f0.rs` | Changed (+4/-1) |"));
        // The summary and bullets stay outside the fold.
        let fold = md.find("<details>").unwrap();
        assert!(md.find("**Changes**").unwrap() < fold);
        let at_limit: Vec<ChangedFile> = diff[..FOLD_AFTER].to_vec();
        assert!(!markdown(&build(&model(&[]), &at_limit)).contains("<details>"));
    }

    #[test]
    fn fallbacks_say_what_happened_to_the_file() {
        let mut f = changed("a", "removed");
        assert_eq!(fallback_description(&f), "Removed");
        f.status = "renamed".into();
        f.additions = 0;
        f.deletions = 0;
        assert_eq!(fallback_description(&f), "Renamed");
        f.status = "modified".into();
        assert_eq!(fallback_description(&f), "Changed (+0/-0)");
    }

    #[test]
    fn cells_never_break_the_table() {
        let o = Overview {
            summary: String::new(),
            changes: vec![],
            files: vec![FileRow {
                path: "we`ird|path".into(),
                description: "a\nb | c".into(),
            }],
            files_total: 1,
            ..Default::default()
        };
        let md = markdown(&o);
        assert!(md.contains("| `we'ird\\|path` | a b \\| c |"), "{md}");
        assert_eq!(markdown(&Overview::default()), "");
    }

    #[test]
    fn the_session_keeps_it_as_written() {
        let o = build(
            &model(&[("src/a.rs", "Sorts")]),
            &[changed("src/a.rs", "modified"), changed("b.rs", "added")],
        );
        let item = HashMap::from([("overview".to_string(), to_attr(&o))]);
        assert_eq!(of_item(&item), Some(o));
        assert_eq!(of_item(&HashMap::new()), None);
        let empty = HashMap::from([("overview".to_string(), to_attr(&Overview::default()))]);
        assert_eq!(of_item(&empty), None);
    }

    #[test]
    fn changed_files_read_the_compare() {
        let compare = serde_json::json!({"files": [
            {"filename": "a.rs", "status": "modified", "additions": 3, "deletions": 2},
            {"status": "added"}
        ]});
        assert_eq!(
            changed_files(&compare),
            vec![ChangedFile {
                path: "a.rs".into(),
                status: "modified".into(),
                additions: 3,
                deletions: 2
            }]
        );
        assert!(changed_files(&serde_json::json!({})).is_empty());
    }
}
