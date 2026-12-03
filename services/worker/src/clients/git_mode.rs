//! The mode of every entry CoderHelm writes into a git tree.
//!
//! A tree written through GitHub's API names each entry's mode. Writing
//! every file as a plain file turned executable scripts into plain files
//! on every merge of the base and every edit, and would have turned a
//! symbolic link or a submodule into a text file. Every tree CoderHelm
//! writes takes its modes from here:
//!
//! - a path that is already in the tree the write is based on keeps the
//!   mode it has there ([`for_content`]);
//! - a new path takes the mode of the entry it was copied from (the other
//!   side of a merge, the other branch of a rebuild);
//! - only a new path with no source is a plain file;
//! - text is never written over a symbolic link or a submodule.
//!
//! A path both sides of a merge changed takes its mode as git merges it
//! ([`merged`]). A commit that still changes a path's mode says so
//! ([`changes`], [`with_trailer`]).
//!
//! The mode literals live only in this file: incident `xl` scans the rest
//! of the source for them.

use std::collections::{BTreeMap, HashMap};

use serde_json::{json, Value};

use super::github::GitEntry;

/// A plain file.
pub const FILE: &str = "100644";
/// An executable file.
pub const EXECUTABLE: &str = "100755";
/// A symbolic link (its blob is the link's target).
pub const SYMLINK: &str = "120000";
/// A submodule (its entry is a commit of another repository).
pub const SUBMODULE: &str = "160000";

/// The message of the commit that puts back modes CoderHelm dropped.
pub const RESTORE_MESSAGE: &str = "Restore file modes CoderHelm dropped";

/// Whether `mode` is a file's: plain or executable.
pub fn is_file(mode: &str) -> bool {
    mode == FILE || mode == EXECUTABLE
}

/// The mode in words.
pub fn named(mode: &str) -> &'static str {
    match mode {
        FILE => "a plain file",
        EXECUTABLE => "an executable file",
        SYMLINK => "a symbolic link",
        SUBMODULE => "a submodule",
        _ => "an entry of unknown mode",
    }
}

/// A new file with no source to copy a mode from (a screenshot, a file the
/// agent created): a plain file.
pub fn new_file(sha: impl Into<String>) -> GitEntry {
    GitEntry {
        mode: FILE.to_string(),
        kind: "blob".to_string(),
        sha: sha.into(),
    }
}

/// The source entries of files a sandbox build wrote: each path its archive
/// marks executable is the source of an executable file, so a new one is
/// committed executable ([`for_content`]). A path already in the tree keeps
/// its own mode.
pub fn archive_sources(executable: &[String]) -> HashMap<String, GitEntry> {
    executable
        .iter()
        .map(|p| {
            (
                p.clone(),
                GitEntry {
                    mode: EXECUTABLE.to_string(),
                    kind: "blob".to_string(),
                    sha: String::new(),
                },
            )
        })
        .collect()
}

/// The entry text written at `path` is committed as: the path's mode in the
/// tree the write is based on (`existing`), else the mode of the file it
/// was copied from (`source`), else a plain file. `Err` (the refusal the
/// writer reads) when the path, or its source, is a symbolic link or a
/// submodule: writing text there would replace it with a file.
pub fn for_content(
    path: &str,
    existing: Option<&GitEntry>,
    source: Option<&GitEntry>,
) -> Result<String, String> {
    let (e, how) = match (existing, source) {
        (Some(e), _) => (e, "is"),
        (None, Some(s)) => (s, "was copied from"),
        (None, None) => return Ok(FILE.to_string()),
    };
    if e.kind == "blob" && is_file(&e.mode) {
        return Ok(e.mode.clone());
    }
    Err(format!(
        "`{path}` {how} {} in the tree; writing text there would replace it with a file, \
         so nothing was written. Change what it points to instead.",
        named(&e.mode)
    ))
}

/// The mode of a path both sides of a merge kept, as git merges it: a side
/// that left the mode as it was at the common ancestor takes the other
/// side's; when both changed it, ours (the branch's) stands.
pub fn merged(ancestor: Option<&str>, ours: Option<&str>, theirs: Option<&str>) -> Option<String> {
    match (ours, theirs) {
        (Some(o), Some(t)) if ancestor == Some(o) => Some(t.to_string()),
        (Some(o), _) => Some(o.to_string()),
        (None, t) => t.map(String::from),
    }
}

/// Content writes laid over the tree they are based on, each with its mode:
/// `writes` holds each path with its new blob (`None` removes the path),
/// `existing` the paths' entries in the base tree, `sources` the entry a
/// new path was copied from. `Err` names a path whose write was refused
/// ([`for_content`]).
pub fn overlay(
    writes: &[(String, Option<String>)],
    existing: &HashMap<String, GitEntry>,
    sources: &HashMap<String, GitEntry>,
) -> Result<Vec<(String, Option<GitEntry>)>, String> {
    writes
        .iter()
        .map(|(path, blob)| match blob {
            None => Ok((path.clone(), None)),
            Some(sha) => {
                let mode = for_content(path, existing.get(path), sources.get(path))?;
                Ok((
                    path.clone(),
                    Some(GitEntry {
                        mode,
                        kind: "blob".to_string(),
                        sha: sha.clone(),
                    }),
                ))
            }
        })
        .collect()
}

/// The trees API's entry for `path` (`None` removes it). `Err` for an entry
/// whose mode isn't known: GitHub would refuse it, or worse, take a default.
pub fn tree_entry(path: &str, e: Option<&GitEntry>) -> Result<Value, String> {
    match e {
        Some(e) if e.mode.is_empty() || e.kind.is_empty() => Err(format!(
            "`{path}` has no known mode in the tree it came from; it wasn't written"
        )),
        Some(e) => Ok(json!({"path": path, "mode": e.mode, "type": e.kind, "sha": e.sha})),
        // A removal names no object; GitHub still asks for a mode.
        None => Ok(json!({"path": path, "mode": FILE, "type": "blob", "sha": Value::Null})),
    }
}

/// A path a commit kept under another mode than its first parent had.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ModeChange {
    pub path: String,
    pub from: String,
    pub to: String,
}

impl ModeChange {
    /// "`scripts/deploy.sh`: an executable file (100755) to a plain file
    /// (100644)".
    pub fn line(&self) -> String {
        format!(
            "`{}`: {} ({}) to {} ({})",
            self.path,
            named(&self.from),
            self.from,
            named(&self.to),
            self.to
        )
    }
}

/// Each path of `written` that is in `parent` too but under another mode.
pub fn changes<'a>(
    parent: impl Fn(&str) -> Option<&'a GitEntry>,
    written: &[(String, Option<GitEntry>)],
) -> Vec<ModeChange> {
    written
        .iter()
        .filter_map(|(path, e)| {
            let (before, after) = (parent(path)?, e.as_ref()?);
            (before.mode != after.mode).then(|| ModeChange {
                path: path.clone(),
                from: before.mode.clone(),
                to: after.mode.clone(),
            })
        })
        .collect()
}

/// The commit message with the modes it changes said at its end, so the
/// change is visible in the pull request's history.
pub fn with_trailer(message: &str, changes: &[ModeChange]) -> String {
    if changes.is_empty() {
        return message.to_string();
    }
    let mut m = format!("{}\n\nFile modes changed:", message.trim_end());
    for c in changes {
        m.push_str(&format!("\n- {}", c.line()));
    }
    m
}

/// One line for a run's log.
pub fn note(changes: &[ModeChange]) -> Option<String> {
    (!changes.is_empty()).then(|| {
        format!(
            "File modes changed: {}",
            changes
                .iter()
                .map(ModeChange::line)
                .collect::<Vec<_>>()
                .join("; ")
        )
    })
}

// ── Putting back modes an earlier commit dropped ──────────────────────────

/// A mode one of CoderHelm's commits dropped: the path, the commit, the
/// entry its first parent had and the one the commit wrote.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Dropped {
    pub path: String,
    pub commit: String,
    pub before: GitEntry,
    pub after: GitEntry,
}

/// The paths `commit` turned from an executable file, a symbolic link or a
/// submodule into a plain file, against its first parent.
pub fn dropped(
    commit: &str,
    parent: &HashMap<String, GitEntry>,
    after: &HashMap<String, GitEntry>,
) -> Vec<Dropped> {
    let mut out: Vec<Dropped> = after
        .iter()
        .filter_map(|(path, a)| {
            let b = parent.get(path)?;
            let lost = b.mode == EXECUTABLE || b.mode == SYMLINK || b.mode == SUBMODULE;
            (lost && a.mode == FILE && a.kind == "blob").then(|| Dropped {
                path: path.clone(),
                commit: commit.to_string(),
                before: b.clone(),
                after: a.clone(),
            })
        })
        .collect();
    out.sort_by(|x, y| x.path.cmp(&y.path));
    out
}

/// What the repair does with one dropped mode at the branch's head.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Repair {
    /// The entry the head gets back.
    Restore(GitEntry),
    /// Nothing to do: the path isn't a plain file at the head any more.
    Fine,
    /// Left as it is, with why; listed for a person.
    Leave(String),
}

/// One dropped mode against the branch's head: `head` is the path's entry
/// there, `person_since` whether a commit that isn't CoderHelm's touched
/// the path after the one that dropped its mode. Only the mode moves: an
/// executable gets its bit back on the head's own content; a symbolic
/// link only while its text is still the link's target, unchanged.
pub fn repair(d: &Dropped, head: Option<&GitEntry>, person_since: bool) -> Repair {
    let Some(h) = head else {
        return Repair::Fine;
    };
    if h.mode != FILE || h.kind != "blob" {
        return Repair::Fine;
    }
    if person_since {
        return Repair::Leave(format!(
            "`{}` was {} before CoderHelm's commit {}; a person changed it since, so it is left for them",
            d.path,
            named(&d.before.mode),
            short(&d.commit)
        ));
    }
    match d.before.mode.as_str() {
        EXECUTABLE => Repair::Restore(GitEntry {
            mode: EXECUTABLE.to_string(),
            kind: "blob".to_string(),
            sha: h.sha.clone(),
        }),
        SYMLINK if h.sha == d.before.sha => Repair::Restore(d.before.clone()),
        SYMLINK => Repair::Leave(format!(
            "`{}` was a symbolic link before CoderHelm's commit {}; its text changed since, \
             so the link's target isn't known",
            d.path,
            short(&d.commit)
        )),
        _ => Repair::Leave(format!(
            "`{}` was {} before CoderHelm's commit {}; it can't be set back from a file",
            d.path,
            named(&d.before.mode),
            short(&d.commit)
        )),
    }
}

/// The first drop of each path, oldest commit first (`drops` in commit
/// order).
pub fn first_drops(drops: Vec<Dropped>) -> BTreeMap<String, Dropped> {
    let mut out = BTreeMap::new();
    for d in drops {
        out.entry(d.path.clone()).or_insert(d);
    }
    out
}

/// The restore commit's message: what each path gets back.
pub fn restore_message(restored: &[(String, GitEntry)]) -> String {
    let mut m = format!("{RESTORE_MESSAGE}\n");
    for (path, e) in restored {
        m.push_str(&format!(
            "\n- `{path}`: back to {} ({})",
            named(&e.mode),
            e.mode
        ));
    }
    m
}

fn short(sha: &str) -> &str {
    &sha[..7.min(sha.len())]
}
