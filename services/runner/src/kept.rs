//! The work of a run that ended under the machine: cancelled, or gone on
//! elsewhere while this copy still had changes nobody had. The copy goes,
//! as always; what was in it stays here as one patch per repository
//! (`~/.coderhelm/kept`), named in the run's log. When git can't make the
//! patch, the copy itself moves there instead, and the log says so: work is
//! never dropped without a word. It never leaves the machine, and goes with
//! everything else when the machine is removed.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::time::SystemTime;

use crate::{git, home, runlog};

/// The newest patches (and copies) kept.
const MOST: usize = 20;

pub fn dir() -> PathBuf {
    home::root().join("kept")
}

/// Everything `worktree` has beyond `base`, committed or not, as a patch;
/// `None` when it has nothing, or CoderHelm has all of it (`sent`, a tree).
fn patch(
    worktree: &Path,
    base: &str,
    sent: Option<&String>,
) -> Result<Option<Vec<u8>>, git::GitError> {
    let tip = git::snapshot(worktree, &home::state_dir(), "Work kept")?;
    if sent.is_some() && tree_of(worktree, &tip).as_ref() == sent {
        return Ok(None);
    }
    let p = git::out_bytes(worktree, &["diff", "--binary", "--no-ext-diff", base, &tip])?;
    Ok((!p.is_empty()).then_some(p))
}

fn stem(run: &str, ticket: &str, repo: &str) -> String {
    let plain = |s: &str| -> String {
        s.chars()
            .map(|c| if c.is_ascii_alphanumeric() { c } else { '-' })
            .collect()
    };
    let name = repo.rsplit('/').next().unwrap_or(repo);
    format!("{}-{}-{}", plain(ticket), plain(name), plain(run))
}

/// The patches kept of this run's `repo`, by the names they get.
fn names(run: &str, ticket: &str, repo: &str) -> impl Iterator<Item = PathBuf> {
    let stem = stem(run, ticket, repo);
    let more = (2..=MOST).map({
        let stem = stem.clone();
        move |n| format!("{stem}-{n}.patch")
    });
    std::iter::once(format!("{stem}.patch"))
        .chain(more)
        .map(|n| dir().join(n))
}

/// The newest patch kept of this run's `repo`, and when it was.
pub fn newest(run: &str, ticket: &str, repo: &str) -> Option<(SystemTime, PathBuf)> {
    names(run, ticket, repo)
        .filter_map(|p| Some((std::fs::metadata(&p).ok()?.modified().ok()?, p)))
        .max()
}

/// The tree of each repository's work as CoderHelm took it last.
fn sent_file(run: &str) -> PathBuf {
    home::runs_state_dir().join(run).join("sent.json")
}

fn sent_trees(run: &str) -> BTreeMap<String, String> {
    let b = std::fs::read(sent_file(run)).unwrap_or_default();
    serde_json::from_slice(&b).unwrap_or_default()
}

fn tree_of(copy: &Path, commit: &str) -> Option<String> {
    let tree = git::out(copy, &["rev-parse", &format!("{commit}^{{tree}}")]).ok()?;
    Some(tree.trim().to_string())
}

/// CoderHelm has `repo` as it is at `commit` in `copy`: nothing of that is
/// kept here as work nobody has.
pub fn sent(run: &str, repo: &str, copy: &Path, commit: &str) {
    let mut trees = sent_trees(run);
    match tree_of(copy, commit) {
        Some(t) => trees.insert(repo.to_string(), t),
        None => trees.remove(repo),
    };
    let made = serde_json::to_vec(&trees).map_err(std::io::Error::other);
    if made
        .and_then(|b| home::write_private(&sent_file(run), &b))
        .is_err()
    {
        crate::log::event("sent_not_noted", &[("run", run)]);
    }
}

/// Keeps the work of `run`, one patch for each `(repo, copy, base)` that
/// has any, and says where in its log. A copy no patch could be made of is
/// kept whole. Answers what was kept.
pub fn keep(run: &str, ticket: &str, copies: &[(&str, &Path, &str)]) -> Vec<PathBuf> {
    let mut out = Vec::new();
    let had = sent_trees(run);
    for (repo, copy, base) in copies {
        let name = repo.rsplit('/').next().unwrap_or(repo);
        let stem = stem(run, ticket, repo);
        // Never over other work of the same run.
        let first = dir().join(format!("{stem}.patch"));
        let to = names(run, ticket, repo).find(|p| !p.exists());
        let to = to.unwrap_or(first);
        let made = home::private_dir(&dir())
            .map_err(|_| "folder")
            .and_then(|()| patch(copy, base, had.get(*repo)).map_err(|e| e.class))
            .and_then(|p| match p {
                None => Ok(false),
                Some(b)
                    if newest(run, ticket, repo)
                        .and_then(|(_, p)| std::fs::read(p).ok())
                        .is_some_and(|had| had == b) =>
                {
                    Ok(false)
                }
                Some(b) => home::write_private(&to, &b)
                    .map(|()| true)
                    .map_err(|_| "write"),
            });
        match made {
            Ok(true) => {}
            Ok(false) => continue,
            Err(why) => {
                crate::log::event("work_not_kept", &[("run", run), ("error", why)]);
                home::remove(&to);
                if crate::handover::keeps(copy) {
                    // Its person took it over: it stays where it is.
                    continue;
                }
                let whole = dir().join(&stem);
                home::remove(&whole);
                // Its files only: git's in it may say what the run wanted,
                // and the clone they point to can go.
                crate::copies::drop_nested(copy);
                home::remove(&copy.join(".git"));
                if std::fs::rename(copy, &whole).is_ok() {
                    runlog::write(
                        run,
                        "kept",
                        &format!(
                            "Its unsent work in {name} couldn't be made into a patch. \
                             All of its files are kept instead, without git's: {}",
                            whole.display()
                        ),
                    );
                    out.push(whole);
                } else {
                    runlog::write(
                        run,
                        "error",
                        &format!("Its unsent work in {name} couldn't be kept on this machine."),
                    );
                }
                continue;
            }
        }
        runlog::write(
            run,
            "kept",
            &format!(
                "Its unsent work is kept here. In your clone of {name}: git apply {}",
                to.display()
            ),
        );
        out.push(to);
    }
    trim();
    out
}

fn trim() {
    let Ok(d) = std::fs::read_dir(dir()) else {
        return;
    };
    let mut all: Vec<(SystemTime, PathBuf)> = d
        .flatten()
        .filter_map(|e| Some((e.metadata().ok()?.modified().ok()?, e.path())))
        .collect();
    all.sort();
    let over = all.len().saturating_sub(MOST);
    for (_, p) in &all[..over] {
        home::remove(p);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sh(dir: &Path, args: &[&str]) -> String {
        let o = std::process::Command::new("git")
            .current_dir(dir)
            .args([
                "-c",
                "user.name=Priya",
                "-c",
                "user.email=priya@example.com",
            ])
            .args(["-c", "commit.gpgsign=false"])
            .args(args)
            .output()
            .unwrap();
        assert!(o.status.success(), "{args:?}: {o:?}");
        String::from_utf8_lossy(&o.stdout).trim().to_string()
    }

    #[test]
    fn work_nobody_has_stays_as_a_patch_that_applies() {
        let _h = home::testenv::home("kept");
        let repo = home::root().join("copy");
        std::fs::create_dir_all(&repo).unwrap();
        sh(&repo, &["init", "-q"]);
        std::fs::write(repo.join("cart.ts"), "one\n").unwrap();
        sh(&repo, &["add", "-A"]);
        sh(&repo, &["commit", "-qm", "base"]);
        let base = sh(&repo, &["rev-parse", "HEAD"]);
        let copies = [("fernway/shop", repo.as_path(), base.as_str())];
        // Nothing done: nothing kept.
        assert!(keep("r1", "FERN-12", &copies).is_empty());

        // One commit, one edit and one new file.
        std::fs::write(repo.join("cart.ts"), "one\ntwo\n").unwrap();
        sh(&repo, &["commit", "-qam", "two"]);
        std::fs::write(repo.join("cart.ts"), "one\ntwo\nthree\n").unwrap();
        std::fs::write(repo.join("icon.bin"), [0u8, 159, 146, 150]).unwrap();
        let kept = keep("r1", "FERN-12", &copies);
        assert_eq!(kept.len(), 1);
        assert!(kept[0].ends_with("FERN-12-shop-r1.patch"), "{kept:?}");
        let (log, _) = runlog::read_from("r1", 0);
        assert!(log.iter().any(|l| l.text.contains("git apply")), "{log:?}");

        let clone = home::root().join("mine");
        std::fs::create_dir_all(&clone).unwrap();
        sh(&clone, &["clone", "-q", &repo.to_string_lossy(), "."]);
        sh(&clone, &["checkout", "-q", &base]);
        sh(&clone, &["apply", &kept[0].to_string_lossy()]);
        let now = std::fs::read_to_string(clone.join("cart.ts")).unwrap();
        assert_eq!(now, "one\ntwo\nthree\n");
        assert_eq!(std::fs::read(clone.join("icon.bin")).unwrap().len(), 4);
    }

    /// What CoderHelm took is no work that was never sent, however the copy
    /// got to it. One more change makes it that.
    #[test]
    fn work_that_was_sent_is_not_kept() {
        let _h = home::testenv::home("kept-sent");
        let repo = home::root().join("copy");
        std::fs::create_dir_all(&repo).unwrap();
        sh(&repo, &["init", "-q"]);
        std::fs::write(repo.join("cart.ts"), "one\n").unwrap();
        sh(&repo, &["add", "-A"]);
        sh(&repo, &["commit", "-qm", "base"]);
        let base = sh(&repo, &["rev-parse", "HEAD"]);
        let copies = [("fernway/shop", repo.as_path(), base.as_str())];
        std::fs::write(repo.join("cart.ts"), "one\ntwo\n").unwrap();
        let tip = git::snapshot(&repo, &home::state_dir(), "sent").unwrap();
        sent("r1", "fernway/shop", &repo, &tip);
        assert!(keep("r1", "FERN-12", &copies).is_empty());
        sh(&repo, &["commit", "-qam", "the same, committed"]);
        assert!(keep("r1", "FERN-12", &copies).is_empty());
        // Another run's word doesn't count, and neither does an older one.
        assert_eq!(keep("r2", "FERN-12", &copies).len(), 1);
        std::fs::write(repo.join("cart.ts"), "one\ntwo\nthree\n").unwrap();
        assert_eq!(keep("r1", "FERN-12", &copies).len(), 1);
    }

    /// A clone whose person set their name and email globally, on a machine
    /// where git can't make them up: the runner's commits need neither.
    #[test]
    fn work_is_kept_where_git_knows_nobody() {
        let _h = home::testenv::home("kept-nobody");
        let repo = home::root().join("copy");
        std::fs::create_dir_all(&repo).unwrap();
        sh(&repo, &["init", "-q"]);
        sh(&repo, &["config", "user.useConfigOnly", "true"]);
        std::fs::write(repo.join("cart.ts"), "one\n").unwrap();
        sh(&repo, &["add", "-A"]);
        sh(&repo, &["commit", "-qm", "base"]);
        let base = sh(&repo, &["rev-parse", "HEAD"]);
        assert!(git::out(&repo, &["commit", "--allow-empty", "-qm", "x"]).is_err());

        std::fs::write(repo.join("cart.ts"), "two\n").unwrap();
        let kept = keep("r1", "FERN-12", &[("fernway/shop", &repo, &base)]);
        assert_eq!(kept.len(), 1);
        assert!(kept[0].ends_with("FERN-12-shop-r1.patch"), "{kept:?}");
        // The end of a round too, and a name the clone has stays.
        sh(&repo, &["config", "user.name", "Priya Raman"]);
        assert!(git::commit_all(&repo, "work").unwrap());
        assert!(!git::uncommitted(&repo));
        assert_eq!(
            sh(&repo, &["log", "-1", "--format=%an, %ae"]),
            "Priya Raman, run@coderhelm.invalid"
        );
    }

    #[test]
    fn a_copy_no_patch_can_be_made_of_is_kept_whole_and_said() {
        let _h = home::testenv::home("kept-whole");
        let repo = home::root().join("copy");
        std::fs::create_dir_all(&repo).unwrap();
        sh(&repo, &["init", "-q"]);
        std::fs::write(repo.join("cart.ts"), "one\n").unwrap();
        sh(&repo, &["add", "-A"]);
        sh(&repo, &["commit", "-qm", "base"]);
        std::fs::write(repo.join("cart.ts"), "two\n").unwrap();
        // A base git doesn't have.
        let gone = "0123456789012345678901234567890123456789";
        let kept = keep("r1", "FERN-12", &[("fernway/shop", &repo, gone)]);
        assert_eq!(kept.len(), 1);
        assert!(!repo.exists());
        let saved = std::fs::read_to_string(kept[0].join("cart.ts")).unwrap();
        assert_eq!(saved, "two\n");
        assert!(!kept[0].join(".git").exists());
        let (log, _) = runlog::read_from("r1", 0);
        assert!(
            log.iter()
                .any(|l| l.text.contains("All of its files are kept")),
            "{log:?}"
        );
    }
}
