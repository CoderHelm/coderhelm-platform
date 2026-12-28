//! A round that goes on from the work its machine sent before: CoderHelm
//! keeps the last checkpoint, as whole files, and it is put into the round's
//! fresh copy as the commits it was. When the round starts from another
//! commit by now, the work is brought there; where the two clash nothing is
//! changed, and the person decides.

use std::collections::HashSet;
use std::path::Path;

use runner_api::upload::{UploadCommit, MODE_EXEC, MODE_FILE};

use crate::copies;
use crate::git::{self, GitError};

/// What Claude is told about it.
pub const PROMPT: &str = "\nThis round was begun before, and the commits on this branch after its base are what was done then. Read them first (git log, git diff), keep what is right and finish what is missing.\n";

/// What became of the earlier work in the copy.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Put {
    /// It is there, as this many commits on the round's base.
    There(usize),
    /// It clashes with the code the round starts from. The copy is as it was.
    Clashes,
}

/// Puts `commits`, made on `from`, into `worktree`, which is at `base`.
/// Changes to tracked files there that aren't committed go. Both commits are
/// in its repository. An error leaves the copy as it was, too.
pub fn put(
    worktree: &Path,
    from: &str,
    base: &str,
    commits: &[UploadCommit],
    index_dir: &Path,
) -> Result<Put, GitError> {
    // In a copy, git may write only the copy's own folder.
    let own = copies::of(worktree).map(|c| c.own);
    let index = own
        .as_deref()
        .unwrap_or(index_dir)
        .join(format!("goes-on-{:016x}.index", rand::random::<u64>()));
    let made = rebuild(worktree, from, commits, &index);
    crate::home::remove(&index);
    let (tip, n) = made?;
    if n == 0 {
        return Ok(Put::There(0));
    }
    if from == base {
        git::out(worktree, &["reset", "-q", "--hard", &tip])?;
        return Ok(Put::There(n));
    }
    // The setup command may have changed files the work changes too, or made
    // one that the work adds: such a file goes with the way over the work.
    let cleared = git::out(worktree, &["reset", "-q", "--hard", &tip]);
    git::out(worktree, &["reset", "-q", "--hard", base])?;
    cleared?;
    let range = format!("{from}..{tip}");
    let mut pick = git::committing(worktree);
    pick.args(["-c", "commit.gpgSign=false", "cherry-pick"])
        .args(["--allow-empty", "--keep-redundant-commits", &range]);
    if git::run(pick).is_ok() {
        return Ok(Put::There(n));
    }
    // Only lines that two sides changed are a clash. Whatever else stopped
    // git says nothing about newer commits.
    let clash = git::out(worktree, &["ls-files", "-u"]);
    let _ = git::out(worktree, &["cherry-pick", "--abort"]);
    git::out(worktree, &["reset", "-q", "--hard", base])?;
    match clash?.trim().is_empty() {
        true => Err(GitError { class: "failed" }),
        false => Ok(Put::Clashes),
    }
}

/// The commits again on `from`, without touching the copy: the last one, and
/// how many.
fn rebuild(
    worktree: &Path,
    from: &str,
    commits: &[UploadCommit],
    index: &Path,
) -> Result<(String, usize), GitError> {
    let failed = || GitError { class: "failed" };
    let git_in = |args: &[&str], sent: &[u8]| -> Result<String, GitError> {
        let mut c = git::committing(worktree);
        c.env("GIT_INDEX_FILE", index).args(args);
        let out = git::fed(c, sent)?;
        Ok(String::from_utf8_lossy(&out).trim().to_string())
    };
    git_in(&["read-tree", from], b"")?;
    let (mut tip, mut n) = (from.to_string(), 0);
    for c in commits.iter().filter(|c| !c.files.is_empty()) {
        // What went first: a file may have become a folder.
        let mut lines: Vec<u8> = Vec::new();
        for f in c.files.iter().filter(|f| f.deleted()) {
            lines.extend(format!("0 {}\t{}\0", "0".repeat(from.len()), f.path).bytes());
        }
        for f in c.files.iter().filter(|f| !f.deleted()) {
            // The server refuses links and other repositories already.
            if ![MODE_FILE, MODE_EXEC].contains(&f.mode.as_str()) {
                return Err(failed());
            }
            let bytes = f.bytes().ok_or_else(failed)?;
            let blob = git_in(&["hash-object", "-w", "--stdin"], &bytes)?;
            lines.extend(format!("{} {blob}\t{}\0", f.mode, f.path).bytes());
        }
        git_in(&["update-index", "-z", "--index-info"], &lines)?;
        // Git skips a path it won't have (`../x`, `.git/x`) and says nothing.
        let there = git_in(&["ls-files", "-z"], b"")?;
        let there: HashSet<&str> = there.split('\0').collect();
        let mut put = c.files.iter().filter(|f| !f.deleted());
        if !put.all(|f| there.contains(f.path.as_str())) {
            return Err(failed());
        }
        let tree = git_in(&["write-tree"], b"")?;
        let made = &["commit-tree", &tree, "-p", &tip, "-F", "-"];
        tip = git_in(made, c.message.as_bytes())?;
        n += 1;
    }
    Ok((tip, n))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sh(dir: &Path, args: &[&str]) -> String {
        let mut c = git::committing(dir);
        c.args(args);
        let out = git::run(c).unwrap_or_else(|e| panic!("git {args:?}: {}", e.class));
        String::from_utf8_lossy(&out.stdout).trim().to_string()
    }

    fn commit(dir: &Path, files: &[(&str, &str)]) -> String {
        for (path, text) in files {
            let at = dir.join(path);
            std::fs::create_dir_all(at.parent().unwrap()).unwrap();
            std::fs::write(at, text).unwrap();
        }
        sh(dir, &["add", "-A"]);
        sh(dir, &["commit", "-q", "-m", "A change"]);
        sh(dir, &["rev-parse", "HEAD"])
    }

    /// A repository with a first commit, and its folder.
    fn repo(name: &str) -> (std::path::PathBuf, String) {
        let dir = std::env::temp_dir().join(format!("goes-on-{name}-{}", rand::random::<u32>()));
        std::fs::create_dir_all(&dir).unwrap();
        sh(&dir, &["init", "-q", "-b", "main"]);
        let base = commit(
            &dir,
            &[
                ("src/cart.ts", "one\ntwo\nthree\nfour\nfive\nsix\n"),
                ("old name.ts", "old\n"),
            ],
        );
        (dir, base)
    }

    /// The work as a machine sends it: a change, a new file, one that went,
    /// and one that runs.
    fn sent(dir: &Path, base: &str) -> (Vec<UploadCommit>, String) {
        commit(
            dir,
            &[("src/cart.ts", "ONE\ntwo\nthree\nfour\nfive\nsix\n")],
        );
        std::fs::remove_file(dir.join("old name.ts")).unwrap();
        commit(
            dir,
            &[("old name.ts/new.ts", "new\n"), ("run.sh", "#!/bin/sh\n")],
        );
        sh(dir, &["update-index", "--chmod=+x", "run.sh"]);
        sh(dir, &["commit", "-q", "-m", "It runs"]);
        let commits = crate::upload::commits_to(dir, base, "HEAD").unwrap();
        let tree = sh(dir, &["rev-parse", "HEAD^{tree}"]);
        sh(dir, &["reset", "-q", "--hard", base]);
        (commits, tree)
    }

    #[test]
    fn the_copy_has_the_work_as_it_was_sent() {
        let (dir, base) = repo("same");
        let (commits, tree) = sent(&dir, &base);
        assert_eq!(commits.len(), 3);
        let r = put(&dir, &base, &base, &commits, &std::env::temp_dir());
        assert_eq!(r, Ok(Put::There(3)));
        assert_eq!(sh(&dir, &["rev-parse", "HEAD^{tree}"]), tree);
        assert_eq!(sh(&dir, &["status", "--porcelain"]), "");
        assert_eq!(sh(&dir, &["log", "-1", "--format=%s"]), "It runs");
        // Sent again from here, it is the same work.
        let again = crate::upload::commits_to(&dir, &base, "HEAD").unwrap();
        assert_eq!(again, commits);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn the_work_comes_to_the_commit_the_round_starts_from_now() {
        let (dir, from) = repo("moved");
        let (commits, _) = sent(&dir, &from);
        let base = commit(
            &dir,
            &[("src/cart.ts", "one\ntwo\nthree\nfour\nfive\nSIX\n")],
        );
        let r = put(&dir, &from, &base, &commits, &std::env::temp_dir());
        assert_eq!(r, Ok(Put::There(3)));
        let cart = std::fs::read_to_string(dir.join("src/cart.ts")).unwrap();
        assert_eq!(cart, "ONE\ntwo\nthree\nfour\nfive\nSIX\n");
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn work_that_clashes_leaves_the_copy_as_it_was() {
        let (dir, from) = repo("clash");
        let (commits, _) = sent(&dir, &from);
        let base = commit(&dir, &[("src/cart.ts", "1\ntwo\nthree\nfour\nfive\nsix\n")]);
        let r = put(&dir, &from, &base, &commits, &std::env::temp_dir());
        assert_eq!(r, Ok(Put::Clashes));
        assert_eq!(sh(&dir, &["rev-parse", "HEAD"]), base);
        assert_eq!(sh(&dir, &["status", "--porcelain"]), "");
        std::fs::remove_dir_all(dir).unwrap();
    }

    /// The setup command made what the work adds, too: no clash with newer
    /// commits, and the work's own is there.
    #[test]
    fn what_setup_made_in_the_way_is_no_clash() {
        for folder in [false, true] {
            let (dir, from) = repo("way");
            let (commits, _) = sent(&dir, &from);
            let base = commit(&dir, &[("later.ts", "later\n")]);
            let way = dir.join("run.sh");
            let way = if folder {
                std::fs::create_dir(&way).unwrap();
                way.join("cache")
            } else {
                way
            };
            std::fs::write(way, "made by setup\n").unwrap();
            let r = put(&dir, &from, &base, &commits, &std::env::temp_dir());
            assert_eq!(r, Ok(Put::There(3)), "{folder}");
            let run = std::fs::read_to_string(dir.join("run.sh")).unwrap();
            assert_eq!(run, "#!/bin/sh\n");
            assert!(dir.join("later.ts").exists());
            std::fs::remove_dir_all(dir).unwrap();
        }
    }

    #[test]
    fn a_link_or_a_path_outside_the_copy_is_never_written() {
        let (dir, base) = repo("odd");
        let file = |path: &str, mode: &str| runner_api::upload::FileChange {
            path: path.into(),
            mode: mode.into(),
            content_b64: Some(runner_api::upload::encode(b"/etc/hosts")),
        };
        for f in [
            file("link", "120000"),
            file("../out.ts", MODE_FILE),
            file(".git/config", MODE_FILE),
        ] {
            let path = f.path.clone();
            let commits = [UploadCommit {
                message: "Odd".into(),
                files: vec![f],
            }];
            let r = put(&dir, &base, &base, &commits, &std::env::temp_dir());
            assert!(r.is_err(), "{path}: {r:?}");
            assert_eq!(sh(&dir, &["rev-parse", "HEAD"]), base, "{path}");
            assert_eq!(sh(&dir, &["status", "--porcelain"]), "", "{path}");
        }
        std::fs::remove_dir_all(dir).unwrap();
    }
}
