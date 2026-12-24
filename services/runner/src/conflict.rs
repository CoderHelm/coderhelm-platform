//! A round that settles a merge conflict on this machine.
//!
//! The pull request's branch and its base changed the same lines, so the
//! base can't be brought in by code alone. The runner brings it into the
//! run's copy with git, keeps that (markers and all) as one local commit,
//! and Claude settles the files both sides changed on top of it, with the
//! repository's own tests at hand on the merged code.
//!
//! What uploads is only that: the settled files and anything else Claude
//! changed after the base came in, never the base's own commits. Every
//! reader of the round's change goes through `crate::upload`, which asks
//! [`started`] where the change begins. The server makes the merge commit
//! itself, from both sides and these files.

use std::path::{Path, PathBuf};

use runner_api::run::MergeAsk;
use serde::{Deserialize, Serialize};

use crate::git::{self, GitError};

/// Where the round's own work starts, kept in the copy's git folder.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Started {
    /// The local commit that holds the base brought in.
    pub at: String,
    /// The files both sides changed.
    pub files: Vec<String>,
}

fn record(worktree: &Path) -> Option<PathBuf> {
    let p = git::out(
        worktree,
        &["rev-parse", "--git-path", "coderhelm-merge.json"],
    )
    .ok()?;
    Some(worktree.join(p.trim()))
}

/// The conflict round this copy is in, when it is one.
pub fn started(worktree: &Path) -> Option<Started> {
    serde_json::from_slice(&std::fs::read(record(worktree)?).ok()?).ok()
}

/// Brings the base into the copy, whose HEAD is the pull request's. The
/// base's commit is in the clone already ([`git::fetch_commit`]).
pub fn start(worktree: &Path, ask: &MergeAsk) -> Result<Started, GitError> {
    let failed = || GitError { class: "failed" };
    let merged = git::out(
        worktree,
        &[
            "-c",
            "merge.conflictStyle=diff3",
            "merge",
            "--squash",
            "--no-commit",
            &ask.base_sha,
        ],
    );
    let open = git::out(worktree, &["diff", "--name-only", "--diff-filter=U"])?;
    if merged.is_err() && open.trim().is_empty() {
        return Err(failed());
    }
    // A lockfile is its package manager's to write: it starts as the base
    // has it, never with markers in it.
    for f in open.lines().filter(|f| runner_api::scan::is_lockfile(f)) {
        let _ = git::out(worktree, &["checkout", &ask.base_sha, "--", f]);
    }
    git::commit_all(worktree, "Bring the base branch in")?;
    let s = Started {
        at: git::out(worktree, &["rev-parse", "HEAD"])?
            .trim()
            .to_string(),
        files: ask.files.clone(),
    };
    let path = record(worktree).ok_or_else(failed)?;
    std::fs::write(path, serde_json::to_vec(&s).map_err(|_| failed())?).map_err(|_| failed())?;
    Ok(s)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::home;

    fn git_ok(dir: &Path, args: &[&str]) -> String {
        git::out(dir, args).unwrap().trim().to_string()
    }

    /// Both sides change one line of `cart.ts`; the base also changes
    /// `other.ts`. Only the settled file is the round's.
    #[test]
    fn only_the_settled_files_are_the_rounds_never_the_bases_commits() {
        let _h = home::testenv::home("conflict");
        home::ensure().unwrap();
        let repo = home::root().join("repo");
        std::fs::create_dir_all(&repo).unwrap();
        git_ok(&repo, &["init", "-q", "-b", "main"]);
        git_ok(&repo, &["config", "user.email", "ana@fernway.example"]);
        git_ok(&repo, &["config", "user.name", "Ana Moreau"]);
        let write = |f: &str, t: &str| std::fs::write(repo.join(f), t).unwrap();
        write("cart.ts", "const max = 1;\n");
        write("other.ts", "a\n");
        git::commit_all(&repo, "start").unwrap();
        let first = git_ok(&repo, &["rev-parse", "HEAD"]);
        git_ok(&repo, &["checkout", "-q", "-b", "feature"]);
        write("cart.ts", "const max = 2;\n");
        git::commit_all(&repo, "two").unwrap();
        let head = git_ok(&repo, &["rev-parse", "HEAD"]);
        git_ok(&repo, &["checkout", "-q", "main"]);
        write("cart.ts", "const max = 3;\n");
        write("other.ts", "b\n");
        git::commit_all(&repo, "three").unwrap();
        let base = git_ok(&repo, &["rev-parse", "HEAD"]);
        git_ok(&repo, &["checkout", "-q", "feature"]);
        assert!(started(&repo).is_none());

        start(
            &repo,
            &MergeAsk {
                base_sha: base,
                files: vec!["cart.ts".into()],
            },
        )
        .unwrap();
        let open = std::fs::read_to_string(repo.join("cart.ts")).unwrap();
        assert!(
            open.contains("<<<<<<<") && open.contains("|||||||"),
            "{open}"
        );
        assert_eq!(
            std::fs::read_to_string(repo.join("other.ts")).unwrap(),
            "b\n"
        );

        // Setup puts the default branch's files in for a while: the merge
        // is still there after it.
        let begin = crate::mainline::Start {
            base: head.clone(),
            main: Some(first),
            origin: None,
        };
        let cart = || std::fs::read_to_string(repo.join("cart.ts")).unwrap();
        let during = begin.prepare(&repo, &repo, &home::root().join("fresh/run_1"), cart);
        assert_eq!(during.unwrap().unwrap(), "const max = 1;\n");
        assert_eq!(cart(), open);
        assert!(started(&repo).is_some());

        write("cart.ts", "const max = 3; // was 2 here\n");
        git::commit_all(&repo, "settle the limit").unwrap();
        let c = crate::upload::commits(&repo, &head).unwrap();
        // The settled files as they stand, then the round's own commits.
        assert_eq!(c.len(), 2);
        assert!(
            c.iter().flat_map(|c| &c.files).all(|f| f.path == "cart.ts"),
            "the base's own files never upload"
        );
        assert_eq!(
            c[0].files[0].content_b64, c[1].files[0].content_b64,
            "both carry the settled text, never the markers"
        );
    }
}
