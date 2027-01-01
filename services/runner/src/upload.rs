//! A round's commits as an [`UploadRequest`]: each commit from `base_sha`
//! to HEAD as whole file contents (base64) with their modes, and deletions,
//! never git objects. The diff hash is `runner_api::upload::diff_hash` of
//! exactly these commits; the round's last `diff` summary carries the same
//! hash, so the upload binds to the progress the server saw.

use std::path::Path;

use runner_api::upload::{self, FileChange, UploadCommit, UploadKind, UploadRequest};

use crate::git::{self, GitError};

/// The commits since `base_sha`, folded to at most
/// [`upload::MAX_COMMITS`] (later ones merge into the last kept commit).
pub fn commits(worktree: &Path, base_sha: &str) -> Result<Vec<UploadCommit>, GitError> {
    commits_to(worktree, base_sha, "HEAD")
}

/// [`commits`], leaving out every path that is, or is inside, one of the
/// person's local files brought along (`crate::project`): those never
/// leave the machine, even when a commit added them.
pub fn commits_without(
    worktree: &Path,
    base_sha: &str,
    brought: &[String],
) -> Result<Vec<UploadCommit>, GitError> {
    commits_to_without(worktree, base_sha, "HEAD", brought)
}

/// [`commits`] up to `tip` (a checkpoint's snapshot) instead of HEAD.
pub fn commits_to(
    worktree: &Path,
    base_sha: &str,
    tip: &str,
) -> Result<Vec<UploadCommit>, GitError> {
    commits_to_without(worktree, base_sha, tip, &[])
}

/// [`commits_to`] without the brought files.
pub fn commits_to_without(
    worktree: &Path,
    base_sha: &str,
    tip: &str,
    brought: &[String],
) -> Result<Vec<UploadCommit>, GitError> {
    // A conflict round's work starts after the base came in, and it always
    // sends the files both sides changed, as they stand (`crate::conflict`).
    let merge = crate::conflict::started(worktree);
    let base_sha = merge.as_ref().map_or(base_sha, |m| m.at.as_str());
    let shas = git::commits_between(worktree, base_sha, tip)?;
    let mut out: Vec<UploadCommit> = Vec::new();
    if let Some(m) = &merge {
        out.push(UploadCommit {
            message: "Merge the base branch".into(),
            files: m
                .files
                .iter()
                .filter_map(|f| {
                    let mode = git::out(worktree, &["ls-tree", tip, "--", f]).ok()?;
                    let mode = mode.split_whitespace().next()?.to_string();
                    Some(FileChange {
                        path: f.clone(),
                        mode,
                        content_b64: Some(upload::encode(&git::blob(worktree, tip, f).ok()?)),
                    })
                })
                .collect(),
        });
        out.retain(|c| !c.files.is_empty());
    }
    let mut changes = Vec::new();
    for sha in &shas {
        changes.push((sha, git::changes(worktree, sha)?));
    }
    let all = changes.iter().flat_map(|(_, all)| all);
    let all: std::collections::BTreeSet<&String> = all.map(|ch| &ch.path).collect();
    let all: Vec<String> = all.into_iter().cloned().collect();
    let left_out = crate::nested::left_out_of(worktree, &all)?;
    for (sha, all) in changes {
        let mut files = Vec::new();
        for ch in all {
            if runner_api::project::is_brought(&ch.path, brought) || left_out.contains(&ch.path) {
                continue;
            }
            if ch.status == 'A' && ch.mode == upload::MODE_GITLINK {
                // A repository the run put in its copy and committed itself.
                crate::copies::say_left_out(worktree, std::slice::from_ref(&ch.path));
                continue;
            }
            if ch.status == 'D' {
                files.push(FileChange {
                    path: ch.path,
                    mode: String::new(),
                    content_b64: None,
                });
                continue;
            }
            let bytes = if ch.mode == upload::MODE_GITLINK {
                Vec::new()
            } else {
                git::blob(worktree, sha, &ch.path)?
            };
            files.push(FileChange {
                path: ch.path,
                mode: ch.mode,
                content_b64: Some(upload::encode(&bytes)),
            });
        }
        if files.is_empty() {
            continue;
        }
        let mut message: String = git::message(worktree, sha)?
            .chars()
            .take(upload::MAX_MESSAGE)
            .collect();
        if message.trim().is_empty() {
            message = "CoderHelm run".into();
        }
        if out.len() >= upload::MAX_COMMITS {
            let last = out.last_mut().expect("MAX_COMMITS > 0");
            for f in files {
                last.files.retain(|g| g.path != f.path);
                last.files.push(f);
            }
        } else {
            out.push(UploadCommit { message, files });
        }
    }
    Ok(out)
}

/// The number of distinct files the commits touch.
pub fn file_count(commits: &[UploadCommit]) -> u32 {
    let mut paths: Vec<&str> = commits
        .iter()
        .flat_map(|c| c.files.iter().map(|f| f.path.as_str()))
        .collect();
    paths.sort();
    paths.dedup();
    paths.len() as u32
}

pub fn request(
    round: u32,
    epoch: u64,
    kind: UploadKind,
    base_sha: &str,
    commits: Vec<UploadCommit>,
) -> UploadRequest {
    UploadRequest {
        round,
        epoch,
        kind,
        base_sha: base_sha.to_string(),
        diff_hash: upload::diff_hash(&commits),
        commits,
        repo: String::new(),
        recheck: None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::home;

    #[test]
    fn commits_become_files_and_the_hash_matches() {
        let _h = home::testenv::home("upload");
        home::ensure().unwrap();
        let repo = home::root().join("repo");
        std::fs::create_dir_all(&repo).unwrap();
        git::out(&repo, &["init", "-q", "-b", "main"]).unwrap();
        git::out(&repo, &["config", "user.email", "priya@larkspur.example"]).unwrap();
        git::out(&repo, &["config", "user.name", "Priya Raman"]).unwrap();
        std::fs::write(repo.join("old.ts"), "old\n").unwrap();
        git::commit_all(&repo, "base").unwrap();
        let base = git::out(&repo, &["rev-parse", "HEAD"])
            .unwrap()
            .trim()
            .to_string();
        std::fs::write(repo.join("form.ts"), "export const a = 1;\n").unwrap();
        git::commit_all(&repo, "Keep the postcode").unwrap();
        std::fs::remove_file(repo.join("old.ts")).unwrap();
        std::fs::write(repo.join("run.sh"), "#!/bin/sh\n").unwrap();
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(repo.join("run.sh"), std::fs::Permissions::from_mode(0o755))
            .unwrap();
        git::commit_all(&repo, "Tidy").unwrap();

        let c = commits(&repo, &base).unwrap();
        assert_eq!(c.len(), 2);
        assert_eq!(c[0].message, "Keep the postcode");
        assert_eq!(c[0].files[0].path, "form.ts");
        assert_eq!(c[0].files[0].bytes().unwrap(), b"export const a = 1;\n");
        let del = c[1].files.iter().find(|f| f.path == "old.ts").unwrap();
        assert!(del.deleted());
        let exec = c[1].files.iter().find(|f| f.path == "run.sh").unwrap();
        assert_eq!(exec.mode, upload::MODE_EXEC);
        assert_eq!(file_count(&c), 3);
        let r = request(1, 2, UploadKind::Final, &base, c.clone());
        assert_eq!(r.diff_hash, upload::diff_hash(&c));
        assert!(upload::looks_like_hash(&r.diff_hash));
    }
}
