//! The work of a run that ended under the machine: cancelled, or gone on
//! elsewhere while this copy still had changes nobody had. The copy goes,
//! as always; what was in it stays here as one patch per repository
//! (`~/.coderhelm/kept`), named in the run's log. It never leaves the
//! machine, and goes with everything else when the machine is removed.

use std::path::{Path, PathBuf};

use crate::{git, home, runlog};

/// The newest patches kept.
const MOST: usize = 20;

pub fn dir() -> PathBuf {
    home::root().join("kept")
}

/// Everything `worktree` has beyond `base`, committed or not, as a patch;
/// `None` when it has nothing.
fn patch(worktree: &Path, base: &str) -> Result<Option<Vec<u8>>, git::GitError> {
    let tip = git::snapshot(worktree, &home::state_dir(), "Work kept")?;
    let p = git::out_bytes(worktree, &["diff", "--binary", "--no-ext-diff", base, &tip])?;
    Ok((!p.is_empty()).then_some(p))
}

/// Keeps the work of `run`, one patch for each `(repo, copy, base)` that
/// has any, and says where in its log. Answers the patches.
pub fn keep(run: &str, ticket: &str, copies: &[(&str, &Path, &str)]) -> Vec<PathBuf> {
    let mut out = Vec::new();
    for (repo, copy, base) in copies {
        let bytes = match patch(copy, base) {
            Ok(Some(b)) => b,
            Ok(None) => continue,
            Err(e) => {
                crate::log::event("work_not_kept", &[("run", run), ("error", e.class)]);
                continue;
            }
        };
        let plain = |s: &str| -> String {
            s.chars()
                .map(|c| if c.is_ascii_alphanumeric() { c } else { '-' })
                .collect()
        };
        let name = repo.rsplit('/').next().unwrap_or(repo);
        let to = dir().join(format!(
            "{}-{}-{}.patch",
            plain(ticket),
            plain(name),
            plain(run)
        ));
        if home::private_dir(&dir()).is_err() || home::write_private(&to, &bytes).is_err() {
            crate::log::event("work_not_kept", &[("run", run), ("error", "write")]);
            continue;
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
    let mut all: Vec<(std::time::SystemTime, PathBuf)> = d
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
}
