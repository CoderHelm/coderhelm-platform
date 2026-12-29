//! A round across several repositories (`Brief::parts`).
//!
//! The run's folder holds one copy per repository, side by side: the
//! brief's own repository and each part, each in a folder named by
//! [`runner_api::run::part_folder`]. Claude works from the run's folder.
//! Each part is a worktree of CoderHelm's own clone of that repository at
//! the part's base commit, cloned with the part's own read-only credential
//! (`Claimed::part_clones`). At the end, each part's work is committed and
//! uploaded on its own (`UploadRequest::repo`) before the round's own
//! repository's, which lands them all as one pull request per repository.

use std::path::{Path, PathBuf};

use runner_api::run::{part_folder, Brief, Claimed};

use crate::{git, home};

/// One part's copy.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Copy {
    pub repo: String,
    pub base_sha: String,
    pub worktree: PathBuf,
}

/// The round spans several repositories (a coding round with parts).
pub fn multi(b: &Brief) -> bool {
    b.kind != runner_api::run::RoundKind::Plan && !b.parts.is_empty()
}

/// Where the brief's own repository's copy goes under the run's folder.
pub fn own_copy(run_root: &Path, b: &Brief) -> PathBuf {
    run_root.join(part_folder(&b.repos(), &b.repo))
}

/// Makes each part's copy under `run_root`: the clone (refreshed and its
/// base fetched), then a worktree at the base. `Err` is the runner's code
/// for the round's finish.
pub fn make(c: &Claimed, run_root: &Path) -> Result<Vec<Copy>, &'static str> {
    let b = &c.brief;
    let repos = b.repos();
    if c.part_clones.len() != b.parts.len() {
        return Err("R-CLONE-URL");
    }
    let mut out = Vec::new();
    for (p, grant) in b.parts.iter().zip(&c.part_clones) {
        if !git::url_ok(&grant.url, &p.repo)
            || p.repo.split('/').count() != 2
            || p.repo.contains("..")
        {
            remove(&out, true);
            return Err("R-CLONE-URL");
        }
        let pass = git::Askpass::new(&grant.username, &grant.token).map_err(|_| "R-DISK")?;
        let mut clone = Err(git::GitError { class: "failed" });
        for i in 0..3 {
            clone = git::ensure_clone(&p.repo, &grant.url, &pass, &p.base_sha);
            match &clone {
                Err(e) if e.class == "network" => {
                    std::thread::sleep(std::time::Duration::from_secs(5 * (i + 1)))
                }
                _ => break,
            }
        }
        home::remove(&pass.script);
        let Ok(clone) = clone else {
            remove(&out, true);
            return Err("R-CLONE-FAILED");
        };
        let wt = run_root.join(part_folder(&repos, &p.repo));
        // The run's folder's name, so a copy taken over keeps its branch.
        let folder = run_root.file_name().unwrap_or_default().to_string_lossy();
        let branch = format!("coderhelm/{folder}");
        if git::add_worktree(&clone, &wt, &branch, &p.base_sha).is_err() {
            remove(&out, true);
            return Err("R-WORKTREE");
        }
        out.push(Copy {
            repo: p.repo.clone(),
            base_sha: p.base_sha.clone(),
            worktree: wt,
        });
    }
    Ok(out)
}

/// Removes the parts' copies, and their clones unless the team keeps
/// clones. A copy that stays keeps its clone.
pub fn remove(copies: &[Copy], keep_clones: bool) {
    for c in copies {
        let clone = home::clone_dir(&c.repo);
        if crate::project::remove_worktree_of(&clone, &c.worktree) && !keep_clones {
            crate::copies::drop_clone(&c.repo);
        }
    }
}

/// Every command the round may run: the brief's own and each part's, each
/// once.
pub fn commands(b: &Brief) -> Vec<String> {
    let mut out = b.limits.commands.clone();
    for c in b.parts.iter().flat_map(|p| p.commands.iter()) {
        if !out.contains(c) {
            out.push(c.clone());
        }
    }
    out
}

/// The round's brief as one of its other repositories sees it, for the
/// checks made there.
pub fn brief_of(b: &Brief, p: &runner_api::run::RepoPart) -> Brief {
    Brief {
        repo: p.repo.clone(),
        base_branch: p.base_branch.clone(),
        base_sha: p.base_sha.clone(),
        plan: p.plan.clone(),
        scope: p.scope.clone(),
        recheck: p.recheck.clone(),
        parts: Vec::new(),
        ..b.clone()
    }
}

/// Whether the copy's last commit differs from its base.
pub fn changed(worktree: &Path, base: &str) -> bool {
    git::out(worktree, &["diff", "--name-only", base, "HEAD"]).is_ok_and(|o| !o.trim().is_empty())
}

/// Commits what each copy holds for the round's end. False, said in the run's
/// log, when one couldn't be.
pub fn saved(run: &str, copies: &[Copy], ticket: &str) -> bool {
    let message = format!("{ticket}: finish the round");
    let mut all = true;
    for c in copies {
        if git::commit_all(&c.worktree, &message).is_err() {
            let line = format!("{}: {}", c.repo, crate::run::NOT_SAVED);
            crate::runlog::write(run, "error", &line);
            all = false;
        }
    }
    all
}

/// The work to upload for each part: its commits since its base, with
/// everything in its copy committed first. Parts with no change are left
/// out.
pub fn work(
    copies: &[Copy],
    message: &str,
) -> Vec<(String, String, Vec<runner_api::upload::UploadCommit>)> {
    let mut out = Vec::new();
    for c in copies {
        let _ = git::commit_all(&c.worktree, message);
        let commits =
            crate::upload::commits_without(&c.worktree, &c.base_sha, &[]).unwrap_or_default();
        if !commits.is_empty() {
            out.push((c.repo.clone(), c.base_sha.clone(), commits));
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use runner_api::run::{Limits, RepoPart, RoundKind};

    fn brief() -> Brief {
        Brief {
            run_id: "run_7".into(),
            round: 1,
            kind: RoundKind::Initial,
            ticket_key: "SHOP-9".into(),
            ticket_title: "Show the refund on the receipt".into(),
            ticket_body: String::new(),
            repo: "larkspur/checkout".into(),
            base_branch: "main".into(),
            base_sha: "a".repeat(40),
            plan_summary: String::new(),
            plan: Vec::new(),
            fix: None,
            answers: Vec::new(),
            team_rules: Vec::new(),
            scope: Vec::new(),
            limits: Limits {
                max_turns: 10,
                wall_minutes: 10,
                stall_minutes: 5,
                model: String::new(),
                fallback_models: Vec::new(),
                commands: vec!["npx jest".into()],
            },
            brain: Default::default(),
            my_db: None,
            plan_prompt: None,
            recheck: None,
            check_only: None,
            parts: vec![RepoPart {
                repo: "larkspur/payments".into(),
                base_branch: "main".into(),
                base_sha: "b".repeat(40),
                commands: vec!["npx jest".into(), "cargo test".into()],
                ..Default::default()
            }],
        }
    }

    #[test]
    fn each_repository_has_its_own_folder_and_the_commands_of_all_of_them() {
        let b = brief();
        assert!(multi(&b));
        assert_eq!(
            own_copy(Path::new("/w/run_7"), &b),
            PathBuf::from("/w/run_7/checkout")
        );
        assert_eq!(
            commands(&b),
            vec!["npx jest".to_string(), "cargo test".to_string()]
        );
        // Two repositories of one name: the owner tells them apart.
        let repos = vec!["larkspur/web".to_string(), "fernway/web".to_string()];
        assert_eq!(part_folder(&repos, "fernway/web"), "fernway-web");
        // A plan round reads; its parts are never copies.
        let plan = Brief {
            kind: RoundKind::Plan,
            ..brief()
        };
        assert!(!multi(&plan));
    }

    #[test]
    fn a_part_with_a_change_is_uploaded_and_one_without_is_left_out() {
        let _h = home::testenv::home("parts");
        home::ensure().unwrap();
        let root = home::work_dir().join("run_7");
        let mk = |name: &str| {
            let d = home::clone_dir(&format!("larkspur/{name}"));
            std::fs::create_dir_all(&d).unwrap();
            git::out(&d, &["init", "-q", "-b", "main"]).unwrap();
            git::out(&d, &["config", "user.email", "priya@larkspur.example"]).unwrap();
            git::out(&d, &["config", "user.name", "Priya Raman"]).unwrap();
            std::fs::write(d.join("README.md"), "# part\n").unwrap();
            git::commit_all(&d, "base").unwrap();
            let sha = git::out(&d, &["rev-parse", "HEAD"])
                .unwrap()
                .trim()
                .to_string();
            let wt = root.join(name);
            git::add_worktree(&d, &wt, "coderhelm/run_7", &sha).unwrap();
            Copy {
                repo: format!("larkspur/{name}"),
                base_sha: sha,
                worktree: wt,
            }
        };
        let changed = mk("payments");
        let same = mk("ledger");
        std::fs::write(
            changed.worktree.join("refund.ts"),
            "export const refund = 1;\n",
        )
        .unwrap();
        let w = work(&[changed.clone(), same], "SHOP-9: finish the round");
        assert_eq!(w.len(), 1, "{w:?}");
        assert_eq!(w[0].0, "larkspur/payments");
        assert_eq!(w[0].1, changed.base_sha);
        let paths: Vec<String> = w[0]
            .2
            .iter()
            .flat_map(|c| c.files.iter().map(|f| f.path.clone()))
            .collect();
        assert_eq!(paths, vec!["refund.ts".to_string()]);
    }
}
