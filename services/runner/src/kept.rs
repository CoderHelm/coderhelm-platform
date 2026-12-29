//! The work of a run that ended under the machine: cancelled, or gone on
//! elsewhere while this copy still had changes nobody had. The copy goes,
//! as always; what was in it stays here as one patch per repository
//! (`~/.coderhelm/kept`), named in the run's log. When git can't make the
//! patch, the copy itself moves there instead, and the log says so: work is
//! never dropped without a word. When that can't be done either the copy stays
//! where it is ([`let_go`]). It never leaves the machine, and goes with
//! everything else when the machine is removed.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime};

use crate::{copies, git, home, runlog};

/// The newest patches (and copies) kept.
const MOST: usize = 20;
/// What one git command gets while work is kept: a machine that keeps the
/// work of its last runs asks for new ones after it.
const EACH: Duration = Duration::from_secs(120);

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
    note(run, &trees);
}

fn note(run: &str, trees: &BTreeMap<String, String>) {
    let made = serde_json::to_vec(trees).map_err(std::io::Error::other);
    if made
        .and_then(|b| home::write_private(&sent_file(run), &b))
        .is_err()
    {
        crate::log::event("sent_not_noted", &[("run", run)]);
    }
}

/// A round's work begins in each `(repo, copy, base)`: from here on the copy
/// goes only by [`let_go`]. What setup made there is none of that work.
/// `false`: that can't be written down, so no work may begin.
#[must_use]
pub fn begins(run: &str, ticket: &str, copies: &[(&str, &Path, &str)]) -> bool {
    copies.iter().all(|(repo, copy, base)| {
        if !is_of(run, ticket, (repo, copy, base)) {
            return false;
        }
        if let Ok(tip) = git::snapshot(copy, &home::state_dir(), "Work begins") {
            sent(run, repo, copy, &tip);
        }
        true
    })
}

/// Whose work the copy has, when that isn't written down yet: an older runner
/// made it. Whether it is written down, where there is a copy.
#[must_use]
pub fn is_of(run: &str, ticket: &str, (repo, copy, base): (&str, &Path, &str)) -> bool {
    let known = copies::with_work(copy).iter().any(|(at, _)| at == copy);
    if known || !copy.is_dir() || base.is_empty() {
        return true;
    }
    let work = copies::Work {
        run: run.into(),
        ticket: ticket.into(),
        repo: repo.into(),
        base: base.into(),
        said: false,
    };
    copies::set_work(copy, Some(work))
}

/// The name of a part's tree that CoderHelm has, but that lands only with the
/// round's own final upload.
fn waiting(repo: &str) -> String {
    format!("+{repo}")
}

/// CoderHelm took `repo`'s work of a round over several: it is sent once the
/// round's own final upload is ([`all_sent`]).
pub fn part_sent(run: &str, repo: &str, copy: &Path) {
    sent(run, &waiting(repo), copy, "HEAD");
}

/// CoderHelm took the round's own final upload: the parts sent before it land
/// with it.
pub fn all_sent(run: &str) {
    let trees = sent_trees(run);
    let named = trees.into_iter().map(|(repo, tree)| {
        let own = repo.strip_prefix('+').map(str::to_string);
        (own.is_some(), own.unwrap_or(repo), tree)
    });
    let mut named: Vec<_> = named.collect();
    // What waited is the newer.
    named.sort();
    note(run, &named.into_iter().map(|(_, r, t)| (r, t)).collect());
}

/// Whether the copy at `worktree`, and every copy in that folder, may be
/// removed: CoderHelm has the work in it, it is kept here, or there is none.
/// The one question before a round's copy goes, whatever ends the round. A
/// copy whose work can't be kept stays where it is.
pub fn let_go(worktree: &Path) -> bool {
    let mut all = true;
    for (copy, w) in copies::with_work(worktree) {
        match std::fs::symlink_metadata(&copy) {
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                copies::forget(&copy);
                continue;
            }
            _ => {}
        }
        if keep(&w.run, &w.ticket, (&w.repo, &copy, &w.base)).is_ok() {
            continue;
        }
        all = false;
        if !w.said {
            runlog::write(
                &w.run,
                "error",
                &format!(
                    "Its unsent work in {} couldn't be kept as a patch, so its copy stays: {}",
                    name_of(&w.repo),
                    copy.display()
                ),
            );
            copies::set_work(&copy, Some(copies::Work { said: true, ..w }));
        }
    }
    all
}

fn name_of(repo: &str) -> &str {
    repo.rsplit('/').next().unwrap_or(repo)
}

/// Keeps the work of `run` in `copy` as a patch, or the copy whole when no
/// patch can be made of it, and says where in the run's log. Answers what was
/// kept, `None` when there is nothing new; `Err` when neither could be done:
/// the copy is as it was.
pub fn keep(
    run: &str,
    ticket: &str,
    (repo, copy, base): (&str, &Path, &str),
) -> Result<Option<PathBuf>, &'static str> {
    let kept = git::each_within(EACH, || {
        let kept = one(run, ticket, (repo, copy, base))?;
        Ok(beside(run, ticket, repo, copy)?.or(kept))
    });
    trim(run);
    kept
}

/// Keeps what no patch of `copy` has ([`copies::beside`]): each such folder
/// moves here with its files. Answers the last.
fn beside(
    run: &str,
    ticket: &str,
    repo: &str,
    copy: &Path,
) -> Result<Option<PathBuf>, &'static str> {
    if !copy.is_dir() {
        return Ok(None);
    }
    let mut last = None;
    for n in copies::beside(copy).map_err(|e| e.class)? {
        let from = copy.join(&n);
        let to = moved(
            &from,
            run,
            ticket,
            &format!("{repo}-{}", n.replace('/', "-")),
        )?;
        // A submodule without its files is no change.
        let _ = std::fs::create_dir(&from);
        runlog::write(
            run,
            "kept",
            &format!(
                "{n} is a git repository of its own, and its work isn't in the change. \
                 Its files are kept here, without git's: {}",
                to.display()
            ),
        );
        last = Some(to);
    }
    Ok(last)
}

/// Moves `from` here under a free name of its own. Its files only: git's in
/// it may say what the run wanted, and the clone they point to can go.
fn moved(from: &Path, run: &str, ticket: &str, name: &str) -> Result<PathBuf, &'static str> {
    home::private_dir(&dir()).map_err(|_| "folder")?;
    let mut free = names(run, ticket, name).map(|p| p.with_extension(""));
    let to = free.find(|p| !p.exists()).ok_or("names")?;
    std::fs::rename(from, &to).map_err(|_| "move")?;
    copies::drop_nested(&to);
    home::remove(&to.join(".git"));
    // It counts from now, however old its files are.
    if let Ok(d) = std::fs::File::open(&to) {
        let _ = d.set_modified(SystemTime::now());
    }
    Ok(to)
}

fn one(
    run: &str,
    ticket: &str,
    (repo, copy, base): (&str, &Path, &str),
) -> Result<Option<PathBuf>, &'static str> {
    let name = name_of(repo);
    let had = sent_trees(run);
    let made = home::private_dir(&dir())
        .map_err(|_| "folder")
        .and_then(|()| patch(copy, base, had.get(repo)).map_err(|e| e.class));
    let same = |b: &Vec<u8>| {
        let last = newest(run, ticket, repo).and_then(|(_, p)| std::fs::read(p).ok());
        last.as_ref() == Some(b)
    };
    let why = match made {
        Ok(None) => return Ok(None),
        Ok(Some(b)) if same(&b) => return Ok(None),
        Ok(Some(b)) => {
            // Never over other work of the same run.
            let free = names(run, ticket, repo).find(|p| !p.exists());
            let wrote = free.ok_or("names").and_then(|to| {
                let wrote = home::write_private(&to, &b);
                wrote.map(|()| to.clone()).map_err(|_| {
                    home::remove(&to);
                    "write"
                })
            });
            match wrote {
                Ok(to) => {
                    runlog::write(
                        run,
                        "kept",
                        &format!(
                            "Its unsent work is kept here. In your clone of {name}: git apply {}",
                            to.display()
                        ),
                    );
                    return Ok(Some(to));
                }
                Err(why) => why,
            }
        }
        Err(why) => why,
    };
    crate::log::event("work_not_kept", &[("run", run), ("error", why)]);
    if crate::handover::keeps(copy) {
        // Its person took it over: it stays where it is.
        return Err(why);
    }
    let whole = moved(copy, run, ticket, repo).map_err(|_| why)?;
    runlog::write(
        run,
        "kept",
        &format!(
            "Its unsent work in {name} couldn't be made into a patch. \
             All of its files are kept instead, without git's: {}",
            whole.display()
        ),
    );
    Ok(Some(whole))
}

/// Only the newest stay. `run`'s log says which went for its own.
fn trim(run: &str) {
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
        let line = format!(
            "This machine keeps the newest {MOST} pieces of unsent work. The oldest was removed: {}",
            p.display()
        );
        runlog::write(run, "kept", &line);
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
        let work = ("fernway/shop", repo.as_path(), base.as_str());
        // Nothing done: nothing kept.
        assert_eq!(keep("r1", "FERN-12", work), Ok(None));

        // One commit, one edit and one new file.
        std::fs::write(repo.join("cart.ts"), "one\ntwo\n").unwrap();
        sh(&repo, &["commit", "-qam", "two"]);
        std::fs::write(repo.join("cart.ts"), "one\ntwo\nthree\n").unwrap();
        std::fs::write(repo.join("icon.bin"), [0u8, 159, 146, 150]).unwrap();
        let kept = keep("r1", "FERN-12", work).unwrap().unwrap();
        assert!(kept.ends_with("FERN-12-shop-r1.patch"), "{kept:?}");
        let (log, _) = runlog::read_from("r1", 0);
        assert!(log.iter().any(|l| l.text.contains("git apply")), "{log:?}");

        let clone = home::root().join("mine");
        std::fs::create_dir_all(&clone).unwrap();
        sh(&clone, &["clone", "-q", &repo.to_string_lossy(), "."]);
        sh(&clone, &["checkout", "-q", &base]);
        sh(&clone, &["apply", &kept.to_string_lossy()]);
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
        let work = ("fernway/shop", repo.as_path(), base.as_str());
        std::fs::write(repo.join("cart.ts"), "one\ntwo\n").unwrap();
        let tip = git::snapshot(&repo, &home::state_dir(), "sent").unwrap();
        sent("r1", "fernway/shop", &repo, &tip);
        assert_eq!(keep("r1", "FERN-12", work), Ok(None));
        sh(&repo, &["commit", "-qam", "the same, committed"]);
        assert_eq!(keep("r1", "FERN-12", work), Ok(None));
        // Another run's word doesn't count, and neither does an older one.
        assert!(keep("r2", "FERN-12", work).unwrap().is_some());
        std::fs::write(repo.join("cart.ts"), "one\ntwo\nthree\n").unwrap();
        assert!(keep("r1", "FERN-12", work).unwrap().is_some());
    }

    /// What setup made in a copy before the round's work began is none of that
    /// work.
    #[test]
    fn only_the_rounds_own_work_is_kept_when_a_copy_goes() {
        let _h = home::testenv::home("kept-begins");
        home::ensure().unwrap();
        let clone = home::clone_dir("fernway/shop");
        std::fs::create_dir_all(&clone).unwrap();
        sh(&clone, &["init", "-q", "-b", "main"]);
        std::fs::write(clone.join("cart.ts"), "one\n").unwrap();
        sh(&clone, &["add", "-A"]);
        sh(&clone, &["commit", "-qm", "base"]);
        let base = sh(&clone, &["rev-parse", "HEAD"]);
        for (run, writes) in [("r1", false), ("r2", true)] {
            let copy = home::work_dir().join(run);
            let own = format!("coderhelm/{run}");
            git::add_worktree(&clone, &copy, &own, &base).unwrap();
            std::fs::write(copy.join("made.lock"), "by setup\n").unwrap();
            assert!(begins(run, "FERN-12", &[("fernway/shop", &copy, &base)]));
            if writes {
                std::fs::write(copy.join("cart.ts"), "two\n").unwrap();
            }
            assert!(crate::project::remove_worktree_of(&clone, &copy));
            assert!(!copy.exists());
            let kept = newest(run, "FERN-12", "fernway/shop");
            assert_eq!(kept.is_some(), writes, "{run}");
        }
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
        let kept = keep("r1", "FERN-12", ("fernway/shop", &repo, &base));
        let kept = kept.unwrap().unwrap();
        assert!(kept.ends_with("FERN-12-shop-r1.patch"), "{kept:?}");
        // The end of a round too, and a name the clone has stays.
        sh(&repo, &["config", "user.name", "Priya Raman"]);
        assert!(git::commit_all(&repo, "work").unwrap());
        assert!(!git::uncommitted(&repo));
        assert_eq!(
            sh(&repo, &["log", "-1", "--format=%an, %ae"]),
            "Priya Raman, run@coderhelm.invalid"
        );
    }

    /// A repository cloned into the copy is in no patch: it is kept with its
    /// files, and the log says where.
    #[test]
    fn a_repository_from_elsewhere_is_kept_beside_the_patch() {
        let _h = home::testenv::home("kept-beside");
        home::ensure().unwrap();
        let clone = home::clone_dir("fernway/shop");
        std::fs::create_dir_all(&clone).unwrap();
        sh(&clone, &["init", "-q", "-b", "main"]);
        std::fs::write(clone.join("cart.ts"), "one\n").unwrap();
        sh(&clone, &["add", "-A"]);
        sh(&clone, &["commit", "-qm", "base"]);
        let base = sh(&clone, &["rev-parse", "HEAD"]);
        let copy = home::work_dir().join("r1");
        git::add_worktree(&clone, &copy, "coderhelm/r1", &base).unwrap();
        assert!(begins("r1", "FERN-12", &[("fernway/shop", &copy, &base)]));
        let theirs = home::root().join("theirs");
        std::fs::create_dir_all(&theirs).unwrap();
        sh(&theirs, &["init", "-q"]);
        sh(
            &theirs,
            &["remote", "add", "origin", "https://github.com/fernway/ui"],
        );
        std::fs::write(theirs.join("button.ts"), "round\n").unwrap();
        std::fs::rename(&theirs, copy.join("ui")).unwrap();

        assert!(let_go(&copy));
        let kept = dir().join("FERN-12-shop-ui-r1");
        assert!(kept.is_dir(), "it went with the copy");
        let saved = std::fs::read_to_string(kept.join("button.ts")).unwrap();
        assert_eq!(saved, "round\n");
        assert!(!kept.join(".git").exists());
        // Nothing else was new, and nothing is kept a second time.
        assert_eq!(newest("r1", "FERN-12", "fernway/shop"), None);
        assert!(let_go(&copy));
        assert_eq!(std::fs::read_dir(dir()).unwrap().count(), 1);
        let (log, _) = runlog::read_from("r1", 0);
        assert!(
            log.iter().any(|l| l.text.contains("FERN-12-shop-ui-r1")),
            "{log:?}"
        );
    }

    /// The newest stay by when they were kept, and what goes is named.
    #[test]
    fn the_oldest_kept_work_goes_with_a_word() {
        let _h = home::testenv::home("kept-most");
        home::private_dir(&dir()).unwrap();
        let ago = |n: u64| SystemTime::now() - Duration::from_secs(n * 3600);
        for n in 0..MOST as u64 {
            let p = dir().join(format!("old-{n}.patch"));
            std::fs::write(&p, "x").unwrap();
            let f = std::fs::File::options().write(true).open(&p).unwrap();
            f.set_modified(ago(n + 1)).unwrap();
        }
        let made = home::root().join("made");
        std::fs::create_dir_all(&made).unwrap();
        std::fs::File::open(&made)
            .unwrap()
            .set_modified(ago(900))
            .unwrap();
        let to = moved(&made, "r1", "FERN-12", "fernway/shop").unwrap();
        trim("r1");
        assert!(to.is_dir());
        let gone = format!("old-{}.patch", MOST - 1);
        assert!(!dir().join(&gone).exists() && dir().join("old-0.patch").exists());
        let (log, _) = runlog::read_from("r1", 0);
        assert!(log.iter().any(|l| l.text.contains(&gone)), "{log:?}");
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
        let kept = keep("r1", "FERN-12", ("fernway/shop", &repo, gone));
        let kept = kept.unwrap().unwrap();
        assert!(!repo.exists());
        let saved = std::fs::read_to_string(kept.join("cart.ts")).unwrap();
        assert_eq!(saved, "two\n");
        assert!(!kept.join(".git").exists());
        let (log, _) = runlog::read_from("r1", 0);
        assert!(
            log.iter()
                .any(|l| l.text.contains("All of its files are kept")),
            "{log:?}"
        );
    }
}
