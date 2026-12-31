//! xl. A pull request held an executable `scripts/deploy.sh` and a
//! symbolic link. CoderHelm brought the base into it; the merge
//! conflicted, so CoderHelm built the merged tree itself, and every file
//! it took from the base was written as a plain file. The script lost its
//! executable bit and the pipeline that ran it failed with "permission
//! denied". A later fix round that edited the script dropped the bit
//! again.
//!
//! Why: every tree CoderHelm wrote through GitHub's API named the mode of
//! each file it wrote as a plain file, whatever the file was: the batch
//! write of a round, the merge commit of a conflicted merge of the base,
//! and a reader that filled in a plain file's mode when GitHub's listing
//! named none. Only GitHub's own merge (no conflict) kept modes.
//!
//! Guarantee: every entry CoderHelm writes keeps the mode the path already
//! has in the tree the write is based on; a new path takes the mode of the
//! entry it came from (the other side of a merge); only a new path with no
//! source is a plain file; text is never written over a symbolic link or a
//! submodule. A conflicted merge of the base lays whole entries from the
//! base over the branch, and a path both sides changed takes its mode as
//! git merges it. A commit that still changes a mode says so in its
//! message and in the run's log. The mode literals live in one helper
//! (`clients::git_mode`), and a scan of the source fails on any other. On
//! the pull request watch sweep, each open pull request's CoderHelm commits
//! of the last 30 days are read once, and a mode one of them dropped is put
//! back at the head in a commit named "Restore file modes CoderHelm
//! dropped"; what can't safely be put back is listed on the run page and
//! in an internal alert.

use std::collections::{HashMap, HashSet};

use super::fixture::fn_src;
use crate::clients::git_mode::{self, Repair, EXECUTABLE, FILE, SUBMODULE, SYMLINK};
use crate::clients::github::GitEntry;
use crate::passes::mode_repair;
use crate::passes::pr::{merge_plan, Known};

const DEPLOY: &str = "scripts/deploy.sh";
const LINK: &str = "config/current";
const RELEASE: &str = "scripts/release.sh";

fn entry(mode: &str, sha: &str) -> GitEntry {
    GitEntry {
        mode: mode.to_string(),
        kind: "blob".to_string(),
        sha: sha.to_string(),
    }
}

fn tree(entries: &[(&str, GitEntry)]) -> HashMap<String, GitEntry> {
    entries
        .iter()
        .map(|(p, e)| (p.to_string(), e.clone()))
        .collect()
}

/// The branch's tree with `changes` laid over it, as GitHub's trees API
/// with a base tree does.
fn laid_over(
    base: &HashMap<String, GitEntry>,
    changes: &[(String, Option<GitEntry>)],
) -> HashMap<String, GitEntry> {
    let mut out = base.clone();
    for (p, e) in changes {
        match e {
            Some(e) => {
                out.insert(p.clone(), e.clone());
            }
            None => {
                out.remove(p);
            }
        }
    }
    out
}

/// A pull request with an executable script and a symbolic link; the base
/// changed both (a new line in the script, the link pointed elsewhere) and
/// added an executable script of its own; both sides changed `README.md`,
/// so the merge conflicts and CoderHelm builds the merged tree.
#[test]
fn merging_the_base_keeps_the_executable_and_the_link() {
    let ancestor = tree(&[
        (DEPLOY, entry(EXECUTABLE, "d0")),
        (LINK, entry(SYMLINK, "l0")),
        ("README.md", entry(FILE, "r0")),
    ]);
    let branch = tree(&[
        (DEPLOY, entry(EXECUTABLE, "d0")),
        (LINK, entry(SYMLINK, "l0")),
        ("README.md", entry(FILE, "r-branch")),
    ]);
    let base = tree(&[
        (DEPLOY, entry(EXECUTABLE, "d-base")),
        (LINK, entry(SYMLINK, "l-base")),
        (RELEASE, entry(EXECUTABLE, "rel")),
        ("README.md", entry(FILE, "r-base")),
    ]);
    let base_only = [DEPLOY, LINK, RELEASE];
    let both = ["README.md"];
    let plan = merge_plan(
        &base_only,
        &base,
        &both,
        &ancestor,
        &branch,
        &base,
        &Known::default(),
    );

    // Every path only the base changed is its whole entry from the base.
    let merged = laid_over(&branch, &plan.take);
    assert_eq!(merged[DEPLOY], entry(EXECUTABLE, "d-base"));
    assert_eq!(merged[LINK], entry(SYMLINK, "l-base"));
    // A new file copied from the base keeps its executable bit.
    assert_eq!(merged[RELEASE], entry(EXECUTABLE, "rel"));
    // The text both changed goes to the model, as a plain file.
    assert_eq!(plan.to_merge.len(), 1);
    assert_eq!(plan.to_merge[0].path, "README.md");
    assert_eq!(plan.to_merge[0].mode, FILE);
    assert!(plan.kept_branch.is_empty());

    // The trees API is sent each entry's own mode, never a default.
    for (p, e) in &plan.take {
        let v = git_mode::tree_entry(p, e.as_ref()).unwrap();
        assert_eq!(v["mode"], base[p.as_str()].mode.as_str());
    }
    // Against the branch, the merge changed no mode.
    assert!(git_mode::changes(|p| branch.get(p), &plan.take).is_empty());
}

/// Both sides edited the script: the merged script stays executable, and
/// when only the base made a file executable the merge takes it, as git
/// does. A link changed on one side and edited as text on the other is
/// never merged as text: the branch's entry stands.
#[test]
fn a_file_both_sides_changed_takes_its_mode_as_git_merges_it() {
    let ancestor = tree(&[
        (DEPLOY, entry(EXECUTABLE, "d0")),
        ("bin/tool", entry(FILE, "t0")),
        (LINK, entry(SYMLINK, "l0")),
    ]);
    let branch = tree(&[
        (DEPLOY, entry(EXECUTABLE, "d-branch")),
        ("bin/tool", entry(FILE, "t-branch")),
        (LINK, entry(SYMLINK, "l-branch")),
    ]);
    let base = tree(&[
        (DEPLOY, entry(EXECUTABLE, "d-base")),
        ("bin/tool", entry(EXECUTABLE, "t-base")),
        (LINK, entry(FILE, "l-text")),
    ]);
    let both = [DEPLOY, "bin/tool", LINK];
    let plan = merge_plan(
        &[],
        &HashMap::new(),
        &both,
        &ancestor,
        &branch,
        &base,
        &Known::default(),
    );
    let mode = |p: &str| {
        plan.to_merge
            .iter()
            .find(|m| m.path == p)
            .map(|m| m.mode.clone())
    };
    assert_eq!(mode(DEPLOY).as_deref(), Some(EXECUTABLE));
    assert_eq!(mode("bin/tool").as_deref(), Some(EXECUTABLE));
    assert_eq!(plan.kept_branch, vec![LINK.to_string()]);

    // The same content with only the mode changed on the base: the mode
    // alone is taken.
    let branch = tree(&[("bin/tool", entry(FILE, "t1"))]);
    let base = tree(&[("bin/tool", entry(EXECUTABLE, "t1"))]);
    let ancestor = tree(&[("bin/tool", entry(FILE, "t0"))]);
    let plan = merge_plan(
        &[],
        &HashMap::new(),
        &["bin/tool"],
        &ancestor,
        &branch,
        &base,
        &Known::default(),
    );
    assert_eq!(
        plan.take,
        vec![("bin/tool".to_string(), Some(entry(EXECUTABLE, "t1")))]
    );
    // That change is named: in the merge commit's message and the log.
    let changes = git_mode::changes(|p| branch.get(p), &plan.take);
    assert_eq!(changes.len(), 1);
    let message = git_mode::with_trailer("Merge main into the branch", &changes);
    assert!(message.contains("File modes changed:"));
    assert!(message.contains("`bin/tool`: a plain file (100644) to an executable file (100755)"));
    assert!(git_mode::note(&changes).unwrap().contains("`bin/tool`"));
}

/// A fix round edits the script: the new content is written with the mode
/// the script has on the branch. A new file with no source is a plain
/// file; one copied from an executable is executable. Text over a symbolic
/// link or a submodule is refused, never written as a file.
#[test]
fn a_fix_round_editing_the_script_keeps_it_executable() {
    let on_branch = tree(&[
        (DEPLOY, entry(EXECUTABLE, "d1")),
        (LINK, entry(SYMLINK, "l1")),
        (
            "vendor/lib",
            GitEntry {
                mode: SUBMODULE.to_string(),
                kind: "commit".to_string(),
                sha: "c1".to_string(),
            },
        ),
    ]);
    let writes = vec![
        (DEPLOY.to_string(), Some("d2".to_string())),
        ("notes.md".to_string(), Some("n1".to_string())),
        (RELEASE.to_string(), Some("rel".to_string())),
        ("old.txt".to_string(), None),
    ];
    let sources = tree(&[(RELEASE, entry(EXECUTABLE, "d1"))]);
    let changes = git_mode::overlay(&writes, &on_branch, &sources).unwrap();
    assert_eq!(
        changes[0],
        (DEPLOY.to_string(), Some(entry(EXECUTABLE, "d2")))
    );
    assert_eq!(
        changes[1],
        ("notes.md".to_string(), Some(entry(FILE, "n1")))
    );
    assert_eq!(
        changes[2],
        (RELEASE.to_string(), Some(entry(EXECUTABLE, "rel")))
    );
    assert_eq!(changes[3], ("old.txt".to_string(), None));
    assert!(git_mode::changes(|p| on_branch.get(p), &changes).is_empty());
    let sent = git_mode::tree_entry(DEPLOY, changes[0].1.as_ref()).unwrap();
    assert_eq!(sent["mode"], EXECUTABLE);

    for refused in [LINK, "vendor/lib"] {
        let w = vec![(refused.to_string(), Some("text".to_string()))];
        let err = git_mode::overlay(&w, &on_branch, &HashMap::new()).unwrap_err();
        assert!(err.contains("nothing was written"), "{err}");
    }
    // An entry read with no mode is never sent with a guessed one.
    let unknown = GitEntry {
        mode: String::new(),
        kind: "blob".to_string(),
        sha: "x".to_string(),
    };
    assert!(git_mode::tree_entry("a", Some(&unknown)).is_err());
    assert!(
        GitEntry::from_json(&serde_json::json!({"type": "blob", "sha": "x"}))
            .unwrap()
            .mode
            .is_empty()
    );
}

/// The writers read each path's mode before they write: the batch write
/// and the merge commit build their entries through the helper, and the
/// single-file write sends anything that isn't a plain file through a tree.
/// One method of an `impl`: from its head to the next method.
fn method<'a>(src: &'a str, head: &str) -> &'a str {
    let start = src.find(head).unwrap_or_else(|| panic!("{head} is gone"));
    let rest = &src[start + head.len()..];
    let end = [
        "\n    pub async fn ",
        "\n    async fn ",
        "\n    pub fn ",
        "\n    fn ",
    ]
    .iter()
    .filter_map(|m| rest.find(m))
    .min()
    .unwrap_or(rest.len());
    &rest[..end]
}

#[test]
fn every_writer_reads_the_mode_it_writes() {
    let gh = include_str!("../../clients/github.rs");
    let fn_src = method;
    let plain = fn_src(gh, "pub async fn batch_write(");
    assert!(
        plain.contains(".batch_write_from(owner, repo, branch, message, files, &HashMap::new())")
    );
    for f in [
        "pub async fn batch_write_from(",
        "pub async fn batch_write_since(",
    ] {
        assert!(fn_src(gh, f).contains(".write_all("), "{f}");
    }
    let batch = fn_src(gh, "async fn write_all(");
    assert!(batch.contains(".entries_at(owner, repo, &branch_sha, &write_paths)"));
    assert!(batch.contains("git_mode::overlay("));
    assert!(batch.contains("git_mode::with_trailer("));
    let merge = fn_src(gh, "pub async fn create_merge_commit(");
    assert!(merge.contains("git_mode::tree_entry("));
    assert!(merge.contains("git_mode::with_trailer("));
    let single = fn_src(gh, "pub async fn write_file(");
    assert!(single.contains(".needs_tree_write(owner, repo, branch, path)"));
    let needs = method(gh, "async fn needs_tree_write(");
    assert!(needs.contains("git_mode::for_content(path, Some(e), None)?"));
    assert!(single.contains(".batch_write("));
    let put = fn_src(gh, "pub async fn put_tree(");
    assert!(put.contains("git_mode::tree_entry("));

    let pr = include_str!("../pr.rs");
    let resolve = super::fixture::fn_src(pr, "pub async fn resolve_conflicts(");
    assert!(resolve.contains("merge_plan("));
    assert!(!resolve.contains("FileOp::Write"));
    let restack = include_str!("../restack.rs");
    assert!(restack.contains("crate::clients::git_mode::merged("));
}

/// The guard: no source file but the helper names a mode. A new tree write
/// that types a mode instead of reading the path's fails here.
#[test]
fn no_mode_is_typed_outside_the_helper() {
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("..");
    let q = |a: &str, b: &str| format!("\"{a}{b}\"");
    let plain = [q("100", "644"), q("100", "755")];
    let with_mode = [q("120", "000"), q("160", "000")];
    let mut found = Vec::new();
    for dir in ["worker/src", "common/src", "gateway/src"] {
        let mut stack = vec![root.join(dir)];
        while let Some(d) = stack.pop() {
            for e in std::fs::read_dir(&d).unwrap().flatten() {
                let p = e.path();
                if p.is_dir() {
                    stack.push(p);
                    continue;
                }
                if p.extension().and_then(|x| x.to_str()) != Some("rs")
                    || p.ends_with("clients/git_mode.rs")
                {
                    continue;
                }
                let src = std::fs::read_to_string(&p).unwrap();
                for (n, line) in src.lines().enumerate() {
                    let typed = plain.iter().any(|m| line.contains(m.as_str()))
                        || (line.contains("mode")
                            && with_mode.iter().any(|m| line.contains(m.as_str())));
                    if typed {
                        found.push(format!("{}:{}", p.display(), n + 1));
                    }
                }
            }
        }
    }
    assert!(
        found.is_empty(),
        "a git mode typed outside clients/git_mode.rs (read the path's entry instead): {found:?}"
    );
}

fn commits(own: &[(&str, bool)]) -> Vec<String> {
    own.iter().map(|(s, _)| s.to_string()).collect()
}

/// The repair: CoderHelm's merge commit dropped the script's bit and turned
/// the link into a file. Both come back at the head, in one commit that
/// changes only modes; a second look finds nothing to do.
#[test]
fn the_sweep_puts_back_what_an_own_commit_dropped() {
    let parent = tree(&[
        (DEPLOY, entry(EXECUTABLE, "d1")),
        (LINK, entry(SYMLINK, "l1")),
        ("README.md", entry(FILE, "r1")),
    ]);
    let after = tree(&[
        (DEPLOY, entry(FILE, "d2")),
        (LINK, entry(FILE, "l1")),
        ("README.md", entry(FILE, "r2")),
    ]);
    let read = vec![("c-merge".to_string(), true, parent, after)];
    let drops = mode_repair::drops_of(&read);
    assert_eq!(drops.len(), 2);
    let order = commits(&[("c-merge", true), ("c-fix", true)]);
    // A later CoderHelm commit edited the script again.
    let head = tree(&[(DEPLOY, entry(FILE, "d3")), (LINK, entry(FILE, "l1"))]);
    let r = mode_repair::plan(drops.clone(), &head, &order, &HashMap::new());
    assert_eq!(
        r.restored,
        vec![
            (LINK.to_string(), entry(SYMLINK, "l1")),
            (DEPLOY.to_string(), entry(EXECUTABLE, "d3")),
        ]
    );
    assert!(r.left.is_empty());
    let message = git_mode::restore_message(&r.restored);
    assert!(message.starts_with("Restore file modes CoderHelm dropped"));
    assert!(message.contains("`scripts/deploy.sh`: back to an executable file (100755)"));

    // Idempotent: once restored, the head needs nothing.
    let fixed = tree(&[
        (DEPLOY, entry(EXECUTABLE, "d3")),
        (LINK, entry(SYMLINK, "l1")),
    ]);
    let again = mode_repair::plan(drops, &fixed, &order, &HashMap::new());
    assert_eq!(again, mode_repair::Repaired::default());
    assert_eq!(mode_repair::page_line(&again), None);
}

/// What can't be put back safely is left and listed: a path a person
/// touched after the drop, a link whose text changed, a submodule. A
/// person's own commit is never read as a drop.
#[test]
fn the_sweep_leaves_what_is_in_doubt_and_lists_it() {
    let parent = tree(&[
        (DEPLOY, entry(EXECUTABLE, "d1")),
        (LINK, entry(SYMLINK, "l1")),
        (
            "vendor/lib",
            GitEntry {
                mode: SUBMODULE.to_string(),
                kind: "commit".to_string(),
                sha: "c1".to_string(),
            },
        ),
    ]);
    let after = tree(&[
        (DEPLOY, entry(FILE, "d1")),
        (LINK, entry(FILE, "l1")),
        ("vendor/lib", entry(FILE, "v1")),
    ]);
    let read = vec![
        ("c-own".to_string(), true, parent.clone(), after.clone()),
        ("c-person".to_string(), false, parent, after),
    ];
    let drops = mode_repair::drops_of(&read);
    assert!(drops.iter().all(|d| d.commit == "c-own"));
    let order = commits(&[("c-own", true), ("c-person", false)]);
    let mut people = HashMap::new();
    people.insert(
        "c-person".to_string(),
        [DEPLOY.to_string()].into_iter().collect::<HashSet<_>>(),
    );
    let head = tree(&[
        (DEPLOY, entry(FILE, "d9")),
        (LINK, entry(FILE, "l-edited")),
        ("vendor/lib", entry(FILE, "v1")),
    ]);
    let r = mode_repair::plan(drops, &head, &order, &people);
    assert!(r.restored.is_empty());
    assert_eq!(r.left.len(), 3);
    assert!(r
        .left
        .iter()
        .any(|w| w.contains("a person changed it since")));
    assert!(r
        .left
        .iter()
        .any(|w| w.contains("the link's target isn't known")));
    assert!(r.left.iter().any(|w| w.contains("a submodule")));
    let line = mode_repair::page_line(&r).unwrap();
    assert!(line.contains("left as they are"));

    // A path gone from the head needs nothing.
    let d = git_mode::Dropped {
        path: DEPLOY.to_string(),
        commit: "c-own".to_string(),
        before: entry(EXECUTABLE, "d1"),
        after: entry(FILE, "d1"),
    };
    assert_eq!(git_mode::repair(&d, None, false), Repair::Fine);
}

/// The repair runs on the watch sweep, claimed once per pull request and
/// version, inside the sweep's budget, and moves the branch only as a fast
/// forward from the head it read.
#[test]
fn the_repair_is_claimed_capped_and_never_forced() {
    let watch = include_str!("../pr_watch.rs");
    assert!(watch.contains("super::mode_repair::sweep(state, &mut budget, &mut clients)"));
    let src = include_str!("../mode_repair.rs");
    let sweep = fn_src(src, "pub async fn sweep(");
    assert!(sweep.contains("if !claim(state, &c).await"));
    assert!(sweep.contains("budget.allows(state, c.installation_id, REQUESTS)"));
    // Its own picks since `xq`: every run a pull request can still be open
    // under, failed ones first.
    assert!(sweep.contains("picks(all, PER_TEAM, MAX_PRS)"));
    assert!(sweep.contains("own_problems::alert("));
    assert!(sweep.contains("add_progress_note("));
    let one = fn_src(src, "pub async fn repair_one(");
    // The write is shared with the CI loop's diagnosis since `xq`.
    assert!(one.contains("write_restore(github, owner, repo, branch, head, &mut out)"));
    let write = fn_src(src, "pub async fn write_restore(");
    for f in [one, write] {
        assert!(!f.contains("move_with_lease"));
        assert!(!f.contains("move_scratch_ref"));
    }
    assert!(write.contains(".fast_forward(owner, repo, branch, head, &commit)"));
    assert_eq!(mode_repair::WINDOW_DAYS, 30);
}

/// A codegen build's archive with Unix modes: `(path, text, mode)`.
fn archive(files: &[(&str, &str, u32)]) -> Vec<u8> {
    use std::io::Write;
    let gz = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
    let mut ar = tar::Builder::new(gz);
    for (path, data, mode) in files {
        let mut h = tar::Header::new_gnu();
        h.set_size(data.len() as u64);
        h.set_mode(*mode);
        h.set_entry_type(tar::EntryType::Regular);
        h.set_cksum();
        ar.append_data(&mut h, format!("./{path}"), data.as_bytes())
            .unwrap();
    }
    let mut out = ar.into_inner().unwrap().finish().unwrap();
    out.flush().unwrap();
    out
}

/// A codegen build writes a new executable script next to a plain file:
/// the archive's executable bit reaches the commit, so the new script is
/// executable; a plain file stays plain, and a path already on the branch
/// keeps the branch's mode whatever the archive says.
#[test]
fn a_new_file_a_build_left_executable_is_committed_executable() {
    use crate::clients::sandbox;
    let bytes = archive(&[
        ("bin/generate-client.sh", "#!/bin/sh\necho ok\n", 0o755),
        ("src/gen/types.ts", "export type Id = string;\n", 0o644),
        ("scripts/lint.sh", "#!/bin/sh\n", 0o644),
    ]);
    let captured = sandbox::read_archive(&bytes).unwrap();
    assert_eq!(captured.files.len(), 3);
    assert_eq!(
        captured.executable,
        vec!["bin/generate-client.sh".to_string()]
    );

    // The branch already has `scripts/lint.sh` executable.
    let on_branch = tree(&[("scripts/lint.sh", entry(EXECUTABLE, "s0"))]);
    let sources = git_mode::archive_sources(&captured.executable);
    let writes = vec![
        ("bin/generate-client.sh".to_string(), Some("g1".to_string())),
        ("src/gen/types.ts".to_string(), Some("t1".to_string())),
        ("scripts/lint.sh".to_string(), Some("s1".to_string())),
    ];
    let changes = git_mode::overlay(&writes, &on_branch, &sources).unwrap();
    assert_eq!(changes[0].1, Some(entry(EXECUTABLE, "g1")));
    assert_eq!(changes[1].1, Some(entry(FILE, "t1")));
    assert_eq!(changes[2].1, Some(entry(EXECUTABLE, "s1")));

    // Every commit of a build's output passes the archive's modes on.
    let implement = include_str!("../implement.rs");
    assert!(implement.contains("git_mode::archive_sources(&o.executable)"));
    assert!(implement.contains(".batch_write_from("));
    let generators = include_str!("../generators.rs");
    assert_eq!(
        generators
            .matches("git_mode::archive_sources(&o.executable)")
            .count(),
        2
    );
    assert_eq!(generators.matches(".batch_write_from(").count(), 2);
    // Every pass that runs a build commits its output with the archive's
    // modes: each caller of `run_codegen` is named here with how many
    // commits of build output it makes, each through `batch_write_from`
    // with `archive_sources`. A new caller fails until it is wired.
    let callers: [(&str, &str, usize); 4] = [
        ("implement.rs", implement, 1),
        ("generators.rs", generators, 2),
        ("format_fix.rs", include_str!("../format_fix.rs"), 1),
        ("dep_fix.rs", include_str!("../dep_fix.rs"), 2),
    ];
    for (name, src, commits) in callers {
        assert!(src.contains(".run_codegen("), "{name}");
        assert_eq!(
            src.matches("git_mode::archive_sources(").count(),
            commits,
            "{name}"
        );
        assert_eq!(src.matches(".batch_write_from(").count(), commits, "{name}");
    }
    let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
    let mut stack = vec![dir];
    let mut running = Vec::new();
    while let Some(d) = stack.pop() {
        for e in std::fs::read_dir(&d).unwrap().flatten() {
            let p = e.path();
            if p.is_dir() {
                if !p.ends_with("incidents") {
                    stack.push(p);
                }
                continue;
            }
            if p.extension().and_then(|x| x.to_str()) != Some("rs")
                || p.ends_with("clients/sandbox.rs")
            {
                continue;
            }
            let src = std::fs::read_to_string(&p).unwrap();
            if src.contains(".run_codegen(") {
                running.push(p.file_name().unwrap().to_string_lossy().to_string());
            }
        }
    }
    // The landing of a round written on a person's machine writes the
    // lockfiles a build wrote through the Git Data API (to a hidden ref,
    // before any branch), with the archive's modes.
    let land = include_str!("../local_run/land.rs");
    assert!(land.contains(".run_codegen("));
    assert_eq!(land.matches("git_mode::archive_sources(").count(), 1);
    running.retain(|n| n != "land.rs");
    running.sort();
    let mut named: Vec<String> = callers.iter().map(|(n, _, _)| n.to_string()).collect();
    named.sort();
    assert_eq!(
        running, named,
        "a pass runs a build without committing its modes"
    );
    let sandbox_src = include_str!("../../clients/sandbox.rs");
    assert!(sandbox_src.contains("executable: captured.executable,"));
    assert!(sandbox_src.contains("executable: retry.executable,"));
}
