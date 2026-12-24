//! Every place the runner picks the folder a program starts in, with the
//! reason it may. Tools take settings, and even which program to run, from
//! the folder they start in, so a repository's folder is only for what is
//! listed here. A new place fails this test until it is added with a reason
//! (use `home::NO_REPO` when the folder doesn't matter).

use std::collections::BTreeMap;

/// File, function, how many times, and why.
const ALLOWED: &[(&str, &str, usize, &str)] = &[
    // Not a repository.
    ("claude.rs", "try_version", 1, "the person's home folder"),
    (
        "claude.rs",
        "try_auth_status",
        1,
        "the person's home folder",
    ),
    ("claude.rs", "auth_status", 1, "the person's home folder"),
    ("claude.rs", "login", 1, "the person's home folder"),
    ("again.rs", "take_over", 1, "NO_REPO, in the sandbox"),
    ("claude.rs", "behind", 1, "the person's home folder"),
    ("my_mcp.rs", "claude_mcp", 1, "the person's home folder"),
    (
        "own_mcp.rs",
        "list_connectors",
        1,
        "an empty folder of the runner's",
    ),
    (
        "own_mcp.rs",
        "sign_in_here",
        1,
        "a folder of the runner's for one server's sign-in",
    ),
    ("project.rs", "versions_on", 1, "NO_REPO"),
    ("repro.rs", "have_version", 1, "NO_REPO"),
    ("setup.rs", "mise", 1, "NO_REPO"),
    ("unknown.rs", "probe", 1, "NO_REPO"),
    ("update.rs", "git_plain", 1, "the update's own folder"),
    (
        "update.rs",
        "fetch_verified",
        2,
        "tar, into the update's own folder",
    ),
    // A repository, in the sandbox.
    (
        "repro.rs",
        "execute",
        1,
        "a check's command, in the runner's sandbox",
    ),
    (
        "run.rs",
        "work",
        1,
        "Claude, with its sandbox and user settings only",
    ),
    (
        "review.rs",
        "session",
        1,
        "Claude, with its sandbox and user settings only",
    ),
    // A repository, outside the sandbox.
    (
        "git.rs",
        "cmd",
        1,
        "git, with hooks, fsmonitor and other settings files off",
    ),
    (
        "project.rs",
        "person_git",
        1,
        "git with the person's settings, hooks and fsmonitor off",
    ),
    (
        "project.rs",
        "worktree_from_clone",
        1,
        "person_git: makes the run's copy",
    ),
    (
        "project.rs",
        "fetch_extras",
        2,
        "person_git: submodules and LFS, from where the default branch says (mainline.rs)",
    ),
    // The copy of a run its person took over, and their clone. No session
    // could write git's folders there, and its `.git` file was put back at
    // the hand over (`handover::keep`), so a filter, a merge driver or a
    // credential helper comes from the person's own settings, as when they
    // type `git push` in their clone. A repository inside the copy, which
    // could bring settings of its own, is left out (`drop_nested`). Hooks,
    // fsmonitor and submodules are off.
    (
        "give.rs",
        "theirs",
        1,
        "the person's own git, in their copy: asked for by them, without hooks",
    ),
    // Claude Code itself asks before it trusts a folder's settings and hooks.
    (
        "take_session.rs",
        "attend",
        1,
        "the person's own Claude Code, in the copy they took over, on their terminal",
    ),
    (
        "plan_space.rs",
        "make_sibling",
        2,
        "person_git and tar: makes the plan's copy",
    ),
    (
        "project.rs",
        "capture",
        2,
        "a run's shell and direnv, when the person chose their shell; the background uses NO_REPO",
    ),
    (
        "project.rs",
        "run_setup",
        1,
        "the setup command the person confirmed and allowed, with the default branch's files (mainline.rs)",
    ),
];

fn name_of(line: &str) -> Option<&str> {
    let mut words = line.split_whitespace();
    let i = words.position(|w| w == "fn")?;
    // `fn` after nothing but words like `pub` and `async`.
    let before = line.split_whitespace().take(i);
    if !before
        .clone()
        .all(|w| w.starts_with("pub") || matches!(w, "async" | "unsafe" | "const"))
    {
        return None;
    }
    let rest = line.split_whitespace().nth(i + 1)?;
    rest.split(|c: char| !c.is_alphanumeric() && c != '_')
        .next()
}

#[test]
fn every_folder_a_program_starts_in_is_listed() {
    let mut files = Vec::new();
    let mut dirs = vec![std::path::PathBuf::from(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/src"
    ))];
    let src = dirs[0].clone();
    while let Some(d) = dirs.pop() {
        for e in std::fs::read_dir(d).unwrap().flatten() {
            let p = e.path();
            if p.is_dir() {
                dirs.push(p);
            } else if p.extension().is_some_and(|x| x == "rs") {
                files.push(p);
            }
        }
    }
    let mut found: BTreeMap<(String, String), usize> = BTreeMap::new();
    for p in files {
        let file = p.strip_prefix(&src).unwrap().to_string_lossy().to_string();
        if matches!(
            file.as_str(),
            "started_in.rs" | "live_claude.rs" | "run_rounds.rs"
        ) || file.ends_with("tests.rs")
        {
            continue;
        }
        let text = std::fs::read_to_string(&p)
            .unwrap()
            .replace("\npub(crate) mod tests {", "\nmod tests {");
        let mut function = String::new();
        for line in text
            .split("\n#[cfg(test)]\nmod tests {")
            .next()
            .unwrap()
            .lines()
        {
            if let Some(n) = name_of(line) {
                function = n.to_string();
            }
            let picks = line.contains(".current_dir(")
                || line.contains("arg(\"-C\")")
                || line.contains("person_git(") && name_of(line).is_none();
            if picks && !line.trim_start().starts_with("//") {
                *found.entry((file.clone(), function.clone())).or_default() += 1;
            }
        }
    }
    let listed: BTreeMap<(String, String), usize> = ALLOWED
        .iter()
        .map(|(f, n, times, _)| ((f.to_string(), n.to_string()), *times))
        .collect();
    assert_eq!(
        found, listed,
        "found (left) and listed in ALLOWED (right) differ"
    );
}
