//! `coderhelm project`: "How this repo runs on your machine" from the
//! terminal. What it shows comes from what the background runner last
//! found here (`state/projects_state.json`); `scan` looks again from this
//! terminal, which macOS lets read Documents, Desktop and Downloads;
//! `use` saves the choices to CoderHelm, as the dashboard does.

use std::path::{Path, PathBuf};

use runner_api::project::{CopyFrom, ProjectFound, ProjectSave, RepoProject, ShellChoice};

use crate::api::Api;
use crate::home;
use crate::project::{self, Links, LocalState};

pub fn run(args: &[String]) -> i32 {
    if args.iter().any(|a| a == "--json") {
        let st = LocalState::load();
        let only = args
            .iter()
            .skip_while(|a| *a != "show")
            .nth(1)
            .filter(|a| !a.starts_with('-'));
        let repos: Vec<&ProjectFound> = st
            .found
            .repos
            .iter()
            .filter(|f| only.is_none_or(|r| f.repo.eq_ignore_ascii_case(r)))
            .collect();
        println!(
            "{}",
            serde_json::to_string_pretty(&serde_json::json!({
                "found": repos,
                "chosen": st.chosen,
                "copies": st.found.copies,
                "disk_mb": st.found.disk_mb,
                "at": st.at,
            }))
            .unwrap_or_default()
        );
        return 0;
    }
    match args.first().map(String::as_str) {
        None | Some("list") => list(None),
        Some("show") => list(args.get(1).map(String::as_str)),
        Some("scan") => scan(),
        Some("link") => link(args.get(1), args.get(2)),
        Some("use") => use_cmd(&args[1..]),
        Some("clean") => match args.get(1) {
            Some(folder) => clean_one(folder),
            None => clean(),
        },
        Some(other) => {
            eprintln!("coderhelm project: no command {other}. Try: coderhelm project show, scan, link, use or clean.");
            2
        }
    }
}

fn mb(bytes: u64) -> String {
    if bytes < 1024 {
        format!("{bytes} B")
    } else if bytes < 1024 * 1024 {
        format!("{} KB", bytes / 1024)
    } else {
        format!("{} MB", bytes / (1024 * 1024))
    }
}

/// One repo, in plain lines.
pub fn describe(f: &ProjectFound, chosen: Option<&RepoProject>) -> String {
    let mut s = format!("{}\n", f.repo);
    let line = |s: &mut String, k: &str, v: String| s.push_str(&format!("  {k:<14}{v}\n"));
    let c = chosen.filter(|c| c.confirmed);
    let clone = c
        .map(|c| c.clone.clone())
        .filter(|c| !c.is_empty())
        .or_else(|| f.clones.first().map(|x| x.path.clone()));
    match (&clone, c.map(|c| c.copy)) {
        (Some(p), Some(CopyFrom::YourClone)) => line(
            &mut s,
            "Works in",
            format!("a new worktree of {p}, at origin's base"),
        ),
        (Some(p), None) => line(
            &mut s,
            "Works in",
            format!("CoderHelm's own copy (found {p}; not confirmed yet)"),
        ),
        _ => line(&mut s, "Works in", "CoderHelm's own copy".into()),
    }
    for cl in &f.clones {
        let mut notes = Vec::new();
        if !cl.branch.is_empty() {
            notes.push(format!("on {}", cl.branch));
        }
        if cl.uncommitted > 0 {
            notes.push(format!("{} uncommitted, never touched", cl.uncommitted));
        }
        if cl.protected {
            notes.push("macOS asks before the runner reads this folder".into());
        }
        if cl.gone {
            notes.push("not there any more, or another repo now".into());
        }
        line(
            &mut s,
            "Clone",
            format!(
                "{}{}",
                cl.path,
                if notes.is_empty() {
                    String::new()
                } else {
                    format!(" ({})", notes.join(", "))
                }
            ),
        );
    }
    let files: Vec<String> = match c {
        Some(c) => c.files.clone(),
        None => project::suggested_files(&f.files),
    };
    if files.is_empty() {
        line(&mut s, "Local files", "none brought".into());
    } else {
        line(
            &mut s,
            "Local files",
            format!(
                "{}{}",
                files.join(", "),
                if c.is_none() { " (suggested)" } else { "" }
            ),
        );
    }
    for lf in f.files.iter().filter(|x| x.too_big) {
        line(
            &mut s,
            "",
            format!("{} is too big to bring ({})", lf.path, mb(lf.bytes)),
        );
    }
    let setup = c
        .map(|c| c.setup.clone())
        .filter(|x| !x.is_empty())
        .or_else(|| f.setup.first().cloned());
    line(&mut s, "Setup", setup.unwrap_or_else(|| "none".into()));
    line(
        &mut s,
        "Checks",
        if f.checks.is_empty() {
            "none found".into()
        } else {
            f.checks.join(", ")
        },
    );
    if let Some(w) = c.map(|c| c.workdir.clone()).filter(|w| !w.is_empty()) {
        line(&mut s, "Folder", w);
    } else if !f.workdirs.is_empty() {
        line(
            &mut s,
            "Folder",
            format!("the root (packages: {})", f.workdirs.join(", ")),
        );
    }
    let sh = &f.shell;
    let shell = match c.map(|c| c.shell) {
        Some(ShellChoice::Runner) => "the runner's own PATH".to_string(),
        _ if !sh.ok && !sh.note.is_empty() => format!("{} ({})", sh.shell, sh.note),
        _ => {
            let mut parts = vec![format!(
                "your {} login shell",
                if sh.shell.is_empty() {
                    "own"
                } else {
                    &sh.shell
                }
            )];
            if !sh.managers.is_empty() {
                parts.push(sh.managers.join(", "));
            }
            if sh.direnv {
                parts.push("direnv".into());
            }
            if !sh.versions.is_empty() {
                parts.push(sh.versions.join(", "));
            }
            parts.join(" · ")
        }
    };
    line(&mut s, "Shell", shell);
    if !f.ports.is_empty() {
        let ports: Vec<String> = f
            .ports
            .iter()
            .map(|p| {
                format!(
                    "{} ({}{})",
                    p.port,
                    p.from,
                    if p.in_use { ", in use now" } else { "" }
                )
            })
            .collect();
        line(&mut s, "Ports", ports.join(", "));
    }
    let var = c
        .map(|c| c.port_var.clone())
        .unwrap_or_else(|| f.port_var.clone());
    if !var.is_empty() {
        line(
            &mut s,
            "Free port",
            format!("{var} is set to a free port for each run"),
        );
    }
    if !f.hooks.is_empty() {
        line(
            &mut s,
            "Git hooks",
            format!("{} hooks run as a check, in the sandbox", f.hooks),
        );
    }
    if !f.encrypted.is_empty() {
        line(
            &mut s,
            "Encrypted",
            match f.encrypted.as_str() {
                "sops" => "sops files stay encrypted; Claude never gets your keys".into(),
                e => format!("{e} files open in a worktree of your clone only"),
            },
        );
    }
    if f.case_clashes > 0 {
        line(
            &mut s,
            "Case clashes",
            format!(
                "{} file names differ only by case; a Mac keeps one of each",
                f.case_clashes
            ),
        );
    }
    s
}

fn list(only: Option<&str>) -> i32 {
    let st = LocalState::load();
    if st.found.repos.is_empty() {
        println!(
            "Nothing found yet. The runner looks every 10 minutes, or run: coderhelm project scan"
        );
        return 0;
    }
    for f in st
        .found
        .repos
        .iter()
        .filter(|f| only.is_none_or(|r| f.repo.eq_ignore_ascii_case(r)))
    {
        println!("{}", describe(f, st.chosen.get(&f.repo)));
    }
    println!(
        "Run copies here: {}, {} MB with CoderHelm's own clones. Remove old ones: coderhelm project clean",
        st.found.copies, st.found.disk_mb
    );
    println!("Change any of it on Your machine in CoderHelm, or: coderhelm project use <repo> ...");
    0
}

fn scan() -> i32 {
    let st = LocalState::load();
    let mut repos: Vec<String> = st.found.repos.iter().map(|r| r.repo.clone()).collect();
    for r in home::Config::load().repos {
        if !repos.contains(&r) {
            repos.push(r);
        }
    }
    if repos.is_empty() {
        println!("This machine has no repos yet. Run coderhelm add in a clone's folder, or coderhelm setup to find your clones.");
        return 0;
    }
    println!(
        "Looking for clones of {} repo(s) in your home folder, Documents, Desktop and Downloads...",
        repos.len()
    );
    let found = project::find_clones(&repos, &project::scan_roots(true), 5, true);
    let mut links = Links::load();
    for (repo, dirs) in &found {
        links.scanned.insert(
            repo.clone(),
            dirs.iter().map(|d| project::label(d)).collect(),
        );
    }
    let _ = links.save();
    let inv = project::inventory(&repos, &st.chosen, true);
    for f in &inv.repos {
        println!("{}", describe(f, st.chosen.get(&f.repo)));
    }
    LocalState {
        found: inv,
        chosen: st.chosen,
        at: chrono::Utc::now().to_rfc3339(),
    }
    .save();
    println!("The runner sends these names (never a file's contents) to CoderHelm with its next check-in.");
    0
}

fn link(repo: Option<&String>, dir: Option<&String>) -> i32 {
    let (Some(repo), Some(dir)) = (repo, dir) else {
        eprintln!(
            "coderhelm project link <owner/name> <folder>, or in the clone's folder: coderhelm add"
        );
        return 2;
    };
    let path =
        std::fs::canonicalize(project::unlabel(dir)).unwrap_or_else(|_| project::unlabel(dir));
    if !project::clone_ok(&path, repo) {
        eprintln!(
            "{} isn't a clone of {repo}: its remotes are {:?}. Link a clone of it, or in that clone's folder run: coderhelm add",
            path.display(),
            project::remotes_of(&path)
        );
        return 1;
    }
    let mut links = Links::load();
    links.links.insert(repo.clone(), project::label(&path));
    if links.save().is_err() {
        eprintln!("Couldn't save the link.");
        return 1;
    }
    println!(
        "Linked {repo} to {}. Confirm it on Your machine, or: coderhelm project use {repo}",
        project::label(&path)
    );
    0
}

fn flag(args: &[String], name: &str) -> Option<String> {
    args.iter()
        .position(|a| a == name)
        .and_then(|i| args.get(i + 1))
        .cloned()
}

fn flags(args: &[String], name: &str) -> Vec<String> {
    args.iter()
        .enumerate()
        .filter(|(_, a)| *a == name)
        .filter_map(|(i, _)| args.get(i + 1).cloned())
        .collect()
}

/// The choice `use` saves: what was chosen before, else what was found,
/// changed by the flags.
pub fn choice_from(
    args: &[String],
    found: Option<&ProjectFound>,
    before: Option<&RepoProject>,
) -> (RepoProject, Vec<String>) {
    let mut p = before.cloned().unwrap_or_else(|| RepoProject {
        clone: found
            .and_then(|f| f.clones.iter().find(|c| !c.gone))
            .map(|c| c.path.clone())
            .unwrap_or_default(),
        files: found
            .map(|f| project::suggested_files(&f.files))
            .unwrap_or_default(),
        setup: found
            .and_then(|f| f.setup.first().cloned())
            .unwrap_or_default(),
        port_var: found.map(|f| f.port_var.clone()).unwrap_or_default(),
        ..Default::default()
    });
    p.confirmed = true;
    if let Some(c) = flag(args, "--clone") {
        let path =
            std::fs::canonicalize(project::unlabel(&c)).unwrap_or_else(|_| project::unlabel(&c));
        p.clone = project::label(&path);
        p.copy = CopyFrom::YourClone;
    }
    if args.iter().any(|a| a == "--own-copy") {
        p.copy = CopyFrom::OwnCopy;
    }
    let bring = flags(args, "--bring");
    if !bring.is_empty() {
        p.files = bring;
    }
    if args.iter().any(|a| a == "--no-files") {
        p.files.clear();
    }
    if let Some(s) = flag(args, "--setup") {
        p.setup = s;
    }
    if args.iter().any(|a| a == "--no-setup") {
        p.setup.clear();
    }
    if let Some(w) = flag(args, "--workdir") {
        p.workdir = w.trim_end_matches('/').to_string();
    }
    match flag(args, "--shell").as_deref() {
        Some("runner") => p.shell = ShellChoice::Runner,
        Some("login") => p.shell = ShellChoice::Login,
        _ => {}
    }
    if let Some(v) = flag(args, "--port-var") {
        p.port_var = v;
    }
    if args.iter().any(|a| a == "--no-port") {
        p.port_var.clear();
    }
    let mut checks = flags(args, "--check");
    if checks.is_empty() && before.is_none() {
        checks = found.map(|f| f.checks.clone()).unwrap_or_default();
    }
    (p, checks)
}

fn use_cmd(args: &[String]) -> i32 {
    let Some(repo) = args.first().filter(|a| !a.starts_with('-')) else {
        eprintln!("coderhelm project use <owner/name> [--clone DIR | --own-copy] [--bring FILE]... [--setup CMD] [--check CMD]...");
        return 2;
    };
    let cfg = home::Config::load();
    if !cfg.enrolled() {
        eprintln!(
            "{}",
            cfg.not_connected("This machine isn't connected. Run: coderhelm setup")
        );
        return 1;
    }
    let st = LocalState::load();
    let found = st
        .found
        .repos
        .iter()
        .find(|f| f.repo.eq_ignore_ascii_case(repo));
    let (p, checks) = choice_from(&args[1..], found, st.chosen.get(repo));
    if let Some(why) = p.invalid() {
        eprintln!("{why}");
        return 2;
    }
    if !p.clone.is_empty() && !project::clone_ok(&project::unlabel(&p.clone), repo) {
        eprintln!("{} isn't a clone of {repo}.", p.clone);
        return 1;
    }
    let api = match Api::new(&cfg) {
        Ok(a) => a,
        Err(e) => {
            eprintln!("{e}");
            return 1;
        }
    };
    match api.save_project(
        &cfg.device_id,
        &ProjectSave {
            repo: repo.clone(),
            project: p.clone(),
            checks,
        },
    ) {
        Ok(saved) => {
            let mut st = st.clone();
            st.chosen.insert(repo.clone(), saved.clone());
            st.save();
            let f = found.cloned().unwrap_or(ProjectFound {
                repo: repo.clone(),
                ..Default::default()
            });
            println!("Saved. The next run of {repo} here:\n");
            println!("{}", describe(&f, Some(&saved)));
            0
        }
        Err(e) => {
            eprintln!(
                "Not saved: {}",
                crate::repos_cli::said(&e, "coderhelm project use")
            );
            1
        }
    }
}

fn clean() -> i32 {
    let before = project::disk_mb(&home::work_dir());
    let n = project::sweep_copies(&[]);
    let after = project::disk_mb(&home::work_dir());
    println!(
        "Removed {n} run cop{} older than a day that no run holds. {} MB freed.",
        if n == 1 { "y" } else { "ies" },
        before.saturating_sub(after)
    );
    let _ = Path::new("");
    for p in crate::handover::copies() {
        println!("Kept: {}, a copy you took over.", project::label(&p));
    }
    for line in staying() {
        println!("{line}");
    }
    0
}

/// The copies that stay for work nobody else has: where, how large and why,
/// and how each goes.
fn staying() -> Vec<String> {
    let said = |(p, why): (PathBuf, String)| {
        let folder = crate::handover::folder_of(&p).unwrap_or_default();
        format!(
            "Kept: {}, {} MB. {why}. To delete it with that work: coderhelm project clean {folder}",
            project::label(&p),
            project::disk_mb(&p),
        )
    };
    crate::kept::staying().into_iter().map(said).collect()
}

fn clean_one(folder: &str) -> i32 {
    match project::remove_staying(folder) {
        Ok(()) => {
            println!("Removed the copy {folder}.");
            0
        }
        Err(why) => {
            eprintln!("{why}");
            1
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use runner_api::project::{CloneFound, FileKind, LocalFile};

    fn found() -> ProjectFound {
        ProjectFound {
            repo: "larkspur/checkout".into(),
            clones: vec![CloneFound {
                path: "~/code/checkout".into(),
                branch: "main".into(),
                uncommitted: 2,
                lfs: false,
                submodules: false,
                protected: false,
                gone: false,
            }],
            files: vec![LocalFile {
                path: ".env.local".into(),
                kind: FileKind::Env,
                bytes: 300,
                dir: false,
                too_big: false,
            }],
            setup: vec!["pnpm install --frozen-lockfile".into()],
            checks: vec!["pnpm run test".into(), "pnpm run lint".into()],
            port_var: "PORT".into(),
            ..Default::default()
        }
    }

    #[test]
    fn use_starts_from_what_was_found_and_flags_change_it() {
        let f = found();
        let (p, checks) = choice_from(&[], Some(&f), None);
        assert!(p.confirmed);
        assert_eq!(p.clone, "~/code/checkout");
        assert_eq!(p.copy, CopyFrom::YourClone);
        assert_eq!(p.files, vec![".env.local"]);
        assert_eq!(p.setup, "pnpm install --frozen-lockfile");
        assert_eq!(checks, vec!["pnpm run test", "pnpm run lint"]);
        let args: Vec<String> = [
            "--own-copy",
            "--no-setup",
            "--bring",
            ".env",
            "--check",
            "pnpm test",
            "--no-port",
        ]
        .iter()
        .map(|s| s.to_string())
        .collect();
        let (p, checks) = choice_from(&args, Some(&f), None);
        assert_eq!(p.copy, CopyFrom::OwnCopy);
        assert!(p.setup.is_empty());
        assert_eq!(p.files, vec![".env"]);
        assert!(p.port_var.is_empty());
        assert_eq!(checks, vec!["pnpm test"]);
    }

    #[test]
    fn the_description_names_files_and_never_their_contents() {
        let text = describe(&found(), None);
        assert!(text.contains("CoderHelm's own copy (found ~/code/checkout; not confirmed yet)"));
        assert!(text.contains(".env.local (suggested)"));
        assert!(text.contains("2 uncommitted, never touched"));
        let (p, _) = choice_from(&[], Some(&found()), None);
        let text = describe(&found(), Some(&p));
        assert!(text.contains("a new worktree of ~/code/checkout, at origin's base"));
        assert!(text.contains("PORT is set to a free port"));
    }
}
