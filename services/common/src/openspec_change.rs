//! The plan CoderHelm commits to a pull request's branch (the team's
//! `commit_openspec` setting), laid out as an OpenSpec change folder.
//!
//! OpenSpec keeps two trees under `openspec/`: `specs/<capability>/spec.md`,
//! the behavior a project has agreed on, and `changes/<change-id>/`, one
//! folder per proposed change (`proposal.md`, `design.md`, `tasks.md`, delta
//! specs under `specs/`, and `.openspec.yaml`). `openspec validate` reads every
//! folder under `specs/` as a capability that must open with `## Purpose` and
//! `## Requirements`, so a plan written there fails it; a plan is a change.
//!
//! CoderHelm's acceptance criteria are scenarios, not requirement deltas
//! against a capability it knows, so the change says it edits no spec
//! (`skip_specs: true`) and keeps the scenarios in `acceptance.md` beside the
//! proposal. `openspec validate --strict` passes and `openspec archive` moves
//! the folder to `changes/archive/` without touching the team's specs.

/// The folder every change lives under.
pub const CHANGES_DIR: &str = "openspec/changes";

/// The change's metadata: OpenSpec's default schema, and no spec deltas.
pub const METADATA: &str = "schema: spec-driven\nskip_specs: true\n";

/// The change id for a ticket: OpenSpec's kebab grammar (lowercase letters
/// and digits, single hyphens), so `ABC-12` is `abc-12` and `acme/api#41`
/// is `acme-api-41`.
pub fn change_id(ticket: &str) -> String {
    let mut out = String::new();
    for c in ticket.chars() {
        if c.is_ascii_alphanumeric() {
            out.push(c.to_ascii_lowercase());
        } else if !out.is_empty() && !out.ends_with('-') {
            out.push('-');
        }
    }
    let out = out.trim_end_matches('-').to_string();
    if out.is_empty() {
        "coderhelm-change".to_string()
    } else {
        out
    }
}

/// The ticket's change folder, with a trailing slash.
pub fn change_dir(ticket: &str) -> String {
    format!("{CHANGES_DIR}/{}/", change_id(ticket))
}

/// Where plans were committed before they were change folders
/// (`openspec/specs/<ticket>/`), with a trailing slash; branches opened then
/// still carry them.
pub fn legacy_dir(ticket: &str) -> String {
    format!("openspec/specs/{}/", ticket.to_lowercase())
}

/// True when `path` is one of the plan files CoderHelm commits for `ticket`,
/// where they are now or where they were before.
pub fn is_plan_file(path: &str, ticket: &str) -> bool {
    let p = path.trim_start_matches("./").to_lowercase();
    p.starts_with(&change_dir(ticket)) || p.starts_with(&legacy_dir(ticket))
}

/// The files of the ticket's change folder, as (repo path, content). Empty
/// parts are left out; nothing at all when every part is empty.
pub fn change_files(
    ticket: &str,
    proposal: &str,
    design: &str,
    tasks: &str,
    acceptance: &str,
) -> Vec<(String, String)> {
    if [proposal, design, tasks, acceptance]
        .iter()
        .all(|s| s.trim().is_empty())
    {
        return Vec::new();
    }
    let dir = change_dir(ticket);
    let mut out = vec![
        (format!("{dir}.openspec.yaml"), METADATA.to_string()),
        (
            format!("{dir}proposal.md"),
            proposal_md(ticket, proposal, tasks),
        ),
    ];
    for (name, content) in [
        ("design.md", design),
        ("tasks.md", tasks),
        ("acceptance.md", acceptance),
    ] {
        if !content.trim().is_empty() {
            out.push((format!("{dir}{name}"), content.to_string()));
        }
    }
    out
}

/// The proposal with OpenSpec's two sections, `## Why` and `## What Changes`.
/// A proposal that already has `## Why` is kept as written. Otherwise the
/// planner's text becomes the Why (its headings moved below level two, so
/// they stay inside it) and the What Changes lists the tasks.
pub fn proposal_md(ticket: &str, proposal: &str, tasks: &str) -> String {
    if has_heading(proposal, "why") {
        return proposal.to_string();
    }
    let why = if proposal.trim().is_empty() {
        format!("CoderHelm's plan for {ticket}.")
    } else {
        nest_headings(proposal.trim())
    };
    let changes: Vec<String> = tasks
        .lines()
        .filter_map(task_text)
        .map(|t| format!("- {t}"))
        .collect();
    let changes = if changes.is_empty() {
        "- See tasks.md.".to_string()
    } else {
        changes.join("\n")
    };
    format!("## Why\n\n{why}\n\n## What Changes\n\n{changes}\n")
}

/// True when `md` has a level-two heading named `name` (any case), outside
/// code fences.
fn has_heading(md: &str, name: &str) -> bool {
    let mut fenced = false;
    md.lines().any(|l| {
        let t = l.trim();
        if t.starts_with("```") {
            fenced = !fenced;
            return false;
        }
        !fenced
            && t.strip_prefix("## ")
                .is_some_and(|h| h.trim().eq_ignore_ascii_case(name))
    })
}

/// Every heading outside a code fence moved to level three or deeper.
fn nest_headings(md: &str) -> String {
    let mut fenced = false;
    md.lines()
        .map(|l| {
            if l.trim_start().starts_with("```") {
                fenced = !fenced;
                return l.to_string();
            }
            if fenced {
                return l.to_string();
            }
            let level = l.chars().take_while(|c| *c == '#').count();
            if level == 0 || !l[level..].starts_with(' ') {
                return l.to_string();
            }
            let new = (level + 2).clamp(3, 6);
            format!("{}{}", "#".repeat(new), &l[level..])
        })
        .collect::<Vec<_>>()
        .join("\n")
}

/// The text of a checklist line (`- [ ] x` or `- [x] x`), else None.
fn task_text(line: &str) -> Option<String> {
    let t = line.trim_start();
    let rest = t.strip_prefix("- [")?;
    let (mark, text) = rest.split_once(']')?;
    if mark.trim().len() > 1 {
        return None;
    }
    let text = text.trim();
    (!text.is_empty()).then(|| text.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    // An invented plan, in the shape the planner writes it.
    const PROPOSAL: &str = "# Proposal: Faster board export\n\n## Problem\nThe export button times out on boards with many rows, so their owners cannot get their data out.\n\n## Approach\nStream the rows instead of building the file in memory.\n";
    const DESIGN: &str = "## Files\n- src/export/board.ts: stream rows to the response\n";
    const TASKS: &str = "- [ ] src/export/board.ts: [modify] Stream rows to the response\n- [ ] src/export/board.test.ts: [create] Cover a board with many rows\n";
    const ACCEPTANCE: &str = "**Scenario: Large board export**\n- Given a board with many rows\n- When the owner clicks Export\n- Then the file downloads\n";

    fn files() -> Vec<(String, String)> {
        change_files("ABC-12", PROPOSAL, DESIGN, TASKS, ACCEPTANCE)
    }

    fn file<'a>(fs: &'a [(String, String)], name: &str) -> &'a str {
        &fs.iter().find(|(p, _)| p.ends_with(name)).unwrap().1
    }

    #[test]
    fn change_ids_follow_the_kebab_grammar() {
        assert_eq!(change_id("ABC-12"), "abc-12");
        assert_eq!(change_id("acme/api#41"), "acme-api-41");
        assert_eq!(change_id("--Sec__ABC123--"), "sec-abc123");
        assert_eq!(change_id("###"), "coderhelm-change");
        for t in ["ABC-12", "acme/api#41", "x y  z", "GH-7"] {
            let id = change_id(t);
            assert!(!id.starts_with('-') && !id.ends_with('-') && !id.contains("--"));
            assert!(id
                .chars()
                .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '-'));
        }
    }

    #[test]
    fn the_plan_is_a_change_folder_never_a_spec() {
        let fs = files();
        let paths: Vec<&str> = fs.iter().map(|(p, _)| p.as_str()).collect();
        assert_eq!(
            paths,
            [
                "openspec/changes/abc-12/.openspec.yaml",
                "openspec/changes/abc-12/proposal.md",
                "openspec/changes/abc-12/design.md",
                "openspec/changes/abc-12/tasks.md",
                "openspec/changes/abc-12/acceptance.md",
            ]
        );
        // `openspec validate` reads any folder under openspec/specs/ as a
        // capability, and a change's specs/ folder as deltas.
        assert!(paths.iter().all(|p| !p.starts_with("openspec/specs/")));
        assert!(paths.iter().all(|p| !p.contains("/specs/")));
        assert_eq!(file(&fs, ".openspec.yaml"), METADATA);
    }

    #[test]
    fn the_proposal_has_why_and_what_changes() {
        let p = proposal_md("ABC-12", PROPOSAL, TASKS);
        assert!(p.starts_with("## Why\n\n### Proposal: Faster board export\n"));
        assert!(p.contains("\n#### Problem\n"));
        assert!(p.contains("## What Changes\n\n- src/export/board.ts: [modify] Stream rows to the response\n- src/export/board.test.ts: [create]"));
        // The only level-two headings are OpenSpec's.
        let h2: Vec<&str> = p.lines().filter(|l| l.starts_with("## ")).collect();
        assert_eq!(h2, ["## Why", "## What Changes"]);
        // OpenSpec wants at least 50 characters of Why.
        let why = p.split("## What Changes").next().unwrap();
        assert!(why.trim_start_matches("## Why").trim().len() >= 50);
    }

    #[test]
    fn a_proposal_already_in_shape_is_kept() {
        let p = "## Why\nBoards time out on export for owners with many rows of data.\n\n## What Changes\n- Stream it\n";
        assert_eq!(proposal_md("ABC-12", p, TASKS), p);
    }

    #[test]
    fn headings_in_code_fences_are_left_alone() {
        let p = proposal_md("ABC-12", "## Problem\n```sh\n# a comment\n```\n", "");
        assert!(p.contains("### Problem\n```sh\n# a comment\n```"));
        assert!(p.ends_with("## What Changes\n\n- See tasks.md.\n"));
    }

    #[test]
    fn an_empty_plan_writes_nothing() {
        assert!(change_files("ABC-12", "", " ", "\n", "").is_empty());
        let only_tasks = change_files("ABC-12", "", "", TASKS, "");
        assert_eq!(only_tasks.len(), 3);
        assert!(file(&only_tasks, "proposal.md").contains("CoderHelm's plan for ABC-12."));
    }

    #[test]
    fn plan_files_are_known_where_they_are_and_where_they_were() {
        assert!(is_plan_file("openspec/changes/abc-12/tasks.md", "ABC-12"));
        assert!(is_plan_file(
            "./openspec/specs/abc-12/proposal.md",
            "ABC-12"
        ));
        assert!(!is_plan_file("openspec/changes/abc-120/tasks.md", "ABC-12"));
        assert!(!is_plan_file("src/export/board.ts", "ABC-12"));
    }

    /// The folder against the real OpenSpec CLI, when one is given:
    /// `OPENSPEC_BIN=/path/to/openspec cargo test -p common openspec_change`.
    /// Without it the rules above stand in for the CLI.
    #[test]
    fn the_real_openspec_cli_accepts_the_change() {
        let Ok(bin) = std::env::var("OPENSPEC_BIN") else {
            return;
        };
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let root = std::env::temp_dir().join(format!("coderhelm-openspec-{nanos}"));
        // A repo that already uses OpenSpec, with one capability.
        let spec = root.join("openspec/specs/user-auth/spec.md");
        std::fs::create_dir_all(spec.parent().unwrap()).unwrap();
        std::fs::write(
            &spec,
            "# user-auth Specification\n\n## Purpose\nHow a person signs in and how long a session lasts in the web app.\n\n## Requirements\n### Requirement: Session timeout\nThe system SHALL expire a session after 30 minutes of inactivity.\n\n#### Scenario: Idle timeout\n- **WHEN** 30 minutes pass with no activity\n- **THEN** the session ends\n",
        )
        .unwrap();
        for (path, content) in files() {
            let p = root.join(path);
            std::fs::create_dir_all(p.parent().unwrap()).unwrap();
            std::fs::write(p, content).unwrap();
        }
        let out = std::process::Command::new(&bin)
            .args(["validate", "--all", "--strict", "--no-interactive"])
            .current_dir(&root)
            .output()
            .expect("run openspec");
        let text = format!(
            "{}{}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
        let _ = std::fs::remove_dir_all(&root);
        assert!(out.status.success(), "openspec validate failed:\n{text}");
        assert!(text.contains("change/abc-12"), "{text}");
    }
}
