//! A run's plan as a person reads it: the steps of `tasks.md` per repo, with
//! whether each is done, the files the plan names, and its test steps.
//!
//! The planner writes markdown (`worker/src/passes/plan.rs`): `## owner/repo`
//! headers, `- [ ]` steps that the implement pass ticks to `- [x]`, and file
//! paths inside the step text and `design.md`. This reads that markdown and
//! nothing else, so what For you shows is the plan the run codes from.

use serde::Serialize;

/// One step of the plan.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Step {
    pub text: String,
    pub done: bool,
    /// A step that writes or runs tests.
    pub test: bool,
    /// Files this step names.
    pub files: Vec<String>,
}

/// The steps for one repository.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct RepoPlan {
    /// `owner/repo`, or empty when the plan has no repo headers.
    pub repo: String,
    pub steps: Vec<Step>,
}

/// The whole plan.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Default)]
pub struct PlanView {
    pub repos: Vec<RepoPlan>,
    /// Every file the steps or the design name, sorted, once each.
    pub files: Vec<String>,
    /// The test steps' text, in order.
    pub tests: Vec<String>,
    pub done: usize,
    pub total: usize,
}

impl PlanView {
    pub fn is_empty(&self) -> bool {
        self.total == 0
    }
}

/// Reads `tasks.md` (and `design.md` for files) into a [`PlanView`].
pub fn parse(tasks: &str, design: &str) -> PlanView {
    let mut repos: Vec<RepoPlan> = Vec::new();
    let mut current = RepoPlan {
        repo: String::new(),
        steps: Vec::new(),
    };
    for line in tasks.lines() {
        let t = line.trim();
        if let Some(h) = t.strip_prefix("## ") {
            let h = h.trim().trim_matches('`');
            if is_repo(h) {
                if !current.steps.is_empty() || !current.repo.is_empty() {
                    repos.push(std::mem::replace(
                        &mut current,
                        RepoPlan {
                            repo: String::new(),
                            steps: Vec::new(),
                        },
                    ));
                }
                current.repo = h.to_string();
            }
            continue;
        }
        let (done, rest) =
            if let Some(r) = t.strip_prefix("- [x]").or_else(|| t.strip_prefix("- [X]")) {
                (true, r)
            } else if let Some(r) = t.strip_prefix("- [ ]") {
                (false, r)
            } else {
                continue;
            };
        let text = rest.trim().to_string();
        if text.is_empty() {
            continue;
        }
        let files = paths_in(&text);
        current.steps.push(Step {
            test: is_test_step(&text, &files),
            text,
            done,
            files,
        });
    }
    if !current.steps.is_empty() || !current.repo.is_empty() {
        repos.push(current);
    }
    repos.retain(|r| !r.steps.is_empty());

    let mut files: Vec<String> = repos
        .iter()
        .flat_map(|r| r.steps.iter().flat_map(|s| s.files.clone()))
        .chain(paths_in(design))
        .collect();
    files.sort();
    files.dedup();
    let tests = repos
        .iter()
        .flat_map(|r| r.steps.iter().filter(|s| s.test).map(|s| s.text.clone()))
        .collect();
    let total = repos.iter().map(|r| r.steps.len()).sum();
    let done = repos
        .iter()
        .map(|r| r.steps.iter().filter(|s| s.done).count())
        .sum();
    PlanView {
        repos,
        files,
        tests,
        done,
        total,
    }
}

fn is_repo(h: &str) -> bool {
    let Some((o, n)) = h.split_once('/') else {
        return false;
    };
    let ok = |s: &str| {
        !s.is_empty()
            && s.chars()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.'))
    };
    ok(o) && ok(n)
}

/// A step that writes or runs tests: it names a test file, or says so.
fn is_test_step(text: &str, files: &[String]) -> bool {
    if files.iter().any(|f| crate::setup::facts::is_test_path(f)) {
        return true;
    }
    let low = text.to_ascii_lowercase();
    ["test", "spec ", "specs", "e2e", "coverage"]
        .iter()
        .any(|w| low.contains(w))
}

/// File paths written in the text: in backticks, or a bare word with a `/`
/// or a known extension.
fn paths_in(text: &str) -> Vec<String> {
    let mut out: Vec<String> = Vec::new();
    for (i, part) in text.split('`').enumerate() {
        if i % 2 == 1 {
            let p = part.trim();
            if looks_like_path(p) {
                out.push(p.trim_start_matches("./").to_string());
            }
        } else {
            for w in part.split_whitespace() {
                let w =
                    w.trim_matches(|c: char| matches!(c, ',' | ';' | ':' | '(' | ')' | '"' | '\''));
                let w = w.trim_end_matches('.');
                if looks_like_path(w) && w.contains('/') {
                    out.push(w.trim_start_matches("./").to_string());
                }
            }
        }
    }
    out.sort();
    out.dedup();
    out
}

fn looks_like_path(p: &str) -> bool {
    if p.is_empty() || p.len() > 200 || p.contains(char::is_whitespace) || p.contains("://") {
        return false;
    }
    if !p
        .chars()
        .all(|c| c.is_ascii_alphanumeric() || matches!(c, '/' | '.' | '_' | '-' | '[' | ']' | '@'))
    {
        return false;
    }
    let name = p.rsplit('/').next().unwrap_or(p);
    match name.rsplit_once('.') {
        Some((stem, ext)) => {
            !stem.is_empty()
                && (1..=5).contains(&ext.len())
                && ext.chars().all(|c| c.is_ascii_alphanumeric())
                && !ext.chars().all(|c| c.is_ascii_digit())
        }
        None => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const TASKS: &str = "# Tasks\n\n## acme/web\n\n- [x] Add the gift-wrap field to `src/checkout/Note.tsx`\n- [ ] Show the note in src/emails/confirmation.html.\n- [ ] Add a test in `src/checkout/Note.test.tsx`\n\n## acme/api\n\n- [ ] Store the note on the order (api/orders/model.py)\n- [ ] Run the existing pytest suite\n";

    #[test]
    fn steps_are_read_per_repo_with_what_is_done() {
        let p = parse(TASKS, "");
        assert_eq!(p.repos.len(), 2);
        assert_eq!(p.repos[0].repo, "acme/web");
        assert_eq!(p.repos[1].repo, "acme/api");
        assert_eq!((p.done, p.total), (1, 5));
        assert!(p.repos[0].steps[0].done);
        assert_eq!(p.repos[0].steps[0].files, vec!["src/checkout/Note.tsx"]);
    }

    #[test]
    fn files_and_tests_come_from_the_plan_text() {
        let p = parse(TASKS, "Touches `src/checkout/Note.tsx` and web/README.md.");
        assert_eq!(
            p.files,
            vec![
                "api/orders/model.py",
                "src/checkout/Note.test.tsx",
                "src/checkout/Note.tsx",
                "src/emails/confirmation.html",
                "web/README.md",
            ]
        );
        assert_eq!(
            p.tests,
            vec![
                "Add a test in `src/checkout/Note.test.tsx`",
                "Run the existing pytest suite"
            ]
        );
    }

    #[test]
    fn a_plan_without_repo_headers_is_one_list_and_nothing_else_is_a_step() {
        let p = parse(
            "Some words\n- [ ] One\n* [ ] not a step\n- [ ]   \n- [X] Two",
            "",
        );
        assert_eq!(p.repos.len(), 1);
        assert_eq!(p.repos[0].repo, "");
        assert_eq!((p.done, p.total), (1, 2));
        assert!(parse("", "").is_empty());
    }

    #[test]
    fn versions_urls_and_words_are_not_files() {
        assert!(paths_in("bump to 1.2.3, see https://example.com/a.md, and v2.0").is_empty());
        assert_eq!(paths_in("edit `Cargo.toml`"), vec!["Cargo.toml"]);
    }
}
