//! The machine's own second look at a finished change: a fresh copy of the
//! repository at the round's last commit, where the runner (not Claude) runs
//! the commands the repository's CI runs, and runs its tests again with the
//! change taken out.
//!
//! The server asks for it in the brief ([`RecheckAsk`]) and the final upload
//! carries what came of it ([`Recheck`]), bound to the change by the
//! upload's diff hash. A runner from before it ignores the ask and sends
//! nothing, and CoderHelm's cloud checks the change as it did before.
//!
//! It is what the machine says happened there: shown as evidence from that
//! machine, never as a CI pass. The repository's own CI decides.

use serde::{Deserialize, Serialize};

use crate::evidence::RunResult;

/// The most commands one re-check runs.
pub const MAX_STEPS: usize = 12;
/// The most test files named in it.
pub const MAX_TEST_FILES: usize = 40;
/// The longest pull request description a machine sends.
pub const DESCRIPTION_MAX: usize = 12_000;
/// Times Claude gets what failed in the fresh copy to fix it.
pub const FIX_ROUNDS: u32 = 2;
/// The fence the round's last message carries the description in.
pub const DESCRIPTION_FENCE: &str = "```pull_request.md";

/// One command to run in the fresh copy.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct AskStep {
    /// What it checks: `tests`, `typecheck`, `lint + format`.
    pub label: String,
    pub command: String,
    /// It runs tests: it runs again with the change taken out.
    #[serde(default)]
    pub tests: bool,
    /// The repository's CI runs this check on pull requests.
    #[serde(default)]
    pub in_ci: bool,
}

/// What the server asks for (`Brief::recheck`).
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct RecheckAsk {
    pub steps: Vec<AskStep>,
}

/// One command's result in the fresh copy.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct StepResult {
    pub label: String,
    pub command: String,
    #[serde(default)]
    pub in_ci: bool,
    /// Absent when it didn't run; `not_run` says why.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub result: Option<RunResult>,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub not_run: String,
}

impl StepResult {
    pub fn passed(&self) -> bool {
        self.result.as_ref().is_some_and(RunResult::passed_run)
    }
    pub fn failed(&self) -> bool {
        self.result.as_ref().is_some_and(|r| !r.passed_run())
    }
}

/// What the tests did with the change taken out and only the test files
/// kept.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum Without {
    /// A test failed: the tests see the change.
    Failed,
    /// They didn't build or start without the change.
    DidntStart,
    /// They pass without the change too: they prove nothing about it.
    PassedToo,
    /// It wasn't run (no changed test, no test command, no time).
    #[default]
    NotRun,
}

/// The re-check.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct Recheck {
    pub steps: Vec<StepResult>,
    /// The test files the change adds or edits.
    #[serde(default)]
    pub test_files: Vec<String>,
    #[serde(default)]
    pub without: Without,
    /// Times Claude fixed something the fresh copy found.
    #[serde(default)]
    pub fixes: u32,
    /// The change was reviewed on the machine before it was sent.
    #[serde(default)]
    pub reviewed: bool,
    /// The pull request's description, written by the round.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub description: String,
}

impl Recheck {
    pub fn failed(&self) -> Vec<&StepResult> {
        self.steps.iter().filter(|s| s.failed()).collect()
    }

    /// Every command ran here and passed.
    pub fn all_passed(&self) -> bool {
        !self.steps.is_empty() && self.steps.iter().all(StepResult::passed)
    }

    /// The checks no CI job of the repository covers.
    pub fn outside_ci(&self) -> Vec<&StepResult> {
        self.steps
            .iter()
            .filter(|s| !s.in_ci && s.label != "install")
            .collect()
    }

    /// Sizes held to what is asked for, and nothing that looks like a
    /// secret kept: both sides apply it.
    pub fn clean(mut self) -> Self {
        self.steps.truncate(MAX_STEPS);
        for s in &mut self.steps {
            s.label = cut(&crate::scan::scrub(&s.label), 80);
            s.command = cut(&crate::scan::scrub(&s.command), 400);
            s.not_run = cut(&crate::scan::scrub(&s.not_run), 200);
            if let Some(r) = &mut s.result {
                let (tail, sha) = crate::evidence::tail_of(&r.tail, &[]);
                r.tail = tail;
                r.tail_sha256 = sha;
            }
        }
        self.test_files.truncate(MAX_TEST_FILES);
        for f in &mut self.test_files {
            *f = cut(f, 300);
        }
        self.description = cut(&crate::scan::scrub(&self.description), DESCRIPTION_MAX);
        self
    }
}

fn cut(s: &str, max: usize) -> String {
    s.chars().take(max).collect()
}

/// The description in a round's last message: what its fence holds, or
/// nothing.
pub fn description_of(last_message: &str) -> String {
    let Some(at) = last_message.rfind(DESCRIPTION_FENCE) else {
        return String::new();
    };
    let body = &last_message[at + DESCRIPTION_FENCE.len()..];
    let body = body.strip_prefix('\n').unwrap_or(body);
    // The fence that ends it is the last line that is only a fence: the
    // description may hold code blocks of its own.
    let end = body
        .rfind("\n```")
        .filter(|i| body[i + 4..].lines().next().unwrap_or("").trim().is_empty());
    match end {
        Some(i) => body[..i].trim().to_string(),
        None => body.trim().to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn step(label: &str, exit: Option<i32>, in_ci: bool) -> StepResult {
        StepResult {
            label: label.into(),
            command: format!("npm run {label}"),
            in_ci,
            result: exit.map(|exit| RunResult {
                exit,
                ..Default::default()
            }),
            not_run: String::new(),
        }
    }

    #[test]
    fn a_step_that_did_not_run_is_neither_passed_nor_failed() {
        let r = Recheck {
            steps: vec![
                step("tests", Some(0), true),
                step("lint", Some(1), false),
                step("typecheck", None, true),
            ],
            ..Default::default()
        };
        assert!(!r.all_passed());
        assert_eq!(r.failed().len(), 1);
        assert_eq!(r.failed()[0].label, "lint");
        assert_eq!(r.outside_ci().len(), 1);
        assert!(!Recheck::default().all_passed(), "nothing ran");
    }

    #[test]
    fn the_description_is_what_the_fence_holds() {
        let m = "Done.\n\n```pull_request.md\n## Summary\nShows the note.\n\n```ts\nconst a = 1;\n```\n\n## Verification\nTests pass.\n```\n";
        let d = description_of(m);
        assert!(d.starts_with("## Summary"));
        assert!(d.ends_with("Tests pass."));
        assert!(d.contains("const a = 1;"));
        assert_eq!(description_of("All done."), "");
    }

    #[test]
    fn what_is_sent_is_short_and_holds_no_secret() {
        let mut s = step("tests", Some(1), true);
        s.result.as_mut().unwrap().tail = format!("api_key = \"{}\"", "k9Zq2Lw8Rt5Xv1Bn7Mc3Pd6Hf4");
        let r = Recheck {
            steps: vec![s; 30],
            description: "x".repeat(DESCRIPTION_MAX + 50),
            ..Default::default()
        }
        .clean();
        assert_eq!(r.steps.len(), MAX_STEPS);
        assert_eq!(r.description.len(), DESCRIPTION_MAX);
        assert!(!r.steps[0].result.as_ref().unwrap().tail.contains("k9Zq2"));
    }
}
