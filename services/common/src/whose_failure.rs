//! Whose failure a red sandbox step is: the change's, or one that was there
//! before it.
//!
//! The push gate held every fix a step was red on, and never asked whether
//! the step was red before the fix too. A suite the sandbox can't pass then
//! holds every fix forever: each round runs it again, meets the same
//! failures, and is dropped.
//!
//! The answer comes from results, never from what the coder says: each
//! check step's result is kept on the run ([`Seen`]) with the tree it ran on
//! and the failures its output names ([`failures_of`]). A red step is the
//! change's unless the same command, on the tree before the change, was red
//! with the same failures ([`whose`]). Any failure that wasn't there before
//! is the change's and holds the push, and so is one the round was asked to
//! fix: CI reported it, and it is still red.

use serde::{Deserialize, Serialize};

use crate::push_gate::failing_tests;

/// The run record's field for [`Seen`].
pub const FIELD: &str = "sandbox_steps";

/// Failures kept per step, and the length of one.
const MAX_FAILURES: usize = 30;
const MAX_FAILURE_CHARS: usize = 160;
/// CI's own failures kept for a fix round.
const MAX_REPORTED: usize = 80;
/// Step results kept on a run.
const MAX_SEEN: usize = 16;

/// The line the sandbox prints above a failing test step's failures: how
/// many lines name one, whether or not they all fit.
pub const COUNT_MARK: &str = "failing tests named:";

/// How CoderHelm reads a repository's checks: which command it makes of
/// CI's, and what it does around it. A result kept from an earlier reading
/// says nothing about the code now, so the check runs again. Raise it when a
/// kept result may be wrong for the same command on the same code.
pub const READING: u32 = 2;

/// What one check step came to.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct StepRun {
    pub cmd: String,
    pub code: i32,
    /// The failures its output names, normalised. Empty for a pass, and for
    /// a failure whose output names none.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub failures: Vec<String>,
    /// How many there were, when more than are kept.
    #[serde(default)]
    pub total: usize,
}

impl StepRun {
    /// A step's result from its exit code and the output kept for it.
    pub fn of(cmd: &str, code: i32, output: &str) -> StepRun {
        let (failures, total) = if code == 0 {
            (Vec::new(), 0)
        } else {
            failures_of(output)
        };
        StepRun {
            cmd: cmd.to_string(),
            code,
            failures,
            total,
        }
    }

    pub fn red(&self) -> bool {
        self.code != 0
    }

    /// Its failures in a few words.
    pub fn named(&self) -> String {
        const SHOWN: usize = 3;
        let mut s = self
            .failures
            .iter()
            .take(SHOWN)
            .map(|f| format!("`{}`", f.replace('`', "'")))
            .collect::<Vec<_>>()
            .join(", ");
        let total = self.total.max(self.failures.len());
        if total > SHOWN {
            s.push_str(&format!(" and {} more", total - SHOWN));
        }
        s
    }
}

/// The failures a step's output names: failing tests ([`failing_tests`]),
/// else the compiler's or runner's error lines. Line numbers are dropped: an
/// edit above an old error moves it. With how many there were.
pub fn failures_of(output: &str) -> (Vec<String>, usize) {
    // A test's own error text repeats and varies: the tests alone name a
    // failing suite.
    let mut found = failing_tests(output);
    if found.is_empty() {
        found = error_lines(output);
    }
    let mut all: Vec<String> = Vec::new();
    for f in found.iter().map(|f| normal(f)) {
        if !f.is_empty() && !all.contains(&f) {
            all.push(f);
        }
    }
    let said = output
        .lines()
        .find_map(|l| l.trim().strip_prefix(COUNT_MARK)?.trim().parse().ok())
        .unwrap_or(0usize);
    let total = all.len().max(said);
    all.truncate(MAX_FAILURES);
    (all, total)
}

/// The failures CI reported for a fix round: the tests its report names
/// (`tests`), and every test and error line its logs name. The flag says
/// whether CI's report could be read at all.
pub fn reported(tests: &[String], logs: &str) -> (Vec<String>, bool) {
    let mut out: Vec<String> = Vec::new();
    for f in tests
        .iter()
        .cloned()
        .chain(failing_tests(logs))
        .chain(error_lines(logs))
    {
        let f = normal(&f);
        if !f.is_empty() && !out.contains(&f) {
            out.push(f);
        }
    }
    out.truncate(MAX_REPORTED);
    let known = !out.is_empty();
    (out, known)
}

/// Lines a type checker, linter or crashed runner names an error on.
fn error_lines(output: &str) -> Vec<String> {
    let re = regex::Regex::new(
        r"(?i)(?:\berror\s+[A-Z]{2,}\d+|\berror(?:\[[A-Z]\d+\])?:|^\s*[A-Za-z]*Error\b:?)",
    )
    .expect("valid regex");
    output
        .lines()
        .filter(|l| !l.trim_start().starts_with("---") && re.is_match(l))
        // A step's own script, echoed before it runs, reports nothing.
        .filter(|l| !l.contains("[36;1m") && !l.contains("##[group]"))
        .filter(|l| !crate::format_check::is_noise(l))
        .map(str::to_string)
        .collect()
}

/// One failure, comparable between two runs: no colour codes, positions or
/// durations, and one space between words.
fn normal(s: &str) -> String {
    let drop = regex::Regex::new(
        r"\x1b\[[0-9;]*m|\(\d+,\d+\)|(?::\d+){1,2}\b|\s*[(\[]\d+(?:\.\d+)?\s?m?s[)\]]\s*$",
    )
    .expect("valid regex");
    let s = drop.replace_all(s, "");
    crate::truncate_str(
        &s.split_whitespace().collect::<Vec<_>>().join(" "),
        MAX_FAILURE_CHARS,
    )
    .to_string()
}

/// A step's result on one tree.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct At {
    /// The tree it ran on.
    pub tree: String,
    /// Run on the code as it was before a fix, to compare.
    #[serde(default)]
    pub before: bool,
    /// The [`READING`] it ran under.
    #[serde(default)]
    pub reading: u32,
    #[serde(flatten)]
    pub run: StepRun,
}

/// The check steps a run's sandbox ran, newest last: one per command and
/// tree.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Seen(pub Vec<At>);

impl Seen {
    /// The results kept, without those of an earlier [`READING`].
    pub fn from_json(s: &str) -> Self {
        let mut seen: Seen = serde_json::from_str(s).unwrap_or_default();
        seen.0.retain(|a| a.reading == READING);
        seen
    }

    pub fn to_json(&self) -> String {
        serde_json::to_string(self).unwrap_or_default()
    }

    /// `runs` on `tree`, kept.
    pub fn record(&mut self, tree: &str, before: bool, runs: &[StepRun]) {
        if tree.is_empty() {
            return;
        }
        for run in runs {
            let before = before
                || self
                    .0
                    .iter()
                    .any(|a| a.before && a.tree == tree && a.run.cmd == run.cmd);
            self.0.retain(|a| !(a.tree == tree && a.run.cmd == run.cmd));
            self.0.push(At {
                tree: tree.to_string(),
                before,
                reading: READING,
                run: run.clone(),
            });
        }
        let over = self.0.len().saturating_sub(MAX_SEEN);
        self.0.drain(..over);
    }

    /// The result of `cmd` on `tree`, when the run has one.
    pub fn on(&self, tree: &str, cmd: &str) -> Option<&StepRun> {
        self.0
            .iter()
            .rev()
            .find(|a| !tree.is_empty() && a.tree == tree && a.run.cmd == cmd)
            .map(|a| &a.run)
    }

    /// The newest comparison run of `cmd` on the code before a fix.
    pub fn before(&self, cmd: &str) -> Option<&StepRun> {
        self.0
            .iter()
            .rev()
            .find(|a| a.before && a.run.cmd == cmd)
            .map(|a| &a.run)
    }
}

/// Whose a red step is.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Whose {
    /// The change's: the failures that weren't there before it, or that it
    /// was asked to fix. Empty when the output names none to compare.
    Change(Vec<String>),
    /// Red before the change with the same failures.
    Before,
    /// No result from before the change to compare with.
    Unknown,
}

/// Whose the red step `now` is, against the same command `before` the
/// change. `asked`: the failures CI reported, which the change is there to
/// fix; `asked_known`: CI's report could be read, so a failure missing from
/// `asked` really isn't one of them.
pub fn whose(
    now: &StepRun,
    before: Option<&StepRun>,
    asked: &[String],
    asked_known: bool,
) -> Whose {
    let Some(before) = before else {
        return Whose::Unknown;
    };
    if !before.red() || now.failures.is_empty() || !asked_known {
        return Whose::Change(now.failures.clone());
    }
    let asked: Vec<String> = asked.iter().map(|a| normal(a)).collect();
    let own: Vec<String> = now
        .failures
        .iter()
        .filter(|f| !before.failures.contains(f) || asked.iter().any(|a| same(a, f)))
        .cloned()
        .collect();
    let more = now.total.max(now.failures.len()) > before.total.max(before.failures.len());
    if own.is_empty() && !more {
        Whose::Before
    } else {
        Whose::Change(own)
    }
}

/// Whether CI's report and the sandbox name the same failure: one is the
/// other with a longer path or a project in front, or both end in the same
/// test title.
fn same(a: &str, b: &str) -> bool {
    if a.len() < 8 || b.len() < 8 {
        return a == b;
    }
    if a.contains(b) || b.contains(a) {
        return true;
    }
    let title = |s: &str| {
        s.rsplit(['›', '>'])
            .next()
            .unwrap_or(s)
            .trim()
            .to_lowercase()
    };
    let t = title(a);
    t.len() >= 8 && t == title(b)
}

/// The line a red step that was red before the change is pushed with.
pub fn before_line(now: &StepRun) -> String {
    format!(
        "`{}` was already red with the same failures before this change ({})",
        crate::truncate_str(&now.cmd, 200),
        now.named()
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    const CMD: &str = "cd apps/shop && CI=true pnpm run test";

    fn red(fails: &[&str]) -> StepRun {
        let text: Vec<String> = fails
            .iter()
            .map(|f| format!(" FAIL  src/cart.test.ts > {f}"))
            .collect();
        StepRun::of(CMD, 1, &text.join("\n"))
    }

    #[test]
    fn the_same_failures_as_before_are_not_the_changes() {
        let before = red(&["totals a basket", "applies a coupon"]);
        let asked = vec!["tests/checkout.spec.ts › pays with a gift card".to_string()];
        assert_eq!(whose(&before, Some(&before), &asked, true), Whose::Before);
        // Fewer of them is no worse.
        assert_eq!(
            whose(&red(&["applies a coupon"]), Some(&before), &asked, true),
            Whose::Before
        );
        let line = before_line(&before);
        assert!(
            line.contains("already red") && line.contains("totals a basket"),
            "{line}"
        );
    }

    #[test]
    fn a_failure_the_change_made_or_was_asked_to_fix_is_the_changes() {
        let before = red(&["totals a basket"]);
        // New beside an old one.
        let now = red(&["totals a basket", "keeps the currency"]);
        assert_eq!(
            whose(&now, Some(&before), &[], true),
            Whose::Change(vec!["src/cart.test.ts > keeps the currency".into()])
        );
        // Green before.
        let green = StepRun::of(CMD, 0, "");
        assert!(matches!(
            whose(&now, Some(&green), &[], true),
            Whose::Change(_)
        ));
        // CI is red on this very test: not fixed yet, whatever came before.
        let asked = vec!["src/cart.test.ts > totals a basket".to_string()];
        assert!(matches!(
            whose(&before, Some(&before), &asked, true),
            Whose::Change(_)
        ));
        // CI's report couldn't be read: it may be what CI is red on.
        assert!(matches!(
            whose(&before, Some(&before), &[], false),
            Whose::Change(_)
        ));
        // An output that names no failure can't be compared.
        let silent = StepRun::of(CMD, 1, "ELIFECYCLE Test failed.");
        assert!(matches!(
            whose(&silent, Some(&silent), &[], true),
            Whose::Change(_)
        ));
        assert_eq!(whose(&now, None, &[], true), Whose::Unknown);
        // More failures than were kept: the count says it got worse.
        let grown = StepRun {
            total: 9,
            ..before.clone()
        };
        assert!(matches!(
            whose(&grown, Some(&before), &[], true),
            Whose::Change(_)
        ));
    }

    #[test]
    fn a_type_error_is_compared_without_its_position() {
        let t = |line: u32, code: &str| {
            StepRun::of(
                "pnpm run check-types",
                2,
                &format!("src/cart.ts({line},5): error {code}: Type 'string' is not assignable."),
            )
        };
        assert_eq!(
            whose(&t(40, "TS2322"), Some(&t(12, "TS2322")), &[], true),
            Whose::Before
        );
        assert!(matches!(
            whose(&t(40, "TS2345"), Some(&t(12, "TS2322")), &[], true),
            Whose::Change(_)
        ));
    }

    #[test]
    fn a_run_keeps_one_result_per_command_and_tree() {
        let mut seen = Seen::default();
        seen.record("t1", true, &[red(&["a first failure"])]);
        seen.record("t1", false, &[red(&["a first failure"])]);
        assert_eq!(seen.0.len(), 1);
        assert!(seen.before(CMD).is_some(), "still a comparison run");
        seen.record("t2", false, &[StepRun::of(CMD, 0, "")]);
        assert!(!seen.on("t2", CMD).unwrap().red());
        assert!(seen.on("t3", CMD).is_none());
        assert!(seen.on("", CMD).is_none());
        for i in 0..40 {
            seen.record(&format!("x{i}"), false, &[red(&["b"])]);
        }
        assert_eq!(seen.0.len(), MAX_SEEN);
        assert_eq!(Seen::from_json(&seen.to_json()), seen);
    }

    /// A result kept before CoderHelm read checks as it does now compares
    /// with nothing.
    #[test]
    fn a_result_from_an_earlier_reading_is_not_kept() {
        let mut seen = Seen::default();
        seen.record("t1", true, &[red(&["a first failure"])]);
        let text = seen.to_json();
        assert!(Seen::from_json(&text).on("t1", CMD).is_some());
        let now = format!("\"reading\":{READING}");
        assert!(text.contains(&now), "{text}");
        for old in [
            text.replace(&format!("{now},"), ""),
            text.replace(&now, "\"reading\":1"),
        ] {
            assert!(Seen::from_json(&old).0.is_empty(), "{old}");
        }
    }

    #[test]
    fn playwrights_closing_list_names_the_failures() {
        let out = "failing tests named: 45\n  2 failed\n    [visual-desktop] › tests/visual/home.spec.ts:9:7 › Home › matches the reference ───\n    [visual-phone] › tests/visual/home.spec.ts:9:7 › Home › matches the reference\n  14 passed (31.2s)\nELIFECYCLE  Test failed.";
        let (f, total) = failures_of(out);
        assert_eq!(
            f,
            vec!["tests/visual/home.spec.ts › Home › matches the reference"]
        );
        assert_eq!(total, 45);
    }
}
