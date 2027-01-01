//! What one step of a fix round on an open pull request achieved, and what
//! the next step starts from.
//!
//! A round's steps used to count as progress whenever its WIP branch head
//! moved, so writing any file was progress. A CI fix round once took four
//! steps on a failing assertion that never changed (a visual comparison only
//! the preview could run), each step rebuilding the sandbox, reading the
//! branch, its history and the round's whole context again, and running the
//! browser install from its shell. Here:
//!
//! - **Progress** ([`Round::stepped_on`]) is what the round is for: a CI fix
//!   step makes progress when the failing set it leaves ([`failing_of`])
//!   differs from the one before it; a round fixing findings when a step
//!   closes one ([`findings_of`]); any other round when its WIP branch moved.
//!   Two steps in a row without progress end the round, with one plain line
//!   naming what still fails ([`hand_off_line`]).
//! - **Checks the sandbox can't run** ([`sandbox_reach`]): a preview, a
//!   browser, a visual baseline or a content service's data. The round takes
//!   one step at it, then hands the failing assertion to a person.
//! - **The checkpoint** ([`Checkpoint`]): about 2k tokens saying the failing
//!   assertion, the files touched, what was tried and what is left. The next
//!   step starts from it ([`step_brief`]) instead of re-orienting.
//! - **One status line per round** ([`status`]), updated in place on the run
//!   page, never the same note appended every step.
//!
//! Pure: no I/O.

use serde::{Deserialize, Serialize};

use crate::run_round::{Kind, Round, MAX_IDLE_STEPS};
use crate::whose_failure::StepRun;

/// The most a checkpoint takes in a step's brief, in characters (about 2k
/// tokens).
pub const CHECKPOINT_CHARS: usize = 8_000;
/// How a failing set with every check passing reads.
pub const ALL_PASS: &str = "every check the sandbox ran passes";
/// The most of a round's instructions a continuing step reads before its
/// checkpoint (the CI logs after them are the first step's).
pub const BRIEF_HEAD_CHARS: usize = 12_000;
/// The section a continuing step's brief carries its checkpoint under.
pub const CHECKPOINT_HEADING: &str = "\n\n## Where the round stands\n";

/// The failing set a step's check run left, one assertion a line, sorted:
/// what a CI fix step is judged by. `None` when the step ran no check (its
/// effect on the failure is unknown, which is not progress).
pub fn failing_of(steps: &[StepRun]) -> Option<String> {
    if steps.is_empty() {
        return None;
    }
    let mut lines: Vec<String> = Vec::new();
    for st in steps.iter().filter(|s| s.red()) {
        if st.failures.is_empty() {
            lines.push(format!("`{}` exits {}", st.cmd.trim(), st.code));
        } else {
            lines.extend(st.failures.iter().map(|f| f.trim().to_string()));
        }
    }
    lines.retain(|l| !l.is_empty());
    lines.sort();
    lines.dedup();
    Some(if lines.is_empty() {
        ALL_PASS.to_string()
    } else {
        lines.join("\n")
    })
}

/// The findings a round's instructions name, as `path:line` in backticks
/// (`src/cart.ts:42`): what a step closes by writing the file.
pub fn findings_of(text: &str) -> Vec<String> {
    let mut out: Vec<String> = Vec::new();
    for (i, part) in text.split('`').enumerate() {
        if i % 2 == 0 {
            continue;
        }
        let p = part.trim();
        let Some((path, line)) = p.rsplit_once(':') else {
            continue;
        };
        let path_like = !path.is_empty()
            && !path.contains(char::is_whitespace)
            && (path.contains('/') || path.contains('.'));
        if path_like && !line.is_empty() && line.chars().all(|c| c.is_ascii_digit()) {
            let f = format!("{path}:{line}");
            if !out.contains(&f) {
                out.push(f);
            }
        }
    }
    out
}

fn file_of(finding: &str) -> &str {
    finding.rsplit_once(':').map_or(finding, |(p, _)| p)
}

/// What a step left, as the round reads it.
#[derive(Debug, Clone, Default)]
pub struct Seen<'a> {
    /// The WIP branch's head after the step ("" when it couldn't be read).
    pub head: &'a str,
    /// The failing set the step's last check run left ([`failing_of`]).
    pub failing: Option<String>,
    /// The files the step wrote.
    pub written: &'a [String],
}

/// What a round's progress is measured by.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Measure {
    /// The failing set changed (a CI fix).
    Failing,
    /// A finding closed (a round with findings named by file and line).
    Findings,
    /// The WIP branch moved (any other round).
    Head,
}

/// How `round` is judged.
pub fn measure(round: &Round) -> Measure {
    match round.kind {
        // A check only CI runs can't change in the sandbox: inside the
        // round its progress is the work it saves, and CI judges each
        // pushed fix between cycles.
        Kind::CiFix if !round.ci_only.trim().is_empty() => Measure::Head,
        Kind::CiFix => Measure::Failing,
        _ if !round.open.is_empty() => Measure::Findings,
        _ => Measure::Head,
    }
}

impl Round {
    /// This round after a step that left `seen`. A step makes progress only
    /// by what the round is for ([`measure`]): a CI fix step that wrote files
    /// but left the same failing assertion made none.
    pub fn stepped_on(&self, seen: &Seen<'_>) -> Round {
        let moved = !seen.head.is_empty() && seen.head != self.last_head;
        let mut next = self.clone();
        if moved {
            next.last_head = seen.head.to_string();
        }
        let progress = match measure(self) {
            Measure::Failing => match &seen.failing {
                Some(f) if *f != self.failing => {
                    next.failing = f.clone();
                    Some(if f == ALL_PASS {
                        "the sandbox's checks pass".to_string()
                    } else {
                        "the failing check changed".to_string()
                    })
                }
                _ => None,
            },
            Measure::Findings => {
                let closed: Vec<String> = self
                    .open
                    .iter()
                    .filter(|o| seen.written.iter().any(|w| w == file_of(o)))
                    .cloned()
                    .collect();
                if closed.is_empty() {
                    None
                } else {
                    next.open.retain(|o| !closed.contains(o));
                    Some(if closed.len() == 1 {
                        "a finding was closed".to_string()
                    } else {
                        format!("{} findings were closed", closed.len())
                    })
                }
            }
            Measure::Head => moved.then(|| "new work was saved".to_string()),
        };
        next.idle = if progress.is_some() { 0 } else { self.idle + 1 };
        next.last_progress = progress.unwrap_or_default();
        next
    }
}

/// The first assertion of a failing set, for a sentence.
pub fn assertion(failing: &str) -> String {
    let first = failing.lines().map(str::trim).find(|l| !l.is_empty());
    crate::truncate_str(first.unwrap_or(""), 300).to_string()
}

/// The one plain line a round ends with when it stops making progress: the
/// exact failing assertion. A check the sandbox can't run is no reason on
/// its own: CI judges a pushed fix for it, so it goes on like any other. `None` for a round that stopped while
/// still making progress, or one judged only by its branch moving.
pub fn hand_off_line(round: &Round) -> Option<String> {
    if round.idle < MAX_IDLE_STEPS {
        return None;
    }
    let what = assertion(&round.failing);
    match measure(round) {
        Measure::Failing if !what.is_empty() && what != ALL_PASS => Some(format!(
            "the failing check didn't change in the last {} steps: `{what}`; a person takes it \
             from here",
            round.idle
        )),
        Measure::Findings => Some(format!(
            "no finding closed in the last {} steps; still open: {}; a person takes it from here",
            round.idle,
            round
                .open
                .iter()
                .take(5)
                .map(|f| format!("`{f}`"))
                .collect::<Vec<_>>()
                .join(", ")
        )),
        _ => None,
    }
}

/// Why the sandbox can't run a failing check, read from the checks' names
/// and CI's words: it runs on the preview in a browser, against a visual
/// baseline, or on a content service's data. `None` when the sandbox can run
/// it.
pub fn sandbox_reach(checks: &[String], text: &str) -> Option<String> {
    let t = text.to_ascii_lowercase();
    let visual = [
        "tohavescreenshot",
        "screenshot comparison",
        "pixels are different",
        "pixels (ratio",
        "visual diff",
        "visual regression",
        "percy",
        "chromatic",
    ];
    if visual.iter().any(|w| t.contains(w))
        || checks.iter().any(|c| {
            let c = c.to_ascii_lowercase();
            ["visual", "percy", "chromatic", "screenshot"]
                .iter()
                .any(|w| c.contains(w))
        })
    {
        return Some("against a visual baseline on the preview".to_string());
    }
    let cms = [
        "contentful",
        "sanity.io",
        "prismic",
        "storyblok",
        "datocms",
        "hygraph",
        "cms_",
        "cms api",
    ];
    if cms.iter().any(|w| t.contains(w)) {
        return Some("on a content service's data".to_string());
    }
    let browser_words = [
        "page.goto",
        "net::err_",
        "browsertype.launch",
        "locator(",
        "waiting for locator",
        "playwright",
        "cypress",
    ];
    let browser_check = checks.iter().any(|c| {
        let c = c.to_ascii_lowercase();
        [
            "e2e",
            "end-to-end",
            "playwright",
            "cypress",
            "preview",
            "lighthouse",
        ]
        .iter()
        .any(|w| c.contains(w))
    });
    if browser_check || browser_words.iter().any(|w| t.contains(w)) {
        return Some("on the preview in a browser".to_string());
    }
    None
}

/// The compact account of a round's steps, carried on the round and given to
/// the next step instead of it reading everything again.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct Checkpoint {
    /// The failing assertion(s) as the last step left them.
    pub failing: String,
    /// Every file the round's steps wrote.
    pub touched: Vec<String>,
    /// What each step tried, one line each, oldest first.
    pub tried: Vec<String>,
    /// What is left: checks owed, findings open.
    pub left: Vec<String>,
    /// What was read before the step (the preview's readiness), one line each.
    pub facts: Vec<String>,
}

impl Checkpoint {
    pub fn parse(s: &str) -> Checkpoint {
        serde_json::from_str(s).unwrap_or_default()
    }

    pub fn to_json(&self) -> String {
        serde_json::to_string(self).unwrap_or_default()
    }

    /// This checkpoint after step `step`, whose conversation is `log`.
    pub fn after_step(
        &self,
        step: u32,
        log: &[serde_json::Value],
        failing: Option<&str>,
        left: Vec<String>,
    ) -> Checkpoint {
        let (written, restored) = crate::run_round::step_trail(log);
        let mut touched = self.touched.clone();
        for w in &written {
            if !touched.contains(w) {
                touched.push(w.clone());
            }
        }
        let mut ran: Vec<String> = Vec::new();
        for entry in log {
            let Some(blocks) = entry["content"].as_array() else {
                continue;
            };
            for b in blocks.iter().filter(|b| b["type"] == "tool_use") {
                let name = b["name"].as_str().unwrap_or("");
                let line = match name {
                    "run_checks" => Some("ran the checks".to_string()),
                    "bash" | "run_command" => b["input"]["command"]
                        .as_str()
                        .map(|c| format!("ran `{}`", crate::truncate_str(c.trim(), 120))),
                    _ => None,
                };
                if let Some(l) = line {
                    if !ran.contains(&l) {
                        ran.push(l);
                    }
                }
            }
        }
        let mut said: Vec<String> = Vec::new();
        if !written.is_empty() {
            said.push(format!("wrote {}", list(&written, 8)));
        }
        if !restored.is_empty() {
            said.push(format!("put back {}", list(&restored, 8)));
        }
        said.extend(ran.into_iter().take(6));
        let mut tried = self.tried.clone();
        tried.push(format!(
            "Step {step}: {}",
            if said.is_empty() {
                "changed nothing".to_string()
            } else {
                said.join("; ")
            }
        ));
        Checkpoint {
            failing: failing
                .map(str::to_string)
                .unwrap_or_else(|| self.failing.clone()),
            touched,
            tried,
            left,
            facts: self.facts.clone(),
        }
    }

    /// The checkpoint as the next step reads it, at most
    /// [`CHECKPOINT_CHARS`]: the oldest tries are dropped first.
    pub fn render(&self) -> String {
        let mut tried = self.tried.clone();
        loop {
            let text = self.render_with(&tried);
            if text.len() <= CHECKPOINT_CHARS || tried.len() <= 1 {
                return crate::truncate_str(&text, CHECKPOINT_CHARS).to_string();
            }
            tried.remove(0);
        }
    }

    fn render_with(&self, tried: &[String]) -> String {
        let mut out = String::new();
        let failing = if self.failing.trim().is_empty() {
            "not read yet".to_string()
        } else {
            crate::truncate_str(self.failing.trim(), 2_000).to_string()
        };
        out.push_str(&format!("Failing now:\n{failing}\n"));
        if !self.touched.is_empty() {
            out.push_str(&format!(
                "Files the round changed: {}\n",
                list(&self.touched, 40)
            ));
        }
        if !tried.is_empty() {
            out.push_str("Tried:\n");
            for t in tried {
                out.push_str(&format!("- {}\n", crate::truncate_str(t, 600)));
            }
        }
        if !self.left.is_empty() {
            out.push_str("Left:\n");
            for l in &self.left {
                out.push_str(&format!("- {}\n", crate::truncate_str(l, 400)));
            }
        }
        for f in &self.facts {
            out.push_str(&format!("{f}\n"));
        }
        out
    }
}

fn list(v: &[String], max: usize) -> String {
    let mut s = v
        .iter()
        .take(max)
        .map(|p| format!("`{p}`"))
        .collect::<Vec<_>>()
        .join(", ");
    if v.len() > max {
        s.push_str(&format!(" and {} more", v.len() - max));
    }
    s
}

/// What a continuing step is given: the round's instructions without its CI
/// logs (what stands before those bounded, what was said after them whole),
/// then its checkpoint. A first step, or one with no checkpoint, gets the
/// instructions whole.
pub fn step_brief(feedback: &str, checkpoint: &str) -> String {
    let cp = Checkpoint::parse(checkpoint);
    if cp == Checkpoint::default() {
        return feedback.to_string();
    }
    let feedback = match feedback.find(CHECKPOINT_HEADING) {
        Some(i) => &feedback[..i],
        None => feedback,
    };
    let (head, after) = crate::run_round::without_logs(feedback);
    let head = crate::truncate_str(head, BRIEF_HEAD_CHARS);
    format!(
        "{head}{after}{CHECKPOINT_HEADING}{}\nGo on from here. The branch holds the files listed above \
         as the steps before left them: don't read the diff, the history or a page again to find \
         your place. Write the change, then call run_checks once: a tree the sandbox already \
         checked answers at once.",
        cp.render()
    )
}

/// The round's name as its status line starts.
pub fn doing(kind: Kind) -> &'static str {
    match kind {
        Kind::CiFix => "Fixing CI",
        Kind::ReviewFix => "Fixing review findings",
        Kind::Feedback => "Working on feedback",
        Kind::SecurityFix => "Fixing security issues",
        Kind::Conflict => "Resolving the conflict",
        Kind::PlannedWork => "Finishing planned work",
    }
}

/// The round's one status line on the run page, for the step about to run
/// (`round.attempt`), saying what the step before changed: "Fixing CI, step
/// 2 of 3: the failing check hasn't changed since step 1".
pub fn status(round: &Round) -> String {
    // Past its usual count, a CI fix round that still saves work goes on
    // (`Round::may_continue`): "step 4 of 3" would read as a mistake.
    let head = if round.attempt > round.max_steps() {
        format!("{}, step {}", doing(round.kind), round.attempt)
    } else {
        format!(
            "{}, step {} of {}",
            doing(round.kind),
            round.attempt,
            round.max_steps()
        )
    };
    let last = round.attempt.saturating_sub(1);
    if last == 0 {
        return format!("{head}: started");
    }
    if round.idle > 0 {
        let since = (last + 1).saturating_sub(round.idle).max(1);
        let what = match measure(round) {
            Measure::Failing => "the failing check hasn't changed",
            Measure::Findings => "no finding has closed",
            Measure::Head => "no new work has been saved",
        };
        return format!("{head}: {what} since step {since}");
    }
    if round.last_progress.is_empty() {
        format!("{head}: step {last} made progress")
    } else {
        format!("{head}: in step {last} {}", round.last_progress)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::run_round::{out_of_time, Kind, Round};
    use chrono::TimeZone;
    use serde_json::json;

    fn now() -> chrono::DateTime<chrono::Utc> {
        chrono::Utc
            .with_ymd_and_hms(2026, 6, 1, 9, 0, 0)
            .single()
            .unwrap()
    }

    fn red(cmd: &str, failures: &[&str]) -> StepRun {
        StepRun {
            cmd: cmd.into(),
            code: 1,
            failures: failures.iter().map(|f| f.to_string()).collect(),
            total: failures.len(),
        }
    }

    fn green(cmd: &str) -> StepRun {
        StepRun {
            cmd: cmd.into(),
            code: 0,
            failures: Vec::new(),
            total: 0,
        }
    }

    /// The replay: a CI fix round whose steps write files while the same
    /// assertion stays red. Before, each moved head was progress and the
    /// round went on to its ceiling; now the second step without a change
    /// ends it, naming the assertion.
    #[test]
    fn a_step_that_only_writes_files_is_no_progress_for_a_ci_fix() {
        let mut r = Round::start(Kind::CiFix, 1, "base", "fix it", true, now());
        r.failing = "cart.spec.ts > shows the total: expected 3 got 2".into();
        let same = failing_of(&[red(
            "pnpm test",
            &["cart.spec.ts > shows the total: expected 3 got 4"],
        )]);
        // Step 1 reproduces a different reading: the failure moved.
        let w1 = vec!["src/cart.ts".to_string()];
        r = r.stepped_on(&Seen {
            head: "h1",
            failing: same.clone(),
            written: &w1,
        });
        assert_eq!(r.idle, 0);
        assert!(r.may_continue());
        assert_eq!(
            status(&r.parked(true)),
            "Fixing CI, step 2 of 3: in step 1 the failing check changed"
        );
        // Step 2 writes again, same assertion: no progress.
        r = r.parked(true).resumed(now()).stepped_on(&Seen {
            head: "h2",
            failing: same.clone(),
            written: &w1,
        });
        assert_eq!(r.idle, 1);
        assert_eq!(
            status(&r.parked(true)),
            "Fixing CI, step 3 of 3: the failing check hasn't changed since step 2"
        );
        // Step 3 runs no check at all: unknown is not progress.
        r = r.parked(true).resumed(now()).stepped_on(&Seen {
            head: "h3",
            failing: None,
            written: &w1,
        });
        assert_eq!(r.idle, 2);
        assert!(!r.may_continue());
        let line = out_of_time(&r, "");
        assert_eq!(
            line,
            "the failing check didn't change in the last 2 steps: `cart.spec.ts > shows the total: expected 3 got 4`; a person takes it from here"
        );
    }

    #[test]
    /// Three steps usually; past them only while every step changes what
    /// fails, up to twice that (`run_round::ci_cycle_goes_on`).
    fn a_ci_fix_round_goes_past_three_steps_only_while_each_makes_progress() {
        let mut r = Round::start(Kind::CiFix, 1, "", "", true, now());
        for i in 0..10 {
            if !r.may_continue() {
                break;
            }
            r = r
                .stepped_on(&Seen {
                    head: "h",
                    failing: Some(format!("assertion {i}")),
                    written: &[],
                })
                .parked(true);
        }
        // The hard bound: never past twice the usual steps, however much
        // each step changes.
        assert_eq!(r.attempt, 2 * crate::run_round::CI_FIX_MAX_STEPS);
        assert!(!r.may_continue());
        // The cost bound: steps that change nothing end it early.
        let mut idle = Round::start(Kind::CiFix, 1, "", "", true, now());
        idle.failing = "assertion 0".into();
        for _ in 0..10 {
            if !idle.may_continue() {
                break;
            }
            idle = idle
                .stepped_on(&Seen {
                    head: "h",
                    failing: Some("assertion 0".into()),
                    written: &[],
                })
                .parked(true);
        }
        assert!(
            idle.attempt <= crate::run_round::MAX_IDLE_STEPS + 1,
            "{}",
            idle.attempt
        );
        assert!(!idle.may_continue());
        assert_eq!(Kind::CiFix.max_steps(), 3);
        assert_eq!(Kind::ReviewFix.max_steps(), 3);
    }

    #[test]
    fn green_checks_are_progress_and_say_so() {
        let mut r = Round::start(Kind::CiFix, 1, "", "", true, now());
        r.failing = "a > b".into();
        let r = r.stepped_on(&Seen {
            head: "h",
            failing: failing_of(&[green("pnpm test"), green("pnpm lint")]),
            written: &[],
        });
        assert_eq!(r.idle, 0);
        assert_eq!(r.failing, ALL_PASS);
        assert_eq!(r.last_progress, "the sandbox's checks pass");
        assert_eq!(failing_of(&[]), None);
        // A red step that names no failure is named by its command.
        assert_eq!(
            failing_of(&[red("pnpm typecheck", &[])]).unwrap(),
            "`pnpm typecheck` exits 1"
        );
    }

    #[test]
    fn a_review_round_makes_progress_by_closing_a_finding() {
        let fb = "Fix these:\n1. Missing null check (`src/cart.ts:42`)\n2. Unused import (`src/a/b.tsx:7`)\nnot a finding: `npm test`, `x:y`";
        let open = findings_of(fb);
        assert_eq!(open, vec!["src/cart.ts:42", "src/a/b.tsx:7"]);
        let mut r = Round::start(Kind::ReviewFix, 1, "", fb, true, now());
        r.open = open;
        // Writing another file closes nothing.
        let other = vec!["src/other.ts".to_string()];
        r = r.stepped_on(&Seen {
            head: "h1",
            failing: None,
            written: &other,
        });
        assert_eq!(r.idle, 1);
        let cart = vec!["src/cart.ts".to_string()];
        r = r.stepped_on(&Seen {
            head: "h2",
            failing: None,
            written: &cart,
        });
        assert_eq!(r.idle, 0);
        assert_eq!(r.open, vec!["src/a/b.tsx:7"]);
        r = r.stepped_on(&Seen {
            head: "h3",
            failing: None,
            written: &cart,
        });
        r = r.stepped_on(&Seen {
            head: "h4",
            failing: None,
            written: &cart,
        });
        let line = hand_off_line(&r).unwrap();
        assert!(line.contains("`src/a/b.tsx:7`"), "{line}");
    }

    #[test]
    fn other_rounds_still_go_by_their_branch() {
        let mut r = Round::start(Kind::Feedback, 1, "", "", true, now());
        r.last_head = "a".into();
        r = r.stepped_on(&Seen {
            head: "b",
            failing: None,
            written: &[],
        });
        assert_eq!(r.idle, 0);
        r = r.stepped_on(&Seen {
            head: "b",
            failing: None,
            written: &[],
        });
        assert_eq!(r.idle, 1);
        assert!(hand_off_line(&r).is_none());
    }

    #[test]
    fn a_check_the_sandbox_cant_run_gets_one_attempt() {
        let checks = vec!["E2E (preview)".to_string()];
        let log = "Error: expect(page).toHaveScreenshot() failed\n  1043 pixels (ratio 0.02) are different";
        let why = sandbox_reach(&checks, log).unwrap();
        assert_eq!(why, "against a visual baseline on the preview");
        assert_eq!(
            sandbox_reach(&["e2e".into()], "Timed out waiting for locator('#buy')").unwrap(),
            "on the preview in a browser"
        );
        assert_eq!(
            sandbox_reach(&["build".into()], "fetch failed: contentful entries 401").unwrap(),
            "on a content service's data"
        );
        assert_eq!(
            sandbox_reach(&["unit".into()], "expected 3 to equal 4"),
            None
        );
        let mut r = Round::start(Kind::CiFix, 1, "", "", true, now());
        r.ci_only = why;
        r.failing = "home.spec.ts > hero matches the baseline".into();
        // A check only CI runs takes the usual steps: CI judges a pushed fix.
        assert_eq!(r.max_steps(), Kind::CiFix.max_steps());
        let r = r.stepped_on(&Seen {
            head: "h",
            failing: None,
            written: &[],
        });
        assert!(r.may_continue());
        assert_eq!(hand_off_line(&r), None);
    }

    #[test]
    fn the_checkpoint_is_compact_and_seeds_the_next_step() {
        let call = |name: &str, input: serde_json::Value| json!({"role": "assistant", "content": [{"type": "tool_use", "name": name, "input": input}]});
        let log = vec![
            call("read_file", json!({"path": "src/cart.ts"})),
            call("edit_file", json!({"path": "src/cart.ts"})),
            call("run_checks", json!({})),
            call("bash", json!({"command": "pnpm vitest run cart"})),
        ];
        let cp = Checkpoint::default().after_step(
            1,
            &log,
            Some("cart.spec.ts > total: expected 3 got 4"),
            vec!["run_checks (the repository's checks)".into()],
        );
        assert_eq!(cp.touched, vec!["src/cart.ts"]);
        assert_eq!(
            cp.tried,
            vec!["Step 1: wrote `src/cart.ts`; ran the checks; ran `pnpm vitest run cart`"]
        );
        // Thirty steps' worth of tries still fit in about 2k tokens.
        let mut big = cp.clone();
        for i in 0..400 {
            big.tried.push(format!("Step {i}: {}", "x".repeat(300)));
        }
        assert!(big.render().len() <= CHECKPOINT_CHARS);
        assert!(big.render().contains("Failing now:\ncart.spec.ts > total"));
        // The brief: the instructions up to the logs, then the checkpoint.
        let fb = format!(
            "CI workflow failed. Fix the failures.\n\nFailure summary:\ncart total\n\nFull logs:\n{}",
            "log line\n".repeat(20_000)
        );
        let brief = step_brief(&fb, &cp.to_json());
        assert!(brief.starts_with("CI workflow failed."));
        assert!(!brief.contains("log line"));
        assert!(brief.contains("## Where the round stands\nFailing now:"));
        assert!(brief.contains("don't read the diff, the history or a page again"));
        assert!(brief.len() < 4_000, "{}", brief.len());
        // What was said after the logs is there, whatever their length.
        let said = "\n\nPR review comments:\nKeep the total's name.";
        let logs = crate::run_round::logs_part(&"log line\n".repeat(20_000));
        let told = step_brief(&format!("Fix CI.{logs}{said}"), &cp.to_json());
        assert!(told.contains("Fix CI.") && told.contains(said), "{told}");
        assert!(!told.contains("log line"));
        assert_eq!(told, step_brief(&told, &cp.to_json()));
        // No checkpoint: the instructions whole.
        assert_eq!(step_brief(&fb, ""), fb);
        // A brief given again replaces its checkpoint, never stacks it.
        let again = step_brief(&brief, &cp.to_json());
        assert_eq!(again.matches("## Where the round stands").count(), 1);
    }

    #[test]
    fn the_status_line_names_the_round_and_its_step() {
        let r = Round::start(Kind::ReviewFix, 1, "", "", true, now());
        assert_eq!(status(&r), "Fixing review findings, step 1 of 3: started");
        let mut f = Round::start(Kind::Feedback, 1, "", "", true, now());
        f.attempt = 3;
        f.idle = 2;
        assert_eq!(
            status(&f),
            "Working on feedback, step 3 of 12: no new work has been saved since step 1"
        );
    }

    #[test]
    fn the_new_fields_round_trip_through_the_record() {
        let mut r = Round::start(Kind::CiFix, 2, "s", "f", true, now());
        r.failing = "a\nb".into();
        r.open = vec!["src/a.ts:3".into()];
        r.ci_only = "on the preview in a browser".into();
        r.checkpoint = Checkpoint {
            failing: "a".into(),
            ..Default::default()
        }
        .to_json();
        r.last_progress = "the failing check changed".into();
        assert_eq!(Round::from_attr(&r.to_attr()), Some(r));
    }
}
