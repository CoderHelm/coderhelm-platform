//! Each run's own log on this machine, for `coderhelm logs <ticket|run>`:
//! what Claude did (the same summaries the run page gets, never a prompt),
//! the checks and tests with their results, the CI reproduction and
//! `run_check` answers, uploads and evidence with what CoderHelm answered,
//! and how the round ended. One JSON object per line, in
//! `state/runlogs/<run>.log`.
//!
//! `<run>.stream.log` keeps Claude's raw stream for `coderhelm logs
//! --full`: on this machine only, never uploaded.
//!
//! Every text passes `runner_api::scan::scrub`, the scrubber uploads use.
//! A run's log stops growing at [`MAX_BYTES`] (its stream at
//! [`STREAM_MAX_BYTES`]); the newest [`KEEP_RUNS`] runs are kept; a wipe
//! deletes them all.

use std::fs;
use std::io::{Read, Seek, SeekFrom, Write};
use std::os::unix::fs::OpenOptionsExt;
use std::path::PathBuf;

use runner_api::progress::{BlockedClass, CommandClass, StepStatus, Summary};
use serde::{Deserialize, Serialize};

use crate::home;

pub const MAX_BYTES: u64 = 4 * 1024 * 1024;
pub const STREAM_MAX_BYTES: u64 = 16 * 1024 * 1024;
pub const KEEP_RUNS: usize = 20;
/// The longest text one line keeps.
pub const LINE_CHARS: usize = 400;

pub fn dir() -> PathBuf {
    home::state_dir().join("runlogs")
}

/// A run id as a file name: letters, digits, `-` and `_` only.
fn safe(run_id: &str) -> String {
    run_id
        .chars()
        .filter(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_'))
        .take(80)
        .collect()
}

pub fn path(run_id: &str) -> PathBuf {
    dir().join(format!("{}.log", safe(run_id)))
}

pub fn stream_path(run_id: &str) -> PathBuf {
    dir().join(format!("{}.stream.log", safe(run_id)))
}

/// When something was last written of a run, by it or by Claude (a Unix
/// time), 0 when nothing was.
pub fn heard(run_id: &str) -> i64 {
    [path(run_id), stream_path(run_id)]
        .iter()
        .filter_map(|p| fs::metadata(p).ok()?.modified().ok())
        .filter_map(|t| t.duration_since(std::time::UNIX_EPOCH).ok())
        .map(|d| d.as_secs() as i64)
        .max()
        .unwrap_or(0)
}

/// One line of a run's log.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Line {
    pub at: String,
    pub kind: String,
    pub text: String,
}

/// Text fit for the log: secrets removed, one line, at most [`LINE_CHARS`].
pub fn clean(text: &str) -> String {
    let one = text.split_whitespace().collect::<Vec<_>>().join(" ");
    let scrubbed = crate::secrets::scrub_text(&runner_api::scan::scrub(&one));
    scrubbed.chars().take(LINE_CHARS).collect()
}

fn append(p: &PathBuf, bytes: &[u8], cap: u64) {
    if home::private_dir(&dir()).is_err() {
        return;
    }
    let size = fs::metadata(p).map(|m| m.len()).unwrap_or(0);
    if size >= cap {
        return;
    }
    if let Ok(mut f) = fs::OpenOptions::new()
        .create(true)
        .append(true)
        .mode(0o600)
        .open(p)
    {
        if size + bytes.len() as u64 > cap {
            let _ = writeln!(
                f,
                "{}",
                serde_json::json!({"at": now(), "kind": "log", "text": "The log reached its size limit; later lines aren't kept."})
            );
            return;
        }
        let _ = f.write_all(bytes);
    }
}

fn now() -> String {
    chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Secs, true)
}

/// Writes one line to a run's log.
pub fn write(run_id: &str, kind: &str, text: &str) {
    let line = Line {
        at: now(),
        kind: kind.to_string(),
        text: clean(text),
    };
    if let Ok(s) = serde_json::to_string(&line) {
        append(&path(run_id), format!("{s}\n").as_bytes(), MAX_BYTES);
    }
}

/// Keeps one line of Claude's raw stream, scrubbed, for `--full` and for
/// the run's screen ([`crate::work`]).
pub fn raw(run_id: &str, line: &str) {
    let s = crate::secrets::scrub_text(&runner_api::scan::scrub(line));
    append(
        &stream_path(run_id),
        format!("{s}\n").as_bytes(),
        STREAM_MAX_BYTES,
    );
}

/// The line a summary makes in the log; `None` for the ones that would
/// only be noise (a tool still running, token counts).
pub fn summary_line(s: &Summary) -> Option<String> {
    Some(match s {
        Summary::Started {
            claude_version,
            model,
            ..
        } => {
            let m = if model.is_empty() {
                String::new()
            } else {
                format!(", model {model}")
            };
            format!("Claude Code {claude_version} started{m}")
        }
        Summary::PlanTask {
            task_id,
            status,
            note,
        } => {
            let what = match status {
                StepStatus::Started => "started",
                StepStatus::Done => "done",
                StepStatus::Blocked => "blocked",
                StepStatus::Skipped => "skipped",
            };
            if note.is_empty() {
                format!("Plan task {task_id} {what}")
            } else {
                format!("Plan task {task_id} {what}: {note}")
            }
        }
        Summary::Editing { paths, count } => {
            let shown: Vec<&str> = paths.iter().take(3).map(String::as_str).collect();
            let more = (*count as usize).saturating_sub(shown.len());
            if more > 0 {
                format!("Edited {} and {more} more", shown.join(", "))
            } else {
                format!("Edited {}", shown.join(", "))
            }
        }
        Summary::Tests {
            passed,
            failed,
            skipped,
            framework,
            ok,
        } => {
            let f = if framework.is_empty() {
                String::new()
            } else {
                format!("{framework} ")
            };
            format!(
                "{f}tests: {passed} passed, {failed} failed, {skipped} skipped ({})",
                if *ok { "exit 0" } else { "failed" }
            )
        }
        Summary::Check { class, ok } => format!(
            "{} {}",
            match class {
                CommandClass::Test => "Tests",
                CommandClass::Build => "Build",
                CommandClass::Lint => "Style check",
                CommandClass::Typecheck => "Type check",
                _ => "Check",
            },
            if *ok { "passed (exit 0)" } else { "failed" }
        ),
        Summary::Blocked {
            class,
            tool,
            first_word,
        } => {
            let w = if first_word.is_empty() {
                String::new()
            } else {
                format!(" ({first_word})")
            };
            let tool = tool.rsplit("__").next().unwrap_or(tool).replace('_', " ");
            let why = match class {
                BlockedClass::Network => ", it reaches the network",
                BlockedClass::Push => ", only CoderHelm pushes",
                BlockedClass::Credential => ", it could read a secret",
                BlockedClass::OutsideRepo => ", it is outside the run's copy",
                _ => "",
            };
            format!("Not allowed here: {tool}{w}{why}")
        }
        Summary::ApiRetry { attempt, .. } => {
            format!("Claude's API asked to retry (attempt {attempt})")
        }
        Summary::Limit { resets_at, .. } => {
            if resets_at.is_empty() {
                "The Claude plan hit its limit".into()
            } else {
                format!("The Claude plan hit its limit; it resets at {resets_at}")
            }
        }
        Summary::Diff { files, .. } => format!("The change so far: {files} files"),
        Summary::Stall { minutes } => format!("No progress for {minutes} minutes"),
        Summary::Waiting { questions } => {
            format!("Asked {questions} question(s); waiting for an answer")
        }
        Summary::Services { used } => format!(
            "Local services {}: {} service(s)",
            used.state,
            used.services.len()
        ),
        Summary::Project { used } => format!(
            "Works in {}{}",
            match used.copy {
                runner_api::project::CopyFrom::YourClone =>
                    format!("its own copy of {}", used.clone),
                runner_api::project::CopyFrom::OwnCopy => "CoderHelm's own copy".to_string(),
            },
            if used.files.is_empty() {
                String::new()
            } else {
                match used.files.len() {
                    1 => ", with 1 of your local files".to_string(),
                    n => format!(", with {n} of your local files"),
                }
            }
        ),
        Summary::ToolRunning { .. } | Summary::Usage { .. } => return None,
    })
}

/// The lines of a run's log from `from` bytes on, and where the next read
/// starts.
pub fn read_from(run_id: &str, from: u64) -> (Vec<Line>, u64) {
    let Ok(mut f) = fs::File::open(path(run_id)) else {
        return (Vec::new(), from);
    };
    if f.seek(SeekFrom::Start(from)).is_err() {
        return (Vec::new(), from);
    }
    let mut s = String::new();
    let _ = f.read_to_string(&mut s);
    // Only whole lines: a line being written stays for the next read.
    let whole = s.rfind('\n').map(|i| i + 1).unwrap_or(0);
    let lines = s[..whole]
        .lines()
        .filter_map(|l| serde_json::from_str(l).ok())
        .collect();
    (lines, from + whole as u64)
}

/// A log line as printed: the local time, the kind and the text.
pub fn render(l: &Line) -> String {
    let at = chrono::DateTime::parse_from_rfc3339(&l.at)
        .map(|t| {
            t.with_timezone(&chrono::Local)
                .format("%H:%M:%S")
                .to_string()
        })
        .unwrap_or_else(|_| l.at.clone());
    format!("{at}  {:<8} {}", l.kind, l.text)
}

/// Keeps the newest [`KEEP_RUNS`] runs' logs.
pub fn rotate() {
    let Ok(rd) = fs::read_dir(dir()) else {
        return;
    };
    let mut runs: Vec<(std::time::SystemTime, String)> = rd
        .flatten()
        .filter_map(|e| {
            let name = e.file_name().to_string_lossy().to_string();
            let id = name.strip_suffix(".log")?;
            if id.ends_with(".stream") {
                return None;
            }
            Some((e.metadata().ok()?.modified().ok()?, id.to_string()))
        })
        .collect();
    runs.sort_by_key(|r| std::cmp::Reverse(r.0));
    for (_, id) in runs.into_iter().skip(KEEP_RUNS) {
        home::remove(&path(&id));
        home::remove(&stream_path(&id));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lines_are_scrubbed_one_line_and_short() {
        let l = clean("token ghp_aB3dE5fG7hJ9kL1mN3pQ5rS7tU9vW1xY3zA5\nin the output");
        assert!(!l.contains("ghp_aB3"), "{l}");
        assert!(!l.contains('\n'));
        assert_eq!(clean(&"x".repeat(1000)).chars().count(), LINE_CHARS);
    }

    #[test]
    fn summaries_read_as_plain_lines() {
        let t = Summary::Tests {
            passed: 23,
            failed: 1,
            skipped: 0,
            framework: "vitest".into(),
            ok: false,
        };
        assert_eq!(
            summary_line(&t).unwrap(),
            "vitest tests: 23 passed, 1 failed, 0 skipped (failed)"
        );
        let p = Summary::PlanTask {
            task_id: "3".into(),
            status: StepStatus::Done,
            note: "Restore the gift note".into(),
        };
        assert_eq!(
            summary_line(&p).unwrap(),
            "Plan task 3 done: Restore the gift note"
        );
        let e = Summary::Editing {
            paths: vec!["a.ts".into(), "b.ts".into(), "c.ts".into(), "d.ts".into()],
            count: 5,
        };
        assert_eq!(
            summary_line(&e).unwrap(),
            "Edited a.ts, b.ts, c.ts and 2 more"
        );
        let c = Summary::Check {
            class: CommandClass::Build,
            ok: true,
        };
        assert_eq!(summary_line(&c).unwrap(), "Build passed (exit 0)");
        let b = Summary::Blocked {
            class: BlockedClass::Network,
            tool: "Bash".into(),
            first_word: "curl".into(),
        };
        assert_eq!(
            summary_line(&b).unwrap(),
            "Not allowed here: Bash (curl), it reaches the network"
        );
        assert_eq!(
            summary_line(&Summary::ToolRunning {
                class: CommandClass::Test,
                seconds: 30
            }),
            None
        );
    }

    #[test]
    fn a_run_log_is_written_read_and_rotated() {
        let _h = home::testenv::home("runlog");
        home::ensure().unwrap();
        write("run-1", "start", "Round 1 started");
        write("run-1", "step", "secret AKIAQWERTYUIOPASDFGH here");
        raw(
            "run-1",
            r#"{"type":"assistant","text":"AKIAQWERTYUIOPASDFGH"}"#,
        );
        let (lines, next) = read_from("run-1", 0);
        assert_eq!(lines.len(), 2);
        assert_eq!(lines[0].kind, "start");
        assert!(!lines[1].text.contains("AKIAQWERTYUIOPASDFGH"));
        let stream = fs::read_to_string(stream_path("run-1")).unwrap();
        assert!(!stream.contains("AKIAQWERTYUIOPASDFGH"));
        // Following picks up only what came after.
        write("run-1", "end", "Done");
        let (more, _) = read_from("run-1", next);
        assert_eq!(more.len(), 1);
        assert_eq!(more[0].text, "Done");
        assert!(render(&more[0]).contains("end      Done"));
        // The file is the person's own.
        use std::os::unix::fs::PermissionsExt;
        assert_eq!(
            fs::metadata(path("run-1")).unwrap().permissions().mode() & 0o777,
            0o600
        );
        for i in 0..(KEEP_RUNS + 3) {
            write(&format!("r{i}"), "start", "x");
            std::thread::sleep(std::time::Duration::from_millis(5));
        }
        rotate();
        let left = fs::read_dir(dir())
            .unwrap()
            .flatten()
            .filter(|e| !e.file_name().to_string_lossy().ends_with(".stream.log"))
            .count();
        assert_eq!(left, KEEP_RUNS);
        assert!(path(&format!("r{}", KEEP_RUNS + 2)).exists());
    }

    #[test]
    fn a_log_stops_at_its_size_limit_with_one_line_saying_so() {
        let _h = home::testenv::home("runlog-cap");
        home::ensure().unwrap();
        let big = "y".repeat(300);
        let mut n = 0;
        while fs::metadata(path("cap")).map(|m| m.len()).unwrap_or(0) < MAX_BYTES && n < 40_000 {
            write("cap", "step", &big);
            n += 1;
        }
        let before = fs::metadata(path("cap")).unwrap().len();
        write("cap", "step", "more");
        assert_eq!(fs::metadata(path("cap")).unwrap().len(), before);
        let text = fs::read_to_string(path("cap")).unwrap();
        assert!(text.contains("reached its size limit"));
        assert!(before <= MAX_BYTES + 1024);
    }
}
