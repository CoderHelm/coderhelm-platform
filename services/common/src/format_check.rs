//! What a failing check's log says when formatting is what fails, and what
//! in a log is not about the failure at all.
//!
//! A formatter's report has no error in it: Prettier prints
//! `[warn] src/a.tsx` and "Code style issues found". The reading of a failed
//! job looked for the word "error", met it inside a deprecation warning a
//! setup step printed ("prone to errors"), and quoted that warning and a
//! download's progress as the failure. The fix rounds were told that text.

/// What a formatter's check reported.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Unformatted {
    /// The formatter.
    pub tool: &'static str,
    /// The files it names, in its order.
    pub files: Vec<String>,
}

impl Unformatted {
    /// The failure in a few words, with the failing command when the log
    /// shows it.
    pub fn cause(&self, command: Option<&str>) -> String {
        let mut named: Vec<String> = self
            .files
            .iter()
            .take(6)
            .map(|f| format!("`{f}`"))
            .collect();
        if self.files.len() > named.len() {
            named.push(format!("{} more", self.files.len() - named.len()));
        }
        let of = if named.is_empty() {
            String::new()
        } else {
            format!(": {}", named.join(", "))
        };
        let by = match command {
            Some(c) => format!("`{}`", crate::truncate_str(c, 160)),
            None => self.tool.to_string(),
        };
        format!("the formatting check failed ({by}){of}")
    }
}

/// A log line without the timestamp GitHub puts before it, or colours.
fn bare(line: &str) -> String {
    let t = line.trim();
    let t = match t.split_once(' ') {
        Some((ts, rest)) if ts.len() >= 20 && ts.as_bytes()[4] == b'-' && ts.ends_with('Z') => rest,
        _ => t,
    };
    let mut out = String::with_capacity(t.len());
    let mut rest = t;
    while let Some(i) = rest.find('\u{1b}') {
        out.push_str(&rest[..i]);
        rest = &rest[i..];
        rest = rest.find('m').map_or("", |j| &rest[j + 1..]);
    }
    out.push_str(rest);
    out.trim().to_string()
}

/// A line of a log that never says what failed: a runtime's or a package
/// manager's warning, a download's progress, a cache's size.
pub fn is_noise(line: &str) -> bool {
    let l = bare(line);
    let low = l.to_lowercase();
    let progress = low
        .strip_prefix("received ")
        .and_then(|r| r.split_once(" of "))
        .is_some_and(|(a, b)| {
            a.chars().all(|c| c.is_ascii_digit()) && b.starts_with(|c: char| c.is_ascii_digit())
        });
    progress
        || low.contains("deprecationwarning:")
        || low.contains("experimentalwarning:")
        || low.contains("--trace-deprecation")
        || low.contains("--trace-warnings")
        || low.starts_with("npm warn")
        || low.starts_with("npm notice")
        || low.starts_with("##[warning]")
        || low.starts_with("##[debug]")
        || low.starts_with("cache size:")
        || low.starts_with("cache hit for")
        || low.starts_with("cache restored")
}

/// The command lines of the step that failed: GitHub opens a step's log with
/// `##[group]Run …` and echoes its script in colour; the step that failed is
/// the last one before the first `##[error]`.
pub fn failing_script(log: &str) -> Vec<String> {
    let mut script: Vec<String> = Vec::new();
    let mut open = false;
    for raw in log.lines() {
        let line = bare(raw);
        if line.starts_with("##[error]") {
            return script;
        }
        if let Some(first) = line.strip_prefix("##[group]Run ") {
            script = vec![first.trim().to_string()];
            open = true;
        } else if line.starts_with("##[endgroup]") {
            open = false;
        } else if open && raw.contains("[36;1m") && !line.is_empty() && !script.contains(&line) {
            script.push(line);
        }
    }
    Vec::new()
}

/// What the step that failed printed: the lines after its `##[group]Run …`
/// block and before the first `##[error]`, as they are in `log`. Empty when
/// the log names no failed step. A job's earlier steps (installs, caches,
/// a tool's deprecation warning) say nothing about why it failed.
pub fn failing_step_output(log: &str) -> Vec<&str> {
    let mut out: Vec<&str> = Vec::new();
    let mut in_script = false;
    for raw in log.lines() {
        let line = bare(raw);
        if line.starts_with("##[error]") {
            return out;
        }
        if line.starts_with("##[group]Run ") {
            out.clear();
            in_script = true;
        } else if line.starts_with("##[endgroup]") {
            in_script = false;
        } else if !in_script {
            out.push(raw);
        }
    }
    Vec::new()
}

/// What a formatter's check reports in `log`, by the words each prints.
/// `None` when no formatter reports a file.
pub fn unformatted(log: &str) -> Option<Unformatted> {
    let lines: Vec<String> = log.lines().map(bare).collect();
    let add = |files: &mut Vec<String>, f: &str| {
        let f = f
            .trim()
            .trim_start_matches("./")
            .trim_matches('`')
            .to_string();
        if !f.is_empty() && !files.contains(&f) {
            files.push(f);
        }
    };
    // Prettier: `[warn] <file>` lines, then its verdict.
    if let Some(end) = lines.iter().position(|l| l.contains("Code style issues")) {
        let mut files = Vec::new();
        for l in &lines[..end] {
            if let Some(f) = l.strip_prefix("[warn] ").filter(|f| !f.contains(": ")) {
                add(&mut files, f);
            }
        }
        return Some(Unformatted {
            tool: "Prettier",
            files,
        });
    }
    let named = |tool: &'static str, read: &dyn Fn(&str) -> Option<String>| {
        let mut files = Vec::new();
        for l in &lines {
            if let Some(f) = read(l) {
                add(&mut files, &f);
            }
        }
        (!files.is_empty()).then_some(Unformatted { tool, files })
    };
    // `Diff in src/lib.rs:12:` and `Diff in src/lib.rs at line 12:`.
    named("cargo fmt", &|l| {
        let f = l.strip_prefix("Diff in ")?;
        let end = f.find(".rs")? + 3;
        Some(f[..end].to_string())
    })
    // `Would reformat: a.py` (ruff), `would reformat a.py` (black).
    .or_else(|| {
        named("the Python formatter", &|l| {
            l.strip_prefix("Would reformat: ")
                .or_else(|| l.strip_prefix("would reformat "))
                .map(str::to_string)
        })
    })
    // `ERROR: a.py Imports are incorrectly sorted`.
    .or_else(|| {
        named("isort", &|l| {
            l.strip_prefix("ERROR: ")?
                .split_once(" Imports are incorrectly sorted")
                .map(|(f, _)| f.to_string())
        })
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    const LOG: &str = "2030-03-11T19:50:01.1234567Z (node:2101) [DEP0169] DeprecationWarning: `url.parse()` behavior is not standardized and prone to errors that have security implications.\n\
2030-03-11T19:50:01.1234567Z (Use `node --trace-deprecation ...` to show where the warning was created)\n\
2030-03-11T19:50:02.1234567Z Received 1048576 of 4194304 (25.0%), 1.0 MBs/sec\n\
2030-03-11T19:50:03.1234567Z ##[group]Run npx eslint .\n\
2030-03-11T19:50:03.1234567Z \u{1b}[36;1mnpx eslint .\u{1b}[0m\n\
2030-03-11T19:50:03.1234567Z ##[endgroup]\n\
2030-03-11T19:52:01.1234567Z ##[group]Run set -euo pipefail\n\
2030-03-11T19:52:01.1234567Z \u{1b}[36;1mset -euo pipefail\u{1b}[0m\n\
2030-03-11T19:52:01.1234567Z \u{1b}[36;1mgit diff --name-only -z HEAD^1 HEAD | xargs -0 -r npx prettier --check\u{1b}[0m\n\
2030-03-11T19:52:01.1234567Z ##[endgroup]\n\
2030-03-11T19:52:02.1234567Z Checking formatting...\n\
2030-03-11T19:52:03.1234567Z [\u{1b}[33mwarn\u{1b}[39m] src/basket/GiftNote.tsx\n\
2030-03-11T19:52:03.1234567Z [\u{1b}[33mwarn\u{1b}[39m] src/basket/total.ts\n\
2030-03-11T19:52:03.1234567Z [\u{1b}[33mwarn\u{1b}[39m] Code style issues found in 2 files. Run Prettier with --write to fix.\n\
2030-03-11T19:52:03.1234567Z ##[error]Process completed with exit code 1.\n";

    #[test]
    fn the_failed_steps_output_is_after_its_script_and_before_its_error() {
        let out = failing_step_output(LOG);
        assert!(out.iter().any(|l| l.contains("Code style issues")));
        assert!(!out.iter().any(|l| l.contains("DeprecationWarning")));
        assert!(!out.iter().any(|l| l.contains("prettier --check")));
        assert!(failing_step_output("no steps here\nall good").is_empty());
    }

    #[test]
    fn a_formatters_report_names_its_files_and_its_command() {
        let u = unformatted(LOG).unwrap();
        assert_eq!(u.files, ["src/basket/GiftNote.tsx", "src/basket/total.ts"]);
        let script = failing_script(LOG);
        assert_eq!(script.len(), 2, "{script:?}");
        assert!(script[1].contains("xargs -0 -r npx prettier --check"));
        assert_eq!(
            u.cause(Some("npx prettier --check")),
            "the formatting check failed (`npx prettier --check`): `src/basket/GiftNote.tsx`, `src/basket/total.ts`"
        );
        assert_eq!(LOG.lines().filter(|l| is_noise(l)).count(), 3);
    }

    #[test]
    fn each_formatter_is_read_by_its_own_words() {
        let one = |log: &str| unformatted(log).map(|u| (u.tool, u.files));
        assert_eq!(
            one("Diff in services/api/src/main.rs:12:\n-a\n+b\n"),
            Some(("cargo fmt", vec!["services/api/src/main.rs".to_string()]))
        );
        assert_eq!(
            one("would reformat app/models.py\nOh no!\n"),
            Some(("the Python formatter", vec!["app/models.py".to_string()]))
        );
        assert_eq!(one("AssertionError: expected 1 to be 2"), None);
        assert!(!is_noise("Error: expected 1 to be 2"));
        assert!(!is_noise("Received 2 of the 3 orders: error"));
    }
}
