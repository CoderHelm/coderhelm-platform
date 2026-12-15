//! The runner's own log: one JSON object per line, codes, ids, counts and
//! durations only. Every value passes the secret scan; free text is never
//! written. Files are per day under `logs/`, kept 7 days, at most 10 MB in
//! all (the oldest go first).

use std::fs;
use std::io::Write;
use std::os::unix::fs::OpenOptionsExt;

use crate::home;

pub const KEEP_DAYS: i64 = 7;
pub const MAX_BYTES: u64 = 10 * 1024 * 1024;

/// A value fit for the log: short, one line, and blanked when it looks
/// like a secret.
pub fn clean(v: &str) -> String {
    let one: String = v
        .chars()
        .filter(|c| !c.is_control())
        .take(120)
        .collect::<String>();
    if runner_api::scan::text_hit(&one).is_some() {
        "[hidden]".into()
    } else {
        one
    }
}

/// Writes one event: `code` and its fields.
pub fn event(code: &str, fields: &[(&str, &str)]) {
    let mut m = serde_json::Map::new();
    m.insert(
        "at".into(),
        chrono::Utc::now()
            .to_rfc3339_opts(chrono::SecondsFormat::Secs, true)
            .into(),
    );
    m.insert("code".into(), clean(code).into());
    for (k, v) in fields {
        m.insert((*k).to_string(), clean(v).into());
    }
    let line = serde_json::Value::Object(m).to_string();
    if std::env::var_os("CODERHELM_LOG_STDERR").is_some() {
        eprintln!("{line}");
    }
    let dir = home::logs_dir();
    if home::private_dir(&dir).is_err() {
        return;
    }
    let file = dir.join(format!(
        "runner-{}.log",
        chrono::Utc::now().format("%Y-%m-%d")
    ));
    if let Ok(mut f) = fs::OpenOptions::new()
        .create(true)
        .append(true)
        .mode(0o600)
        .open(&file)
    {
        let _ = writeln!(f, "{line}");
    }
}

/// Deletes logs older than 7 days and the oldest past 10 MB in all.
pub fn rotate() {
    let Ok(rd) = fs::read_dir(home::logs_dir()) else {
        return;
    };
    let cutoff = chrono::Utc::now().date_naive() - chrono::Duration::days(KEEP_DAYS);
    let mut files: Vec<(String, std::path::PathBuf, u64)> = rd
        .flatten()
        .filter_map(|e| {
            let name = e.file_name().to_string_lossy().to_string();
            let day = name
                .strip_prefix("runner-")?
                .strip_suffix(".log")?
                .to_string();
            Some((day, e.path(), e.metadata().ok()?.len()))
        })
        .collect();
    files.sort();
    files.retain(|(day, path, _)| {
        let old = chrono::NaiveDate::parse_from_str(day, "%Y-%m-%d").map_or(true, |d| d < cutoff);
        if old {
            let _ = fs::remove_file(path);
        }
        !old
    });
    let mut total: u64 = files.iter().map(|f| f.2).sum();
    for (_, path, len) in &files {
        if total <= MAX_BYTES {
            break;
        }
        let _ = fs::remove_file(path);
        total -= len;
    }
}

/// The log lines of the last `hours`, for a problem report.
pub fn recent(hours: i64) -> Vec<String> {
    let since = chrono::Utc::now() - chrono::Duration::hours(hours);
    let mut out = Vec::new();
    let Ok(rd) = fs::read_dir(home::logs_dir()) else {
        return out;
    };
    let mut paths: Vec<_> = rd.flatten().map(|e| e.path()).collect();
    paths.sort();
    for p in paths {
        let Ok(text) = fs::read_to_string(&p) else {
            continue;
        };
        for line in text.lines() {
            let at = serde_json::from_str::<serde_json::Value>(line)
                .ok()
                .and_then(|v| v["at"].as_str().map(str::to_string))
                .and_then(|s| chrono::DateTime::parse_from_rfc3339(&s).ok());
            if at.is_some_and(|t| t >= since) {
                out.push(line.to_string());
            }
        }
    }
    out
}

/// Turns off core dumps for this process (and the children it starts).
pub fn no_crash_dumps() {
    let lim = libc::rlimit {
        rlim_cur: 0,
        rlim_max: 0,
    };
    // SAFETY: setrlimit with a valid pointer to a local struct.
    unsafe {
        libc::setrlimit(libc::RLIMIT_CORE, &lim);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn secrets_never_reach_the_log_and_old_files_go() {
        let _h = home::testenv::home("log");
        home::ensure().unwrap();
        event(
            "claim",
            &[
                ("run", "r1"),
                ("note", "ghp_aB3dE5fG7hJ9kL1mN3pQ5rS7tU9vW1xY3zA5"),
            ],
        );
        let lines = recent(1);
        assert_eq!(lines.len(), 1);
        assert!(lines[0].contains("[hidden]"));
        assert!(!lines[0].contains("ghp_"));
        let old = home::logs_dir().join("runner-2001-01-01.log");
        fs::write(&old, "{}\n").unwrap();
        rotate();
        assert!(!old.exists());
    }
}
