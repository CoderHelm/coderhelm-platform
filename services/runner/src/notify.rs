//! Desktop notifications: a ticket key and a fixed phrase, never a title,
//! a question or code (the lock screen may show them). macOS through
//! `osascript`, Linux through `notify-send`; the OS's hide-previews setting
//! applies. `CODERHELM_NOTIFY=off` (tests) turns them off.

use std::process::{Command, Stdio};

use runner_api::machines::Notice;

/// A ticket key as shown: letters, digits, `-` and `#` only.
pub fn key(k: &str) -> String {
    k.chars()
        .filter(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '#'))
        .take(24)
        .collect()
}

/// The fixed words for a notice kind.
pub fn words(n: &Notice) -> (String, &'static str) {
    let k = key(&n.ticket_key);
    match n.kind.as_str() {
        "needs_answer" => (
            format!("{k} needs your answer"),
            "CoderHelm asked a question.",
        ),
        "finished" => (
            format!("{k} is ready for review"),
            "The pull request is open.",
        ),
        "failed" => (format!("{k} stopped"), "Open the run in CoderHelm."),
        "moved_to_cloud" => (
            format!("{k} moved to the cloud"),
            "CoderHelm's cloud is finishing it.",
        ),
        "limit" => (
            "Your Claude plan hit its limit".into(),
            "Runs wait for the reset.",
        ),
        "upload_refused" => (format!("{k} wasn't uploaded"), "Open the run in CoderHelm."),
        "check_failed" => (
            format!("{k} failed CoderHelm's check"),
            "Open the run in CoderHelm.",
        ),
        "removed" => (
            "This machine was removed".into(),
            "CoderHelm deleted its repo copies.",
        ),
        _ => (format!("{k}: an update"), "Open CoderHelm."),
    }
}

fn applescript_quote(s: &str) -> String {
    format!("\"{}\"", s.replace('\\', "\\\\").replace('"', "\\\""))
}

/// Shows one notification.
pub fn show(title: &str, body: &str) {
    if std::env::var("CODERHELM_NOTIFY").as_deref() == Ok("off") {
        return;
    }
    let r = if cfg!(target_os = "macos") {
        let script = format!(
            "display notification {} with title {}",
            applescript_quote(body),
            applescript_quote(title)
        );
        Command::new("/usr/bin/osascript")
            .args(["-e", &script])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status()
    } else {
        Command::new("notify-send")
            .args(["--app-name=CoderHelm", title, body])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status()
    };
    if r.is_err() {
        crate::log::event("notify_failed", &[]);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_the_key_and_a_fixed_phrase() {
        let n = Notice {
            id: "n1".into(),
            kind: "needs_answer".into(),
            ticket_key: "SHOP-412\" & do shell script \"x".into(),
            run_id: "r".into(),
            link: "https://app.coderhelm.com/runs/r".into(),
        };
        let (t, b) = words(&n);
        assert_eq!(t, "SHOP-412doshellscriptx needs your answer");
        assert_eq!(b, "CoderHelm asked a question.");
        assert_eq!(applescript_quote("a\"b"), "\"a\\\"b\"");
    }
}
