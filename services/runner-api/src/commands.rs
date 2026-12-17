//! Command shapes people may allow on their own machines, and the first
//! words no shape may start with. The runner's profile drops a command on
//! this list ([`HARD_DENY_FIRST_WORDS`]); the server refuses to save a team
//! policy or a person's settings that name one, with words that say which
//! (version 1 dropped such shapes without a word).
//!
//! Docker is on the list on purpose: the Docker socket is root on the host,
//! and Claude never gets it. Local services, when they come, are started
//! by the runner itself, never through a Bash shape.

/// The first words a command (or an allowed command shape) may never start
/// with.
pub const HARD_DENY_FIRST_WORDS: &[&str] = &[
    "curl",
    "wget",
    "gh",
    "sudo",
    "su",
    "doas",
    "ssh",
    "scp",
    "sftp",
    "rsync",
    "nc",
    "ncat",
    "netcat",
    "telnet",
    "ftp",
    "security",
    "osascript",
    "launchctl",
    "systemctl",
    "crontab",
    "open",
    "xdg-open",
    "eval",
    "exec",
    "source",
    ".",
    "env",
    "nohup",
    "xargs",
    "kill",
    "pkill",
    "killall",
    "chmod",
    "chown",
    "rm",
    "mv",
    "cp",
    "dd",
    "mkfs",
    "mount",
    "docker",
    "podman",
    "kubectl",
    "aws",
    "gcloud",
    "az",
    "claude",
    "coderhelm",
    "printenv",
    "set",
    "export",
    "unset",
    "alias",
    "find",
    "tee",
    "cat",
];

/// An example shape for the settings pages, one the runner keeps.
pub const EXAMPLE_SHAPE: &str = "make test-integration *";

/// The hard-denied first word of `shape`, if it starts with one.
pub fn denied_first_word(shape: &str) -> Option<&'static str> {
    let first = shape.split_whitespace().next()?.to_ascii_lowercase();
    HARD_DENY_FIRST_WORDS
        .iter()
        .find(|w| **w == first.as_str())
        .copied()
}

/// Whether a person may allow `shape` on their machine. Anything that isn't
/// hard-denied may be allowed: a team list of commands people may allow
/// only narrows (`team`), it is never needed first. An empty team list
/// narrows nothing.
pub fn person_may_allow(team: &[String], shape: &str) -> bool {
    let shape = shape.trim();
    !shape.is_empty()
        && denied_first_word(shape).is_none()
        && (team.is_empty() || team.iter().any(|a| a.trim() == shape))
}

/// The team's narrowing, in words for an ask: "your team allows only
/// `make test *` and `pnpm run e2e *`" (at most four named).
pub fn team_allows_only(team: &[String]) -> String {
    let named: Vec<String> = team
        .iter()
        .take(4)
        .map(|a| format!("`{}`", a.trim()))
        .collect();
    let more = team.len().saturating_sub(named.len());
    let list = match (named.len(), more) {
        (0, _) => return String::new(),
        (1, 0) => named[0].clone(),
        (n, 0) => format!("{} and {}", named[..n - 1].join(", "), named[n - 1]),
        (_, m) => format!("{} and {m} more", named.join(", ")),
    };
    format!("your team allows only {list}")
}

/// Why a shape can't be saved, naming the word, or `None`.
pub fn shape_refusal(shape: &str) -> Option<String> {
    denied_first_word(shape).map(|w| {
        if matches!(w, "docker" | "podman" | "kubectl") {
            format!(
                "`{}` starts with `{w}`, which runs never get: Claude is kept away from containers. Local services will be started by the runner itself.",
                shape.trim()
            )
        } else {
            format!(
                "`{}` starts with `{w}`, which runs never get, so the runner would drop it.",
                shape.trim()
            )
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_empty_team_list_narrows_nothing_and_a_list_only_narrows() {
        // No team list: anything that isn't hard-denied may be allowed.
        assert!(person_may_allow(&[], "pnpm test:e2e"));
        assert!(person_may_allow(&[], "make test-integration *"));
        assert!(!person_may_allow(&[], "curl https://x.example"));
        assert!(!person_may_allow(&[], "kubectl get pods"));
        assert!(!person_may_allow(&[], "  "));
        // A list narrows to what it names; hard denials stay denied.
        let team = vec!["make test *".to_string()];
        assert!(person_may_allow(&team, "make test *"));
        assert!(!person_may_allow(&team, "pnpm test:e2e"));
        assert!(!person_may_allow(&["curl *".to_string()], "curl *"));
    }

    #[test]
    fn the_narrowing_is_said_plainly() {
        assert_eq!(team_allows_only(&[]), "");
        assert_eq!(
            team_allows_only(&["make test *".into()]),
            "your team allows only `make test *`"
        );
        assert_eq!(
            team_allows_only(&["make test *".into(), "pnpm run e2e *".into()]),
            "your team allows only `make test *` and `pnpm run e2e *`"
        );
        let many: Vec<String> = (1..=6).map(|i| format!("make t{i} *")).collect();
        assert_eq!(
            team_allows_only(&many),
            "your team allows only `make t1 *`, `make t2 *`, `make t3 *`, `make t4 *` and 2 more"
        );
    }

    #[test]
    fn denied_first_words_are_named() {
        assert_eq!(denied_first_word("docker compose up *"), Some("docker"));
        assert_eq!(denied_first_word("  Docker ps"), Some("docker"));
        assert_eq!(denied_first_word("make test-integration *"), None);
        assert_eq!(denied_first_word(EXAMPLE_SHAPE), None);
        let why = shape_refusal("docker compose up *").unwrap();
        assert!(why.contains("`docker`"));
        assert!(shape_refusal("curl x").unwrap().contains("`curl`"));
        assert!(shape_refusal("npm run e2e *").is_none());
    }
}
