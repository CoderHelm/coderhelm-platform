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
