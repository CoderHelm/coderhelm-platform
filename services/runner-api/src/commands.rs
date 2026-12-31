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

/// The programs that reach out of a run's copy: other machines, the
/// person's accounts, their apps and services. No part of a command may
/// start one ([`never_in`]), and the runner's profile denies each. All of
/// them are in [`HARD_DENY_FIRST_WORDS`]; the rest of that list is ordinary
/// work a person may allow once.
pub const NEVER_PROGRAMS: &[&str] = &[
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
    "docker",
    "podman",
    "kubectl",
    "aws",
    "gcloud",
    "az",
    "claude",
    "coderhelm",
];

/// Words of the shell itself that a command can follow.
const SHELL_WORDS: &[&str] = &[
    "if", "then", "elif", "else", "while", "until", "do", "time", "!", "{",
];

/// `NAME=value` before a program.
fn sets_a_variable(word: &str) -> bool {
    word.split_once('=').is_some_and(|(name, _)| {
        name.starts_with(|c: char| c.is_ascii_alphabetic() || c == '_')
            && name.chars().all(|c| c.is_ascii_alphanumeric() || c == '_')
    })
}

/// The one of [`NEVER_PROGRAMS`] that some part of `cmd` starts: one after
/// a line break, `;`, `&`, `|`, a bracket or a backtick, with or without its
/// path. The text isn't read as a shell reads it: a quoted one counts too,
/// and a program started some other way isn't found here.
pub fn never_in(cmd: &str) -> Option<&'static str> {
    // A line that goes on in the next one is one line.
    let cmd = cmd.replace("\\\r\n", "").replace("\\\n", "");
    cmd.split(['\n', ';', '&', '|', '(', '`']).find_map(|part| {
        let word = part
            .split_whitespace()
            .find(|w| !sets_a_variable(w) && !SHELL_WORDS.contains(w))?;
        let word = word.replace(['"', '\'', '\\', ')'], "");
        let name = word.rsplit('/').next()?.to_ascii_lowercase();
        NEVER_PROGRAMS.iter().find(|w| **w == name).copied()
    })
}

/// Interpreters and runners that take arbitrary code: allowed only with a
/// fixed subcommand, never alone.
const NEEDS_SUBCOMMAND: &[&str] = &[
    "node", "python", "python3", "ruby", "perl", "bash", "sh", "zsh", "fish", "deno", "bun", "npx",
    "pnpx", "uv", "uvx", "pipx", "php", "java", "dotnet",
];

/// git subcommands a run may never be allowed.
const GIT_DENY: &[&str] = &[
    "push",
    "remote",
    "config",
    "credential",
    "submodule",
    "fetch",
    "pull",
    "clone",
    "daemon",
    "send-email",
    "filter-branch",
    "-c",
    "-C",
    "--git-dir",
    "--work-tree",
    "--exec-path",
];

/// Whether an interpreter gets its code in the command: `bash -c`, and the
/// same with other letters beside it (`bash -lc`, `node -pe`).
fn inline_code(program: &str, args: &[&str]) -> bool {
    let alone = |w: &str| matches!(w, "-c" | "-e" | "--eval" | "-p" | "--print" | "-r");
    if args.first().is_some_and(|w| alone(w)) {
        return true;
    }
    let letters: &[char] = match program {
        "bash" | "sh" | "zsh" | "fish" | "python" | "python3" => &['c'],
        "node" | "bun" => &['e', 'p'],
        "perl" | "ruby" => &['e'],
        "php" => &['r'],
        _ => &[],
    };
    let flags = args.iter().take_while(|w| w.starts_with('-'));
    flags.into_iter().any(|w| {
        let together = w[1..].chars().all(|c| c.is_ascii_alphabetic());
        (together && w.contains(letters)) || w.starts_with("--eval") || w.starts_with("--print")
    })
}

/// Why a server command was dropped, or `None` when it may become a rule.
pub fn hard_denied(cmd: &str) -> Option<&'static str> {
    let c = cmd.trim();
    if c.is_empty() || c.len() > 200 {
        return Some("empty or too long");
    }
    if c.chars().any(|ch| ch.is_control()) {
        return Some("control characters");
    }
    // One plain command: no chaining, pipes, redirects, substitution,
    // globbing, variables, quoting tricks or paths into home.
    for bad in [
        ";", "&", "|", "`", "$", ">", "<", "(", ")", "{", "}", "*", "?", "[", "]", "\\", "\"", "'",
        "~", "!", "#",
    ] {
        if c.contains(bad) {
            return Some("shell syntax");
        }
    }
    let words: Vec<&str> = c.split_whitespace().collect();
    let first = words[0];
    if first.contains('/') || first.contains('=') {
        return Some("a path or an assignment as the program");
    }
    let lower = first.to_ascii_lowercase();
    if HARD_DENY_FIRST_WORDS.contains(&lower.as_str()) {
        return Some("a denied program");
    }
    if NEEDS_SUBCOMMAND.contains(&lower.as_str()) && words.len() < 2 {
        return Some("an interpreter without a fixed subcommand");
    }
    if NEEDS_SUBCOMMAND.contains(&lower.as_str()) && inline_code(&lower, &words[1..]) {
        return Some("an interpreter running inline code");
    }
    if lower == "git" && words.get(1).is_none_or(|w| GIT_DENY.contains(w)) {
        return Some("a git command only CoderHelm runs");
    }
    if words.iter().any(|w| {
        let w = w.to_ascii_lowercase();
        w.contains(".env") || w.contains(".ssh") || w.contains(".aws") || w.starts_with('/')
    }) {
        return Some("a credential or absolute path");
    }
    None
}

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

/// Why a shape can't be saved as a person's rule, or `None`: the runner
/// takes only what [`hard_denied`] lets through.
pub fn rule_refusal(shape: &str) -> Option<String> {
    let shape = shape.trim();
    shape_refusal(shape).or_else(|| {
        hard_denied(shape.trim_end_matches(" *")).map(|why| {
            format!("`{shape}` can't be allowed for good ({why}), so the runner would drop it.")
        })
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
    fn a_program_that_is_never_allowed_is_found_in_every_part() {
        for w in NEVER_PROGRAMS {
            assert!(HARD_DENY_FIRST_WORDS.contains(w), "{w}");
        }
        for (cmd, w) in [
            ("docker ps", "docker"),
            ("npm test && docker compose up", "docker"),
            ("npm test; /usr/local/bin/docker ps", "docker"),
            ("npm test # quick\nkubectl get pods", "kubectl"),
            ("cat notes.txt | curl -d @- x.example", "curl"),
            ("echo $(aws s3 ls)", "aws"),
            ("echo `gcloud info`", "gcloud"),
            ("(wget x.example)", "wget"),
            ("(cd app; FOO=1 BAR=two Open .)", "open"),
            ("for f in a b; do scp $f x.example:; done", "scp"),
            ("if true; then \"ssh\" x.example; fi", "ssh"),
            ("npm test & cu\\\nrl x.example", "curl"),
            ("echo $(claude)", "claude"),
        ] {
            assert_eq!(never_in(cmd), Some(w), "{cmd}");
        }
        for cmd in [
            "npm run docker:up",
            "make docker",
            "node scripts/open.mjs --all",
            "eslint src \\\n  docker",
            "FOO=docker npm test",
            "rm -rf dist && cp -r build dist",
            "",
        ] {
            assert_eq!(never_in(cmd), None, "{cmd}");
        }
    }

    #[test]
    fn code_in_the_command_is_never_a_rule() {
        let code = Some("an interpreter running inline code");
        for c in [
            "bash -c ls",
            "bash -lc ls",
            "bash -l -c ls",
            "zsh -ic ls",
            "node -e x",
            "node -pe x",
            "node --eval=x",
            "python3 -Ic x",
            "perl -ne print",
            "php -r x",
        ] {
            assert_eq!(hard_denied(c), code, "{c}");
        }
        for c in [
            "bash scripts/check.sh -c fast",
            "bash -x scripts/check.sh",
            "python -m pytest -c setup.cfg",
            "node --test",
            "node --version",
            "java -version",
        ] {
            assert_eq!(hard_denied(c), None, "{c}");
        }
    }

    #[test]
    fn a_rule_that_would_not_hold_is_refused_with_its_reason() {
        assert!(rule_refusal("docker ps *").unwrap().contains("`docker`"));
        let why = rule_refusal("npm test && npm run build *").unwrap();
        assert!(why.contains("npm run build") && why.contains("shell syntax"));
        assert!(rule_refusal("./gradlew test").is_some());
        assert!(rule_refusal("bash -lc ls").is_some());
        for ok in ["pnpm test:e2e *", " make lint ", EXAMPLE_SHAPE] {
            assert_eq!(rule_refusal(ok), None, "{ok}");
        }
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
