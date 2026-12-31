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
    "docker-compose",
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
    "docker-compose",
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

/// The one of [`NEVER_PROGRAMS`] that `word` names, with or without a path.
fn never_named(word: &str) -> Option<&'static str> {
    let name = word.rsplit('/').next()?.to_ascii_lowercase();
    NEVER_PROGRAMS.iter().find(|w| **w == name).copied()
}

/// The program a part of a command starts.
fn started(part: &str) -> Option<&str> {
    part.split_whitespace()
        .find(|w| !sets_a_variable(w) && !SHELL_WORDS.contains(w))
}

/// The one of [`NEVER_PROGRAMS`] that some part of `cmd` starts: one after
/// a line break, `;`, `&`, `|`, a bracket or a backtick, with or without its
/// path. Text in quotes and in a here document isn't a part, but what the
/// shell itself runs inside it (`$(...)`, backticks) is. Quotes that can't
/// be read to their end count as nothing: then every part is looked at. A
/// program started some other way isn't found here; the person is asked.
pub fn never_in(cmd: &str) -> Option<&'static str> {
    let mut parts = Parts::default();
    let text: Vec<char> = cmd.chars().collect();
    if parts.commands(&text, 0, false, 0).is_some() {
        return parts
            .done
            .iter()
            .find_map(|p| started(p).and_then(never_named));
    }
    // A line that goes on in the next one is one line.
    let cmd = cmd.replace("\\\r\n", "").replace("\\\n", "");
    cmd.split(['\n', ';', '&', '|', '(', '`']).find_map(|part| {
        let word = started(part)?.replace(['"', '\'', '\\', ')'], "");
        never_named(&word)
    })
}

/// How deep `$(...)` may be nested to be read.
const NESTED_MAX: usize = 40;

/// The parts of a command that a shell starts, each with its quotes taken
/// off and its quoted blanks and signs as `_`. Every reader returns where it
/// stopped, or `None` when it found no end.
#[derive(Default)]
struct Parts {
    done: Vec<String>,
}

/// One here document that is still to come: its end word, whether the word
/// was quoted, and whether tabs in front of it are left out (`<<-`).
struct Here {
    end: String,
    quoted: bool,
    tabs: bool,
}

impl Parts {
    /// Reads commands from `i`, up to the closing bracket when `inside` one.
    fn commands(&mut self, t: &[char], i: usize, inside: bool, deep: usize) -> Option<usize> {
        if deep > NESTED_MAX {
            return None;
        }
        let mut i = i;
        let mut part = String::new();
        let mut heres: Vec<Here> = Vec::new();
        // Whether a `#` here starts a comment.
        let mut fresh = true;
        while let Some(&c) = t.get(i) {
            let was_fresh = std::mem::replace(&mut fresh, false);
            match (c, t.get(i + 1)) {
                ('\\', Some('\n')) => {
                    fresh = was_fresh;
                    i += 2;
                }
                ('\\', Some(&n)) => {
                    part.push(plain(n));
                    i += 2;
                }
                ('\'', _) => i = quoted(t, i + 1, false, &mut part)?,
                ('$', Some('\'')) => i = quoted(t, i + 2, true, &mut part)?,
                ('"', _) => i = self.double(t, i + 1, deep, &mut part)?,
                ('$', Some('"')) => i = self.double(t, i + 2, deep, &mut part)?,
                ('$', Some('$')) => {
                    part.push('_');
                    i += 2;
                }
                ('$', Some('(')) => {
                    i = self.commands(t, i + 2, true, deep + 1)?;
                    part.push('_');
                }
                ('`', _) => {
                    i = self.backticks(t, i + 1, deep)?;
                    part.push('_');
                }
                ('#', _) if was_fresh => {
                    while t.get(i).is_some_and(|c| *c != '\n') {
                        i += 1;
                    }
                }
                ('<', Some('<')) if t.get(i + 2) == Some(&'<') => {
                    part.push(' ');
                    i += 3;
                }
                ('<', Some('<')) => {
                    let (here, next) = here(t, i + 2)?;
                    heres.push(here);
                    part.push(' ');
                    i = next;
                }
                (')', _) if inside => {
                    self.done.push(part);
                    // One without its text can't be read.
                    return heres.is_empty().then_some(i + 1);
                }
                ('\n' | ';' | '&' | '|' | '(' | ')', _) => {
                    self.done.push(std::mem::take(&mut part));
                    fresh = true;
                    i += 1;
                    if c == '(' {
                        i = self.commands(t, i, true, deep + 1)?;
                    }
                    if c == '\n' {
                        for h in heres.drain(..) {
                            i = self.here_text(t, i, &h, deep)?;
                        }
                    }
                }
                _ => {
                    fresh = matches!(c, ' ' | '\t');
                    part.push(c);
                    i += 1;
                }
            }
        }
        self.done.push(part);
        (!inside && heres.is_empty()).then_some(i)
    }

    /// Double quotes: only `$(...)` and backticks run in them.
    fn double(&mut self, t: &[char], i: usize, deep: usize, part: &mut String) -> Option<usize> {
        let mut i = i;
        loop {
            match (*t.get(i)?, t.get(i + 1)) {
                ('"', _) => return Some(i + 1),
                ('\\', Some('\n')) => i += 2,
                ('\\', Some(&n)) => {
                    part.push(plain(n));
                    i += 2;
                }
                ('$', Some('$')) => {
                    part.push('_');
                    i += 2;
                }
                ('$', Some('(')) => {
                    i = self.commands(t, i + 2, true, deep + 1)?;
                    part.push('_');
                }
                ('`', _) => {
                    i = self.backticks(t, i + 1, deep)?;
                    part.push('_');
                }
                (c, _) => {
                    part.push(plain(c));
                    i += 1;
                }
            }
        }
    }

    /// The commands between two backticks.
    fn backticks(&mut self, t: &[char], i: usize, deep: usize) -> Option<usize> {
        let mut i = i;
        let mut text = Vec::new();
        loop {
            match (*t.get(i)?, t.get(i + 1)) {
                ('`', _) => break,
                ('\\', Some(&n @ ('`' | '\\' | '$'))) => {
                    text.push(n);
                    i += 2;
                }
                (c, _) => {
                    text.push(c);
                    i += 1;
                }
            }
        }
        self.commands(&text, 0, false, deep + 1)?;
        Some(i + 1)
    }

    /// The text of a here document, up to the line after its end word. What
    /// the shell runs in it counts, unless the end word was quoted.
    fn here_text(&mut self, t: &[char], i: usize, h: &Here, deep: usize) -> Option<usize> {
        let mut at = i;
        let end = loop {
            if at >= t.len() {
                return None;
            }
            let rest = &t[at..];
            let len = rest.iter().position(|c| *c == '\n').unwrap_or(rest.len());
            let line: String = rest[..len].iter().collect();
            let line = match h.tabs {
                true => line.trim_start_matches('\t'),
                false => line.as_str(),
            };
            if line == h.end {
                break at;
            }
            at += len + 1;
        };
        let after = t[end..].iter().position(|c| *c == '\n');
        let after = after.map_or(t.len(), |n| end + n + 1);
        let text = &t[i..end];
        let mut k = 0;
        while !h.quoted && k < text.len() {
            k = match (text[k], text.get(k + 1)) {
                ('\\', _) => k + 2,
                ('$', Some('$')) => k + 2,
                ('$', Some('(')) => self.commands(text, k + 2, true, deep + 1)?,
                ('`', _) => self.backticks(text, k + 1, deep)?,
                _ => k + 1,
            };
        }
        Some(after)
    }
}

/// A quoted character: one that would part a command or a word is `_`.
fn plain(c: char) -> char {
    let parts = matches!(c, ';' | '&' | '|' | '(' | ')' | '`' | '\'' | '"');
    if parts || c.is_whitespace() {
        '_'
    } else {
        c
    }
}

/// Single quotes, with `\'` in them when `escapes` (`$'...'`).
fn quoted(t: &[char], i: usize, escapes: bool, part: &mut String) -> Option<usize> {
    let mut i = i;
    loop {
        match *t.get(i)? {
            '\'' => return Some(i + 1),
            '\\' if escapes => {
                part.push(plain(*t.get(i + 1)?));
                i += 2;
            }
            c => {
                part.push(plain(c));
                i += 1;
            }
        }
    }
}

/// The end word of a here document, from after its `<<`.
fn here(t: &[char], i: usize) -> Option<(Here, usize)> {
    let mut i = i;
    let tabs = t.get(i) == Some(&'-');
    i += usize::from(tabs);
    while matches!(t.get(i), Some(' ' | '\t')) {
        i += 1;
    }
    let (mut end, mut is_quoted) = (String::new(), false);
    while let Some(&c) = t.get(i) {
        match c {
            '\'' | '"' => {
                let len = t[i + 1..].iter().position(|x| *x == c)?;
                end.extend(&t[i + 1..i + 1 + len]);
                is_quoted = true;
                i += len + 2;
            }
            '\\' => {
                end.push(*t.get(i + 1)?);
                is_quoted = true;
                i += 2;
            }
            ';' | '&' | '|' | '(' | ')' | '<' | '>' | '`' => break,
            ' ' | '\t' | '\r' | '\n' => break,
            _ => {
                end.push(c);
                i += 1;
            }
        }
    }
    let here = Here {
        quoted: is_quoted,
        tabs,
        end,
    };
    (is_quoted || !here.end.is_empty()).then_some((here, i))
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

/// The letters an interpreter takes in one flag (`-pe`, `-Itest`).
struct Letters {
    /// The code to run comes with it.
    code: &'static str,
    /// The rest of the flag, or the next word, is its value.
    value: &'static str,
    /// The rest of the flag is its value.
    joined: &'static str,
    /// What follows belongs to a program of its own (`python -m`).
    program: &'static str,
}

fn letters(program: &str) -> Option<Letters> {
    let (code, value, joined, program) = match program {
        "bash" | "sh" | "zsh" => ("c", "", "", ""),
        "fish" => ("cC", "dfop", "", ""),
        "python" | "python3" => ("c", "WX", "", "m"),
        "node" => ("ep", "rC", "", ""),
        "bun" => ("ep", "r", "", ""),
        "perl" => ("eE", "I", "MmFxCD", ""),
        "ruby" => ("e", "IrCE", "FKWx", ""),
        "php" => ("rRBE", "dcfzSt", "", ""),
        _ => return None,
    };
    Some(Letters {
        code,
        value,
        joined,
        program,
    })
}

/// Whether the word behind a long flag is its value (`--require x`) and not
/// the program's file. One that isn't known counts as taking one.
fn long_takes_a_value(name: &str, shell: bool) -> bool {
    if shell {
        return matches!(name, "rcfile" | "init-file");
    }
    let alone = [
        "bun",
        "enable-source-maps",
        "expose-gc",
        "hot",
        "inspect",
        "inspect-brk",
        "test",
        "watch",
    ];
    let loader = name.ends_with("loader");
    let switch = ["no-", "trace-", "experimental-"];
    let switch = switch.iter().any(|s| name.starts_with(s));
    !(name.contains('=') || alone.contains(&name) || (switch && !loader))
}

/// Whether an interpreter gets its code in the command: `bash -c`, and the
/// same with other letters beside it (`bash -lc`, `node -pe`). A flag is
/// read from the left, up to the letter that takes the rest as its value.
fn inline_code(program: &str, args: &[&str]) -> bool {
    let Some(l) = letters(program) else {
        let code = ["-c", "-e", "--eval", "-p", "--print", "-r"];
        return args.first().is_some_and(|w| code.contains(w));
    };
    let shell = matches!(program, "bash" | "sh" | "zsh");
    let mut args = args.iter().peekable();
    while let Some(flag) = args.next_if(|w| w.starts_with('-') && w.len() > 1) {
        if flag.starts_with("--eval") || flag.starts_with("--print") {
            return true;
        }
        if let Some(name) = flag.strip_prefix("--") {
            if long_takes_a_value(name, shell) {
                args.next_if(|w| !w.starts_with('-'));
            }
            continue;
        }
        let mut next_is_value = false;
        for (at, c) in flag.char_indices().skip(1) {
            if l.code.contains(c) {
                return true;
            }
            if l.program.contains(c) {
                return false;
            }
            if l.value.contains(c) {
                next_is_value = at + 1 == flag.len();
                break;
            }
            if l.joined.contains(c) || !c.is_ascii_alphanumeric() {
                break;
            }
            // A shell's `-o name` leaves the letters behind it as they are.
            next_is_value |= shell && matches!(c, 'o' | 'O');
        }
        if next_is_value {
            args.next_if(|w| !w.starts_with('-'));
        }
    }
    false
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
        if matches!(w, "docker" | "docker-compose" | "podman" | "kubectl") {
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
            ("docker-compose up", "docker-compose"),
            ("npm test\ndocker ps", "docker"),
            ("X=1 docker ps", "docker"),
            ("X=\"a b\" docker ps", "docker"),
            ("X=$(date) docker ps", "docker"),
            ("echo \"$(docker ps)\"", "docker"),
            ("echo \"it's `docker ps`\"", "docker"),
            ("echo \"a $(echo \"b $(docker ps)\")\"", "docker"),
            ("npm test # don't\ndocker ps\n# won't", "docker"),
            ("echo 'a'\\''b'; docker ps", "docker"),
            ("echo $'a\\'b'; docker ps; echo ''", "docker"),
            ("cat <<EOF\nsays $(docker ps)\nEOF", "docker"),
            ("cat <<'EOF'\ntext\nEOF\ndocker ps", "docker"),
            ("cat <<'EOF' && docker ps\ntext\nEOF", "docker"),
            ("cat <<-'EOF'\n\ttext\n\tEOF\ndocker ps", "docker"),
            ("up() { docker ps; }", "docker"),
            // Only a blank or a tab starts a comment, and `$$` is a number.
            ("echo a\u{a0}# b; docker ps", "docker"),
            ("echo $$'a'; docker ps", "docker"),
            ("echo $$'a\\'; docker ps; echo ''", "docker"),
            ("echo \"$$(docker ps)\"; docker ps", "docker"),
            // An end word with a carriage return is no end.
            ("cat <<'EOF'\na\nEOF\r\ndocker ps\nEOF\r", "docker"),
            ("cat <<'EOF'\r\ntext\r\nEOF\r\ndocker ps\r\n", "docker"),
            // Quotes without an end hide nothing.
            ("echo 'a\ndocker ps", "docker"),
            ("echo \"a; docker ps", "docker"),
            ("cat <<'EOF'\ndocker ps", "docker"),
        ] {
            assert_eq!(never_in(cmd), Some(w), "{cmd}");
        }
        for cmd in [
            "npm run docker:up",
            "make docker",
            "node scripts/open.mjs --all",
            "eslint src \\\n  docker",
            "FOO=docker npm test",
            "npx jest -t \"close|open\"",
            "npx jest -t 'close|open'",
            "git commit -m \"Fix button (open state)\"",
            "git commit -m \"Say what is new\n\nOpen the page; docker stays\"",
            "git commit -m \"$(cat <<'EOF'\nShow the state\n\nOpen it's page\nDocker is as before\nEOF\n)\"",
            "git commit -F - <<'EOF'\nShow the state\n\nOpen `docker ps` $(docker ps)\nEOF",
            "git commit -F - <<EOF\nShow the state\n\nOpen the page\nEOF",
            "grep docker <<< 'a; docker'",
            "npm test # then docker; open it",
            "rg a\\|open src",
            "rm -rf dist && cp -r build dist",
            "",
        ] {
            assert_eq!(never_in(cmd), None, "{cmd}");
        }
    }

    /// What is fed to a shell isn't read, so it may never be a rule.
    #[test]
    fn code_fed_to_a_shell_is_never_a_rule() {
        for c in [
            "bash <<'EOF'\ndocker ps\nEOF",
            "sh -c 'docker ps'",
            "python3 - <<'EOF'\nprint(1)\nEOF",
            "bash <<< 'docker ps'",
        ] {
            assert_eq!(never_in(c), None, "{c}");
            assert!(hard_denied(c).is_some(), "{c}");
            assert!(hard_denied(&crate::asks::subject(c)).is_some(), "{c}");
        }
    }

    /// However deep it goes, it is read or looked at part by part.
    #[test]
    fn deep_brackets_end() {
        let deep = format!("{}docker ps", "echo $(".repeat(50_000));
        assert_eq!(never_in(&deep), Some("docker"));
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
            "perl -Mstrict -E x",
            "perl -0777ne x",
            "ruby -ne x",
            "ruby -I lib -e x",
            "python3 -W ignore -c x",
            "bash -eo pipefail -c ls",
            "bash --rcfile x.rc -c ls",
            "bash -e -c ls",
            "node -r ts-node/register -e x",
            "node --require x -e y",
            "node --experimental-loader x.mjs -e y",
            "deno -e x",
            "php -r x",
        ] {
            assert_eq!(hard_denied(c), code, "{c}");
        }
        for c in [
            "bash scripts/check.sh -c fast",
            "bash -x scripts/check.sh",
            "python -m pytest -c setup.cfg",
            "python -mcompileall src",
            "python -mpytest -c setup.cfg",
            "ruby -Itest test/unit_test.rb",
            "ruby -I test test/unit_test.rb",
            "perl -Itest x.t",
            "bash -eo pipefail scripts/check.sh",
            "bash -e scripts/x.sh",
            "bash --norc scripts/x.sh -c fast",
            "node -r ts-node/register x",
            "node --require ts-node/register x",
            "node --test tests/a.js -e staging",
            "ruby -r json x.rb",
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
