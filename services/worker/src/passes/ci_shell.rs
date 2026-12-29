//! What a CI step's shell script says about the check it runs.
//!
//! A lint step wrote its report to `"$METRICS_DIR/eslint-report.json"`. Any
//! word with a variable was taken for a list of files and replaced by the
//! branch's changed files, so the linter wrote its report over the first of
//! them, and the checks after it failed on a file CoderHelm had ruined.
//!
//! Now a variable is what the workflow makes it ([`Var`]): a value (its env,
//! an assignment in the script) is put in its place; a list of files is one
//! only when it is known to be (filled from `git diff`, a changed files step,
//! or fed through `xargs`); anything else is only CI's to know, and the
//! command is left out with the reason. What the script does with an exit
//! code is part of the check: a script that reads its own exit code runs
//! whole, as CI runs it, and a command whose failure CI throws away is no
//! check. A variable the script sets has its value only where that is sure
//! (set once, always, before it is read); any other is the shell's own to
//! read, in the whole script.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::LazyLock;

use regex::Regex;
use serde::{Deserialize, Serialize};
use serde_yaml::Value;

use super::checks::{self, CHANGED_FILES};

/// What CI's runner folder is in the sandbox.
const RUNNER_TEMP: &str = "/tmp/coderhelm-runner";
/// Stands for the repository's folder in a value until the folder the
/// command runs in is known ([`Vars::rooted`]).
const ROOT: &str = "CODERHELM_REPOSITORY_FOLDER";

/// What a variable of a CI step holds.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Var {
    /// This value.
    Is(String),
    /// The change's files.
    Files,
    /// What the script itself makes of it as it runs (`code=$?`).
    Live,
    /// Something only CI knows (a secret, another step's output).
    Unknown,
}

/// How the sandbox runs one of CI's commands.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct Runs {
    /// Read with its workflow. Without it the command is read alone.
    pub read: bool,
    /// The command with the values its workflow gives it.
    pub cmd: Option<String>,
    /// The step's whole script, when that decides the result itself.
    pub script: Option<String>,
    /// Why the sandbox can't run it as CI does. Empty when it can.
    pub why_not: String,
}

/// The variables a CI step's script can read.
#[derive(Debug, Clone, Default)]
pub struct Vars {
    names: BTreeMap<String, Var>,
    /// `steps.<id>.outputs.<name>` and `needs.<job>.outputs.<name>`.
    outputs: BTreeMap<String, Var>,
    /// The steps that list the change's files (`tj-actions/changed-files`).
    listing: BTreeSet<String>,
    /// The files a script wrote such a list to.
    lists: BTreeSet<String>,
    /// The variables the step's script sets itself.
    sets: BTreeMap<String, Set>,
    /// The command after which any of them may hold something else (`eval`,
    /// `source`).
    loose: Option<usize>,
    /// The repository's folder from the one the step runs in; `None` when
    /// only CI knows that one.
    root: Option<String>,
}

/// A variable a script sets.
#[derive(Debug, Clone)]
struct Set {
    /// The command that sets it, counted over the script.
    at: usize,
    /// Set once, whatever happens: `value` holds after `at` and the
    /// workflow's before it. Otherwise `value` is all it can be anywhere.
    sure: bool,
    value: Var,
}

/// What a command gives a variable.
enum Gives {
    /// `NAME=<text>`
    Text(String),
    /// `NAME+=<text>`
    More(String),
    /// `read NAME`, `mapfile NAME`
    Fed,
    /// `for NAME in <text>`
    Each(String),
    /// Something the shell works out (`let`, `unset`).
    Other,
}

// -- Reading a script -------------------------------------------------------

/// What joins a command to the next one.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Then {
    End,
    And,
    Or,
    Pipe,
    /// `&`: nobody waits for it.
    Back,
}

#[derive(Debug, Clone)]
struct Part {
    cmd: String,
    then: Then,
    /// [`Line::unsure`] of its line.
    unsure: bool,
}

/// One line of a script, its continuation lines joined.
#[derive(Debug, Clone)]
struct Line {
    text: String,
    parts: Vec<Part>,
    /// Not read as the shell reads it: an open quote or a here-document.
    unsure: bool,
}

/// For each character: whether it is outside every quote and substitution.
/// The flag says whether all of them are closed.
fn outside(text: &[char]) -> (Vec<bool>, bool) {
    // What closes each open one; `E` closes `${{`.
    let mut open: Vec<char> = Vec::new();
    let mut out = vec![false; text.len()];
    let at = |i: usize| text.get(i).copied().unwrap_or('\0');
    let mut i = 0;
    while i < text.len() {
        let c = text[i];
        let top = open.last().copied();
        out[i] = top.is_none();
        if top == Some('E') {
            if c == '}' && at(i + 1) == '}' {
                open.pop();
                i += 1;
            }
        } else if c == '$' && at(i + 1) == '{' && at(i + 2) == '{' {
            open.push('E');
            i += 2;
        } else if top == Some('\'') {
            if c == '\'' {
                open.pop();
            }
        } else if c == '\\' {
            i += 1;
        } else if Some(c) == top {
            open.pop();
        } else if c == '$' && at(i + 1) == '(' {
            open.push(')');
            i += 1;
        } else if c == '$' && at(i + 1) == '{' {
            open.push('}');
            i += 1;
        } else if c == '"' || c == '`' || (c == '\'' && top != Some('"')) {
            open.push(c);
        } else if c == '(' {
            let list = i > 0 && matches!(text[i - 1], '=' | '<' | '>');
            if top == Some(')') || (top.is_none() && list) {
                open.push(')');
            }
        }
        i += 1;
    }
    (out, open.is_empty())
}

fn closed(text: &str) -> bool {
    outside(&text.chars().collect::<Vec<_>>()).1
}

/// The words of a command, each with its quotes.
fn words(text: &str) -> Vec<String> {
    let chars: Vec<char> = text.chars().collect();
    let (bare, _) = outside(&chars);
    let mut out: Vec<String> = Vec::new();
    let mut word = String::new();
    for (c, bare) in chars.iter().zip(bare) {
        if bare && c.is_whitespace() {
            if !word.is_empty() {
                out.push(std::mem::take(&mut word));
            }
        } else {
            word.push(*c);
        }
    }
    if !word.is_empty() {
        out.push(word);
    }
    out
}

/// `text` up to its comment.
fn uncommented(text: &str) -> String {
    let chars: Vec<char> = text.chars().collect();
    let (bare, _) = outside(&chars);
    let end = (0..chars.len())
        .find(|&i| chars[i] == '#' && bare[i] && (i == 0 || chars[i - 1].is_whitespace()))
        .unwrap_or(chars.len());
    chars[..end].iter().collect::<String>().trim().to_string()
}

fn split(text: &str) -> Vec<Part> {
    let chars: Vec<char> = text.chars().collect();
    let (bare, _) = outside(&chars);
    let mut out = Vec::new();
    let mut cmd = String::new();
    let mut i = 0;
    while i < chars.len() {
        let next = chars.get(i + 1).copied();
        let then = match chars[i] {
            _ if !bare[i] => None,
            '&' if next == Some('&') => Some((Then::And, 2)),
            '|' if next == Some('|') => Some((Then::Or, 2)),
            '|' => Some((Then::Pipe, 1)),
            ';' => Some((Then::End, 1)),
            '\n' => Some((Then::End, 1)),
            // Not of `2>&1`, `<&3` or `&> file`.
            '&' if next != Some('>') && (i == 0 || !matches!(chars[i - 1], '>' | '<')) => {
                Some((Then::Back, 1))
            }
            _ => None,
        };
        let Some((then, len)) = then else {
            cmd.push(chars[i]);
            i += 1;
            continue;
        };
        if !cmd.trim().is_empty() {
            out.push(Part {
                cmd: cmd.trim().to_string(),
                then,
                unsure: false,
            });
        }
        cmd.clear();
        i += len;
    }
    if !cmd.trim().is_empty() {
        out.push(Part {
            cmd: cmd.trim().to_string(),
            then: Then::End,
            unsure: false,
        });
    }
    out
}

/// The most lines a quote may stay open for.
const MAX_OPEN_LINES: usize = 40;

fn lines(script: &str) -> Vec<Line> {
    static HERE: LazyLock<Regex> =
        LazyLock::new(|| Regex::new(r#"(?:^|[^<])<<-?\s*["']?([A-Za-z_]\w*)"#).expect("valid"));
    let raw: Vec<&str> = script.lines().collect();
    let mut out: Vec<Line> = Vec::new();
    let mut i = 0;
    while i < raw.len() {
        let mut text = raw[i].trim().to_string();
        i += 1;
        while text.ends_with('\\') && i < raw.len() {
            text.pop();
            text = format!("{} {}", text.trim_end(), raw[i].trim());
            i += 1;
        }
        let mut text = uncommented(&text);
        if text.is_empty() {
            continue;
        }
        let mut unsure = false;
        if !closed(&text) {
            let mut longer = text.clone();
            let end = (i..raw.len().min(i + MAX_OPEN_LINES)).find(|&j| {
                longer.push('\n');
                longer.push_str(raw[j]);
                closed(&longer)
            });
            match end {
                Some(j) => {
                    text = longer.trim().to_string();
                    i = j + 1;
                }
                None => unsure = true,
            }
        }
        // A here-document's text is no command.
        if let Some(tag) = HERE.captures(&text).map(|c| c[1].to_string()) {
            if let Some(j) = (i..raw.len()).find(|&j| raw[j].trim() == tag) {
                i = j + 1;
                unsure = true;
            }
        }
        let mut parts = if closed(&text) {
            split(&text)
        } else {
            checks::script_commands(&text)
                .into_iter()
                .map(|cmd| Part {
                    cmd,
                    then: Then::End,
                    unsure,
                })
                .collect()
        };
        parts.iter_mut().for_each(|p| p.unsure = unsure);
        out.push(Line {
            text,
            parts,
            unsure,
        });
    }
    out
}

fn bare(word: &str) -> &str {
    word.trim_matches(['"', '\''])
}

/// Words that open a command without being it.
const OPENERS: &[&str] = &[
    "do", "then", "else", "elif", "if", "while", "until", "!", "{", "}", "(", ")", "fi", "done",
];

fn is_assignment(word: &str) -> bool {
    word.split_once('=').is_some_and(|(n, _)| {
        let n = n.trim_end_matches('+');
        !n.is_empty()
            && !n.starts_with(|c: char| c.is_ascii_digit())
            && n.chars().all(|c| c.is_ascii_alphanumeric() || c == '_')
    })
}

/// A command's words without what opens it.
fn command_words(cmd: &str) -> Vec<String> {
    let mut ws = words(cmd.trim_start_matches(['(', '{', ' ']));
    let skip = ws
        .iter()
        .take_while(|w| OPENERS.contains(&w.as_str()))
        .count();
    ws.drain(..skip);
    ws
}

/// The program a command runs, by its file name; empty for an assignment or
/// a word of the shell's own.
fn program(cmd: &str) -> String {
    command_words(cmd)
        .iter()
        .find(|w| !is_assignment(w))
        .map(|w| {
            let w = bare(w).trim_end_matches(')');
            w.rsplit('/').next().unwrap_or(w).to_string()
        })
        .unwrap_or_default()
}

// -- What a variable holds --------------------------------------------------

/// A command that prints the names of the files a change touches.
static NAMES_FILES: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(
        r"\bgit\b[^|;&]*(?:--name-only|--name-status|\bls-files\b|\bstatus\s+(?:-s\b|--short|--porcelain))|\bgh\s+pr\s+diff\b|\bgh\b[^|;]*/files\b|\bgh\s+pr\s+view\b[^|;]*\bfiles\b",
    )
    .expect("valid")
});
/// A count or a yes and no of them.
static COUNTS: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"\bwc\b|\bgrep\s+(?:-\w+\s+)*-\w*[cq]").expect("valid"));
static NAME: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"\$\{?([A-Za-z_]\w*)").expect("valid"));
static EXPR: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"\$\{\{\s*(.*?)\s*\}\}").expect("valid"));

/// Programs that only print, whatever they are given.
const PRINTERS: &[&str] = &[
    "pwd", "nproc", "ls", "which", "dirname", "basename", "printf", "echo", "mktemp", "grep",
    "head", "tail", "tr", "cut", "wc", "jq",
];

/// Whether a command inside `$( … )` only prints something, so a script may
/// use it here as it does in CI. A program that can change files, or run
/// code of the repository's, only in the forms that do neither.
fn harmless(cmd: &str) -> bool {
    let quiet = cmd
        .replace("2>&1", "")
        .replace("&>/dev/null", "")
        .replace("2>/dev/null", "")
        .replace("2> /dev/null", "")
        .replace(">/dev/null", "")
        .replace("> /dev/null", "");
    let chars: Vec<char> = quiet.chars().collect();
    let (bare_at, _) = outside(&chars);
    if chars.iter().zip(bare_at).any(|(c, b)| *c == '>' && b) {
        return false;
    }
    let ws: Vec<String> = command_words(&quiet)
        .into_iter()
        .skip_while(|w| is_assignment(w))
        .map(|w| bare(&w).to_string())
        .collect();
    let args = ws.get(1..).unwrap_or_default();
    let first = args.first().map(String::as_str).unwrap_or_default();
    let has = |start: &str| args.iter().any(|a| a.starts_with(start));
    let program = program(&quiet);
    match program.as_str() {
        p if PRINTERS.contains(&p) => true,
        "date" => !has("-s") && !has("--set"),
        "sort" => !has("-o") && !has("--output"),
        "uniq" => args.iter().filter(|a| !a.starts_with('-')).count() < 2,
        "sed" => !args.iter().any(|a| {
            a.starts_with("--in-place")
                || (a.starts_with('-') && !a.starts_with("--") && a.contains('i'))
        }),
        "awk" => !quiet.contains("system") && !quiet.contains('>') && !quiet.contains("| \""),
        "find" => !["-delete", "-exec", "-ok", "-fprint", "-fls"]
            .iter()
            .any(|f| has(f)),
        "npm" | "pnpm" | "yarn" => {
            let second = args.get(1).map(String::as_str).unwrap_or_default();
            matches!(
                first,
                "-v" | "--version" | "bin" | "prefix" | "root" | "ls" | "list"
            ) || matches!(
                (first, second),
                ("config" | "pkg", "get") | ("store", "path") | ("cache", "dir")
            )
        }
        "node" => {
            matches!(first, "-v" | "--version")
                || (matches!(first, "-p" | "--print")
                    && args.len() == 2
                    && READS_JSON.is_match(&args[1]))
        }
        "go" => match first {
            "version" | "list" => true,
            "env" => !has("-w") && !has("-u"),
            _ => false,
        },
        // A check of its own, that the sandbox runs anyway.
        _ => checks::classify_command(cmd).is_some_and(|m| m.sandbox),
    }
}

/// `node -p` of a value in a JSON file, or of node's own version.
static READS_JSON: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r#"^(?:require\(["'][\w./@-]+\.json["']\)|process\.versions?)[\w.\[\]"'-]*$"#)
        .expect("valid")
});

/// How the names begin that CI's runner sets itself.
const RUNNERS: &[&str] = &["GITHUB_", "RUNNER_", "ACTIONS_"];

/// What the shell finds in a word once its variables are read.
#[derive(Debug, Default)]
struct Read {
    text: String,
    files: bool,
    live: bool,
    unknown: Option<String>,
}

impl Vars {
    /// The value of a name no workflow sets.
    fn builtin(name: &str) -> Option<String> {
        Some(match name {
            "RUNNER_TEMP" => RUNNER_TEMP.to_string(),
            "GITHUB_OUTPUT" | "GITHUB_ENV" | "GITHUB_PATH" | "GITHUB_STEP_SUMMARY" => {
                format!("{RUNNER_TEMP}/{}", name.to_lowercase())
            }
            "GITHUB_WORKSPACE" => ROOT.to_string(),
            "CI" | "GITHUB_ACTIONS" => "true".into(),
            _ => return None,
        })
    }

    /// What a workflow expression (`env.X`, `steps.a.outputs.b`) holds.
    fn expr(&self, e: &str) -> Var {
        let e = e.trim();
        if let Some(n) = e.strip_prefix("env.") {
            return self
                .names
                .get(n)
                .cloned()
                .or_else(|| Self::builtin(n).map(Var::Is))
                .unwrap_or(Var::Unknown);
        }
        if e == "runner.temp" {
            return Var::Is(RUNNER_TEMP.into());
        }
        if e == "github.workspace" {
            return Var::Is(ROOT.into());
        }
        if let Some(v) = self.outputs.get(e) {
            return v.clone();
        }
        let listed = e
            .strip_prefix("steps.")
            .and_then(|r| r.split_once(".outputs."))
            .is_some_and(|(id, name)| {
                self.listing.contains(id)
                    && (name.ends_with("files")
                        || ["all", "added", "modified", "added_modified"].contains(&name))
            });
        if listed {
            Var::Files
        } else {
            Var::Unknown
        }
    }

    /// Whether `text` prints, reads or names a list of the change's files.
    fn lists_files(&self, text: &str) -> bool {
        if COUNTS.is_match(text) {
            return false;
        }
        NAMES_FILES.is_match(text)
            || NAME
                .captures_iter(text)
                .any(|c| self.names.get(&c[1]) == Some(&Var::Files))
            || EXPR
                .captures_iter(text)
                .any(|c| self.expr(&c[1]) == Var::Files)
            || self.lists.iter().any(|f| {
                text.split(|c: char| c.is_whitespace() || matches!(c, '<' | '(' | ')'))
                    .any(|w| bare(w) == f)
            })
    }

    /// Reads the variables of a piece of a command.
    fn expand(&self, piece: &str) -> Read {
        let c: Vec<char> = piece.chars().collect();
        let at = |i: usize| c.get(i).copied().unwrap_or('\0');
        let text =
            |a: usize, b: usize| c[a.min(c.len())..b.min(c.len())].iter().collect::<String>();
        let mut r = Read::default();
        let (mut single, mut double) = (false, false);
        let mut i = 0;
        while i < c.len() {
            if c[i] == '$' && at(i + 1) == '{' && at(i + 2) == '{' {
                let end = (i + 3..c.len())
                    .find(|&j| c[j] == '}' && at(j + 1) == '}')
                    .unwrap_or(c.len());
                let e = text(i + 3, end).trim().to_string();
                let shown = format!("${{{{ {e} }}}}");
                match self.expr(&e) {
                    Var::Is(v) if single && !v.contains('\'') => r.text.push_str(&v),
                    Var::Is(v) if !single => put(&mut r, &v, double, &shown),
                    Var::Files => r.files = true,
                    _ => r.unknown = Some(shown),
                }
                i = end + 2;
                continue;
            }
            if single {
                single = c[i] != '\'';
                r.text.push(c[i]);
                i += 1;
                continue;
            }
            match c[i] {
                '\\' => {
                    r.text.push_str(&text(i, i + 2));
                    i += 2;
                }
                '\'' if !double => {
                    single = true;
                    r.text.push('\'');
                    i += 1;
                }
                '"' => {
                    double = !double;
                    r.text.push('"');
                    i += 1;
                }
                '$' if at(i + 1) == '(' => {
                    let end = (i + 2..=c.len()).find(|&j| closed(&text(i, j)));
                    let inner = text(i + 2, end.map_or(c.len(), |e| e - 1));
                    self.output_of(&mut r, &inner, ("$(", ")"), end.is_some());
                    i = end.unwrap_or(c.len());
                }
                '`' => {
                    let end = (i + 1..c.len()).find(|&j| c[j] == '`');
                    let inner = text(i + 1, end.unwrap_or(c.len()));
                    self.output_of(&mut r, &inner, ("`", "`"), end.is_some());
                    i = end.map_or(c.len(), |e| e + 1);
                }
                '$' if at(i + 1) == '{' => {
                    let end = (i + 2..=c.len()).find(|&j| closed(&text(i, j)));
                    let inner = text(i + 2, end.map_or(c.len(), |e| e - 1));
                    self.braced(&mut r, &inner, double);
                    i = end.unwrap_or(c.len());
                }
                '$' if at(i + 1).is_ascii_alphabetic() || at(i + 1) == '_' => {
                    let end = (i + 1..c.len())
                        .find(|&j| !(c[j].is_ascii_alphanumeric() || c[j] == '_'))
                        .unwrap_or(c.len());
                    let name = text(i + 1, end);
                    self.named(&mut r, &name, &text(i, end), None, double);
                    i = end;
                }
                '$' if at(i + 1) == '?' => {
                    r.live = true;
                    r.text.push_str("$?");
                    i += 2;
                }
                '$' if at(i + 1).is_ascii_digit() || matches!(at(i + 1), '@' | '*') => {
                    r.unknown = Some(text(i, i + 2));
                    i += 2;
                }
                other => {
                    r.text.push(other);
                    i += 1;
                }
            }
        }
        r
    }

    /// `$( … )`: a list of files, or a program that says the same here.
    fn output_of(&self, r: &mut Read, inner: &str, (open, close): (&str, &str), ended: bool) {
        if self.lists_files(inner) {
            r.files = true;
            return;
        }
        // `$(( … ))` is arithmetic.
        let sum = inner.starts_with('(');
        let same = sum
            || lines(inner)
                .iter()
                .all(|l| !l.unsure && l.parts.iter().all(|p| harmless(&p.cmd)));
        let read = self.expand(inner);
        if !ended || !same || read.files || read.unknown.is_some() {
            r.unknown = Some(
                read.unknown
                    .unwrap_or_else(|| format!("$({})", common::truncate_str(inner.trim(), 80))),
            );
            return;
        }
        r.live |= read.live;
        r.text.push_str(&format!("{open}{}{close}", read.text));
    }

    /// `${NAME}`, `${NAME[@]}` and `${NAME:-default}`.
    fn braced(&self, r: &mut Read, inner: &str, double: bool) {
        static BRACED: LazyLock<Regex> = LazyLock::new(|| {
            Regex::new(r"^([A-Za-z_]\w*)(?:\[[@*]\])?(?::?-(.*))?$").expect("valid")
        });
        let shown = format!("${{{inner}}}");
        match BRACED.captures(inner) {
            Some(m) => self.named(r, &m[1], &shown, m.get(2).map(|d| d.as_str()), double),
            // `${#…}`, `${X%…}`: whatever the script makes of its own.
            None if NAME
                .captures(&shown.replace('#', ""))
                .is_some_and(|m| self.names.get(&m[1]) == Some(&Var::Live)) =>
            {
                r.live = true;
                r.text.push_str(&shown);
            }
            None => r.unknown = Some(shown),
        }
    }

    fn named(&self, r: &mut Read, name: &str, shown: &str, or: Option<&str>, double: bool) {
        match self.names.get(name) {
            Some(Var::Is(v)) if v.is_empty() && or.is_some() => {
                self.or_else(r, or.unwrap_or_default())
            }
            Some(Var::Is(v)) => put(r, v, double, shown),
            Some(Var::Files) => r.files = true,
            Some(Var::Live) => {
                r.live = true;
                r.text.push_str(shown);
            }
            Some(Var::Unknown) => r.unknown = Some(shown.to_string()),
            None if ["CODERHELM_CHANGED_FILES", "CODERHELM_CHANGED_CODE"].contains(&name)
                || ["HOME", "PWD", "PATH"].contains(&name) =>
            {
                r.text.push_str(shown)
            }
            None => match (Self::builtin(name), or) {
                (Some(v), _) => put(r, &v, double, shown),
                // CI's runner sets it, so CI never takes the default.
                (None, Some(d)) if !RUNNERS.iter().any(|s| name.starts_with(s)) => {
                    self.or_else(r, d)
                }
                _ => r.unknown = Some(shown.to_string()),
            },
        }
    }

    fn or_else(&self, r: &mut Read, default: &str) {
        let d = self.expand(default);
        r.text.push_str(&d.text);
        r.files |= d.files;
        r.live |= d.live;
        r.unknown = r.unknown.take().or(d.unknown);
    }

    /// What `NAME=<rhs>` gives NAME.
    fn assigned(&self, rhs: &str) -> Var {
        if rhs.starts_with('(') {
            return if self.lists_files(rhs) {
                Var::Files
            } else {
                Var::Unknown
            };
        }
        let r = self.expand(rhs);
        if r.unknown.is_some() {
            Var::Unknown
        } else if r.files {
            if r.text.trim_matches(['"', '\'', ' ']).is_empty() {
                Var::Files
            } else {
                Var::Unknown
            }
        } else if r.live || r.text.contains(['$', '`']) {
            Var::Live
        } else {
            Var::Is(unquoted(&r.text))
        }
    }

    /// The variables of a workflow, job or step `env:` on top of these.
    pub fn with_env(&self, env: Option<&Value>) -> Vars {
        let mut out = self.clone();
        for (k, v) in env.and_then(Value::as_mapping).into_iter().flatten() {
            let Some(name) = k.as_str() else { continue };
            let text = match v {
                Value::String(s) => s.clone(),
                Value::Number(n) => n.to_string(),
                Value::Bool(b) => b.to_string(),
                _ => String::new(),
            };
            out.names.insert(name.to_string(), self.templated(&text));
        }
        out
    }

    /// A workflow value with its `${{ }}` read.
    fn templated(&self, text: &str) -> Var {
        let mut out = String::new();
        let mut from = 0;
        for m in EXPR.captures_iter(text) {
            let all = m.get(0).expect("a match");
            match self.expr(&m[1]) {
                Var::Is(v) => {
                    out.push_str(&text[from..all.start()]);
                    out.push_str(&v);
                }
                Var::Files if all.as_str() == text.trim() => return Var::Files,
                _ => return Var::Unknown,
            }
            from = all.end();
        }
        out.push_str(&text[from..]);
        Var::Is(out)
    }

    /// Takes what `script` sets ([`Vars::sets`]) and the files it writes a
    /// list to.
    fn read_script(&mut self, script: &[Line]) {
        let parts: Vec<&Part> = script.iter().flat_map(|l| &l.parts).collect();
        let maybe = conditional(&parts);
        let given: Vec<Vec<(String, Gives)>> = parts.iter().map(|p| gives(&p.cmd)).collect();
        // A name set twice, or only under a condition: no single value.
        let mut unsure: BTreeSet<String> = BTreeSet::new();
        let mut seen: BTreeSet<&String> = BTreeSet::new();
        for (i, (name, g)) in given
            .iter()
            .enumerate()
            .flat_map(|(i, g)| g.iter().map(move |g| (i, g)))
        {
            if maybe[i] || !seen.insert(name) || matches!(g, Gives::More(_) | Gives::Other) {
                unsure.insert(name.clone());
            }
        }
        let empty = || Var::Is(String::new());
        // What each holds as the script goes on.
        let mut now = self.clone();
        let mut i = 0;
        for l in script {
            if now.lists_files(&l.text) {
                for f in written_to(&l.text) {
                    if !f.contains("GITHUB_") {
                        now.lists.insert(f);
                    }
                }
            }
            // A loop's list may be named where it ends.
            let looped = now.lists_files(&l.text)
                || script
                    .iter()
                    .any(|d| d.text.starts_with("done") && now.lists_files(&d.text));
            for _ in &l.parts {
                for (name, g) in &given[i] {
                    let v = match g {
                        Gives::Fed if looped => Var::Files,
                        Gives::Each(of) if now.lists_files(of) => Var::Files,
                        Gives::Fed | Gives::Each(_) | Gives::Other => Var::Live,
                        Gives::Text(rhs) => match now.assigned(rhs) {
                            // It is made of one that has no single value.
                            Var::Is(_)
                                if NAME.captures_iter(rhs).any(|c| unsure.contains(&c[1])) =>
                            {
                                Var::Live
                            }
                            v => v,
                        },
                        Gives::More(rhs) => match now.assigned(rhs) {
                            Var::Is(_) => Var::Live,
                            v => v,
                        },
                    };
                    let sure = !unsure.contains(name);
                    let value = if sure {
                        v
                    } else {
                        either(now.names.get(name).cloned().unwrap_or_else(empty), v)
                    };
                    now.names.insert(name.clone(), value.clone());
                    self.sets.insert(name.clone(), Set { at: i, sure, value });
                }
                if ["eval", "source", "."].contains(&program(&parts[i].cmd).as_str()) {
                    self.loose.get_or_insert(i);
                }
                i += 1;
            }
        }
        self.lists = now.lists;
    }

    /// The variables as the script's command `at` finds them.
    fn at(&self, at: usize) -> Vars {
        let mut out = self.clone();
        for (name, s) in &self.sets {
            // Before it is set: the workflow's own.
            if !s.sure || s.at < at {
                out.names.insert(name.clone(), s.value.clone());
            }
        }
        out.after_loose(at)
    }

    /// The same for a line (its commands `from..to`) that the shell runs
    /// with the rest of its script: it reads what the script sets itself.
    fn in_script(&self, from: usize, to: usize) -> Vars {
        let mut out = self.clone();
        for (name, s) in &self.sets {
            if s.sure && to <= s.at {
                continue;
            }
            let unread = self.names.get(name) == Some(&Var::Unknown) && !(s.sure && s.at < from);
            let v = match &s.value {
                _ if unread => Var::Unknown,
                Var::Is(_) => Var::Live,
                v => v.clone(),
            };
            out.names.insert(name.clone(), v);
        }
        out.after_loose(from)
    }

    fn after_loose(mut self, at: usize) -> Vars {
        if self.loose.is_some_and(|l| l < at) {
            self.names.values_mut().for_each(|v| *v = Var::Unknown);
        }
        self
    }

    /// `text` with the repository's folder in it as the step's folder sees
    /// it.
    fn rooted(&self, text: String) -> Result<String, String> {
        match &self.root {
            _ if !text.contains(ROOT) => Ok(text),
            Some(root) => Ok(text.replace(ROOT, root)),
            None => Err("only CI knows the folder it runs in".into()),
        }
    }

    /// What a script hands to later steps: `echo "name=value" >> …`. One it
    /// may not hand over, or hands over twice, holds nothing known.
    fn handed(&self, script: &[Line]) -> BTreeMap<String, Var> {
        static HANDED: LazyLock<Regex> = LazyLock::new(|| {
            Regex::new(
                r#"(?s)^(?:echo|printf)\s+(?:-\w+\s+)*["']?(?:::set-output name=)?([A-Za-z_][\w-]*)(=|::|<<)(.*)$"#,
            )
            .expect("valid")
        });
        let listed = script.iter().any(|l| self.lists_files(&l.text));
        let parts: Vec<&Part> = script.iter().flat_map(|l| &l.parts).collect();
        let maybe = conditional(&parts);
        let mut out: BTreeMap<String, Var> = BTreeMap::new();
        for (i, p) in parts.iter().enumerate() {
            let mut cmd = p.cmd.trim_start_matches(['{', '(', ' ']);
            while let Some((_, rest)) = cmd.split_once(' ').filter(|(w, _)| OPENERS.contains(w)) {
                cmd = rest.trim_start();
            }
            let Some(m) = HANDED.captures(cmd) else {
                continue;
            };
            let v = if &m[2] == "<<" {
                if listed {
                    Var::Files
                } else {
                    Var::Unknown
                }
            } else {
                let rhs = m[3].rsplit_once(">>").map_or(&m[3], |(v, _)| v).trim();
                let rhs = rhs.strip_suffix(['"', '\'']).unwrap_or(rhs);
                match self.at(i).assigned(&format!("\"{rhs}\"")) {
                    Var::Live => Var::Unknown,
                    v => v,
                }
            };
            let name = m[1].to_string();
            let v = match out.remove(&name) {
                Some(was) if was != v => Var::Unknown,
                None if maybe[i] && v != Var::Files => Var::Unknown,
                _ => v,
            };
            out.insert(name, v);
        }
        out
    }

    // -- What the sandbox runs ----------------------------------------------

    /// One command with its variables read: the change's files stand where
    /// CI puts them. `Err` says what only CI knows.
    fn resolve(&self, cmd: &str) -> Result<String, String> {
        let mut ws = words(&balanced(cmd));
        let skip = ws
            .iter()
            .take_while(|w| matches!(w.as_str(), "do" | "then" | "else" | "!" | "{"))
            .count();
        ws.drain(..skip);
        let mut fed = false;
        let mut stand_in = "{}".to_string();
        if let Some(at) = ws.iter().position(|w| bare(w) == "xargs") {
            let lower: Vec<String> = ws[at..].iter().map(|w| bare(w).to_lowercase()).collect();
            let len = checks::xargs_len(&lower);
            if let Some(i) = ws[at..at + len].iter().position(|w| w == "-I") {
                if let Some(s) = ws.get(at + i + 1) {
                    stand_in = bare(s).to_string();
                }
            }
            ws.drain(..at + len);
            // `xargs … < list`: the list is what feeds it.
            if let Some(i) = ws.iter().position(|w| w.starts_with('<')) {
                let end = if ws[i] == "<" { i + 2 } else { i + 1 };
                ws.drain(i..end.min(ws.len()));
            }
            fed = true;
        }
        let mut out: Vec<String> = Vec::new();
        let mut placed = false;
        for w in &ws {
            let r = self.expand(w);
            let only = |t: &str| format!("it takes `{t}`, and only CI knows what that is");
            if let Some(u) = &r.unknown {
                return Err(only(u));
            }
            if r.live {
                return Err(only(w));
            }
            let stands = fed && bare(&r.text) == stand_in;
            if !r.files && !stands {
                if !r.text.is_empty() {
                    out.push(r.text);
                }
                continue;
            }
            let rest = r.text.replace(['"', '\'', ' '], "");
            let alone = stands || rest.is_empty() || rest == "./";
            if !alone || out.last().is_some_and(|p| takes_value(p)) {
                return Err(format!("`{w}` isn't a file to check there"));
            }
            if !placed {
                out.push(CHANGED_FILES.to_string());
                placed = true;
            }
        }
        if fed && !placed {
            if let Some(p) = out.last().filter(|p| takes_value(p)) {
                return Err(format!("`{p}` takes no list of files"));
            }
            out.push(CHANGED_FILES.to_string());
            placed = true;
        }
        if out.is_empty() {
            return Err("nothing of it is left to run".into());
        }
        // A command that names what it checks covers the change already.
        if placed && names_targets(&words(&out.join(" "))) {
            out.retain(|w| w != CHANGED_FILES);
        }
        Ok(out.join(" "))
    }

    /// The step's whole script as one command, when the sandbox can run all
    /// of it the way CI does. The shell sets the script's own variables.
    fn whole(&self, script: &[Line], shell: &Shell) -> Option<String> {
        let mut text: Vec<String> = Vec::new();
        for name in self.sets.keys() {
            if let Some(Var::Is(v)) = self.names.get(name) {
                text.push(format!("export {name}='{}'", v.replace('\'', "'\\''")));
            }
        }
        let mut to = 0;
        for l in script {
            let from = to;
            to += l.parts.len();
            // CoderHelm's own install step ran before the checks.
            if l.parts.iter().all(|p| is_install(&p.cmd)) {
                continue;
            }
            let known = l.parts.iter().all(|p| {
                let program = program(&p.cmd);
                program.is_empty()
                    || OPENERS.contains(&program.as_str())
                    || SCRIPT_WORDS.contains(&program.as_str())
                    || checks::classify_command(&p.cmd).is_some_and(|m| m.sandbox)
            });
            let r = self.in_script(from, to).expand(&l.text);
            if l.unsure || !known || r.files || r.unknown.is_some() {
                return None;
            }
            text.push(r.text);
        }
        // A line that ends in `&&` goes on in the next.
        let text = text.join("\n").replace("&&\n", "&& ");
        let moves = script
            .iter()
            .flat_map(|l| &l.parts)
            .any(|p| program(&p.cmd) == "cd");
        if moves && text.contains(ROOT) {
            return None;
        }
        let text = self.rooted(text).ok()?;
        Some(format!(
            "bash {} -c '{}'",
            shell.flags,
            text.replace('\'', "'\\''")
        ))
    }

    /// Each check command of a step's script and how the sandbox runs it.
    fn commands(&self, script: &[Line], shell: &Shell) -> Vec<(String, Runs)> {
        let parts: Vec<&Part> = script.iter().flat_map(|l| &l.parts).collect();
        let decides = shell.goes_on || decides(&parts);
        let moves = parts.iter().any(|p| program(&p.cmd) == "cd");
        let whole = self.whole(script, shell).filter(|_| shell.other.is_none());
        let mut out = Vec::new();
        for (i, p) in parts.iter().enumerate() {
            if checks::classify_command(&p.cmd).is_none() {
                continue;
            }
            let thrown = thrown_away(&parts, i);
            if thrown && !read_later(&parts, i) {
                continue;
            }
            let mut one = self.at(i).resolve(&p.cmd);
            if moves && one.as_ref().is_ok_and(|c| c.contains(ROOT)) {
                one = Err("only CI knows the folder it runs in".into());
            }
            let one = one.and_then(|c| self.rooted(c));
            let mut runs = Runs {
                read: true,
                cmd: one.clone().ok(),
                ..Default::default()
            };
            if let Some(s) = &shell.other {
                runs.cmd = None;
                runs.why_not = format!("it runs in the shell `{s}`");
            } else if p.unsure {
                runs.cmd = None;
                runs.why_not = "it takes text its script holds, and only CI can run that".into();
            } else if decides || thrown || one.is_err() {
                runs.script = whole.clone();
            }
            if runs.script.is_none() && runs.why_not.is_empty() {
                match one {
                    Err(why) => runs.why_not = why,
                    Ok(_) if thrown => {
                        runs.why_not = "its script decides the result from what the check \
                                        printed, and only CI can run all of it"
                            .into();
                    }
                    Ok(_) if decides && !passes_on(&parts) => {
                        runs.why_not = "its script decides the result from the exit code, and \
                                        only CI can run all of it"
                            .into();
                    }
                    Ok(_) => {}
                }
            }
            out.push((p.cmd.clone(), runs));
        }
        out
    }
}

/// The shell a step runs in.
struct Shell {
    /// `bash`'s flags for it.
    flags: &'static str,
    /// It goes on after a command that failed.
    goes_on: bool,
    /// Another shell than bash or sh.
    other: Option<String>,
}

impl Shell {
    fn of(named: Option<&str>) -> Shell {
        let named = named.unwrap_or("sh").trim();
        let ws: Vec<&str> = named.split_whitespace().collect();
        let first = ws.first().copied().unwrap_or("sh");
        let known = matches!(first.rsplit('/').next(), Some("bash" | "sh"));
        // GitHub gives the short names its own flags.
        let short = ws.len() < 2;
        let goes_on = !short
            && !ws
                .iter()
                .any(|w| w.starts_with('-') && !w.starts_with("--") && w.contains('e'));
        let pipefail = named == "bash" || named.contains("pipefail");
        Shell {
            flags: match (goes_on, pipefail) {
                (true, true) => "-o pipefail",
                (true, false) => "+e",
                (false, true) => "-eo pipefail",
                (false, false) => "-e",
            },
            goes_on,
            other: (!known).then(|| first.to_string()),
        }
    }
}

/// All a variable can hold that holds `a` or `b`.
fn either(a: Var, b: Var) -> Var {
    let none = |v: &Var| matches!(v, Var::Is(s) if s.is_empty());
    match (a, b) {
        (a, b) if a == b => a,
        (Var::Unknown, _) | (_, Var::Unknown) => Var::Unknown,
        (Var::Files, o) | (o, Var::Files) if none(&o) => Var::Files,
        (Var::Files, _) | (_, Var::Files) => Var::Unknown,
        _ => Var::Live,
    }
}

/// How a function starts: `name() `.
static FUNCTION: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"^(?:function\s+)?[\w.:-]+\s*\(\s*\)\s*").expect("valid"));

/// A command without the case pattern or the function's start on its line:
/// `push) ARGS=a` and `f() { ARGS=a` set ARGS as `ARGS=a` does.
fn opened(cmd: &str) -> &str {
    static CASE: LazyLock<Regex> =
        LazyLock::new(|| Regex::new(r"(?s)^case\s.*?\sin\s+").expect("valid"));
    static NAMED: LazyLock<Regex> =
        LazyLock::new(|| Regex::new(r"^function\s+[\w.:-]+\s+").expect("valid"));
    let cmd = cmd.trim_start();
    if let Some(m) = FUNCTION.find(cmd).or_else(|| NAMED.find(cmd)) {
        return &cmd[m.end()..];
    }
    let cmd = CASE.find(cmd).map_or(cmd, |m| &cmd[m.end()..]);
    let chars: Vec<char> = cmd.chars().collect();
    let (bare_at, _) = outside(&chars);
    let (bare, all) = (&bare_at, &chars);
    let find = |x: char| (0..all.len()).filter(move |&i| bare[i] && all[i] == x);
    let Some(end) = find(')').next() else {
        return cmd;
    };
    let at: usize = chars[..=end].iter().map(|c| c.len_utf8()).sum();
    let (pattern, rest) = (cmd[..at].trim_start_matches('('), cmd[at..].trim_start());
    // `(ARGS=a)` is a shell of its own, and `ARGS=a)` the end of one.
    let shell = find('(').any(|i| i > 0 && i < end) || is_assignment(pattern);
    if shell || rest.is_empty() {
        cmd
    } else {
        rest
    }
}

/// The variables a command sets.
fn gives(cmd: &str) -> Vec<(String, Gives)> {
    let cmd = opened(cmd);
    let mut ws = command_words(cmd);
    let first = ws.first().cloned().unwrap_or_default();
    if ["export", "local", "readonly", "declare", "typeset"].contains(&first.as_str()) {
        ws.remove(0);
        ws.retain(|w| !w.starts_with('-') && is_assignment(w));
    }
    let named = |w: &str| is_assignment(&format!("{w}="));
    if !ws.is_empty() && ws.iter().all(|w| is_assignment(w)) {
        return ws
            .iter()
            .filter_map(|w| w.split_once('='))
            .map(|(name, rhs)| match name.strip_suffix('+') {
                Some(n) => (n.to_string(), Gives::More(rhs.to_string())),
                None => (name.to_string(), Gives::Text(rhs.to_string())),
            })
            .collect();
    }
    if first == "for" && ws.get(2).is_some_and(|w| w == "in") {
        return vec![(ws[1].clone(), Gives::Each(ws[3..].join(" ")))];
    }
    if first == "unset" || first == "let" || cmd.contains("((") || first == "getopts" {
        static WORD: LazyLock<Regex> =
            LazyLock::new(|| Regex::new(r"[A-Za-z_]\w*").expect("valid"));
        // `$(( … ))` sets nothing.
        let from = if cmd.contains("((") && !["unset", "let", "getopts"].contains(&first.as_str()) {
            let chars: Vec<char> = cmd.chars().collect();
            let (bare_at, _) = outside(&chars);
            let open = (0..chars.len().saturating_sub(1))
                .find(|&i| bare_at[i] && chars[i] == '(' && chars[i + 1] == '(');
            open.map_or(String::new(), |i| chars[i..].iter().collect())
        } else {
            ws[1..].join(" ")
        };
        return WORD
            .find_iter(&from)
            .map(|m| (m.as_str().to_string(), Gives::Other))
            .collect();
    }
    if first == "printf" && ws.get(1).is_some_and(|w| w == "-v") {
        return ws
            .get(2)
            .map(|n| (n.clone(), Gives::Other))
            .into_iter()
            .collect();
    }
    let Some(i) = ws
        .iter()
        .position(|w| ["read", "mapfile", "readarray"].contains(&w.as_str()))
        .filter(|&i| ws[..i].iter().all(|w| is_assignment(w)))
    else {
        return Vec::new();
    };
    ws[i + 1..]
        .iter()
        .take_while(|w| !w.starts_with('<'))
        .filter(|w| named(w))
        .map(|n| (n.clone(), Gives::Fed))
        .collect()
}

/// How many `(` and `)` a command has outside its quotes.
fn parens(cmd: &str) -> (usize, usize) {
    let chars: Vec<char> = cmd.chars().collect();
    let (bare_at, _) = outside(&chars);
    let count = |x: char| {
        chars
            .iter()
            .zip(&bare_at)
            .filter(|(c, b)| **c == x && **b)
            .count()
    };
    (count('('), count(')'))
}

/// For each command of a script: whether what it sets may not hold after it.
/// It runs under a condition or in a loop, or in a shell of its own.
fn conditional(parts: &[&Part]) -> Vec<bool> {
    // What is open: `i` until `fi`, `done` or `esac`, `{`, `(`.
    let mut open: Vec<(char, bool)> = Vec::new();
    let close = |open: &mut Vec<(char, bool)>, what: char| {
        if let Some(i) = open.iter().rposition(|(c, _)| *c == what) {
            open.truncate(i);
        }
    };
    let mut before = Then::End;
    let mut out = Vec::new();
    for p in parts {
        let own = matches!(before, Then::And | Then::Or | Then::Pipe)
            || matches!(p.then, Then::Pipe | Then::Back);
        // `name() {`: its body runs when it is called.
        let ws = words(&FUNCTION.replace(&p.cmd, "f() "));
        let body = ws.first().is_some_and(|w| w == "function" || w == "f()");
        let mut led = 0;
        for w in &ws {
            match w.as_str() {
                "if" | "while" | "until" | "for" | "case" | "select" => open.push(('i', true)),
                "fi" | "done" | "esac" => close(&mut open, 'i'),
                "}" => close(&mut open, '{'),
                "{" => open.push(('{', own || body)),
                "then" | "do" | "else" | "elif" | "!" => {}
                _ if body => {}
                w if w.starts_with('(') && !w.starts_with("((") => {
                    led = w.chars().take_while(|c| *c == '(').count();
                    (0..led).for_each(|_| open.push(('(', true)));
                    if w.len() > led {
                        break;
                    }
                }
                _ => break,
            }
        }
        out.push(own || open.iter().any(|(_, maybe)| *maybe));
        let (opens, closes) = parens(&p.cmd);
        for _ in 0..closes.saturating_sub(opens.saturating_sub(led)) {
            // A `case` pattern's own `)` closes nothing.
            if open.last().is_some_and(|(c, _)| *c == '(') {
                open.pop();
            }
        }
        before = p.then;
    }
    out
}

/// The files a command writes to: where its output goes, and a report's
/// path.
fn written_to(cmd: &str) -> Vec<String> {
    static TO_FILE: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(r#"(?:^|[^0-9&>])>{1,2}\s*("[^"]+"|'[^']+'|[^\s;&|"'<>()]+)"#).expect("valid")
    });
    static REPORT: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(
            r#"(?:^|\s)(?:-o|(?i:--output-?file|--output|--out|--out-?file|--report-file|--junit-?xml))(?:=|\s+)("[^"]+"|'[^']+'|[^\s;&|"'<>()]+)"#,
        )
        .expect("valid")
    });
    TO_FILE
        .captures_iter(cmd)
        .chain(REPORT.captures_iter(cmd))
        .map(|m| bare(&m[1]).to_string())
        .filter(|f| !f.starts_with("/dev/") && !f.starts_with('-'))
        .collect()
}

/// Puts a value where the shell would: whole inside quotes, as words
/// outside them.
fn put(r: &mut Read, value: &str, double: bool, shown: &str) {
    if value.contains('\n') {
        r.unknown = Some(shown.to_string());
    } else if double {
        for c in value.chars() {
            if matches!(c, '"' | '\\' | '$' | '`') {
                r.text.push('\\');
            }
            r.text.push(c);
        }
    } else if value.contains([
        ';', '&', '|', '<', '>', '(', ')', '$', '`', '"', '\'', '\\', '#',
    ]) {
        r.unknown = Some(shown.to_string());
    } else {
        r.text.push_str(value);
    }
}

/// A word without the shell's quotes.
fn unquoted(word: &str) -> String {
    let mut out = String::new();
    let (mut single, mut double) = (false, false);
    let mut it = word.chars();
    while let Some(c) = it.next() {
        match c {
            '\'' if !double => single = !single,
            '"' if !single => double = !double,
            // Inside double quotes it stands for itself before most.
            '\\' if !single => match it.next() {
                Some(n) if double && !matches!(n, '"' | '\\' | '$' | '`') => out.extend(['\\', n]),
                n => out.extend(n),
            },
            c => out.push(c),
        }
    }
    out
}

/// `cmd` without a parenthesis or brace that opens or closes elsewhere in
/// the script (`(npx eslint .` of `(npx eslint . || exit 1)`).
fn balanced(cmd: &str) -> String {
    let count = |s: &str, x: char| {
        let chars: Vec<char> = s.chars().collect();
        let (bare, _) = outside(&chars);
        chars
            .iter()
            .zip(bare)
            .filter(|(c, b)| **c == x && *b)
            .count()
    };
    let mut s = cmd.trim().to_string();
    while s.starts_with('(') && count(&s, '(') > count(&s, ')') {
        s = s[1..].trim().to_string();
    }
    while s.ends_with(')') && count(&s, ')') > count(&s, '(') {
        s.pop();
        s = s.trim().to_string();
    }
    s
}

/// Options whose value is a setting or where a report goes, never a list of
/// files.
const VALUE_FLAGS: &[&str] = &[
    "--config",
    "--ignore-path",
    "--ignore-pattern",
    "--parser",
    "--format",
    "--formatter",
    "--max-warnings",
    "--ext",
    "--cache-location",
    "--cache-file",
    "--cache-dir",
    "--cachedirectory",
    "--exclude",
    "--select",
    "-o",
    "--output",
    "--output-file",
    "--outputfile",
    "--output-format",
    "--out",
    "--out-file",
    "--outfile",
    "--out-dir",
    "--outdir",
    "--report",
    "--report-file",
    "--reporter",
    "--reporters",
    "--junitxml",
    "--junit-xml",
    "--coverage-dir",
    "--coveragedirectory",
    "--coverage-directory",
    "--project",
    "--tsconfig",
    "--tsbuildinfofile",
    "--log-level",
    "--loglevel",
    "--plugin",
    "--rulesdir",
    "--suppressions-location",
    "--settings-path",
    "--line-length",
    "--target-version",
    "--filter",
];

/// Whether the word after `word` is its value: a setting, a report's path
/// or where the output goes.
fn takes_value(word: &str) -> bool {
    let w = word.to_lowercase();
    VALUE_FLAGS.contains(&w.as_str()) || w.ends_with('>') || w.ends_with('<')
}

/// Options that take no value.
const PLAIN_FLAGS: &[&str] = &[
    "--check",
    "--check-only",
    "--list-different",
    "--quiet",
    "--fix",
    "--fix-dry-run",
    "--cache",
    "--write",
    "--diff",
    "--ignore-unknown",
    "--recursive",
    "--all",
    "--noemit",
    "--",
    "-c",
    "-l",
    "-d",
    "-q",
    "-u",
    "-r",
    "-w",
];

/// Whether a command names what it checks itself (`eslint .`, `ruff check
/// src/`), beside the change's files.
fn names_targets(words: &[String]) -> bool {
    let low: Vec<String> = words.iter().map(|w| bare(w).to_lowercase()).collect();
    let Some(program) = low.iter().position(|w| {
        let w = w.rsplit('/').next().unwrap_or(w);
        checks::TOOLS.iter().any(|t| t.words[0] == w)
    }) else {
        return false;
    };
    (program + 1..low.len()).any(|i| {
        let (w, before) = (&low[i], &low[i - 1]);
        let value = takes_value(before)
            || (before.starts_with('-')
                && !before.contains('=')
                && !before.starts_with("--no-")
                && !PLAIN_FLAGS.contains(&before.as_str()));
        !value
            && !w.starts_with(['-', '$', '>', '<'])
            && (w == "." || w.contains('/') || w.contains('*'))
    })
}

/// The shell's own words, and programs that only print, a script may use
/// around its check.
const SCRIPT_WORDS: &[&str] = &[
    "echo", "printf", "exit", "mkdir", "true", "false", ":", "cat", "set", "test", "[", "[[", "wc",
    "head", "tail", "grep", "sed", "awk", "sort", "jq", "tee", "ls", "cd", "export", "touch",
];

/// Whether `cmd` installs the repository's packages.
fn is_install(cmd: &str) -> bool {
    let ws = command_words(cmd);
    let first = ws.first().map(String::as_str).unwrap_or("");
    let second = ws.get(1).map(String::as_str).unwrap_or("");
    match first {
        "npm" => matches!(second, "ci" | "install" | "i"),
        "pnpm" | "bun" => matches!(second, "install" | "i"),
        "yarn" => second.is_empty() || second == "install" || second.starts_with('-'),
        "corepack" => second == "enable",
        _ => false,
    }
}

/// Whether the script reads its commands' exit codes to decide its own.
fn decides(parts: &[&Part]) -> bool {
    parts.iter().enumerate().any(|(i, p)| {
        p.cmd.contains("$?")
            || p.cmd.contains("PIPESTATUS")
            || (program(&p.cmd) == "set" && p.cmd.contains("+e"))
            || (p.then == Then::And
                && checks::classify_command(&p.cmd).is_some()
                && parts.get(i + 1).is_some_and(|n| program(&n.cmd) == "exit"))
    })
}

/// Whether a script that keeps an exit code ends with that same code.
fn passes_on(parts: &[&Part]) -> bool {
    let kept: Vec<String> = parts
        .iter()
        .flat_map(|p| command_words(&p.cmd))
        .filter_map(|w| w.strip_suffix("=$?").map(str::to_string))
        .collect();
    let changed = parts
        .iter()
        .flat_map(|p| command_words(&p.cmd))
        .filter_map(|w| {
            w.split_once('=')
                .map(|(n, v)| (n.to_string(), v.to_string()))
        })
        .any(|(n, v)| kept.contains(&n) && v != "$?" && v != "0");
    // Set to 0 after it was kept: that failure is let through.
    let forgiven = parts
        .iter()
        .skip_while(|p| !p.cmd.contains("=$?"))
        .flat_map(|p| command_words(&p.cmd))
        .any(|w| kept.iter().any(|k| w == format!("{k}=0")));
    let given = parts.iter().rev().find_map(|p| {
        let ws = command_words(&p.cmd);
        (ws.first().map(String::as_str) == Some("exit")).then(|| ws.get(1).cloned())
    });
    let same = given.flatten().is_some_and(|w| {
        let w = bare(&w)
            .trim_start_matches(['$', '{'])
            .trim_end_matches('}')
            .to_string();
        w == "?" || kept.contains(&w)
    });
    // `if [ "$code" -ne 0 ]; then …; exit 1; fi`: red for any failure.
    let any = parts.iter().any(|p| {
        let c = p.cmd.replace('"', "");
        ["-ne 0", "!= 0", "-gt 0"].iter().any(|t| c.contains(t))
    }) && parts.iter().any(|p| {
        let ws = command_words(&p.cmd);
        ws.first().is_some_and(|w| w == "exit") && ws.get(1).is_some_and(|c| c != "0")
    });
    (same || any) && !changed && !forgiven
}

/// What a command that keeps another's output (`out=$( … )`) runs for it.
fn kept_output(cmd: &str) -> Option<String> {
    let ws = command_words(cmd);
    let (_, value) = ws.first().filter(|w| is_assignment(w))?.split_once('=')?;
    let value = bare(value);
    value
        .strip_prefix("$(")
        .and_then(|v| v.strip_suffix(')'))
        .map(str::to_string)
}

/// Whether CI goes on when command `i` fails (`… || true`): nothing in what
/// runs then can end with an error. One that notes the failure for a later
/// step counts, and so does any this isn't sure of.
fn thrown_away(parts: &[&Part], i: usize) -> bool {
    // `out=$(npx eslint . || true)`
    if let Some(inside) = kept_output(&parts[i].cmd) {
        let inside = split(&inside);
        let inside: Vec<&Part> = inside.iter().collect();
        let check = inside
            .iter()
            .position(|p| checks::classify_command(&p.cmd).is_some());
        if check.is_some_and(|j| thrown_away(&inside, j)) {
            return true;
        }
    }
    if parts[i].then != Then::Or {
        return false;
    }
    let mut depth = 0i64;
    for p in &parts[i + 1..] {
        let cmd = p.cmd.replace(">&2", "").replace(">&1", "");
        let ws = command_words(&cmd);
        let word = |i: usize| ws.get(i).map(|w| bare(w).trim_end_matches(')'));
        let fine = match word(0) {
            None => true,
            Some("true" | ":" | "echo" | "printf") => !cmd.contains('>'),
            Some("exit") => word(1) == Some("0"),
            Some(w) => w.is_empty(),
        };
        if !fine {
            return false;
        }
        let (opens, closes) = parens(&cmd);
        let braces = |b: &str| words(&cmd).iter().filter(|w| *w == b).count() as i64;
        depth += opens as i64 - closes as i64 + braces("{") - braces("}");
        if depth <= 0 {
            return p.then == Then::End;
        }
    }
    false
}

/// Whether something after command `i` reads what it wrote or printed and
/// may end with an error for it.
fn read_later(parts: &[&Part], i: usize) -> bool {
    let plain = |s: &str| s.replace(['"', '\''], "").replace(['{', '}'], "");
    let mut names: Vec<String> = written_to(&parts[i].cmd).iter().map(|f| plain(f)).collect();
    let ws = command_words(&parts[i].cmd);
    if let Some((n, _)) = ws
        .first()
        .filter(|w| is_assignment(w))
        .and_then(|w| w.split_once('='))
    {
        names.push(format!("${n}"));
    }
    let rest = &parts[i + 1..];
    let Some(read) = rest.iter().position(|p| {
        let cmd = plain(&p.cmd);
        names.iter().any(|n| cmd.contains(n.as_str()))
    }) else {
        return false;
    };
    const SHOW: &[&str] = &[
        "", "echo", "printf", "cat", "head", "tail", "tee", "true", ":", "rm",
    ];
    rest[read..]
        .iter()
        .any(|p| !SHOW.contains(&program(&p.cmd).as_str()))
}

// -- For the readers of a workflow ------------------------------------------

/// One command of a CI job: where it runs and how the sandbox runs it.
#[derive(Debug, Clone)]
pub struct JobCommand {
    pub dir: Option<String>,
    pub cmd: String,
    pub runs: Runs,
}

fn at<'a>(v: &'a Value, path: &[&str]) -> Option<&'a Value> {
    path.iter().try_fold(v, |v, k| v.get(*k))
}

/// The way from `dir` up to the repository's folder.
fn up_from(dir: &str) -> Option<String> {
    let dir = dir.trim().trim_start_matches("./").trim_matches('/');
    if dir.is_empty() || dir == "." {
        return Some(".".into());
    }
    let steps = dir
        .split('/')
        .filter(|s| !s.is_empty() && *s != ".")
        .count();
    checks::is_plain_path(dir).then(|| vec![".."; steps].join("/"))
}

/// The check commands of a workflow's job, with the variables its steps have
/// (`vars`: the workflow's), and what the variables are after its last step.
fn walk(workflow: &Value, job: &Value, vars: &Vars) -> (Vec<JobCommand>, Vars) {
    let mut vars = vars.with_env(job.get("env"));
    let mut out = Vec::new();
    let default = |key: &str| {
        at(job, &["defaults", "run", key])
            .or_else(|| at(workflow, &["defaults", "run", key]))
            .and_then(Value::as_str)
            .map(str::to_string)
    };
    let steps = job.get("steps").and_then(Value::as_sequence);
    for step in steps.into_iter().flatten() {
        let id = step.get("id").and_then(Value::as_str).unwrap_or_default();
        if let Some(uses) = step.get("uses").and_then(Value::as_str) {
            let lists = ["changed-files", "paths-filter", "file-changes"];
            if lists.iter().any(|l| uses.to_lowercase().contains(l)) {
                vars.listing.insert(id.to_string());
            }
        }
        let Some(run) = step.get("run").and_then(Value::as_str) else {
            continue;
        };
        let mut here = vars.with_env(step.get("env"));
        let script = lines(run);
        here.read_script(&script);
        let own = |key: &str| {
            step.get(key)
                .and_then(Value::as_str)
                .map(str::to_string)
                .or_else(|| default(key))
        };
        let dir = own("working-directory").map(|d| match here.templated(&d) {
            Var::Is(d) => match d.strip_prefix(ROOT) {
                Some(in_it) => in_it.trim_start_matches('/').to_string(),
                None => d,
            },
            _ => d,
        });
        here.root = up_from(dir.as_deref().unwrap_or_default());
        let shell = Shell::of(own("shell").as_deref());
        for (cmd, runs) in here.commands(&script, &shell) {
            out.push(JobCommand {
                dir: dir.clone(),
                cmd,
                runs,
            });
        }
        let mut handed = here.handed(&script);
        if step.get("if").is_some() {
            // It may not run.
            handed
                .values_mut()
                .filter(|v| **v != Var::Files)
                .for_each(|v| *v = Var::Unknown);
        }
        vars.lists.extend(here.lists.iter().cloned());
        if run.contains("GITHUB_ENV") {
            vars.names.extend(handed.clone());
        }
        if !id.is_empty() && (run.contains("GITHUB_OUTPUT") || run.contains("::set-output")) {
            for (name, v) in handed {
                vars.outputs.insert(format!("steps.{id}.outputs.{name}"), v);
            }
        }
    }
    (out, vars)
}

/// The variables every job of `workflow` starts with: its env, and what its
/// jobs hand to the ones that need them.
pub fn workflow_vars(workflow: &Value) -> Vars {
    let base = Vars::default().with_env(workflow.get("env"));
    let mut out = base.clone();
    let jobs = workflow.get("jobs").and_then(Value::as_mapping);
    for (name, job) in jobs.into_iter().flatten() {
        let (Some(name), Some(given)) = (
            name.as_str(),
            job.get("outputs").and_then(Value::as_mapping),
        ) else {
            continue;
        };
        let (_, end) = walk(workflow, job, &base);
        for (k, v) in given {
            if let (Some(k), Some(v)) = (k.as_str(), v.as_str()) {
                out.outputs
                    .insert(format!("needs.{name}.outputs.{k}"), end.templated(v));
            }
        }
    }
    out
}

/// The check commands of one job of `workflow`.
pub fn job_commands(workflow: &Value, job: &Value, vars: &Vars) -> Vec<JobCommand> {
    walk(workflow, job, vars).0
}

/// A command read without its workflow, fit for the sandbox.
pub fn alone(cmd: &str) -> Result<String, String> {
    let vars = Vars {
        root: Some(".".into()),
        ..Default::default()
    };
    vars.resolve(cmd).and_then(|c| vars.rooted(c))
}

/// A command as people read it: without what feeds it its files.
pub fn shown(cmd: &str) -> String {
    let mut ws = words(cmd);
    if let Some(at) = ws.iter().position(|w| bare(w) == "xargs") {
        let lower: Vec<String> = ws[at..].iter().map(|w| bare(w).to_lowercase()).collect();
        ws.drain(..at + checks::xargs_len(&lower));
    }
    ws.retain(|w| !bare(w).starts_with('$') && bare(w) != "{}");
    let skip = ws
        .iter()
        .take_while(|w| matches!(w.as_str(), "do" | "then" | "else" | "!"))
        .count();
    ws.drain(..skip);
    ws.join(" ")
}

/// The folders `cmd` writes a file to: under `/tmp`, and the repository's
/// own from its root. CI's script made them before, in this step or another.
pub fn report_dirs(cmd: &str) -> Vec<String> {
    static TMP: LazyLock<Regex> =
        LazyLock::new(|| Regex::new(r#"(=["']?)?(/tmp/[A-Za-z0-9._/-]+)"#).expect("valid"));
    let mut out: Vec<String> = Vec::new();
    let mut add = |dir: &str| {
        if !dir.is_empty() && dir != "/tmp" && !dir.contains("..") && !out.iter().any(|d| d == dir)
        {
            out.push(dir.to_string());
        }
    };
    for m in TMP.captures_iter(cmd) {
        let path = &m[2];
        let Some((dir, last)) = path.rsplit_once('/') else {
            continue;
        };
        add(dir);
        // `OUT=/tmp/reports`, read as `$OUT/…`.
        if m.get(1).is_some() && !last.contains('.') && cmd.contains("bash ") {
            add(path);
        }
    }
    for part in cmd.split(checks::CMD_JOIN) {
        let (dir, inner) = checks::in_dir(part);
        let whole = inner
            .strip_prefix("bash ")
            .and_then(|r| r.split_once(" -c '"))
            .and_then(|(_, r)| r.strip_suffix('\''))
            .map(|r| r.replace("'\\''", "'"));
        for f in written_to(whole.as_deref().unwrap_or(inner)) {
            let safe = |c: char| c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-' | '/');
            if f.starts_with('/') || !f.chars().all(safe) {
                continue;
            }
            let Some((to, _)) = f.rsplit_once('/') else {
                continue;
            };
            let mut at: Vec<&str> = Vec::new();
            let mut inside = true;
            for s in dir.unwrap_or_default().split('/').chain(to.split('/')) {
                match s {
                    "" | "." => {}
                    ".." => inside &= at.pop().is_some(),
                    s => at.push(s),
                }
            }
            if inside {
                add(&at.join("/"));
            }
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::passes::checks::{
        classify_command, left_to_ci, mirrored_steps, pr_commands, with_changed_files, CheckKind,
        CiCommand, Workflow,
    };

    /// CI's commands for a job with one step (`run`), `extra` its other keys
    /// and `before` the steps ahead of it.
    fn ci(before: &str, extra: &str, run: &str) -> Vec<CiCommand> {
        let run: String = run.lines().map(|l| format!("          {l}\n")).collect();
        let text = format!(
            "on: pull_request\nenv:\n  REPORTS: /tmp/reports\njobs:\n  check:\n    env:\n      METRICS_DIR: /tmp/lint-metrics\n    steps:\n{before}      - name: Check\n{extra}        run: |\n{run}"
        );
        pr_commands(
            &[Workflow {
                path: ".github/workflows/ci.yml".into(),
                text,
            }],
            "main",
        )
    }

    /// What the sandbox runs for a change of two files.
    fn runs(before: &str, extra: &str, run: &str) -> Vec<String> {
        let changed = ["src/cart.test.js".to_string(), "src/cart.js".to_string()];
        with_changed_files(&mirrored_steps(&ci(before, extra, run)), &changed)
            .into_iter()
            .map(|s| s.cmd)
            .collect()
    }

    fn one(run: &str) -> String {
        let all = runs("", "", run);
        assert_eq!(all.len(), 1, "{run}: {all:?}");
        all[0].clone()
    }

    const FED: &str = "(set --; for f in 'src/cart.test.js' 'src/cart.js'; do if [ -f \"$f\" ]; \
                       then set -- \"$@\" \"$f\"; fi; done; [ $# -eq 0 ] || ";

    /// A lint step that writes a report and reads its own exit code.
    const LINT: &str = r#"npx eslint . --format json --output-file "$METRICS_DIR/eslint-report.json" && exit 0
code=$?
npx eslint . --quiet || true
if [ "$code" = 2 ]; then echo "::error::Fixed violations are still listed. Run npm run lint:prune"; fi
exit "$code""#;

    #[test]
    fn a_script_that_reads_its_exit_code_runs_whole() {
        let cmd = one(LINT);
        assert!(cmd.starts_with("bash -e -c '"), "{cmd}");
        assert!(
            cmd.contains("--output-file \"/tmp/lint-metrics/eslint-report.json\" && exit 0"),
            "{cmd}"
        );
        assert!(cmd.contains("::error::Fixed violations"), "{cmd}");
        assert!(cmd.ends_with("exit \"$code\"'"), "{cmd}");
        assert!(!cmd.contains("src/cart"), "{cmd}");
        assert_eq!(report_dirs(&cmd), vec!["/tmp/lint-metrics"]);
        // CI's second look, thrown away with `|| true`, is no check.
        assert_eq!(ci("", "", LINT).len(), 1);
        // Its install ran as CoderHelm's own step.
        assert_eq!(one(&format!("npm ci\n{LINT}")), cmd);
    }

    #[test]
    fn a_value_from_the_workflow_takes_its_variables_place() {
        // The step's env, the workflow's, one step's for the next, an
        // assignment, the runner's own, a default.
        assert_eq!(
            one("npx eslint src --output-file=\"$REPORTS/lint.json\""),
            "npx eslint src --output-file=\"/tmp/reports/lint.json\""
        );
        assert_eq!(
            runs(
                "",
                "        env:\n          OUT: ${{ env.REPORTS }}/a.json\n",
                "npx eslint . -o $OUT"
            ),
            vec!["npx eslint . -o /tmp/reports/a.json"]
        );
        assert_eq!(
            runs(
                "      - run: echo \"OUT=/tmp/b.json\" >> \"$GITHUB_ENV\"\n",
                "",
                "npx eslint . -o \"$OUT\""
            ),
            vec!["npx eslint . -o \"/tmp/b.json\""]
        );
        assert_eq!(
            one("DIR=/tmp/c\nOUT=\"$DIR/r.json\"\nruff check . --output-file \"${OUT}\""),
            "ruff check . --output-file \"/tmp/c/r.json\""
        );
        assert_eq!(
            one("npx prettier --check . > \"$RUNNER_TEMP/format.txt\""),
            "npx prettier --check . > \"/tmp/coderhelm-runner/format.txt\""
        );
        assert_eq!(
            one("npx eslint \"${LINT_ROOT:-src/}\" --quiet"),
            "npx eslint \"src/\" --quiet"
        );
    }

    #[test]
    fn a_known_list_of_files_is_the_changes() {
        for run in [
            "git diff --name-only origin/main | xargs -r npx prettier --check",
            "FILES=$(git diff --name-only origin/main | grep -E 'js$' || true)\n[ -z \"$FILES\" ] && exit 0\nnpx prettier --check $FILES",
            "npx prettier --check $(git diff --name-only origin/main)",
            "mapfile -t FILES < <(git diff --name-only origin/main)\nnpx prettier --check \"${FILES[@]}\"",
            "git diff --name-only origin/main > changed.txt\nxargs npx prettier --check < changed.txt",
            "git diff --name-only origin/main | while read -r f; do npx prettier --check \"$f\"; done",
            "for f in $(git diff --name-only origin/main); do npx prettier --check \"$f\"; done",
        ] {
            assert_eq!(one(run), format!("{FED}npx prettier --check \"$@\")"), "{run}");
        }
        let action = "      - id: changed\n        uses: tj-actions/changed-files@v45\n";
        assert_eq!(
            runs(
                action,
                "",
                "npx eslint ${{ steps.changed.outputs.all_changed_files }}"
            ),
            vec![format!("{FED}npx eslint \"$@\")")]
        );
        let script = "      - id: d\n        run: echo \"files=$(git diff --name-only origin/main | tr '\\n' ' ')\" >> \"$GITHUB_OUTPUT\"\n";
        assert_eq!(
            runs(
                script,
                "        env:\n          FILES: ${{ steps.d.outputs.files }}\n",
                "npx eslint $FILES --quiet"
            ),
            vec![format!("{FED}npx eslint \"$@\" --quiet)")]
        );
    }

    /// No unknown variable is ever a list of files, whatever the tool.
    #[test]
    fn what_only_ci_knows_is_left_to_ci() {
        for (run, tool) in [
            ("npx eslint . --output-file \"$WHERE/r.json\"", "eslint"),
            ("npx eslint $WHERE", "eslint"),
            ("npx prettier --check . --cache-location $WHERE", "prettier"),
            ("ruff check --output-file $WHERE", "ruff"),
            ("flake8 --output-file=\"$WHERE\"", "flake8"),
            (
                "golangci-lint run --out ${{ secrets.WHERE }}",
                "golangci-lint",
            ),
            ("npx eslint . ${{ matrix.flags }}", "eslint"),
        ] {
            assert_eq!(runs("", "", run), Vec::<String>::new(), "{run}");
            let said = left_to_ci(&ci("", "", run));
            assert_eq!(said.len(), 1, "{run}");
            assert!(said[0].contains("only CI knows"), "{said:?}");
            assert_eq!(classify_command(run).unwrap().tool, tool);
        }
        // A list is no value of an option, nor where the output goes.
        for run in [
            "F=$(git diff --name-only)\nnpx eslint --output-file $F",
            "F=$(git diff --name-only)\nnpx prettier --check > $F",
            "git diff --name-only | xargs npx eslint -o",
        ] {
            assert_eq!(runs("", "", run), Vec::<String>::new(), "{run}");
            assert_eq!(left_to_ci(&ci("", "", run)).len(), 1, "{run}");
        }
        // Everything CI's checks need is here: nothing to say.
        assert!(left_to_ci(&ci("", "", LINT)).is_empty());
    }

    #[test]
    fn a_command_that_names_its_targets_is_not_narrowed() {
        let list = "FILES=$(git diff --name-only origin/main)\n";
        assert_eq!(
            one(&format!("{list}npx eslint . $FILES --quiet")),
            "npx eslint . --quiet"
        );
        assert_eq!(
            one(&format!("{list}npx prettier --check 'src/**/*.js' $FILES")),
            "npx prettier --check 'src/**/*.js'"
        );
        // An option's path is no target.
        assert_eq!(
            one(&format!(
                "{list}npx eslint --config ./lint/base.json $FILES"
            )),
            format!("{FED}npx eslint --config ./lint/base.json \"$@\")")
        );
    }

    #[test]
    fn the_exit_code_means_what_ci_makes_of_it() {
        // Kept and given on: the command's own result.
        let kept = "FILES=$(git diff --name-only)\ncode=0\nnpx eslint $FILES || code=$?\necho done\nexit $code";
        assert_eq!(one(kept), format!("{FED}npx eslint \"$@\")"));
        // Read and turned into something else, in a script only CI can run.
        let turned = "FILES=$(git diff --name-only)\nnpx eslint $FILES\ncode=$?\nif [ $code -eq 1 ]; then code=0; fi\nexit $code";
        assert_eq!(runs("", "", turned), Vec::<String>::new());
        assert!(left_to_ci(&ci("", "", turned))[0].contains("exit code"));
        // Noted for a later step, it still counts; thrown away, it doesn't.
        assert_eq!(
            one("npx eslint . || echo \"failed=true\" >> \"$GITHUB_OUTPUT\""),
            "npx eslint ."
        );
        assert!(ci("", "", "npx eslint . || echo 'not today'").is_empty());
        assert_eq!(one("(npx eslint . || exit 1)"), "npx eslint .");
        // `shell: bash` also fails on a pipe.
        let whole = runs("", "        shell: bash\n", LINT);
        assert!(whole[0].starts_with("bash -eo pipefail -c '"), "{whole:?}");
    }

    /// `|| …` drops a failure only when nothing in it can end with an error.
    #[test]
    fn a_failure_ci_passes_on_with_words_of_its_own_still_counts() {
        for run in [
            "npx eslint . || { echo \"::error::lint failed\"; exit 1; }",
            "npx eslint . || (echo x; exit 1)",
            "npx eslint . || {\n  echo x\n  exit 1\n}",
            "npx eslint . || exit 1",
            "npx eslint . || echo x && exit 1",
        ] {
            assert_eq!(one(run), "npx eslint .", "{run}");
        }
        let tests = ci("", "", "npm test || { echo \"tests failed\"; exit 1; }");
        assert_eq!(tests.len(), 1);
        assert_eq!(tests[0].kind, CheckKind::Tests);
        for run in [
            "npx eslint . || echo x",
            "npx eslint . || true",
            "npx eslint . || echo x >&2",
            "npx eslint . || { echo x; echo y; }",
            "npx eslint . || (echo x; exit 0)",
            "(npx eslint . || echo x)",
        ] {
            assert!(ci("", "", run).is_empty(), "{run}");
        }
    }

    /// What `run` ends with in a shell, with an eslint that exits `code` and
    /// writes down what it was given.
    fn ends(run: &str, code: i32) -> (Option<i32>, String) {
        let given = std::env::temp_dir().join(format!("ch-given-{}", ulid::Ulid::new()));
        let npx = format!(
            "npx() {{ echo \"$*\" >> '{}'; return {code}; }}; export -f npx\n",
            given.display()
        );
        let out = std::process::Command::new("bash")
            .args(["-c", &format!("{npx}{run}")])
            .output()
            .expect("bash runs");
        let said = std::fs::read_to_string(&given).unwrap_or_default();
        let _ = std::fs::remove_file(&given);
        (out.status.code(), said.trim().to_string())
    }

    /// A variable set only sometimes has no value to put in its place: the
    /// script runs whole and the shell sets it.
    #[test]
    fn a_variable_set_under_a_condition_is_the_shells() {
        let passed = "set +e\nnpx eslint .\nif [ $? -eq 0 ]; then ok=1; fi\nif [ \"$ok\" != 1 ]; then exit 1; fi";
        assert_eq!(ends(&one(passed), 1).0, Some(1));
        assert_eq!(ends(&one(passed), 0).0, Some(0));
        let failed = "npx eslint . || failed=1\nif [ \"$failed\" = 1 ]; then exit 1; fi";
        assert_eq!(ends(&one(failed), 1).0, Some(1));
        assert_eq!(ends(&one(failed), 0).0, Some(0));
        let flag = |test: &str| format!("if [ {test} ]; then X=\"--fix\"; fi\nnpx eslint . $X");
        assert_eq!(ends(&one(&flag("a = b")), 0).1, "eslint .");
        assert_eq!(ends(&one(&flag("a = a")), 0).1, "eslint . --fix");
        // One it always sets stays the shell's too, in a script that runs whole.
        let always = one(&format!(
            "X=src\n{}",
            passed.replace("eslint .", "eslint $X")
        ));
        assert!(always.contains("npx eslint $X"), "{always}");
        assert_eq!(ends(&always, 1), (Some(1), "eslint src".to_string()));
        // The workflow's own value stands until the script sets another.
        let env = "        env:\n          X: src\n";
        let sometimes = "if [ a = b ]; then X=tests; fi\nnpx eslint $X";
        assert_eq!(ends(&runs("", env, sometimes)[0], 0).1, "eslint src");
        // Set twice, in a loop, in a function, after `&&`, in a subshell.
        for run in [
            "X=a\nX=b\nnpx eslint $X",
            "for i in 1 2; do X=a$i; done\nnpx eslint $X",
            "[ -n \"$CI\" ] && X=a\nnpx eslint $X",
            "(X=a)\nnpx eslint $X",
        ] {
            let all = runs("", "", run);
            assert!(!all.iter().any(|c| c.starts_with("npx")), "{run}: {all:?}");
        }
        // A script the sandbox can't run whole: CI does it, and it is said.
        let deploy = "if [ -n \"$CI\" ]; then X=--fix; fi\n./setup.sh\nnpx eslint . $X";
        assert!(runs("", "", deploy).is_empty());
        assert_eq!(left_to_ci(&ci("", "", deploy)).len(), 1);
    }

    /// A value set on the line of a case pattern or of a function's start is
    /// one the script may change: the workflow's own isn't put in its place.
    #[test]
    fn a_value_set_beside_a_pattern_or_a_functions_start_is_seen() {
        let env = "        env:\n          ARGS: src\n";
        assert_eq!(runs("", env, "npx eslint $ARGS"), vec!["npx eslint src"]);
        for set in [
            "case \"$EVENT\" in\n  push) ARGS=\"--max-warnings 0\" ;;\nesac",
            "case \"$EVENT\" in\n  (a|push) ARGS=\"--max-warnings 0\" ;;\nesac",
            "case \"$EVENT\" in push) ARGS=\"--max-warnings 0\" ;; esac",
            "f() { ARGS=lib; }\nf",
            "f(){ ARGS=lib; }\nf",
            "function f { ARGS=lib; }\nf",
        ] {
            let all = runs("", env, &format!("{set}\nnpx eslint $ARGS"));
            assert!(
                !all.contains(&"npx eslint src".to_string()),
                "{set}: {all:?}"
            );
        }
        for (cmd, bare) in [
            ("push) ARGS=a", "ARGS=a"),
            ("\"a b\") ARGS=a", "ARGS=a"),
            ("(push) ARGS=a", "ARGS=a"),
            ("f() { ARGS=a", "{ ARGS=a"),
            ("(ARGS=a)", "(ARGS=a)"),
            ("ARGS=a)", "ARGS=a)"),
            ("ARGS=$(cat x) npm test", "ARGS=$(cat x) npm test"),
        ] {
            assert_eq!(opened(cmd), bare, "{cmd}");
        }
    }

    #[test]
    fn a_variable_has_its_value_from_where_it_is_set() {
        let env = "        env:\n          X: src\n";
        let all = runs("", env, "npx eslint $X\nX=tests\nnpx eslint $X --quiet");
        assert_eq!(all, vec!["npx eslint src &&\nnpx eslint tests --quiet"]);
        // One a step may not hand over isn't known to the next.
        for before in [
            "      - run: if [ -n \"$A\" ]; then echo \"F=--fix\" >> \"$GITHUB_ENV\"; fi\n",
            "      - run: echo \"F=-f\" >> \"$GITHUB_ENV\"\n      - run: if [ -n \"$A\" ]; then echo \"F=--fix\" >> \"$GITHUB_ENV\"; fi\n",
            "      - if: failure()\n        run: echo \"F=--fix\" >> \"$GITHUB_ENV\"\n",
        ] {
            assert!(runs(before, "", "npx eslint . $F").is_empty(), "{before}");
            assert_eq!(left_to_ci(&ci(before, "", "npx eslint . $F")).len(), 1);
        }
    }

    /// CI's runner always sets these: their default is never what CI uses.
    #[test]
    fn a_name_of_the_runner_has_no_default() {
        for run in [
            "npx eslint . --rule \"${GITHUB_BASE_REF:-main}\"",
            "npx eslint . --rule \"${RUNNER_OS-Linux}\"",
        ] {
            assert!(runs("", "", run).is_empty(), "{run}");
            assert_eq!(left_to_ci(&ci("", "", run)).len(), 1, "{run}");
        }
    }

    #[test]
    fn the_workspace_is_the_repositorys_folder() {
        assert_eq!(
            one("npx eslint \"$GITHUB_WORKSPACE/src\""),
            "npx eslint \"./src\""
        );
        let env = "        env:\n          OUT: ${{ github.workspace }}/reports\n        working-directory: apps/web\n";
        let all = runs("", env, "npx eslint . -o \"$OUT/r.json\"");
        assert_eq!(
            all,
            vec!["(cd 'apps/web' && npx eslint . -o \"../../reports/r.json\")"]
        );
        assert_eq!(report_dirs(&all[0]), vec!["reports"]);
        let at = "        working-directory: ${{ github.workspace }}/apps/web\n";
        assert_eq!(
            runs("", at, "npx eslint ."),
            vec!["(cd 'apps/web' && npx eslint .)"]
        );
    }

    #[test]
    fn a_report_goes_to_a_folder_the_script_made() {
        let cmd = one("OUT=reports\nmkdir -p $OUT\nnpx eslint . > \"$OUT/r.txt\"");
        assert_eq!(cmd, "npx eslint . > \"reports/r.txt\"");
        assert_eq!(report_dirs(&cmd), vec!["reports"]);
        assert_eq!(
            report_dirs("(cd 'apps/web' && npx eslint . --output-file=out/lint/r.json)"),
            vec!["apps/web/out/lint"]
        );
        assert!(report_dirs("npx eslint . -o r.json > ../../../x/y 2>&1").is_empty());
    }

    /// Its failure is dropped, and a later line decides from its output.
    #[test]
    fn a_check_read_from_its_output_is_never_dropped() {
        let read = "npx eslint . > /tmp/ch-read/out.txt || true\ngrep -q error /tmp/ch-read/out.txt && exit 1\nexit 0";
        assert!(one(read).starts_with("bash -e -c '"), "{}", one(read));
        for run in [
            "npx eslint . -f json -o r.json || true\nnode ci/count.js r.json",
            "out=$(npx eslint . || true)\n./ci/judge.sh \"$out\"",
        ] {
            assert!(runs("", "", run).is_empty(), "{run}");
            assert_eq!(left_to_ci(&ci("", "", run)).len(), 1, "{run}");
        }
        // Only shown: thrown away as before.
        assert!(ci("", "", "npx eslint . > out.txt || true\ncat out.txt").is_empty());
    }

    #[test]
    fn another_shell_and_text_from_the_script_are_left_to_ci() {
        for (extra, run) in [
            ("        shell: pwsh\n", "npx eslint ."),
            ("        shell: python\n", "npx eslint ."),
            ("", "npx eslint --stdin <<EOF\nlet a = 1\nEOF"),
        ] {
            assert!(runs("", extra, run).is_empty(), "{run}");
            assert_eq!(left_to_ci(&ci("", extra, run)).len(), 1, "{run}");
        }
        let exact = "        shell: bash --noprofile --norc -eo pipefail {0}\n";
        assert_eq!(runs("", exact, "npx eslint ."), vec!["npx eslint ."]);
        // A shell that goes on after a failure: the script decides.
        let on = runs("", "        shell: bash {0}\n", "npx eslint .\necho done");
        assert_eq!(ends(&on[0], 1).0, Some(0));
    }

    #[test]
    fn a_command_left_in_the_background_ends_there() {
        let both = runs("", "", "npx prettier --check . & npx eslint . 2>&1 &\nwait");
        assert_eq!(both, vec!["npx prettier --check .", "npx eslint . 2>&1"]);
    }

    /// `$( … )` runs here only when it changes nothing.
    #[test]
    fn a_program_inside_a_command_only_prints() {
        for inside in [
            "nproc",
            "npm root",
            "npm pkg get name",
            "node -p \"require('./package.json').version\"",
            "find src -name '*.js' | sort",
            "sed -n 1p .nvmrc 2>/dev/null",
            "go env GOPATH",
        ] {
            assert!(split(inside).iter().all(|p| harmless(&p.cmd)), "{inside}");
        }
        for inside in [
            "npm run build",
            "npm install",
            "npm exec thing",
            "node scripts/write.js",
            "node -p \"require('./write.js')\"",
            "node -e 'require(\"fs\").rmSync(\"src\")'",
            "find . -name '*.js' -delete",
            "find . -exec rm {} +",
            "sed -i s/a/b/ src/a.js",
            "echo x > src/a.js",
            "go env -w A=b",
            "curl example.com",
        ] {
            assert!(!split(inside).iter().all(|p| harmless(&p.cmd)), "{inside}");
            assert!(
                runs("", "", &format!("npx eslint . --x \"$({inside})\"")).is_empty(),
                "{inside}"
            );
        }
    }

    #[test]
    fn a_backslash_inside_quotes_stands_for_itself() {
        assert_eq!(unquoted(r#""a\.b\"c\\d""#), r#"a\.b"c\d"#);
        assert_eq!(unquoted(r"a\.b"), "a.b");
        assert_eq!(unquoted(r"'a\.b'"), r"a\.b");
        assert_eq!(
            one("P=\"src\\.js\"\nnpx eslint . --ignore-pattern \"$P\""),
            "npx eslint . --ignore-pattern \"src\\\\.js\""
        );
    }

    #[test]
    fn a_script_that_checks_two_things_runs_once() {
        let both = "npx prettier --check . || bad=$?\nnpx eslint . || bad=$?\nexit ${bad:-0}";
        let steps = mirrored_steps(&ci("", "", both));
        assert_eq!(steps.len(), 1, "{steps:?}");
        assert_eq!(steps[0].kinds, vec![CheckKind::Format, CheckKind::Lint]);
    }

    /// Text that is no command is never read as one, and an open quote ends
    /// with its line.
    #[test]
    fn quotes_comments_and_here_documents_are_read_as_the_shell_does() {
        assert_eq!(one("# don't\nnpx eslint . # it's slow"), "npx eslint .");
        assert_eq!(
            one("cat <<EOF\nnpx eslint $X\nEOF\nnpx eslint ."),
            "npx eslint ."
        );
        assert_eq!(one("echo it's\nnpx eslint ."), "npx eslint .");
        assert_eq!(
            one("npx eslint . --rule 'semi: 2; x'"),
            "npx eslint . --rule 'semi: 2; x'"
        );
        assert_eq!(
            one("test -z \"$(gofmt -l . | head)\""),
            "test -z \"$(gofmt -l . | head)\""
        );
        assert_eq!(
            shown("xargs -0 -r npx prettier --check $X"),
            "npx prettier --check"
        );
    }
}
