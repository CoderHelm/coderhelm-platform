//! A run's work in plain words, for the runner's own screens: a plan task by
//! what it does instead of its path, a command by what it looks at instead
//! of its flags.
//!
//! Only what is certain is said. A command with one part this doesn't know
//! (a substitution, a file written, a program it never heard of) has no
//! words, and the screens show the command itself.

/// A plan task as a line reads: what it does, and the file it is in.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Title {
    pub what: String,
    /// The file's name, empty when the task names none.
    pub file: String,
    /// The whole path.
    pub path: String,
}

/// A path's last part.
fn base(p: &str) -> &str {
    p.trim_end_matches('/').rsplit('/').next().unwrap_or(p)
}

fn upper_first(s: &str) -> String {
    let mut c = s.chars();
    let first: String = s.chars().take_while(|c| !c.is_whitespace()).collect();
    match c.next() {
        // A word takes a capital, a name ("useCart", "npm:x") stays as it is.
        Some(a)
            if first
                .trim_end_matches([',', ':'])
                .chars()
                .all(|c| c.is_lowercase()) =>
        {
            a.to_uppercase().chain(c).collect()
        }
        _ => s.to_string(),
    }
}

/// `s` up to the end of its first sentence, without the full stop.
fn sentence(s: &str) -> &str {
    let mut round = 0i32;
    for (i, c) in s.char_indices() {
        let next = &s[i + c.len_utf8()..];
        match c {
            '(' => round += 1,
            ')' => round -= 1,
            '\n' => return s[..i].trim_end(),
            '.' | ';' if round <= 0 && (next.is_empty() || next.starts_with([' ', '\n'])) => {
                // "e.g. this" goes on.
                let word = s[..i].rsplit(' ').next().unwrap_or("");
                if c == ';' || !matches!(word, "e.g" | "i.e" | "etc" | "vs") {
                    return s[..i].trim_end();
                }
            }
            _ => {}
        }
    }
    s.trim_end()
}

/// `s` without what stands in round brackets, when that leaves something.
fn no_asides(s: &str) -> String {
    let mut out = String::new();
    let mut depth = 0usize;
    let all: Vec<char> = s.chars().collect();
    for (i, c) in all.iter().enumerate() {
        match c {
            // "call()" and "useCart(id)" are names, " (like this)" is an aside.
            '(' if depth > 0 || i == 0 || all[i - 1] == ' ' => depth += 1,
            ')' if depth > 0 => depth -= 1,
            _ if depth == 0 => out.push(*c),
            _ => {}
        }
    }
    let out = out.split_whitespace().collect::<Vec<_>>().join(" ");
    let out = out.replace(" ,", ",").replace(" .", ".");
    if depth > 0 || out.split(' ').count() < 3 {
        s.to_string()
    } else {
        out
    }
}

/// The longest a title is before its asides go.
const LONG: usize = 48;

/// A plan task's text as a title. A plan writes "path: [modify] what it
/// does, in a sentence or three".
pub fn title(raw: &str) -> Title {
    let raw = raw.trim();
    let split = raw.split_once(": ").filter(|(p, _)| {
        !p.is_empty() && !p.contains(' ') && (p.contains('/') || base(p).contains('.'))
    });
    let (path, rest) = match split {
        Some((p, r)) => (p.trim_matches('`'), r.trim()),
        None => ("", raw),
    };
    let mut kind = "";
    let mut rest = rest;
    if let Some((k, r)) = rest.strip_prefix('[').and_then(|r| r.split_once(']')) {
        if !k.is_empty() && k.chars().all(|c| c.is_ascii_lowercase()) {
            (kind, rest) = (k, r.trim());
        }
    }
    let clean = rest.replace("**", "").replace('`', "");
    let mut what = sentence(clean.trim()).to_string();
    if what.chars().count() > LONG {
        what = no_asides(&what);
    }
    if what.is_empty() {
        // The plan only says which file, and what becomes of it.
        let of = if path.is_empty() { raw } else { base(path) };
        what = match kind {
            "create" | "add" => format!("Add {of}"),
            "delete" | "remove" => format!("Remove {of}"),
            _ if path.is_empty() => raw.to_string(),
            _ => format!("Change {of}"),
        };
        return Title {
            what,
            file: String::new(),
            path: path.to_string(),
        };
    }
    Title {
        what: upper_first(&what),
        file: base(path).to_string(),
        path: path.to_string(),
    }
}

/// The titles of a whole plan: two files with one name say their folder too.
pub fn titles<'a>(raw: impl Iterator<Item = &'a str>) -> Vec<Title> {
    let mut all: Vec<Title> = raw.map(title).collect();
    let was = all.clone();
    for t in &mut all {
        let twin = was.iter().any(|o| o.file == t.file && o.path != t.path);
        if twin && !t.file.is_empty() {
            let mut parts: Vec<&str> = t.path.rsplit('/').take(2).collect();
            parts.reverse();
            t.file = parts.join("/");
        }
    }
    all
}

/// A command in words.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Words {
    /// "Read main.tf, lines 10 to 20".
    pub does: String,
    /// The same while it goes on: "Reading main.tf, lines 10 to 20".
    pub doing: String,
}

/// One part of a command: what it does (as "Read" and "Reading") and to
/// what.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Part {
    verb: &'static str,
    on: String,
}

fn part(verb: &'static str, on: impl Into<String>) -> Option<Part> {
    Some(Part {
        verb,
        on: on.into(),
    })
}

/// "Look at" as "Looking at".
fn going(verb: &str) -> String {
    let (first, rest) = verb.split_once(' ').map_or((verb, ""), |(a, b)| (a, b));
    let ing = match first {
        "Run" => "Running".to_string(),
        "Get" => "Getting".into(),
        "Set" => "Setting".into(),
        "See" => "Seeing".into(),
        "Format" => "Formatting".into(),
        f if f.ends_with('e') => format!("{}ing", &f[..f.len() - 1]),
        f => format!("{f}ing"),
    };
    if rest.is_empty() {
        ing
    } else {
        format!("{ing} {rest}")
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum Token {
    Word(String),
    Pipe,
    /// `&&`, `;` or a new line.
    Then,
}

/// A command's words, or None when the shell would do more with it than run
/// programs with these words.
fn tokens(cmd: &str) -> Option<Vec<Token>> {
    let mut out = Vec::new();
    let mut word: Option<String> = None;
    let mut c = cmd.trim().chars().peekable();
    let end = |word: &mut Option<String>, out: &mut Vec<Token>| {
        if let Some(w) = word.take() {
            out.push(Token::Word(w));
        }
    };
    while let Some(ch) = c.next() {
        match ch {
            '\'' => {
                let w = word.get_or_insert_with(String::new);
                loop {
                    match c.next()? {
                        '\'' => break,
                        x => w.push(x),
                    }
                }
            }
            '"' => {
                let w = word.get_or_insert_with(String::new);
                loop {
                    match c.next()? {
                        '"' => break,
                        '`' | '$' => return None,
                        '\\' => match c.next()? {
                            x @ ('"' | '\\' | '$' | '`') => w.push(x),
                            '\n' => {}
                            x => {
                                w.push('\\');
                                w.push(x);
                            }
                        },
                        x => w.push(x),
                    }
                }
            }
            '\\' => match c.next()? {
                '\n' => {}
                x => word.get_or_insert_with(String::new).push(x),
            },
            '`' | '$' | '(' | ')' | '{' | '}' | '<' => return None,
            '#' if word.is_none() => {
                // A remark, up to the end of its line.
                while c.peek().is_some_and(|x| *x != '\n') {
                    c.next();
                }
            }
            '>' => {
                // Only what throws output away or joins it changes nothing.
                let from = word.take();
                if !from.as_deref().is_none_or(|w| w == "1" || w == "2") {
                    return None;
                }
                let rest: String = c.clone().collect();
                let to = rest.trim_start_matches('>').trim_start();
                let left = ["/dev/null", "&1", "&2"]
                    .iter()
                    .find_map(|t| to.strip_prefix(t))
                    .filter(|l| l.is_empty() || l.starts_with([' ', ';', '|', '&', '\n']))?;
                let read = rest.chars().count() - left.chars().count();
                c.nth(read - 1);
            }
            '&' => {
                end(&mut word, &mut out);
                match c.peek() {
                    Some('&') => {
                        c.next();
                        out.push(Token::Then);
                    }
                    // `&>/dev/null`
                    Some('>') => {}
                    _ => return None,
                }
            }
            '|' => {
                end(&mut word, &mut out);
                if c.peek() == Some(&'|') {
                    c.next();
                    // What comes after may not run. Only "or never mind"
                    // changes nothing.
                    let rest: String = c.clone().collect();
                    let next = rest.trim_start();
                    let word = next.split([' ', ';', '\n']).next().unwrap_or("");
                    if !matches!(word, "true" | "echo" | ":") {
                        return None;
                    }
                    out.push(Token::Then);
                } else {
                    out.push(Token::Pipe);
                }
            }
            ';' | '\n' => {
                end(&mut word, &mut out);
                out.push(Token::Then);
            }
            x if x.is_whitespace() => end(&mut word, &mut out),
            x => word.get_or_insert_with(String::new).push(x),
        }
    }
    end(&mut word, &mut out);
    Some(out)
}

/// Names in a line: "a, b and 2 more".
fn listed(names: &[String]) -> String {
    match names {
        [] => String::new(),
        [a] => a.clone(),
        [a, b] => format!("{a} and {b}"),
        [a, b, rest @ ..] => format!("{a}, {b} and {} more", rest.len()),
    }
}

/// A path as a person names it: a run's own copy isn't part of it.
pub fn short_path(p: &str) -> String {
    let p = p.strip_prefix("./").unwrap_or(p);
    if let Some((_, r)) = p.split_once("/.coderhelm/work/") {
        return match r.split_once('/') {
            Some((_, r)) if !r.is_empty() => r.to_string(),
            _ => "the run's copy".into(),
        };
    }
    match p {
        "" | "." => "this folder".into(),
        p => p.to_string(),
    }
}

fn paths(p: &[&str]) -> String {
    listed(&p.iter().map(|p| short_path(p)).collect::<Vec<_>>())
}

/// The words that are no option, given the options that take a value.
fn plain_args<'a>(args: &'a [&'a str], valued: &[&str]) -> Vec<&'a str> {
    let mut out = Vec::new();
    let mut it = args.iter();
    let mut only = false;
    while let Some(a) = it.next() {
        if only {
            out.push(*a);
        } else if *a == "--" {
            only = true;
        } else if valued.contains(a) {
            it.next();
        } else if !a.starts_with('-') || *a == "-" {
            out.push(*a);
        }
    }
    out
}

/// What a search looks for: "a|b" as "a or b" where each is only a word.
fn sought(pattern: &str) -> String {
    let parts: Vec<&str> = if pattern.contains("\\|") {
        pattern.split("\\|").collect()
    } else {
        pattern.split('|').collect()
    };
    let word = |p: &&str| {
        !p.is_empty() && !p.contains(['\\', '[', ']', '(', ')', '*', '+', '?', '^', '$', '{'])
    };
    match parts.as_slice() {
        [_, ..] if !parts.iter().all(word) => pattern.to_string(),
        [first @ .., last] if !first.is_empty() && parts.len() <= 4 => {
            format!("{} or {last}", first.join(", "))
        }
        [a, b, rest @ ..] if !rest.is_empty() => format!("{a}, {b} or {} more", rest.len()),
        _ => pattern.to_string(),
    }
}

/// The lines `sed -n` prints: "10,20p" as "lines 10 to 20". None when the
/// script does anything but print.
fn printed(script: &str) -> Option<String> {
    let s = script.trim();
    let one = s.strip_suffix('p').unwrap_or("");
    let digits = |x: &str| !x.is_empty() && x.chars().all(|c| c.is_ascii_digit());
    if digits(one) {
        return Some(format!(", line {one}"));
    }
    if let Some((a, b)) = one.split_once(',') {
        if digits(a) && digits(b) {
            return Some(format!(", lines {a} to {b}"));
        }
        if digits(a) && b == "$" {
            return Some(format!(", from line {a}"));
        }
    }
    let simple = |c: char| c.is_ascii_digit() || matches!(c, ',' | ';' | 'p' | '$' | ' ');
    (s.ends_with('p') && s.chars().all(simple)).then(String::new)
}

/// What one program with its words does, when that is certain.
fn one(words: &[&str]) -> Option<Option<Part>> {
    // "NAME=value program ..." sets something for it.
    let set = |w: &&str| {
        w.split_once('=').is_some_and(|(n, _)| {
            !n.is_empty() && n.chars().all(|c| c.is_ascii_alphanumeric() || c == '_')
        })
    };
    let from = words.iter().position(|w| !set(w)).unwrap_or(words.len());
    let (name, args) = match &words[from..] {
        [] => return Some(None),
        [n, a @ ..] => (base(n), a),
    };
    let has = |f: &str| args.contains(&f);
    let first = args.first().copied().unwrap_or("");
    let said = match name {
        // They say or set something, and look at nothing.
        "cd" | "echo" | "printf" | "true" | ":" | "export" | "set" | "pwd" | "sleep" => {
            return Some(None)
        }
        "cat" | "bat" | "less" | "more" | "nl" => {
            let f = plain_args(args, &[]);
            (!f.is_empty()).then(|| part("Read", paths(&f)))?
        }
        "head" | "tail" => {
            let f = plain_args(args, &["-n", "-c"]);
            (!f.is_empty()).then(|| part("Read", paths(&f)))?
        }
        "sed" if first == "-n" => {
            let lines = printed(args.get(1)?)?;
            let f = &args[2..];
            (!f.is_empty() && !f.iter().any(|a| a.starts_with('-')))
                .then(|| part("Read", format!("{}{lines}", paths(f))))?
        }
        "grep" | "egrep" | "fgrep" | "rg" | "ag" => search(args),
        "ls" | "tree" => {
            let f = plain_args(args, &["-L", "-I"]);
            part(
                "List",
                if f.is_empty() {
                    paths(&["."])
                } else {
                    paths(&f)
                },
            )
        }
        "find" => find(args),
        "wc" => {
            let f = plain_args(args, &[]);
            (!f.is_empty()).then(|| part("Count the lines of", paths(&f)))?
        }
        "git" => git(args),
        "terraform" | "tofu" => {
            let a = plain_args(args, &[]);
            match a.first().copied()? {
                "test" => part("Run", "the Terraform tests"),
                "validate" => part("Check", "the Terraform files"),
                "plan" => part("Work out", "what Terraform would change"),
                "init" if has("-backend=false") => part("Get", "what Terraform needs"),
                "fmt" if has("-check") => part("Check", "the formatting"),
                "fmt" => part("Format", "the Terraform files"),
                _ => None,
            }
        }
        "gh" => match args {
            ["pr", "view" | "diff" | "checks", n, ..] if n.chars().all(|c| c.is_ascii_digit()) => {
                part("Look at", format!("pull request #{n}"))
            }
            _ => None,
        },
        "cargo" => match first {
            "test" | "nextest" => part("Run", "the tests"),
            "check" | "build" => part("Build", "the project"),
            "clippy" if !has("--fix") => part("Check", "the code with the linter"),
            "fmt" if has("--check") => part("Check", "the formatting"),
            "fmt" => part("Format", "the code"),
            _ => None,
        },
        "go" => match first {
            "test" => part("Run", tests_in(&args[1..])),
            "build" => part("Build", "the project"),
            "vet" => part("Check", "the code with the linter"),
            _ => None,
        },
        "python" | "python3" if args.starts_with(&["-m", "pytest"]) => {
            part("Run", tests_in(&args[2..]))
        }
        "npx" | "bunx" => tool(first, args.get(1..).unwrap_or_default()),
        "npm" | "pnpm" | "yarn" | "bun" => {
            let (script, rest) = match args {
                ["run" | "run-script" | "exec", s, r @ ..] => (*s, r),
                [s, r @ ..] => (*s, r),
                [] => return None,
            };
            let known = |s: &str| s.split([':', '-']).next().unwrap_or("").to_string();
            match (script, known(script).as_str()) {
                ("install" | "ci" | "i", _) if plain_args(rest, &[]).is_empty() => {
                    part("Install", "the packages")
                }
                ("typecheck" | "types" | "tsc", _) | ("type-check" | "check-types", _) => {
                    part("Check", "the types")
                }
                (_, "test" | "tests") => part("Run", tests_in(rest)),
                (_, "lint") if !script.contains("fix") => part("Check", "the code with the linter"),
                ("build", _) => part("Build", "the project"),
                (s, _) => tool(s, rest),
            }
        }
        "make" | "just" | "task" => match first {
            "test" | "tests" => part("Run", "the tests"),
            "lint" => part("Check", "the code with the linter"),
            "build" => part("Build", "the project"),
            _ => None,
        },
        n => tool(n, args),
    };
    said.map(Some)
}

/// "the tests", or those of the files named.
fn tests_in(args: &[&str]) -> String {
    let files: Vec<&str> = plain_args(args, &["-t", "-k", "--config", "-c", "-run", "--project"])
        .into_iter()
        .chain(args.iter().skip_while(|a| **a != "--").skip(1).copied())
        .filter(|a| {
            let f = base(a);
            !a.starts_with('-') && f.contains('.') && !f.starts_with('.') && !a.contains("...")
        })
        .collect();
    let mut names: Vec<String> = Vec::new();
    for f in files {
        let n = base(f).to_string();
        if !names.contains(&n) {
            names.push(n);
        }
    }
    if names.is_empty() {
        "the tests".into()
    } else {
        format!("the tests in {}", listed(&names))
    }
}

/// A checker or a test program by its own name.
fn tool(name: &str, args: &[&str]) -> Option<Part> {
    let has = |f: &str| args.contains(&f);
    match name {
        "vitest" | "jest" | "pytest" | "rspec" | "mocha" | "phpunit" | "tox" => {
            part("Run", tests_in(args))
        }
        "playwright" if args.first() == Some(&"test") => part("Run", "the browser tests"),
        "tsc" if has("--noEmit") || has("-noEmit") => part("Check", "the types"),
        "mypy" | "pyright" => part("Check", "the types"),
        "eslint" | "flake8" | "golangci-lint" | "rubocop" | "shellcheck" if !has("--fix") => {
            part("Check", "the code with the linter")
        }
        "ruff" if args.first() == Some(&"check") && !has("--fix") => {
            part("Check", "the code with the linter")
        }
        "prettier" if has("--check") || has("-c") => part("Check", "the formatting"),
        "prettier" if has("--write") || has("-w") => part("Format", "the code"),
        _ => None,
    }
}

fn search(args: &[&str]) -> Option<Part> {
    const VALUED: [&str; 13] = [
        "-e",
        "-A",
        "-B",
        "-C",
        "-m",
        "-g",
        "-t",
        "--type",
        "--glob",
        "--include",
        "--exclude",
        "--exclude-dir",
        "--max-count",
    ];
    // The lines without a word, or words from a file, are another question.
    if args
        .iter()
        .any(|a| matches!(*a, "-f" | "--file" | "-v" | "--replace"))
    {
        return None;
    }
    let mut plain = plain_args(args, &VALUED);
    let given: Vec<&str> = args
        .windows(2)
        .filter(|w| w[0] == "-e")
        .map(|w| w[1])
        .collect();
    let pattern = match given.as_slice() {
        [] if plain.is_empty() => return None,
        [] => plain.remove(0).to_string(),
        all => all.join("|"),
    };
    let what = sought(&pattern);
    part(
        "Search",
        if plain.is_empty() || plain == ["."] {
            what
        } else {
            format!("{what} in {}", paths(&plain))
        },
    )
}

fn find(args: &[&str]) -> Option<Part> {
    let acts = [
        "-exec", "-execdir", "-ok", "-okdir", "-delete", "-fprint", "-fprintf", "-fls",
    ];
    if args.iter().any(|a| acts.contains(a)) {
        return None;
    }
    let from: Vec<&str> = args
        .iter()
        .take_while(|a| !a.starts_with(['-', '!']))
        .copied()
        .collect();
    let names: Vec<String> = args
        .windows(2)
        .filter(|w| matches!(w[0], "-name" | "-iname" | "-path"))
        .map(|w| w[1].to_string())
        .collect();
    let at = if from.is_empty() || from == ["."] {
        String::new()
    } else {
        format!(" in {}", paths(&from))
    };
    match names.len() {
        // "not this name" can't be told from "this name" at a glance.
        _ if args.iter().any(|a| matches!(*a, "!" | "-not")) => {
            part("Look for", format!("files{at}"))
        }
        0 => part("Look for", format!("files{at}")),
        _ => part("Find", format!("{}{at}", listed(&names))),
    }
}

fn git(args: &[&str]) -> Option<Part> {
    // What stands before the command: where, and how it prints.
    let mut a = args;
    loop {
        match a {
            ["-C" | "-c", _, r @ ..] => a = r,
            [f, r @ ..] if f.starts_with('-') => a = r,
            _ => break,
        }
    }
    let (cmd, a) = (a.first().copied()?, &a[1..]);
    let after: Vec<&str> = a
        .iter()
        .skip_while(|x| **x != "--")
        .skip(1)
        .copied()
        .collect();
    let of = |what: &str| {
        if after.is_empty() {
            what.to_string()
        } else {
            format!("{what} of {}", paths(&after))
        }
    };
    let refs: Vec<&str> = a
        .iter()
        .take_while(|x| **x != "--")
        .filter(|x| !x.starts_with('-'))
        .copied()
        .collect();
    let commit = |r: &str| r.len() >= 6 && r.chars().all(|c| c.is_ascii_hexdigit());
    match cmd {
        "log" | "shortlog" => part("Look at", of("the git history")),
        "status" => part("See", "which files changed"),
        "diff" => part("Look at", of("the changes")),
        "blame" => part("See", format!("who last changed {}", paths(refs.get(..1)?))),
        "show" => match refs.as_slice() {
            [] => part("Look at", "the last commit"),
            [r, ..] if r.contains(':') => {
                let (at, file) = r.split_once(':')?;
                part("Read", format!("{} at {at}", short_path(file)))
            }
            [r] if commit(r) => part("Look at", format!("commit {}", &r[..r.len().min(8)])),
            [r] => part("Look at", format!("the last commit of {r}")),
            _ => None,
        },
        "grep" => search(a),
        "ls-files" => part("List", "the files git keeps"),
        "branch" if refs.is_empty() && !a.iter().any(|x| x.starts_with("-u")) => {
            part("List", "the branches")
        }
        _ => None,
    }
}

/// What a filter at the end of a pipe may be: it only picks from what came.
fn filters(words: &[&str]) -> bool {
    let Some((name, args)) = words.split_first() else {
        return false;
    };
    match base(name) {
        // These can write a file named after their options.
        "sort" => !args.iter().any(|a| a.starts_with("-o")),
        "uniq" => args.iter().all(|a| a.starts_with('-')),
        "head" | "tail" | "wc" | "cut" | "tr" | "cat" | "jq" | "column" | "grep" | "egrep"
        | "rg" | "nl" | "less" => true,
        "sed" => args.first() == Some(&"-n") && args.get(1).is_some_and(|s| printed(s).is_some()),
        _ => false,
    }
}

/// The most different things a line tells of.
const TELLS: usize = 3;

/// What a command does in words; None when any of it isn't certain.
pub fn command(cmd: &str) -> Option<Words> {
    let all = tokens(cmd)?;
    let mut parts: Vec<Part> = Vec::new();
    for step in all.split(|t| *t == Token::Then) {
        let mut stages = step.split(|t| *t == Token::Pipe).map(|s| {
            s.iter()
                .filter_map(|t| match t {
                    Token::Word(w) => Some(w.as_str()),
                    _ => None,
                })
                .collect::<Vec<&str>>()
        });
        let first = stages.next().unwrap_or_default();
        if first.is_empty() {
            continue;
        }
        if !stages.all(|s| filters(&s)) {
            return None;
        }
        if let Some(p) = one(&first)? {
            // The same once more ("lines 1 to 5", "lines 9 to 12").
            if !parts.contains(&p) {
                parts.push(p);
            }
        }
    }
    let mut groups: Vec<(&'static str, Vec<String>)> = Vec::new();
    for p in parts {
        match groups.last_mut() {
            Some((v, on)) if *v == p.verb => on.push(p.on),
            _ => groups.push((p.verb, vec![p.on])),
        }
    }
    if groups.is_empty() || groups.len() > TELLS {
        return None;
    }
    let tell = |ing: bool| {
        let mut out = String::new();
        for (i, (verb, on)) in groups.iter().enumerate() {
            let v = if ing { going(verb) } else { verb.to_string() };
            if i == 0 {
                out.push_str(&v);
            } else {
                out.push_str(", then ");
                out.push_str(&v.to_lowercase());
            }
            out.push(' ');
            out.push_str(&listed(on));
        }
        out
    };
    Some(Words {
        does: tell(false),
        doing: tell(true),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn t(raw: &str) -> (String, String) {
        let t = title(raw);
        (t.what, t.file)
    }
    fn pair(a: &str, b: &str) -> (String, String) {
        (a.into(), b.into())
    }

    #[test]
    fn a_task_reads_as_what_it_does_then_its_file() {
        assert_eq!(
            t("src/cart/saved.ts: [modify] Keep the `saved` lines after sign in. Read them from the store first; never drop one."),
            pair("Keep the saved lines after sign in", "saved.ts")
        );
        assert_eq!(
            t("src/cart/SavedItems.test.tsx: [create] Cover an empty list, one line (with and without a picture, sold out) and many"),
            pair("Cover an empty list, one line and many", "SavedItems.test.tsx")
        );
        assert_eq!(
            t("apps/shop/AddressList.tsx: [modify] dedupe by postcode"),
            pair("Dedupe by postcode", "AddressList.tsx")
        );
        // A name keeps its letters, brackets that belong to it stay.
        assert_eq!(
            t("src/cart.ts: [modify] useCart() returns the saved lines too, in the order they were added there"),
            pair(
                "useCart() returns the saved lines too, in the order they were added there",
                "cart.ts"
            )
        );
        // Only the file is known.
        assert_eq!(t("src/a/old.ts: [delete]"), pair("Remove old.ts", ""));
        assert_eq!(t("src/a/new.ts: [create] "), pair("Add new.ts", ""));
        // Written by hand: as it is.
        assert_eq!(
            t("Show saved items under the cart"),
            pair("Show saved items under the cart", "")
        );
        assert_eq!(
            t("Say when: a saved item is sold out"),
            pair("Say when: a saved item is sold out", "")
        );
        assert_eq!(
            t("Use a shorter name, e.g. the label. Then the rest."),
            pair("Use a shorter name, e.g. the label", "")
        );
        assert_eq!(t(""), pair("", ""));
        assert_eq!(t("配送日を表示する"), pair("配送日を表示する", ""));
    }

    #[test]
    fn two_files_with_one_name_say_their_folder() {
        let all = titles(
            [
                "src/cart/index.ts: [modify] Export the list",
                "src/ui/index.ts: [modify] Export the button",
                "src/ui/index.ts: [modify] Export the label",
                "src/ui/list.ts: [modify] Sort it",
            ]
            .into_iter(),
        );
        let files: Vec<&str> = all.iter().map(|t| t.file.as_str()).collect();
        assert_eq!(
            files,
            ["cart/index.ts", "ui/index.ts", "ui/index.ts", "list.ts"]
        );
    }

    #[test]
    fn a_command_says_what_it_does_where_that_is_certain() {
        for (cmd, does) in [
            (
                "sed -n 1225,1480p modules/shop/main.tf",
                "Read modules/shop/main.tf, lines 1225 to 1480",
            ),
            ("sed -n '10,20p;40p' a.ts", "Read a.ts"),
            ("cat src/a.ts | head -40", "Read src/a.ts"),
            ("cat a.ts b.ts c.ts d.ts", "Read a.ts, b.ts and 2 more"),
            (
                r#"grep -rn "saved list\|useSaved\|SavedItems" .github README.md docs AGENTS.md 2>/dev/null | head -20"#,
                "Search saved list, useSaved or SavedItems in .github, README.md and 2 more",
            ),
            (
                "rg -n 'use(Cart|Saved)' src",
                "Search use(Cart|Saved) in src",
            ),
            (
                "git log --oneline --grep \"#32\"",
                "Look at the git history",
            ),
            (
                "git log -5 -- src/cart.ts",
                "Look at the git history of src/cart.ts",
            ),
            (
                "git -C web status --short && git diff --stat",
                "See which files changed, then look at the changes",
            ),
            ("git show abc1234def", "Look at commit abc1234d"),
            ("git show main:src/cart.ts", "Read src/cart.ts at main"),
            (
                "npm test -- src/cart/saved.test.ts",
                "Run the tests in saved.test.ts",
            ),
            ("CI=1 npx vitest run", "Run the tests"),
            (
                "cd web && npm ci && npm run typecheck",
                "Install the packages, then check the types",
            ),
            (
                "cargo clippy --all-targets -- -D warnings",
                "Check the code with the linter",
            ),
            (
                "terraform -chdir=modules/shop test",
                "Run the Terraform tests",
            ),
            ("ls -la src", "List src"),
            ("find src -name '*.test.ts'", "Find *.test.ts in src"),
            ("wc -l src/a.ts", "Count the lines of src/a.ts"),
            (
                "echo '--- a'; sed -n 1,5p a.ts; echo; sed -n 9p b.ts",
                "Read a.ts, lines 1 to 5 and b.ts, line 9",
            ),
            ("test_it || true; ls", ""),
            ("ls src || true", "List src"),
            (
                "cat ~/.coderhelm/work/01AB/shop/AGENTS.md",
                "Read shop/AGENTS.md",
            ),
        ] {
            let got = command(cmd).map(|w| w.does).unwrap_or_default();
            assert_eq!(got, does, "{cmd}");
        }
        assert_eq!(command("npm test").unwrap().doing, "Running the tests");
        assert_eq!(
            command("git status; git diff").unwrap().doing,
            "Seeing which files changed, then looking at the changes"
        );
        assert_eq!(command("cat a.ts").unwrap().doing, "Reading a.ts");
    }

    #[test]
    fn a_command_that_could_do_more_stays_a_command() {
        for cmd in [
            "",
            "check 99",
            "cat a.ts > b.ts",
            "cat a.ts >> b.ts",
            "cat $(which node)",
            "cat `which node`",
            "cat $FILE",
            "cat <<EOF\nx\nEOF",
            "sed -i s/a/b/ a.ts",
            "sed -n '1w out' a.ts",
            "sed -n 1,5p",
            "find . -name '*.log' -delete",
            "find . -name '*.log' -exec rm {} \\;",
            "grep -l x src | xargs rm",
            "cat a.ts | tee b.ts",
            "git commit -m x",
            "git checkout main",
            "git branch -D old main",
            "git status && rm -rf build",
            "ls; node script.js",
            "npm run deploy",
            "npm install left-pad",
            "eslint --fix src",
            "curl https://shop.example",
            "cat jest.config.js | node",
            "ls & rm x",
            "false || rm x",
            "cat 'open",
        ] {
            assert_eq!(command(cmd), None, "{cmd}");
        }
    }

    /// Whatever stands there, it answers.
    #[test]
    fn odd_text_is_no_trouble() {
        for s in [
            "'",
            "\"",
            "\\",
            ">",
            "2>",
            "2>&",
            "|",
            "||",
            "&&",
            "a: [",
            "a/b: [x",
            "a/b: ]",
            ": ",
            "(",
            ")(",
            "git",
            "git -C",
            "sed -n",
            "grep -e",
            "npm run",
            "npx",
            "a.b: (x) (y",
            "🧺: 籠",
            "ls >/dev/null 2>&1",
        ] {
            let _ = (title(s), command(s));
        }
    }
}
