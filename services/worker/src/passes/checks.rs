//! The checks a repository's CI gates a pull request on, and running them in
//! the sandbox one step at a time. A team rule said "run lint, type-check and
//! the tests before pushing", the sandbox ran only the type-check and the
//! touched tests, and the PR opened with a warning that lint never ran, which
//! CI then passed. So the sandbox runs CI's own lint command too, each check as
//! its own step so one failing never hides another's result, and the run
//! records which kinds of check ran and what CI will still run on the PR.
//!
//! What CI runs is read for any stack, not only JavaScript: a Terraform
//! repository's PR workflows ran `terraform fmt -recursive -check` and
//! `terraform plan`, the reading only knew npm-style commands, so CI looked
//! like it checked nothing and the PR told a person to run both by hand. Each
//! `run:` command of a workflow a pull request triggers is matched against
//! [`TOOLS`], a table of known check tools across stacks, and kept with its
//! exact text so the judge and the PR name the command CI runs.

use serde_yaml::Value;

use super::ci_shell;

/// A kind of check a repository's CI runs on a pull request.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, serde::Serialize, serde::Deserialize,
)]
pub enum CheckKind {
    /// A type-check, or a validation of the same role (`terraform validate`).
    Typecheck,
    Build,
    Lint,
    Tests,
    /// A formatter in check mode (`terraform fmt -check`, `cargo fmt --check`).
    Format,
    /// A preview of what a deploy would change (`terraform plan`). Needs cloud
    /// credentials, so the sandbox never runs it.
    Plan,
    /// A security or policy scan (`tfsec`, `checkov`).
    Security,
}

impl CheckKind {
    /// The name people and the judge read, and the judge writes back.
    pub fn name(self) -> &'static str {
        match self {
            CheckKind::Typecheck => "typecheck",
            CheckKind::Build => "build",
            CheckKind::Lint => "lint",
            CheckKind::Tests => "tests",
            CheckKind::Format => "format",
            CheckKind::Plan => "plan",
            CheckKind::Security => "security",
        }
    }

    /// The kind a judge's `check` value names, if any.
    pub fn parse(s: &str) -> Option<CheckKind> {
        match s
            .trim()
            .to_lowercase()
            .replace(['-', ' ', '_'], "")
            .as_str()
        {
            "typecheck" | "types" | "checktypes" | "validate" | "validation" => {
                Some(CheckKind::Typecheck)
            }
            "build" | "compile" => Some(CheckKind::Build),
            "lint" | "linter" => Some(CheckKind::Lint),
            "tests" | "test" | "unittests" | "testsuite" => Some(CheckKind::Tests),
            "format" | "fmt" | "formatting" | "formatcheck" => Some(CheckKind::Format),
            "plan" | "preview" => Some(CheckKind::Plan),
            "security" | "securityscan" | "scan" | "sast" => Some(CheckKind::Security),
            _ => None,
        }
    }
}

/// A known check tool: the program and subcommands that run it, the flags
/// that put it in check mode, and what kind of check it is. Adding a tool is
/// one row.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Tool {
    /// How the tool is named to people and matched between commands: a
    /// finding asking for `terraform fmt -check` and CI's
    /// `terraform fmt -recursive -check` are the same tool.
    pub name: &'static str,
    /// The program, then its subcommands in order. Flags may sit between
    /// them; build tools that take several tasks (gradle, maven, terragrunt)
    /// may have other tasks between them too.
    pub words: &'static [&'static str],
    /// The command must carry one of these flags (a formatter's check mode:
    /// without it, `terraform fmt` rewrites files and checks nothing). Empty
    /// when any invocation is the check.
    pub any_flag: &'static [&'static str],
    pub kind: CheckKind,
    /// The sandbox has the tool and it needs no credentials or services, so
    /// the sandbox runs CI's own command for it (format and lint only).
    pub sandbox: bool,
}

const fn tool(
    name: &'static str,
    words: &'static [&'static str],
    any_flag: &'static [&'static str],
    kind: CheckKind,
    sandbox: bool,
) -> Tool {
    Tool {
        name,
        words,
        any_flag,
        kind,
        sandbox,
    }
}

use CheckKind::{Build, Format, Lint, Plan, Security, Tests, Typecheck};

/// Known check tools across common stacks. First match wins, so a row with
/// required flags comes before a broader row for the same program.
#[rustfmt::skip]
pub const TOOLS: &[Tool] = &[
    // Terraform and OpenTofu
    tool("terraform fmt", &["terraform", "fmt"], &["-check", "--check"], Format, true),
    tool("terraform validate", &["terraform", "validate"], &[], Typecheck, false),
    tool("terraform plan", &["terraform", "plan"], &[], Plan, false),
    tool("tofu fmt", &["tofu", "fmt"], &["-check", "--check"], Format, false),
    tool("tofu validate", &["tofu", "validate"], &[], Typecheck, false),
    tool("tofu plan", &["tofu", "plan"], &[], Plan, false),
    tool("terragrunt hclfmt", &["terragrunt", "hclfmt"], &["--check", "--terragrunt-check"], Format, false),
    tool("terragrunt validate", &["terragrunt", "validate"], &[], Typecheck, false),
    tool("terragrunt plan", &["terragrunt", "plan"], &[], Plan, false),
    tool("tflint", &["tflint"], &[], Lint, false),
    tool("tfsec", &["tfsec"], &[], Security, false),
    tool("checkov", &["checkov"], &[], Security, false),
    tool("trivy config", &["trivy", "config"], &[], Security, false),
    tool("terrascan", &["terrascan", "scan"], &[], Security, false),
    // Go
    tool("gofmt", &["gofmt"], &["-l", "-d"], Format, true),
    tool("go vet", &["go", "vet"], &[], Lint, true),
    tool("golangci-lint", &["golangci-lint"], &[], Lint, true),
    tool("staticcheck", &["staticcheck"], &[], Lint, false),
    tool("go test", &["go", "test"], &[], Tests, false),
    tool("go build", &["go", "build"], &[], Build, false),
    // Python
    tool("ruff format", &["ruff", "format"], &["--check", "--diff"], Format, true),
    tool("ruff", &["ruff", "check"], &[], Lint, true),
    tool("black", &["black"], &["--check", "--diff"], Format, true),
    tool("isort", &["isort"], &["--check", "--check-only", "-c", "--diff"], Format, true),
    tool("flake8", &["flake8"], &[], Lint, true),
    tool("pylint", &["pylint"], &[], Lint, false),
    tool("mypy", &["mypy"], &[], Typecheck, false),
    tool("pyright", &["pyright"], &[], Typecheck, false),
    tool("pytest", &["pytest"], &[], Tests, false),
    tool("unittest", &["unittest"], &[], Tests, false),
    tool("tox", &["tox"], &[], Tests, false),
    tool("nox", &["nox"], &[], Tests, false),
    // Rust
    tool("cargo fmt", &["cargo", "fmt"], &["--check"], Format, true),
    tool("cargo clippy", &["cargo", "clippy"], &[], Lint, true),
    tool("cargo test", &["cargo", "test"], &[], Tests, false),
    tool("cargo nextest", &["cargo", "nextest"], &[], Tests, false),
    tool("cargo check", &["cargo", "check"], &[], Typecheck, false),
    tool("cargo build", &["cargo", "build"], &[], Build, false),
    // JavaScript and TypeScript (package scripts are read by the heuristics
    // in `classify_command`)
    tool("prettier", &["prettier"], &["--check", "-c", "--list-different", "-l"], Format, true),
    tool("eslint", &["eslint"], &[], Lint, true),
    tool("biome", &["biome", "check"], &[], Lint, true),
    tool("biome", &["biome", "ci"], &[], Lint, true),
    tool("biome", &["biome", "lint"], &[], Lint, true),
    tool("tsc", &["tsc"], &["--noemit"], Typecheck, false),
    tool("vitest", &["vitest"], &[], Tests, false),
    tool("jest", &["jest"], &[], Tests, false),
    tool("mocha", &["mocha"], &[], Tests, false),
    tool("playwright", &["playwright", "test"], &[], Tests, false),
    tool("cypress", &["cypress", "run"], &[], Tests, false),
    // Java and Kotlin
    tool("gradle spotlessCheck", &["gradle", "spotlesscheck"], &[], Format, false),
    tool("gradle spotlessCheck", &["gradlew", "spotlesscheck"], &[], Format, false),
    tool("gradle ktlintCheck", &["gradle", "ktlintcheck"], &[], Lint, false),
    tool("gradle ktlintCheck", &["gradlew", "ktlintcheck"], &[], Lint, false),
    tool("gradle check", &["gradle", "check"], &[], Tests, false),
    tool("gradle check", &["gradlew", "check"], &[], Tests, false),
    tool("gradle test", &["gradle", "test"], &[], Tests, false),
    tool("gradle test", &["gradlew", "test"], &[], Tests, false),
    tool("gradle build", &["gradle", "build"], &[], Build, false),
    tool("gradle build", &["gradlew", "build"], &[], Build, false),
    tool("maven spotless", &["mvn", "spotless:check"], &[], Format, false),
    tool("maven spotless", &["mvnw", "spotless:check"], &[], Format, false),
    tool("maven verify", &["mvn", "verify"], &[], Tests, false),
    tool("maven verify", &["mvnw", "verify"], &[], Tests, false),
    tool("maven test", &["mvn", "test"], &[], Tests, false),
    tool("maven test", &["mvnw", "test"], &[], Tests, false),
    tool("maven package", &["mvn", "package"], &[], Build, false),
    tool("maven package", &["mvnw", "package"], &[], Build, false),
    tool("ktlint", &["ktlint"], &[], Lint, false),
    // Ruby
    tool("rubocop", &["rubocop"], &[], Lint, false),
    tool("standardrb", &["standardrb"], &[], Lint, false),
    tool("rspec", &["rspec"], &[], Tests, false),
    tool("rake test", &["rake", "test"], &[], Tests, false),
    tool("rake spec", &["rake", "spec"], &[], Tests, false),
    tool("rails test", &["rails", "test"], &[], Tests, false),
    // Infrastructure and general
    tool("pulumi preview", &["pulumi", "preview"], &[], Plan, false),
    tool("cdk diff", &["cdk", "diff"], &[], Plan, false),
    tool("cdk synth", &["cdk", "synth"], &[], Build, false),
    tool("helm lint", &["helm", "lint"], &[], Lint, false),
    tool("shellcheck", &["shellcheck"], &[], Lint, false),
    tool("hadolint", &["hadolint"], &[], Lint, false),
    tool("actionlint", &["actionlint"], &[], Lint, false),
    tool("pre-commit", &["pre-commit", "run"], &[], Lint, false),
    tool("make lint", &["make", "lint"], &[], Lint, false),
    tool("make test", &["make", "test"], &[], Tests, false),
];

/// Programs whose later words are tasks that may come with other tasks in
/// between (`./gradlew clean check`, `mvn -P ci clean verify`).
const TASK_RUNNERS: &[&str] = &[
    "gradle",
    "gradlew",
    "mvn",
    "mvnw",
    "terragrunt",
    "make",
    "rake",
];

/// Leading words that only run the next command another way: they are
/// dropped before the program is read. Each entry is the words, then whether
/// flags right after them are dropped too.
const WRAPPERS: &[&[&str]] = &[
    &["npx"],
    &["bunx"],
    &["pnpx"],
    &["uvx"],
    &["pnpm", "exec"],
    &["pnpm", "dlx"],
    &["yarn", "exec"],
    &["yarn", "dlx"],
    &["npm", "exec"],
    &["poetry", "run"],
    &["uv", "run"],
    &["pipenv", "run"],
    &["pdm", "run"],
    &["hatch", "run"],
    &["rye", "run"],
    &["pipx", "run"],
    &["bundle", "exec"],
    &["python", "-m"],
    &["python3", "-m"],
    &["py", "-m"],
    &["sudo"],
    &["time"],
    &["exec"],
    &["then"],
    &["do"],
    &["else"],
    &["!"],
];

/// A command's words, ready to match against [`TOOLS`]: lowercased, quotes
/// and command-substitution marks removed, leading env assignments,
/// `test -z` and wrappers (`npx`, `poetry run`, `python -m`) dropped, and the
/// program read by its file name (`./gradlew` is `gradlew`).
fn words_of(cmd: &str) -> Vec<String> {
    let flat: String = cmd
        .to_lowercase()
        .replace("$(", " ")
        .chars()
        .map(|c| match c {
            '"' | '\'' | '`' | '(' | ')' => ' ',
            c => c,
        })
        .collect();
    let mut words: Vec<String> = flat.split_whitespace().map(str::to_string).collect();
    loop {
        let before = words.len();
        // `FOO=bar cmd`
        while words
            .first()
            .is_some_and(|w| w.contains('=') && !w.starts_with('-'))
        {
            words.remove(0);
        }
        // `test -z "$(gofmt -l .)"`, `[ -z ... ]`
        if matches!(words.first().map(String::as_str), Some("test" | "["))
            && matches!(words.get(1).map(String::as_str), Some("-z" | "-n"))
        {
            words.drain(..2);
        }
        for w in WRAPPERS {
            if words.len() > w.len() && words.iter().zip(w.iter()).all(|(a, b)| a == b) {
                words.drain(..w.len());
                while words.first().is_some_and(|w| w.starts_with('-')) {
                    words.remove(0);
                }
                break;
            }
        }
        if words.first().is_some_and(|w| w == "xargs") {
            words.drain(..xargs_len(&words));
        }
        if words.len() == before {
            break;
        }
    }
    if let Some(first) = words.first_mut() {
        if let Some(base) = first.rsplit('/').next() {
            *first = base.to_string();
        }
    }
    words
}

/// How many of `words` are `xargs` and its own flags with their values: the
/// command it runs starts after them (`xargs -0 -r -n 50 npx prettier`).
pub(super) fn xargs_len(words: &[String]) -> usize {
    let number = |w: &str| !w.is_empty() && w.chars().all(|c| c.is_ascii_digit());
    let mut at = 1;
    while let Some(flag) = words.get(at).filter(|w| w.starts_with('-')) {
        at += 1;
        // The next word is the flag's value when it can't be a program.
        let value = words.get(at).is_some_and(|v| match flag.as_str() {
            "-n" | "-p" | "-l" | "-s" | "--max-args" | "--max-procs" | "--max-lines" => number(v),
            "-i" | "--replace" => v.contains("{}") || v.contains('%'),
            "-d" | "--delimiter" => v.starts_with('\\') || v.len() == 1,
            "-a" | "--arg-file" => true,
            _ => false,
        });
        at += usize::from(value);
    }
    at.min(words.len())
}

/// Whether `words` (from [`words_of`]) run `t`.
fn runs_tool(words: &[String], t: &Tool) -> bool {
    let Some((program, subs)) = t.words.split_first() else {
        return false;
    };
    if words.first().map(String::as_str) != Some(*program) {
        return false;
    }
    let gaps = TASK_RUNNERS.contains(program);
    let mut at = 1;
    for sub in subs {
        loop {
            let Some(w) = words.get(at) else {
                return false;
            };
            at += 1;
            if w == sub {
                break;
            }
            if !(gaps || w.starts_with('-') || w.starts_with('+')) {
                return false;
            }
        }
    }
    t.any_flag.is_empty()
        || words.iter().skip(1).any(|w| {
            t.any_flag
                .iter()
                .any(|f| w == f || w.starts_with(&format!("{f}=")))
        })
}

/// What a single shell command runs, as a check: the tool's row, or a
/// package-manager script read by the JavaScript heuristics.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Matched {
    pub kind: CheckKind,
    /// The tool's name (see [`Tool::name`]); `<kind> script` for a package
    /// script (`pnpm lint` and `npm run lint` are the same check).
    pub tool: String,
    /// The sandbox can run CI's own command for it.
    pub sandbox: bool,
}

/// The check one shell command runs, if it is one. The tool table first;
/// then package-manager scripts (`pnpm lint`, `npm run check-types`), whose
/// names only the repository knows.
pub fn classify_command(cmd: &str) -> Option<Matched> {
    let cmd = cmd.trim();
    if cmd.is_empty() || cmd.starts_with('#') {
        return None;
    }
    let words = words_of(cmd);
    if let Some(t) = TOOLS.iter().find(|t| runs_tool(&words, t)) {
        return Some(Matched {
            kind: t.kind,
            tool: t.name.to_string(),
            sandbox: t.sandbox,
        });
    }
    let script = |kind: CheckKind, sandbox: bool| {
        Some(Matched {
            kind,
            tool: format!("{} script", kind.name()),
            sandbox,
        })
    };
    if is_format_script(cmd) {
        script(Format, true)
    } else if super::is_typecheck_cmd(cmd) {
        script(Typecheck, false)
    } else if is_lint_cmd(cmd) {
        script(Lint, true)
    } else if is_any_test_cmd(cmd) {
        script(Tests, false)
    } else if is_build_cmd(cmd) {
        script(Build, false)
    } else {
        None
    }
}

/// A package-manager script that checks formatting (`pnpm format:check`).
fn is_format_script(line: &str) -> bool {
    let low = line.to_lowercase();
    let tokens: Vec<&str> = low.split_whitespace().collect();
    ["pnpm", "npm", "yarn", "bun", "turbo"].contains(&tokens.first().copied().unwrap_or(""))
        && tokens.iter().any(|t| {
            matches!(
                *t,
                "format:check" | "fmt:check" | "prettier:check" | "check-format" | "format-check"
            )
        })
}

/// One step of a sandbox check run: a command and the kinds of check it is.
#[derive(Debug, Clone, PartialEq)]
pub struct Step {
    pub kinds: Vec<CheckKind>,
    pub cmd: String,
    /// What the step covers when that's narrower than the kind says (the
    /// tests step runs only the test files the change touched).
    pub scope: Option<String>,
}

impl Step {
    /// The step's name in the summary: its kinds, or `install` for a step
    /// that only installs dependencies.
    pub fn label(&self) -> String {
        if self.kinds.is_empty() {
            "install".to_string()
        } else {
            self.kinds
                .iter()
                .map(|k| k.name())
                .collect::<Vec<_>>()
                .join(" + ")
        }
    }

    /// A step that only looks at the code: whatever it writes over is a
    /// mistake, never what the steps after it are for.
    fn only_looks(&self) -> bool {
        !self.kinds.is_empty()
            && self
                .kinds
                .iter()
                .all(|k| matches!(k, CheckKind::Lint | CheckKind::Format | CheckKind::Security))
    }

    /// A step whose result is reported but never holds the agent: lint and
    /// format can fail on a config quirk that has nothing to do with the
    /// change.
    pub fn advisory(&self) -> bool {
        !self.kinds.is_empty()
            && self
                .kinds
                .iter()
                .all(|k| matches!(k, CheckKind::Lint | CheckKind::Format))
    }
}

/// The kinds of check a derived check command (install + type-check/build)
/// covers, read from its own `&&`-joined parts.
pub fn kinds_of(cmd: &str) -> Vec<CheckKind> {
    let mut kinds = Vec::new();
    for part in cmd.split("&&").map(str::trim) {
        let low = part.to_lowercase();
        let kind = if super::is_typecheck_cmd(part) || low.starts_with("npx --no-install tsc") {
            Some(CheckKind::Typecheck)
        } else if low.contains(" build")
            || low.starts_with("build")
            || low.contains("compileall")
            || low.contains("--no-run")
            || low.contains("go vet")
        {
            Some(CheckKind::Build)
        } else if low.contains("terraform validate") {
            Some(CheckKind::Typecheck)
        } else {
            None
        };
        if let Some(k) = kind {
            if !kinds.contains(&k) {
                kinds.push(k);
            }
        }
    }
    kinds
}

/// The output marker each step's exit code is reported under.
const STEP_MARK: &str = "CODERHELM_STEP";

/// A failed step's output, printed as the step ends: the line that opens it
/// (`<step> <exit> <label>`) and the one that closes it. Only a run stopped
/// before its summary is read from it ([`so_far`]).
const SO_FAR: &str = "CODERHELM_SO_FAR";
const SO_FAR_END: &str = "CODERHELM_SO_FAR_END";
/// How much of a failed step's output is printed as it ends, in bytes.
const SO_FAR_BYTES: usize = 4_000;
/// The line between the failed steps' output and the result of each step.
pub const SUMMARY: &str = "=== CoderHelm check summary ===";

/// What a check run prints of its failing steps, in bytes: they share it,
/// and a passing step takes none. Under `sandbox::CHECK_OUTPUT_CHARS`, with
/// room for the headers and the summary.
const OUTPUT_BYTES: usize = 10_000;

/// The shell function a failing test step prints with: the lines that name
/// its failing tests (how many, then as many as fit), the errors under them,
/// then the end of its output. The end alone of a long suite's output is a
/// list of names without one error, or neither. A suite whose output names
/// no failing test prints its end.
const TESTS_SAID: &str = r#"ch_tests() {
  sed -e 's/\x1b\[[0-9;]*m//g' -e 's/[[:space:]]*([0-9.]*m\{0,1\}s)[[:space:]]*$//' "$1" > "$1.txt"
  grep -E '^[[:space:]]*([0-9]+\)[[:space:]]+)?(FAIL[[:space:]]|FAILED[[:space:]]|--- FAIL:|✘|×|✕|●[[:space:]].* › |\[[^]]+\] › |test .* \.\.\. FAILED)' "$1.txt" | awk '!seen[$0]++' > "$1.names"
  if [ -s "$1.names" ]; then
    echo "failing tests named: $(wc -l < "$1.names")"
    head -c $(($2 * 3 / 10)) "$1.names"; echo
    echo "their errors:"
    grep -E -B 2 -A 8 '^[[:space:]]*([A-Za-z]*Error:|E  |panicked at|thread .* panicked|Expected:|expected )' "$1.txt" | head -c $(($2 * 4 / 10)); echo
    echo "the end of its output:"
    tail -c $(($2 * 3 / 10)) "$1.txt"
  else
    tail -c "$2" "$1"
  fi
}
"#;

/// Keeps the sources as a check run finds them, and puts back what a lint or
/// format check writes over: a check that changes the code it checks makes
/// every check after it judge something nobody wrote. What an install or a
/// build writes is kept. The sources are every file there
/// before the first step, in a git index of the script's own (the sandbox's
/// archive has no `.git`). New files (a build's output) stay. Without git
/// nothing is kept, and the checks run as before.
const KEEPS_SOURCES: &str = r#"ch_root=$PWD; ch_kept=/tmp/coderhelm-step-sources
ch_git() {
  git --git-dir="$ch_kept" --work-tree="$ch_root" -C "$ch_root" -c core.autocrlf=false -c core.compression=0 -c core.excludesFile=/dev/null "$@"
}
ch_keep() {
  rm -rf "$ch_kept"
  git init -q --bare "$ch_kept" || return 0
  mkdir -p "$ch_kept/info"; echo '* -text -filter -ident -working-tree-encoding' > "$ch_kept/info/attributes"
  ch_git add -A -f -- . ':(exclude,glob)**/node_modules/**' || rm -rf "$ch_kept"
}
ch_keep_installed() {
  if [ -f "$ch_kept/index" ]; then ch_git add -u; fi
}
ch_put_back() {
  if [ ! -f "$ch_kept/index" ]; then return 0; fi
  ch_git update-index -q --refresh > /dev/null 2>&1
  ch_git diff-files --name-only -z > "$ch_kept/wrote" 2> /dev/null
  if [ -s "$ch_kept/wrote" ]; then
    echo "CoderHelm: this check wrote over files of the repository, and they were put back:"
    tr '\0' '\n' < "$ch_kept/wrote" | head -n 20
    ch_git checkout-index -f -u -z --stdin < "$ch_kept/wrote"
  fi
  return 0
}
ch_keep > /dev/null 2>&1
"#;

/// One shell script that runs every step on its own, so a failing step never
/// stops or hides the next: each step's output goes to its own log, a failed
/// step's part of it is printed (a test step's failures with their errors,
/// [`TESTS_SAID`]), then one `CODERHELM_STEP <n> <exit>` line per step, last,
/// where the sandbox's output tail always keeps it. The same line, and the
/// end of a failed step's output, are printed as each step ends, so a run
/// stopped later still says what came before ([`so_far`]). Exits non-zero
/// when any step failed.
pub fn script(steps: &[Step]) -> String {
    let tests = |s: &Step| s.kinds.contains(&CheckKind::Tests);
    let mut out = String::from(KEEPS_SOURCES);
    if steps.iter().any(tests) {
        out.push_str(TESTS_SAID);
    }
    for (i, s) in steps.iter().enumerate() {
        let n = i + 1;
        let dirs = ci_shell::report_dirs(&s.cmd);
        if !dirs.is_empty() {
            out.push_str(&format!("mkdir -p '{}'\n", dirs.join("' '")));
        }
        out.push_str(&format!(
            "( {} ) > /tmp/coderhelm-step-{n}.log 2>&1; ch_s{n}=$?\n\
             {after} >> /tmp/coderhelm-step-{n}.log 2>&1\n\
             echo \"{STEP_MARK} {n} $ch_s{n}\"\n\
             if [ $ch_s{n} -ne 0 ]; then echo \"{SO_FAR} {n} $ch_s{n} {label}\"; {print}; echo; \
             echo \"{SO_FAR_END}\"; fi\n",
            // Each of CI's commands finds the sources as the change has them.
            if s.only_looks() {
                s.cmd.replace(CMD_JOIN, " &&\nch_put_back &&\n")
            } else if s.kinds.is_empty() {
                // An install the environment may just have made.
                common::test_env::unless_installed(&s.cmd)
            } else {
                s.cmd.clone()
            },
            // What an install or a build writes (a generated client, a
            // committed `dist/`) is what the checks after it run on.
            after = if s.only_looks() {
                "ch_put_back"
            } else {
                "ch_keep_installed"
            },
            label = s.label(),
            print = if tests(s) {
                format!("ch_tests /tmp/coderhelm-step-{n}.log {SO_FAR_BYTES}")
            } else {
                format!("tail -c {SO_FAR_BYTES} /tmp/coderhelm-step-{n}.log")
            },
        ));
    }
    // Only the steps that failed share the output.
    out.push_str("ch_red=0\n");
    for n in 1..=steps.len() {
        out.push_str(&format!(
            "if [ $ch_s{n} -ne 0 ]; then ch_red=$((ch_red + 1)); fi\n"
        ));
    }
    out.push_str(&format!(
        "ch_per={OUTPUT_BYTES}; if [ $ch_red -gt 1 ]; then ch_per=$(({OUTPUT_BYTES} / ch_red)); fi\n"
    ));
    for (i, s) in steps.iter().enumerate() {
        let n = i + 1;
        let log = format!("/tmp/coderhelm-step-{n}.log");
        let print = if tests(s) {
            format!("ch_tests {log} $ch_per")
        } else {
            format!("tail -c $ch_per {log}")
        };
        out.push_str(&format!(
            "if [ $ch_s{n} -ne 0 ]; then echo \"--- {label} failed (exit $ch_s{n}), last output ---\"; \
             {print}; echo; fi\n",
            label = s.label(),
        ));
    }
    out.push_str(&format!("echo \"{SUMMARY}\"\n"));
    for n in 1..=steps.len() {
        out.push_str(&format!("echo \"{STEP_MARK} {n} $ch_s{n}\"\n"));
    }
    let all: Vec<String> = (1..=steps.len())
        .map(|n| format!("[ $ch_s{n} -eq 0 ]"))
        .collect();
    out.push_str(&if all.is_empty() {
        "true".to_string()
    } else {
        all.join(" && ")
    });
    out
}

/// [`script`] in a folder of its own: what it puts back is never a file
/// somebody is writing in this repository.
#[cfg(test)]
pub(crate) fn script_apart(steps: &[Step]) -> String {
    format!("cd \"$(mktemp -d)\" || exit 1\n{}", script_here(steps))
}

/// [`script`] with logs of its own. A sandbox runs one script at a time;
/// tests run side by side and would read each other's logs.
#[cfg(test)]
pub(crate) fn script_here(steps: &[Step]) -> String {
    use std::sync::atomic::{AtomicUsize, Ordering};
    static RUNS: AtomicUsize = AtomicUsize::new(0);
    let run = RUNS.fetch_add(1, Ordering::Relaxed);
    let logs = format!("/tmp/coderhelm-test-{}-{run}-", std::process::id());
    script(steps).replace("/tmp/coderhelm-step-", &logs)
}

/// Each step's exit code from a script run's output, in step order. `None`
/// for a step whose line isn't there (the run timed out or was cut short).
pub fn step_results(output: &str, steps: usize) -> Vec<Option<i32>> {
    let mut codes = vec![None; steps];
    for line in output.lines() {
        let mut parts = line.split_whitespace();
        if parts.next() != Some(STEP_MARK) {
            continue;
        }
        let (Some(n), Some(code)) = (
            parts.next().and_then(|n| n.parse::<usize>().ok()),
            parts.next().and_then(|c| c.parse::<i32>().ok()),
        ) else {
            continue;
        };
        if (1..=steps).contains(&n) {
            codes[n - 1] = Some(code);
        }
    }
    codes
}

/// `output` without what [`SO_FAR`] printed, and that on its own: the parts
/// a finished run prints again under its own headers.
fn split_so_far(output: &str) -> (String, Vec<(String, String)>) {
    let mut rest = String::new();
    let mut parts: Vec<(String, String)> = Vec::new();
    let mut open = false;
    for line in output.lines() {
        let mut words = line.split_whitespace();
        match words.next() {
            Some(SO_FAR) => {
                let code = words.nth(1).unwrap_or_default();
                let label = words.collect::<Vec<_>>().join(" ");
                parts.push((
                    format!("--- {label} failed (exit {code}), last output ---"),
                    String::new(),
                ));
                open = true;
            }
            Some(SO_FAR_END) => open = false,
            _ if open => {
                if let Some((_, text)) = parts.last_mut() {
                    text.push_str(line);
                    text.push('\n');
                }
            }
            _ => {
                rest.push_str(line);
                rest.push('\n');
            }
        }
    }
    (rest, parts)
}

/// A finished run's output: a failed step's part is said once.
pub fn said_once(output: &str) -> String {
    if output.contains(SO_FAR) {
        split_so_far(output).0
    } else {
        output.to_string()
    }
}

/// Whether `line` is one of the script's own marks, for no person to read.
pub fn is_mark(line: &str) -> bool {
    matches!(
        line.split_whitespace().next(),
        Some(STEP_MARK | SO_FAR | SO_FAR_END)
    )
}

/// What a run stopped before its summary had finished, in the shape a
/// finished run has: each failed step's output under its header, then a
/// [`STEP_MARK`] line per step that ended. Empty when none had.
pub fn so_far(output: &str) -> String {
    let (rest, parts) = split_so_far(output);
    let steps: Vec<&str> = rest
        .lines()
        .map(str::trim)
        .filter(|l| l.split_whitespace().next() == Some(STEP_MARK))
        .collect();
    if steps.is_empty() {
        return String::new();
    }
    let mut out = String::new();
    for (head, text) in &parts {
        out.push_str(&format!("{head}\n{text}\n"));
    }
    out.push_str(&format!("{SUMMARY}\n{}", steps.join("\n")));
    out
}

/// What one step came to, as a line for the agent, the judge and the PR.
pub fn result_line(step: &Step, code: Option<i32>) -> String {
    let verdict = match code {
        Some(0) => "PASS".to_string(),
        Some(c) => format!("FAIL (exit {c})"),
        None => "no result (the run stopped before this step reported)".to_string(),
    };
    let scope = step
        .scope
        .as_deref()
        .map(|s| format!(" ({s})"))
        .unwrap_or_default();
    format!(
        "- {}: {verdict}, `{}`{scope}",
        step.label(),
        common::truncate_str(&step.cmd, 300)
    )
}

/// A single shell line that runs a linter through a package manager or a
/// known linter binary. Not `lint-staged` or `commitlint`, which lint git
/// state the sandbox doesn't have.
pub fn is_lint_cmd(line: &str) -> bool {
    let low = line.to_lowercase();
    if low.starts_with('#') || low.contains("lint-staged") || low.contains("commitlint") {
        return false;
    }
    let tokens: Vec<&str> = low
        .split_whitespace()
        .map(|t| t.trim_matches(|c| c == '"' || c == '\''))
        .collect();
    let looks_lint = tokens.iter().any(|t| {
        *t == "lint"
            || t.starts_with("lint:")
            || t.ends_with(":lint")
            || *t == "eslint"
            || *t == "clippy"
            || *t == "golangci-lint"
            || *t == "flake8"
            || *t == "ruff"
    });
    let is_cmd = ["pnpm", "npm", "yarn", "npx", "turbo", "bun", "cargo"]
        .iter()
        .any(|pm| tokens.first() == Some(pm))
        || ["eslint", "golangci-lint", "flake8", "ruff"]
            .iter()
            .any(|bin| tokens.first() == Some(bin));
    looks_lint && is_cmd
}

/// A single shell line that runs a build, by a package manager or toolchain.
fn is_build_cmd(line: &str) -> bool {
    let low = line.to_lowercase();
    let tokens: Vec<&str> = low.split_whitespace().collect();
    let first = tokens.first().copied().unwrap_or("");
    (["pnpm", "npm", "yarn", "turbo", "bun"].contains(&first)
        && tokens
            .iter()
            .any(|t| *t == "build" || t.ends_with(":build") || t.starts_with("build:")))
        || low.starts_with("cargo build")
        || low.starts_with("go build")
}

/// A single shell line that runs a test suite: a unit suite `is_test_cmd`
/// accepts, or a toolchain's own test command.
fn is_any_test_cmd(line: &str) -> bool {
    let low = line.to_lowercase();
    super::is_test_cmd(line)
        || low.starts_with("cargo test")
        || low.starts_with("go test")
        || low.starts_with("pytest")
        || low.starts_with("python -m pytest")
}

/// One workflow file: its path in the repository and its text.
#[derive(Debug, Clone, PartialEq)]
pub struct Workflow {
    pub path: String,
    pub text: String,
}

/// One check command CI runs on a pull request, as the workflow writes it.
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct CiCommand {
    /// Its id in this run (`C1`): the judge names it, code checks it exists.
    pub id: String,
    pub kind: CheckKind,
    /// The tool's name (see [`Matched::tool`]).
    pub tool: String,
    /// The command, exactly as the workflow runs it.
    pub cmd: String,
    /// The workflow file it is in.
    pub workflow: String,
    /// The job it runs in.
    pub job: String,
    /// The directory it runs in, when the workflow sets one.
    pub dir: Option<String>,
    /// The sandbox can run it as it is (see [`Tool::sandbox`]).
    pub sandbox: bool,
    /// How the sandbox runs it, read from its step (`ci_shell`).
    #[serde(default)]
    pub runs: ci_shell::Runs,
}

impl CiCommand {
    /// The command with the values its workflow gives it, or what only CI
    /// knows of it.
    fn resolved(&self) -> Result<String, String> {
        if !self.runs.read {
            return ci_shell::alone(&self.cmd);
        }
        self.runs
            .cmd
            .clone()
            .ok_or_else(|| self.runs.why_not.clone())
    }

    /// `cmd` in the folder CI runs it in.
    fn in_folder(&self, cmd: String) -> Result<String, String> {
        match &self.dir {
            Some(d) if is_plain_path(d) => Ok(format!("(cd '{d}' && {cmd})")),
            Some(d) => Err(format!("only CI knows the folder `{d}`")),
            None => Ok(cmd),
        }
    }

    /// What the sandbox runs for it: the command, or its step's whole
    /// script when that decides the result. `Err` when the sandbox can't
    /// run it as CI does, and why.
    pub fn in_sandbox(&self) -> Result<String, String> {
        if !self.runs.why_not.is_empty() {
            return Err(self.runs.why_not.clone());
        }
        let cmd = match &self.runs.script {
            Some(s) => s.clone(),
            None => self.resolved()?,
        };
        self.in_folder(cmd)
    }

    /// The command as people read it: `cmd` (in `dir`).
    pub fn display(&self) -> String {
        match &self.dir {
            Some(d) => format!("`{}` (in `{d}`)", self.cmd),
            None => format!("`{}`", self.cmd),
        }
    }

    /// The line the judge reads: id, kind, tool, command, where it runs.
    pub fn judge_line(&self) -> String {
        let job = if self.job.is_empty() {
            String::new()
        } else {
            format!(", job `{}`", self.job)
        };
        format!(
            "- [{}] {} ({}): {} (workflow `{}`{job})",
            self.id,
            self.kind.name(),
            self.tool,
            self.display(),
            self.workflow,
        )
    }
}

/// The most check commands kept: a judge prompt stays short.
const MAX_CI_COMMANDS: usize = 40;

/// The single commands of a `run:` script: continuation lines joined,
/// comments and blank lines dropped, and each line split at `&&`, `||`, `;`
/// and `|`.
pub fn script_commands(script: &str) -> Vec<String> {
    let mut lines: Vec<String> = Vec::new();
    let mut pending = String::new();
    for raw in script.lines() {
        let line = raw.trim();
        if let Some(head) = line.strip_suffix('\\') {
            pending.push_str(head.trim());
            pending.push(' ');
            continue;
        }
        pending.push_str(line);
        lines.push(std::mem::take(&mut pending));
    }
    if !pending.trim().is_empty() {
        lines.push(pending);
    }
    let mut out = Vec::new();
    for line in lines {
        let line = line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let line = match line.find(" #") {
            Some(i) => &line[..i],
            None => line,
        };
        for part in line
            .replace("&&", "\n")
            .replace("||", "\n")
            .replace([';', '|'], "\n")
            .lines()
        {
            let part = part.trim();
            if !part.is_empty() {
                out.push(part.to_string());
            }
        }
    }
    out
}

/// A key of a YAML mapping, by name. `on` is read as `true` by YAML 1.1
/// readers, so `on` is looked up both ways.
fn get<'a>(v: &'a Value, key: &str) -> Option<&'a Value> {
    let map = v.as_mapping()?;
    map.get(Value::String(key.to_string()))
        .or_else(|| (key == "on").then(|| map.get(Value::Bool(true))).flatten())
}

fn strings(v: Option<&Value>) -> Vec<String> {
    match v {
        Some(Value::String(s)) => vec![s.clone()],
        Some(Value::Sequence(items)) => items
            .iter()
            .filter_map(|i| i.as_str().map(str::to_string))
            .collect(),
        _ => Vec::new(),
    }
}

/// Whether a GitHub branch filter pattern matches `branch`: `*` stops at
/// `/`, `**` doesn't, `?` is one character.
fn glob_matches(pattern: &str, branch: &str) -> bool {
    fn go(p: &[u8], s: &[u8]) -> bool {
        match p.first() {
            None => s.is_empty(),
            Some(b'*') if p.get(1) == Some(&b'*') => (0..=s.len()).any(|i| go(&p[2..], &s[i..])),
            Some(b'*') => (0..=s.len())
                .take_while(|&i| i == 0 || s[i - 1] != b'/')
                .any(|i| go(&p[1..], &s[i..])),
            Some(b'?') => !s.is_empty() && go(&p[1..], &s[1..]),
            Some(c) => s.first() == Some(c) && go(&p[1..], &s[1..]),
        }
    }
    go(pattern.as_bytes(), branch.as_bytes())
}

/// Whether a branch filter (`branches`, with `!` negations, or
/// `branches-ignore`) lets a pull request into `base` through.
fn branch_allowed(trigger: &Value, base: &str) -> bool {
    let only = strings(get(trigger, "branches"));
    if !only.is_empty() {
        let mut allowed = false;
        for p in &only {
            match p.strip_prefix('!') {
                Some(neg) if glob_matches(neg, base) => allowed = false,
                None if glob_matches(p, base) => allowed = true,
                _ => {}
            }
        }
        return allowed;
    }
    !strings(get(trigger, "branches-ignore"))
        .iter()
        .any(|p| glob_matches(p, base))
}

/// Whether a workflow's `on:` runs it when a pull request into `base` opens
/// or gets a commit: a `pull_request` (or `pull_request_target`) trigger
/// whose `types` (default opened, synchronize, reopened) include one of
/// those, and whose branch filter lets `base` through. An empty `base` skips
/// the branch filter.
fn runs_on_pull_request(on: &Value, base: &str) -> bool {
    const EVENTS: [&str; 2] = ["pull_request", "pull_request_target"];
    match on {
        Value::String(s) => EVENTS.contains(&s.as_str()),
        Value::Sequence(_) => strings(Some(on))
            .iter()
            .any(|s| EVENTS.contains(&s.as_str())),
        Value::Mapping(_) => EVENTS.iter().any(|e| match get(on, e) {
            None => false,
            Some(t @ Value::Mapping(_)) => {
                let types = strings(get(t, "types"));
                let on_change = types.is_empty()
                    || types
                        .iter()
                        .any(|ty| matches!(ty.as_str(), "opened" | "synchronize" | "reopened"));
                on_change && (base.is_empty() || branch_allowed(t, base))
            }
            // `pull_request:` with nothing under it.
            Some(_) => true,
        }),
        _ => false,
    }
}

/// The check commands one workflow runs on a pull request into `base`:
/// every job's `run:` steps (multi-line `run: |` scripts split into single
/// commands), each matched against the tool table. Empty when a pull request
/// doesn't trigger it. A workflow YAML can't read is scanned line by line,
/// as long as it names `pull_request`.
fn workflow_commands(wf: &Workflow, base: &str, all: &[Workflow]) -> Vec<CiCommand> {
    commands_of(wf, Some(base), all, 0)
}

/// [`workflow_commands`] for a pull request into `base`; with `None`, the
/// check commands of the workflow whatever triggers it. `all`: the
/// repository's workflow files, for a job that calls one of them.
fn commands_of(
    wf: &Workflow,
    base: Option<&str>,
    all: &[Workflow],
    depth: usize,
) -> Vec<CiCommand> {
    let mut nested: Vec<CiCommand> = Vec::new();
    let file = wf.path.rsplit('/').next().unwrap_or(&wf.path).to_string();
    let mut found: Vec<(String, ci_shell::JobCommand)> = Vec::new();
    let alone = |cmd: String| ci_shell::JobCommand {
        dir: None,
        cmd,
        runs: ci_shell::Runs::default(),
    };
    match serde_yaml::from_str::<Value>(&wf.text) {
        Ok(doc) => {
            let Some(on) = get(&doc, "on") else {
                return Vec::new();
            };
            if base.is_some_and(|b| !runs_on_pull_request(on, b)) {
                return Vec::new();
            }
            let Some(jobs) = get(&doc, "jobs").and_then(Value::as_mapping) else {
                return Vec::new();
            };
            let vars = ci_shell::workflow_vars(&doc);
            for (name, job) in jobs {
                let job_name = name.as_str().unwrap_or_default().to_string();
                // A job that is another workflow file of this repository runs
                // that file's jobs.
                if let Some(called) = get(job, "uses")
                    .and_then(Value::as_str)
                    .and_then(|u| u.strip_prefix("./"))
                    .filter(|_| depth < 3)
                    .and_then(|u| all.iter().find(|w| w.path == u))
                {
                    nested.extend(commands_of(called, None, all, depth + 1));
                    continue;
                }
                for c in ci_shell::job_commands(&doc, job, &vars) {
                    found.push((job_name.clone(), c));
                }
            }
        }
        Err(_) if base.is_none() || wf.text.contains("pull_request") => {
            for raw in wf.text.lines() {
                let line = raw.trim().trim_start_matches("- ").trim();
                let Some(run) = line.strip_prefix("run:") else {
                    // A line of a `run: |` block: read as a command itself.
                    found.push((String::new(), alone(line.to_string())));
                    continue;
                };
                let run = run.trim().trim_matches(|c| c == '"' || c == '\'');
                for cmd in script_commands(run) {
                    found.push((String::new(), alone(cmd)));
                }
            }
        }
        Err(_) => {}
    }
    let own = found.into_iter().filter_map(|(job, c)| {
        let ci_shell::JobCommand { dir, cmd, runs } = c;
        let m = classify_command(&cmd)?;
        Some(CiCommand {
            id: String::new(),
            kind: m.kind,
            tool: m.tool,
            cmd,
            workflow: file.clone(),
            job,
            dir: dir.filter(|d| !d.trim().is_empty() && d.trim() != "."),
            sandbox: m.sandbox,
            runs,
        })
    });
    let mut out: Vec<CiCommand> = own.collect();
    out.append(&mut nested);
    out
}

/// Every check command the repository's CI runs on a pull request into
/// `base`, from its workflow files, each with an id (`C1`, `C2`, ...). Only
/// workflows a pull request triggers count: their result shows on the PR, so
/// they settle what didn't run before it. A command a workflow repeats (in
/// the same directory) is kept once.
pub fn pr_commands(workflows: &[Workflow], base: &str) -> Vec<CiCommand> {
    let mut out: Vec<CiCommand> = Vec::new();
    for wf in workflows {
        for c in workflow_commands(wf, base, workflows) {
            if out.len() >= MAX_CI_COMMANDS {
                break;
            }
            if !out.iter().any(|o| o.cmd == c.cmd && o.dir == c.dir) {
                out.push(c);
            }
        }
    }
    for (i, c) in out.iter_mut().enumerate() {
        c.id = format!("C{}", i + 1);
    }
    out
}

/// The build commands the repository's workflows run, for the runtime
/// proof of a dependency run (`common::runtime_proof`): the ones a pull
/// request into `base` triggers, marked as such, then the ones any other
/// workflow runs (a deploy workflow's build is still the repository's real
/// build). Each as the workflow writes it, with the directory it runs in.
pub fn build_commands(workflows: &[Workflow], base: &str) -> Vec<common::runtime_proof::CiBuild> {
    let mut out: Vec<common::runtime_proof::CiBuild> = Vec::new();
    for on_pull_request in [true, false] {
        for wf in workflows {
            let cmds = commands_of(wf, on_pull_request.then_some(base), workflows, 0);
            for c in cmds.into_iter().filter(|c| c.kind == CheckKind::Build) {
                if out.iter().any(|o| o.cmd == c.cmd && o.dir == c.dir) {
                    continue;
                }
                out.push(common::runtime_proof::CiBuild {
                    cmd: c.cmd,
                    dir: c.dir,
                    workflow: c.workflow,
                    job: c.job,
                    on_pull_request,
                });
            }
        }
    }
    out
}

/// The kinds of check `commands` cover, sorted.
pub fn kinds_from(commands: &[CiCommand]) -> Vec<CheckKind> {
    let mut kinds: Vec<CheckKind> = Vec::new();
    for c in commands {
        if !kinds.contains(&c.kind) {
            kinds.push(c.kind);
        }
    }
    kinds.sort();
    kinds
}

/// The kinds of check the repository's CI runs on a pull request, from its
/// workflow files.
#[cfg(test)]
pub fn gates_from_workflows(workflows: &[Workflow], base: &str) -> Vec<CheckKind> {
    kinds_from(&pr_commands(workflows, base))
}

/// Stands in a step's command for the branch's changed files, where CI's
/// own command takes its files from a pipe or a variable
/// ([`with_changed_files`]).
pub const CHANGED_FILES: &str = "\"$CODERHELM_CHANGED_FILES\"";
/// [`CHANGED_FILES`], JavaScript and TypeScript only: a formatter that runs
/// inside the linter reads no other file.
pub const CHANGED_CODE: &str = "\"$CODERHELM_CHANGED_CODE\"";

/// Files of a branch a command line carries at most.
const MAX_FED_FILES: usize = 400;

/// `cmd` for a branch that changes `changed`: a command that takes the
/// changed files ([`CHANGED_FILES`]) gets the ones under `dir` its tool
/// reads, relative to `dir`, the deleted ones left out where it runs.
/// `None` when it takes files and none is left: there is nothing to check.
pub fn for_files(cmd: &str, dir: Option<&str>, changed: &[String]) -> Option<String> {
    let (mark, code_only) = if cmd.contains(CHANGED_FILES) {
        (CHANGED_FILES, false)
    } else if cmd.contains(CHANGED_CODE) {
        (CHANGED_CODE, true)
    } else {
        return Some(cmd.to_string());
    };
    let under = dir
        .map(|d| d.trim_start_matches("./").trim_end_matches('/'))
        .filter(|d| !d.is_empty() && *d != ".")
        .map(|d| format!("{d}/"))
        .unwrap_or_default();
    let tool = classify_command(&cmd.replace(mark, ""));
    let code = |p: &str| {
        [".js", ".jsx", ".ts", ".tsx", ".mjs", ".cjs", ".mts", ".cts"]
            .iter()
            .any(|e| p.ends_with(e))
    };
    let files: Vec<String> = changed
        .iter()
        .filter_map(|p| p.strip_prefix(under.as_str()))
        .filter(|p| is_plain_path_or_route(p))
        .filter(|p| match &tool {
            _ if code_only => code(p),
            Some(t) if t.kind == Format => {
                common::diff_shape::ci_formats(&[cmd.replace(mark, "")], p)
            }
            Some(t) if t.tool == "eslint" => code(p) || p.ends_with(".vue"),
            Some(t) if matches!(t.tool.as_str(), "ruff" | "flake8" | "pylint") => {
                p.ends_with(".py")
            }
            _ => true,
        })
        .take(MAX_FED_FILES)
        .map(|p| format!("'{p}'"))
        .collect();
    if files.is_empty() {
        return None;
    }
    Some(format!(
        "(set --; for f in {}; do if [ -f \"$f\" ]; then set -- \"$@\" \"$f\"; fi; done; \
         [ $# -eq 0 ] || {})",
        files.join(" "),
        cmd.replace(mark, "\"$@\"")
    ))
}

/// The steps with every command that takes the branch's changed files given
/// them ([`for_files`]); a command with no file to check is left out, and a
/// step with none left with it.
pub fn with_changed_files(steps: &[Step], changed: &[String]) -> Vec<Step> {
    steps
        .iter()
        .filter_map(|s| {
            if !s.cmd.contains("CODERHELM_CHANGED_") {
                return Some(s.clone());
            }
            let cmds: Vec<String> = s
                .cmd
                .split(CMD_JOIN)
                .filter_map(|c| {
                    let (dir, inner) = in_dir(c);
                    let cmd = for_files(inner, dir, changed)?;
                    Some(dir.map_or(cmd.clone(), |d| format!("(cd '{d}' && {cmd})")))
                })
                .collect();
            (!cmds.is_empty()).then(|| Step {
                cmd: cmds.join(CMD_JOIN),
                ..s.clone()
            })
        })
        .collect()
}

/// Between two of CI's commands in one step.
pub(super) const CMD_JOIN: &str = " &&\n";

/// A command [`mirrored_steps`] runs in a folder, taken apart.
pub(super) fn in_dir(cmd: &str) -> (Option<&str>, &str) {
    cmd.strip_prefix("(cd '")
        .and_then(|r| r.split_once("' && "))
        .and_then(|(d, c)| Some((Some(d), c.strip_suffix(')')?)))
        .unwrap_or((None, cmd))
}

/// The folders the Node commands of `steps` run in (empty for the root):
/// each needs its own packages installed before the command can start.
pub fn node_dirs(steps: &[Step]) -> Vec<String> {
    let mut out: Vec<String> = Vec::new();
    for cmd in steps.iter().flat_map(|s| s.cmd.split(CMD_JOIN)) {
        let (dir, inner) = in_dir(cmd);
        // A step's whole script holds its command further in.
        let whole = inner.starts_with("bash ") && inner.contains(" -c '");
        let node = inner
            .split([' ', '\n', ';', '\''])
            .take(if whole { usize::MAX } else { 1 })
            .any(|w| matches!(w, "npm" | "pnpm" | "yarn" | "npx" | "bun" | "bunx"));
        if !node {
            continue;
        }
        let dir = dir.unwrap_or("").trim_start_matches("./").trim_matches('/');
        let dir = if dir == "." { "" } else { dir }.to_string();
        if !out.contains(&dir) {
            out.push(dir);
        }
    }
    out
}

/// CI's command where CI runs it, with the values its workflow gives it.
/// `None` when only CI knows one of them.
pub fn placed(c: &CiCommand) -> Option<String> {
    c.in_folder(c.resolved().ok()?).ok()
}

/// [`placed`] without its folder.
pub fn runnable(c: &CiCommand) -> Option<String> {
    c.resolved().ok()
}

/// CI's format and lint commands the sandbox has the tool for and can't run
/// as CI does, a line each with why: left to CI, never run some other way.
pub fn left_to_ci(commands: &[CiCommand]) -> Vec<String> {
    commands
        .iter()
        .filter(|c| matches!(c.kind, Format | Lint) && c.sandbox)
        .filter_map(|c| {
            let why = c.in_sandbox().err()?;
            Some(format!(
                "- {}: not run here, CI runs it on the pull request: `{}` ({why})",
                c.kind.name(),
                common::truncate_str(&c.cmd, 200)
            ))
        })
        .collect()
}

/// The sandbox steps that run CI's own format and lint commands, as CI
/// writes them: one step per kind (format, then lint), its commands joined
/// with `&&`, each in the directory CI runs it in. Only commands of tools the
/// sandbox has and that need no credentials ([`Tool::sandbox`]). A command
/// CI feeds the changed files holds [`CHANGED_FILES`] until
/// [`with_changed_files`] names them.
pub fn mirrored_steps(commands: &[CiCommand]) -> Vec<Step> {
    let mut steps: Vec<Step> = Vec::new();
    for kind in [CheckKind::Format, CheckKind::Lint] {
        let mut cmds: Vec<String> = Vec::new();
        for cmd in commands
            .iter()
            .filter(|c| c.kind == kind && c.sandbox)
            .filter_map(|c| c.in_sandbox().ok())
        {
            // One script that checks both runs once.
            if let Some(s) = steps.iter_mut().find(|s: &&mut Step| s.cmd == cmd) {
                s.kinds.push(kind);
                continue;
            }
            if !cmds.contains(&cmd) {
                cmds.push(cmd);
            }
        }
        if !cmds.is_empty() {
            steps.push(Step {
                kinds: vec![kind],
                cmd: cmds.join(CMD_JOIN),
                scope: Some(format!("the repo's CI {} command", kind.name())),
            });
        }
    }
    steps
}

/// [`is_plain_path`], or one with the characters route folders use
/// (`app/[id]/(shop)/page.tsx`): safe inside single quotes.
fn is_plain_path_or_route(p: &str) -> bool {
    is_plain_path(&p.replace(['[', ']', '(', ')', '@', '+', ' ', ','], "_"))
}

/// A relative path made only of safe characters, fit to quote in a shell
/// command.
pub fn is_plain_path(p: &str) -> bool {
    !p.is_empty()
        && !p.starts_with('/')
        && !p.split('/').any(|seg| seg == "..")
        && p.chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-' | '/'))
}

/// The texts of the repository's workflow files at `git_ref`.
pub async fn read_workflows(
    github: &crate::clients::github::GitHubClient,
    owner: &str,
    repo: &str,
    git_ref: &str,
) -> Vec<Workflow> {
    let Ok(entries) = github
        .list_directory(owner, repo, ".github/workflows", git_ref)
        .await
    else {
        return Vec::new();
    };
    let mut out = Vec::new();
    for entry in entries {
        if !(entry.name.ends_with(".yml") || entry.name.ends_with(".yaml")) {
            continue;
        }
        if let Ok(text) = github.read_file(owner, repo, &entry.path, git_ref).await {
            out.push(Workflow {
                path: entry.path,
                text,
            });
        }
    }
    out
}

/// The package script a command runs (`npm run lint`, `pnpm --filter web
/// lint`) and the folders its manifest may be in, most likely first.
/// `None` for a command that runs no package script.
pub fn script_call(cmd: &str, dir: Option<&str>) -> Option<(Vec<String>, String)> {
    let words: Vec<&str> = cmd
        .split_whitespace()
        .map(|w| w.trim_matches(['"', '\'']))
        .collect();
    if !["npm", "pnpm", "yarn", "bun"].contains(words.first()?) {
        return None;
    }
    let here = dir.unwrap_or("").trim_matches(['.', '/']).to_string();
    let mut dirs: Vec<String> = Vec::new();
    let mut name = None;
    let mut it = words.iter().skip(1);
    while let Some(w) = it.next() {
        let (flag, joined) = match w.split_once('=') {
            Some((f, v)) if w.starts_with('-') => (f, Some(v)),
            _ => (*w, None),
        };
        match flag {
            "--filter" | "-F" | "--workspace" | "-w" | "workspace"
                if flag != "-w" || words[0] == "npm" =>
            {
                let to = joined.or_else(|| it.next().copied())?;
                let to = to.trim_start_matches("./").trim_end_matches('/');
                let short = to.rsplit('/').next().unwrap_or(to);
                dirs.extend([
                    to.to_string(),
                    format!("apps/{short}"),
                    format!("packages/{short}"),
                ]);
            }
            "--prefix" | "-C" | "--dir" | "--cwd" => {
                let to = joined.or_else(|| it.next().copied())?;
                dirs.push(
                    to.trim_start_matches("./")
                        .trim_end_matches('/')
                        .to_string(),
                );
            }
            f if f.starts_with('-') => {}
            "run" | "run-script" => {}
            other => {
                name = Some(other.to_string());
                break;
            }
        }
    }
    if dirs.is_empty() {
        dirs.push(here);
    }
    Some((dirs, name?))
}

/// The formatter checks that run inside CI's package scripts (`npm run
/// lint` is `eslint . && prettier --check .`), and the formatter a lint
/// plugin runs (`eslint-plugin-prettier`): CI fails on formatting there
/// too, and the script's name doesn't say so. `manifests`: the
/// `package.json` texts by folder.
pub fn scripted_formats(commands: &[CiCommand], manifests: &[(String, String)]) -> Vec<CiCommand> {
    let mut out: Vec<CiCommand> = Vec::new();
    for c in commands {
        // A command that names the linter itself runs it in its own folder.
        let (dirs, name) = match script_call(&c.cmd, c.dir.as_deref()) {
            Some(x) => x,
            None if c.tool == "eslint" => (vec![c.dir.clone().unwrap_or_default()], String::new()),
            None => continue,
        };
        let Some((dir, text)) = dirs
            .iter()
            .find_map(|d| manifests.iter().find(|(m, _)| m == d))
        else {
            continue;
        };
        let Ok(manifest) = serde_json::from_str::<serde_json::Value>(text) else {
            continue;
        };
        // Its own commands, through one script calling another.
        let mut cmds: Vec<String> = Vec::new();
        let mut todo = vec![(name.clone(), 0)];
        while let Some((name, depth)) = todo.pop() {
            for part in script_commands(manifest["scripts"][&name].as_str().unwrap_or("")) {
                match script_call(&part, None) {
                    Some((d, inner)) if d == [""] && depth < 3 => todo.push((inner, depth + 1)),
                    _ => cmds.push(part),
                }
            }
        }
        if name.is_empty() {
            cmds.push(c.cmd.clone());
        }
        let mut add = |tool: String, cmd: String| {
            let new = CiCommand {
                id: String::new(),
                kind: Format,
                tool,
                cmd,
                dir: (!dir.is_empty()).then(|| dir.clone()),
                sandbox: true,
                runs: ci_shell::Runs::default(),
                ..c.clone()
            };
            if !commands
                .iter()
                .chain(out.iter())
                .any(|o| o.cmd == new.cmd && o.dir == new.dir)
            {
                out.push(new);
            }
        };
        for cmd in &cmds {
            if let Some(m) = classify_command(cmd).filter(|m| m.kind == Format && m.sandbox) {
                add(m.tool, cmd.clone());
            }
        }
        let lints = cmds
            .iter()
            .any(|c| classify_command(c).is_some_and(|m| m.tool == "eslint"));
        let plugin = ["devDependencies", "dependencies"]
            .iter()
            .any(|k| manifest[*k]["eslint-plugin-prettier"].is_string());
        if lints && plugin {
            add(
                "prettier".into(),
                format!("npx prettier --check {CHANGED_CODE}"),
            );
        }
    }
    out
}

/// Every check command the repository's CI runs on a pull request into
/// `base` (read from the workflows at `base`), with the formatter checks
/// its package scripts run ([`scripted_formats`]).
pub async fn detect_ci(
    github: &crate::clients::github::GitHubClient,
    owner: &str,
    repo: &str,
    base: &str,
) -> Vec<CiCommand> {
    let mut commands = pr_commands(&read_workflows(github, owner, repo, base).await, base);
    let mut dirs: Vec<String> = Vec::new();
    for c in commands.iter().filter(|c| matches!(c.kind, Lint | Format)) {
        let from = match script_call(&c.cmd, c.dir.as_deref()) {
            Some((d, _)) => d,
            None if c.tool == "eslint" => vec![c.dir.clone().unwrap_or_default()],
            None => continue,
        };
        for d in from {
            if !dirs.contains(&d) && dirs.len() < 12 && (d.is_empty() || is_plain_path(&d)) {
                dirs.push(d);
            }
        }
    }
    let mut manifests = Vec::new();
    for d in dirs {
        let path = super::review_verify::join(&d, "package.json");
        if let Ok(text) = github.read_file(owner, repo, &path, base).await {
            manifests.push((d, text));
        }
    }
    for mut c in scripted_formats(&commands, &manifests) {
        c.id = format!("C{}", commands.len() + 1);
        commands.push(c);
    }
    commands
}

#[cfg(test)]
mod tests {
    use super::*;

    fn step(kinds: &[CheckKind], cmd: &str) -> Step {
        Step {
            kinds: kinds.to_vec(),
            cmd: cmd.into(),
            scope: None,
        }
    }

    fn wf(path: &str, text: &str) -> Workflow {
        Workflow {
            path: path.into(),
            text: text.into(),
        }
    }

    fn kind_of(cmd: &str) -> Option<CheckKind> {
        classify_command(cmd).map(|m| m.kind)
    }

    fn tool_of(cmd: &str) -> Option<String> {
        classify_command(cmd).map(|m| m.tool)
    }

    #[test]
    fn finds_ci_lint_commands_but_not_git_state_linters() {
        assert!(is_lint_cmd("pnpm lint"));
        assert!(is_lint_cmd("pnpm run lint"));
        assert!(is_lint_cmd("pnpm --filter web lint:ci"));
        assert!(is_lint_cmd("npx eslint ."));
        assert!(is_lint_cmd("cargo clippy --workspace -- -D warnings"));
        assert!(is_lint_cmd("ruff check ."));
        assert!(!is_lint_cmd("npx lint-staged"));
        assert!(!is_lint_cmd("npx commitlint --from HEAD~1"));
        assert!(!is_lint_cmd("# pnpm lint"));
        assert!(!is_lint_cmd("name: Lint"));
        assert!(!is_lint_cmd("pnpm test"));
    }

    #[test]
    fn the_tool_table_reads_check_commands_across_stacks() {
        let cases: &[(&str, CheckKind, &str)] = &[
            // Terraform
            ("terraform fmt -recursive -check", Format, "terraform fmt"),
            (
                "terraform -chdir=envs/prod fmt -check -diff",
                Format,
                "terraform fmt",
            ),
            (
                "terraform validate -no-color",
                Typecheck,
                "terraform validate",
            ),
            (
                "terraform plan -input=false -out=tfplan",
                Plan,
                "terraform plan",
            ),
            ("tflint --recursive", Lint, "tflint"),
            ("tfsec .", Security, "tfsec"),
            ("checkov -d .", Security, "checkov"),
            ("terragrunt run-all plan", Plan, "terragrunt plan"),
            // Go
            ("test -z \"$(gofmt -l .)\"", Format, "gofmt"),
            ("go vet ./...", Lint, "go vet"),
            ("golangci-lint run --timeout 5m", Lint, "golangci-lint"),
            ("go test -race ./...", Tests, "go test"),
            // Python
            ("ruff check .", Lint, "ruff"),
            ("ruff format --check .", Format, "ruff format"),
            ("poetry run black --check .", Format, "black"),
            ("flake8 src", Lint, "flake8"),
            ("uv run mypy src", Typecheck, "mypy"),
            ("python -m pytest -q", Tests, "pytest"),
            // Rust
            ("cargo fmt --all -- --check", Format, "cargo fmt"),
            ("cargo +nightly fmt --check", Format, "cargo fmt"),
            (
                "cargo clippy --workspace -- -D warnings",
                Lint,
                "cargo clippy",
            ),
            ("cargo test --workspace", Tests, "cargo test"),
            // JavaScript
            ("npx prettier --check .", Format, "prettier"),
            ("npx eslint .", Lint, "eslint"),
            ("npx tsc --noEmit", Typecheck, "tsc"),
            ("pnpm lint", Lint, "lint script"),
            (
                "pnpm --filter web check-types",
                Typecheck,
                "typecheck script",
            ),
            ("pnpm format:check", Format, "format script"),
            ("pnpm test:run", Tests, "tests script"),
            // Java and Kotlin
            ("./gradlew clean check", Tests, "gradle check"),
            ("gradle test", Tests, "gradle test"),
            ("mvn -B -P ci clean verify", Tests, "maven verify"),
            // Ruby
            ("bundle exec rubocop", Lint, "rubocop"),
            ("bundle exec rspec", Tests, "rspec"),
        ];
        for (cmd, kind, tool) in cases {
            assert_eq!(kind_of(cmd), Some(*kind), "{cmd}");
            assert_eq!(tool_of(cmd).as_deref(), Some(*tool), "{cmd}");
        }
        // Writers and setup are not checks.
        for cmd in [
            "terraform fmt -recursive",
            "terraform init -input=false",
            "terraform apply -auto-approve tfplan",
            "cargo fmt --all",
            "black .",
            "echo done",
            "npm ci",
            "# terraform plan",
        ] {
            assert_eq!(kind_of(cmd), None, "{cmd}");
        }
        // A finding's command and CI's command are the same tool.
        assert_eq!(
            tool_of("terraform fmt -check"),
            tool_of("terraform fmt -recursive -check")
        );
        assert_eq!(tool_of("pnpm lint"), tool_of("npm run lint"));
    }

    #[test]
    fn the_sandbox_never_mirrors_a_command_that_needs_credentials() {
        for t in TOOLS {
            if t.sandbox {
                assert!(
                    matches!(t.kind, Format | Lint),
                    "{} runs in the sandbox but is {}",
                    t.name,
                    t.kind.name()
                );
            }
            if t.kind == Plan {
                assert!(!t.sandbox, "{}", t.name);
            }
        }
    }

    #[test]
    fn a_run_script_splits_into_single_commands() {
        let script = "terraform init -input=false \\\n  -backend-config=env.hcl\n# a comment\n\nterraform fmt -recursive -check && terraform validate\necho ok | tee out; go vet ./... # trailing\n";
        assert_eq!(
            script_commands(script),
            vec![
                "terraform init -input=false -backend-config=env.hcl",
                "terraform fmt -recursive -check",
                "terraform validate",
                "echo ok",
                "tee out",
                "go vet ./...",
            ]
        );
    }

    #[test]
    fn reads_pull_request_workflows_with_run_blocks_types_and_branches() {
        let lint = wf(
            ".github/workflows/lint.yml",
            r#"name: Lint
on:
  pull_request:
    types: [opened, synchronize, reopened, labeled]
jobs:
  fmt:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v4
      - uses: hashicorp/setup-terraform@v3
        with:
          terraform_version: 1.9.8
      - name: Format
        run: |
          terraform fmt -recursive -check
"#,
        );
        let plan = wf(
            ".github/workflows/plan.yml",
            r#"on:
  pull_request:
    branches: [main]
jobs:
  plan:
    strategy:
      matrix:
        env: [staging, prod]
    defaults:
      run:
        working-directory: envs/${{ matrix.env }}
    steps:
      - run: terraform init -input=false
      - run: |
          terraform plan -input=false \
            -out=tfplan
"#,
        );
        let deploy = wf(
            ".github/workflows/deploy.yml",
            "on:\n  push:\n    branches: [main]\njobs:\n  apply:\n    steps:\n      - run: terraform plan\n",
        );
        let closed_only = wf(
            ".github/workflows/cleanup.yml",
            "on:\n  pull_request:\n    types: [closed]\njobs:\n  c:\n    steps:\n      - run: cargo test\n",
        );
        let all = [lint.clone(), plan.clone(), deploy, closed_only];
        let cmds = pr_commands(&all, "main");
        let got: Vec<(&str, CheckKind, &str, Option<&str>)> = cmds
            .iter()
            .map(|c| (c.id.as_str(), c.kind, c.cmd.as_str(), c.dir.as_deref()))
            .collect();
        assert_eq!(
            got,
            vec![
                ("C1", Format, "terraform fmt -recursive -check", None),
                (
                    "C2",
                    Plan,
                    "terraform plan -input=false -out=tfplan",
                    Some("envs/${{ matrix.env }}")
                ),
            ]
        );
        assert_eq!(cmds[0].workflow, "lint.yml");
        assert_eq!(cmds[0].job, "fmt");
        assert_eq!(gates_from_workflows(&all, "main"), vec![Format, Plan]);
        // The plan workflow gates only pull requests into main.
        assert_eq!(gates_from_workflows(&[plan], "release"), vec![]);
        // The judge reads the command, not just its kind.
        assert_eq!(
            cmds[0].judge_line(),
            "- [C1] format (terraform fmt): `terraform fmt -recursive -check` (workflow `lint.yml`, job `fmt`)"
        );
    }

    #[test]
    fn ci_gates_come_only_from_workflows_a_pull_request_triggers() {
        let pr = "on:\n  pull_request:\njobs:\n  lint:\n    steps:\n      - run: pnpm lint\n      - run: pnpm check-types\n      - run: pnpm test:run\n      - run: pnpm build\n";
        let push_only = "on:\n  push:\n    branches: [main]\njobs:\n  e:\n    steps:\n      - run: cargo test\n";
        let as_list =
            "on: [push, pull_request]\njobs:\n  e:\n    steps:\n      - run: cargo fmt --check\n";
        assert_eq!(
            gates_from_workflows(&[wf("a.yml", pr), wf("b.yml", push_only)], "main"),
            vec![
                CheckKind::Typecheck,
                CheckKind::Build,
                CheckKind::Lint,
                CheckKind::Tests
            ]
        );
        assert_eq!(
            gates_from_workflows(&[wf("b.yml", push_only)], "main"),
            vec![]
        );
        assert_eq!(
            gates_from_workflows(&[wf("c.yml", as_list)], "main"),
            vec![CheckKind::Format]
        );
        let lint = mirrored_steps(&pr_commands(&[wf("a.yml", pr)], "main"));
        assert_eq!(
            lint,
            vec![Step {
                kinds: vec![CheckKind::Lint],
                cmd: "pnpm lint".into(),
                scope: Some("the repo's CI lint command".into()),
            }]
        );
        assert_eq!(mirrored_steps(&[]), vec![]);
    }

    #[test]
    fn the_sandbox_mirrors_ci_format_and_lint_but_never_plan() {
        let text = "on: pull_request\njobs:\n  tf:\n    defaults:\n      run:\n        working-directory: infra\n    steps:\n      - run: terraform fmt -recursive -check\n      - run: tflint\n      - run: terraform plan\n";
        let steps = mirrored_steps(&pr_commands(&[wf("tf.yml", text)], "main"));
        assert_eq!(steps.len(), 1);
        assert_eq!(steps[0].kinds, vec![CheckKind::Format]);
        assert_eq!(
            steps[0].cmd,
            "(cd 'infra' && terraform fmt -recursive -check)"
        );
        assert!(steps[0].advisory());
    }

    #[test]
    fn branch_filters_follow_github_globs() {
        assert!(glob_matches("main", "main"));
        assert!(glob_matches("release/*", "release/1.2"));
        assert!(!glob_matches("release/*", "release/1/2"));
        assert!(glob_matches("release/**", "release/1/2"));
        assert!(!glob_matches("main", "mainline"));
    }

    #[test]
    fn a_derived_check_command_says_what_kinds_it_covers() {
        assert_eq!(
            kinds_of("corepack enable && pnpm install --frozen-lockfile && pnpm --filter web check-types"),
            vec![CheckKind::Typecheck]
        );
        assert_eq!(
            kinds_of("npm ci --no-audit --no-fund && npm run typecheck && npm run build"),
            vec![CheckKind::Typecheck, CheckKind::Build]
        );
        assert_eq!(
            kinds_of("cargo build --locked && cargo test --no-run --locked"),
            vec![CheckKind::Build]
        );
        assert_eq!(kinds_of("npm ci --no-audit --no-fund"), vec![]);
        assert_eq!(step(&[], "npm ci").label(), "install");
    }

    #[test]
    fn each_step_runs_on_its_own_and_reports_its_exit_code() {
        let steps = [
            step(&[CheckKind::Typecheck], "pnpm install && pnpm check-types"),
            step(&[CheckKind::Lint], "pnpm lint"),
        ];
        let s = script(&steps);
        // No `&&` between steps: a failing lint never stops the next step.
        assert!(s.contains(
            "( pnpm install && pnpm check-types ) > /tmp/coderhelm-step-1.log 2>&1; ch_s1=$?\n"
        ));
        assert!(s.contains("( pnpm lint ) > /tmp/coderhelm-step-2.log 2>&1; ch_s2=$?\n"));
        assert!(s.contains("--- lint failed (exit $ch_s2), last output ---"));
        assert!(s.contains("echo \"CODERHELM_STEP 2 $ch_s2\""));
        assert!(s.ends_with("[ $ch_s1 -eq 0 ] && [ $ch_s2 -eq 0 ]"));

        let out = "noise\n=== CoderHelm check summary ===\nCODERHELM_STEP 1 0\nCODERHELM_STEP 2 1\nCODERHELM_STEP 9 0\n";
        assert_eq!(step_results(out, 2), vec![Some(0), Some(1)]);
        assert_eq!(step_results("timed out", 2), vec![None, None]);
    }

    /// Runs [`script`] as the sandbox does, in a shell.
    fn ran(steps: &[Step]) -> String {
        let out = std::process::Command::new("bash")
            .arg("-c")
            .arg(script_apart(steps))
            .output()
            .expect("bash runs");
        String::from_utf8_lossy(&out.stdout).to_string()
    }

    /// A long suite's output: the failures and their errors come first and
    /// thousands of lines follow. What is kept holds both.
    #[test]
    fn a_failing_suites_kept_output_holds_the_failures_and_their_errors() {
        let suite = "printf ' FAIL  src/cart.test.ts > cart > totals a basket\\nAssertionError: expected 12 to be 11\\n - Expected\\n + Received\\n'; \
                     i=0; while [ $i -lt 2000 ]; do echo \"coverage row $i\"; i=$((i+1)); done; \
                     echo 'Tests  1 failed | 40 passed'; exit 1";
        let mut steps: Vec<Step> = (0..8).map(|_| step(&[CheckKind::Lint], "true")).collect();
        steps.push(step(&[CheckKind::Tests], suite));
        let out = ran(&steps);
        assert!(
            out.contains("--- tests failed (exit 1), last output ---"),
            "{out}"
        );
        assert!(out.contains("FAIL  src/cart.test.ts > cart > totals a basket"));
        assert!(out.contains("AssertionError: expected 12 to be 11"));
        assert!(out.contains("Tests  1 failed | 40 passed"));
        assert!(out.len() < 12_000, "{}", out.len());
        assert_eq!(step_results(&out, 9)[8], Some(1));
        assert_eq!(step_results(&out, 9)[0], Some(0));
        // What is kept names the failure for `common::whose_failure`.
        let run = common::whose_failure::StepRun::of(suite, 1, &out);
        assert_eq!(
            run.failures,
            vec!["src/cart.test.ts > cart > totals a basket"]
        );
        // A suite that names no failing test prints its end.
        let crash = ran(&[step(&[CheckKind::Tests], "echo 'config not found'; exit 2")]);
        assert!(crash.contains("config not found"), "{crash}");
    }

    /// A check that writes over the sources: the next command, the next step
    /// and the tests find them as the change has them. What a check adds
    /// stays, and what an install or a build writes is kept.
    #[test]
    fn a_check_never_changes_what_the_next_one_reads() {
        let dir = std::env::temp_dir().join(format!("ch-sources-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(dir.join("src")).unwrap();
        std::fs::write(dir.join("src/a b.js"), "code\r\n").unwrap();
        std::fs::write(dir.join("src/gone.js"), "code\r\n").unwrap();
        std::fs::write(dir.join("lock"), "old").unwrap();
        std::fs::write(dir.join(".gitignore"), "src\n").unwrap();
        let same = "grep -q '^code' 'src/a b.js' && grep -q '^code' src/gone.js";
        let steps = [
            step(&[], "echo new > lock"),
            step(
                &[CheckKind::Lint],
                &format!("echo report > 'src/a b.js'{CMD_JOIN}{same}"),
            ),
            step(
                &[CheckKind::Build],
                "grep -q new lock && echo x > built; echo y > lock",
            ),
            step(
                &[CheckKind::Format],
                "rm src/gone.js; echo z > lock; exit 3",
            ),
            step(
                &[CheckKind::Tests],
                &format!("{same} && grep -q y lock && [ -f built ]"),
            ),
        ];
        let out = std::process::Command::new("bash")
            .arg("-c")
            .arg(script_here(&steps))
            .current_dir(&dir)
            .output()
            .expect("bash runs");
        let out = String::from_utf8_lossy(&out.stdout).to_string();
        let now = std::fs::read_to_string(dir.join("src/a b.js")).unwrap();
        let _ = std::fs::remove_dir_all(&dir);
        assert_eq!(
            step_results(&out, 5),
            vec![Some(0), Some(0), Some(0), Some(3), Some(0)],
            "{out}"
        );
        assert_eq!(now, "code\r\n");
        // The red one says what it wrote over.
        assert!(
            out.contains("they were put back:\nlock\nsrc/gone.js"),
            "{out}"
        );
    }

    /// CI made the folder in another step.
    #[test]
    fn a_report_has_its_folder() {
        let at = format!("/tmp/ch-reports-{}/deep", std::process::id());
        let out = ran(&[step(
            &[CheckKind::Lint],
            &format!("echo x > \"{at}/r.json\""),
        )]);
        let _ = std::fs::remove_dir_all(at.trim_end_matches("/deep"));
        assert_eq!(step_results(&out, 1), vec![Some(0)], "{out}");
    }

    #[test]
    fn a_result_line_names_the_check_its_command_and_its_scope() {
        let mut t = step(
            &[CheckKind::Tests],
            "pnpm test -- --passWithNoTests a.test.ts",
        );
        t.scope = Some("only the test files this change touched".into());
        assert_eq!(
            result_line(&t, Some(0)),
            "- tests: PASS, `pnpm test -- --passWithNoTests a.test.ts` (only the test files this change touched)"
        );
        assert_eq!(
            result_line(&step(&[CheckKind::Lint], "pnpm lint"), Some(2)),
            "- lint: FAIL (exit 2), `pnpm lint`"
        );
        assert!(result_line(&step(&[CheckKind::Lint], "pnpm lint"), None).contains("no result"));
    }

    #[test]
    fn the_judges_check_names_read_back_as_kinds() {
        assert_eq!(CheckKind::parse("lint"), Some(CheckKind::Lint));
        assert_eq!(CheckKind::parse("Type-check"), Some(CheckKind::Typecheck));
        assert_eq!(CheckKind::parse("validate"), Some(CheckKind::Typecheck));
        assert_eq!(CheckKind::parse("test"), Some(CheckKind::Tests));
        assert_eq!(CheckKind::parse("fmt"), Some(CheckKind::Format));
        assert_eq!(CheckKind::parse("plan"), Some(CheckKind::Plan));
        assert_eq!(CheckKind::parse(""), None);
        for k in [
            CheckKind::Typecheck,
            CheckKind::Build,
            CheckKind::Lint,
            CheckKind::Tests,
            CheckKind::Format,
            CheckKind::Plan,
            CheckKind::Security,
        ] {
            assert_eq!(CheckKind::parse(k.name()), Some(k));
        }
    }

    #[test]
    fn the_build_commands_are_the_ones_the_workflows_run() {
        let ci = wf(
            ".github/workflows/ci.yml",
            "on:\n  pull_request:\njobs:\n  build:\n    steps:\n      - run: pnpm install --frozen-lockfile\n      - run: pnpm lint\n      - run: pnpm --filter web build\n        working-directory: apps/web\n",
        );
        let deploy = wf(
            ".github/workflows/deploy.yml",
            "on:\n  push:\n    branches: [main]\njobs:\n  ship:\n    steps:\n      - run: pnpm --filter web build\n        working-directory: apps/web\n      - run: pnpm build:prod\n      - run: ./scripts/deploy.sh\n",
        );
        let found = build_commands(&[deploy, ci], "main");
        let seen: Vec<(&str, Option<&str>, &str, bool)> = found
            .iter()
            .map(|b| {
                (
                    b.cmd.as_str(),
                    b.dir.as_deref(),
                    b.workflow.as_str(),
                    b.on_pull_request,
                )
            })
            .collect();
        // What a pull request triggers first; a command both workflows run
        // is kept once; lint, install and a deploy script are not builds.
        assert_eq!(
            seen,
            vec![
                ("pnpm --filter web build", Some("apps/web"), "ci.yml", true),
                ("pnpm build:prod", None, "deploy.yml", false),
            ]
        );
        assert_eq!(found[0].job, "build");
        // A repository whose workflows build nothing names none.
        let lint_only = wf(
            ".github/workflows/lint.yml",
            "on: pull_request\njobs:\n  lint:\n    steps:\n      - run: pnpm lint\n",
        );
        assert!(build_commands(&[lint_only], "main").is_empty());
    }
}
