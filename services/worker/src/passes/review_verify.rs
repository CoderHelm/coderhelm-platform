//! The review's verification run, chosen from what the repository has.
//!
//! The review used to read one command for the whole repository: the root
//! manifest's install, a type-check line from any workflow (its working
//! directory dropped) and the first unit-test line of any workflow, with
//! every changed test file appended. A change in a subfolder package then
//! ran at the root, with script names the root manifest doesn't have, and
//! an end-to-end spec handed to a unit-test runner. The command broke before
//! testing anything, and the review requested changes on a correct pull
//! request because "the verification run failed".
//!
//! Now:
//!
//! - [`plan`] finds each changed file's package (the nearest manifest above
//!   it) and runs that package's checks in its folder: the type-check its
//!   CI runs there when a workflow names one whose script exists, else the
//!   one its manifest names, else the compiler on its `tsconfig.json`. A
//!   changed unit test runs through its own package's test script, narrowed
//!   to the file. An end-to-end spec never goes to a unit-test runner: it
//!   runs against a preview, and the pull request's CI result stands for it.
//! - [`judge`] reads each step's exit code and output. A step that couldn't
//!   start (a missing script or runner, an install the change has nothing
//!   to do with, a step that ran without its install, the sandbox's memory)
//!   is CoderHelm's own problem: the review says so once and never holds the
//!   merge on it. Only a check or test that ran and failed is the change's.

use common::e2e::test_package;
use std::collections::BTreeMap;

/// What a step does: its result is read by its kind.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    Install,
    Check,
    Test,
}

impl Kind {
    pub(crate) fn word(self) -> &'static str {
        match self {
            Kind::Install => "install",
            Kind::Check => "check",
            Kind::Test => "test",
        }
    }
}

/// One command of the verification run, from the repository root.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Step {
    pub kind: Kind,
    /// The package's folder ("." for the root).
    pub dir: String,
    /// What runs, as the review shows it.
    pub cmd: String,
    /// The install step (an index into the plan's steps) this one needs.
    pub needs: Option<usize>,
    /// The changed files whose change can make this step fail at all: an
    /// install fails because of the change only when the change touches
    /// one of these dependency files.
    pub deps: Vec<String>,
}

/// The steps to run, and what was left out with why.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Plan {
    pub steps: Vec<Step>,
    pub left_out: Vec<String>,
}

/// Manifests that make a folder a package, the first found in a folder
/// deciding its language.
pub(crate) const MANIFESTS: &[&str] = &[
    "package.json",
    "Cargo.toml",
    "go.mod",
    "pyproject.toml",
    "requirements.txt",
];

/// Type-check scripts a Node manifest may name, in the order they're taken.
const TYPECHECK_SCRIPTS: &[&str] = &["typecheck", "type-check", "check-types", "tsc"];

fn parent(path: &str) -> &str {
    path.rsplit_once('/').map(|(d, _)| d).unwrap_or("")
}

pub(crate) fn join(dir: &str, name: &str) -> String {
    if dir.is_empty() || dir == "." {
        name.to_string()
    } else {
        format!("{}/{name}", dir.trim_end_matches('/'))
    }
}

pub(crate) fn shown_dir(dir: &str) -> String {
    if dir.is_empty() {
        ".".into()
    } else {
        dir.to_string()
    }
}

/// Single-quoted for the shell; `None` when the path can't be put on a
/// command line safely.
fn q(s: &str) -> Option<String> {
    let ok = !s.is_empty()
        && !s.starts_with('-')
        && !s.contains("..")
        && s.chars()
            .all(|c| c.is_ascii_alphanumeric() || "/._-@+".contains(c));
    ok.then(|| format!("'{s}'"))
}

pub(crate) fn in_dir(dir: &str, cmd: &str) -> Option<String> {
    Some(format!("cd {} && {cmd}", q(&shown_dir(dir))?))
}

/// The nearest folder at or above `file`'s with a manifest, and which one.
pub fn package_of(tree: &[String], file: &str) -> Option<(String, &'static str)> {
    let mut dir = parent(file).to_string();
    loop {
        if let Some(m) = MANIFESTS
            .iter()
            .find(|m| tree.iter().any(|p| *p == join(&dir, m)))
        {
            return Some((dir, m));
        }
        if dir.is_empty() {
            return None;
        }
        dir = parent(&dir).to_string();
    }
}

/// Every `run:` line of the workflows with the folder it runs in (the
/// step's `working-directory`, else the job's default, else the root).
pub fn workflow_lines(workflows: &[(String, String)]) -> Vec<(String, String)> {
    let s = |v: Option<&serde_yaml::Value>| -> String {
        v.and_then(|x| x.as_str())
            .map(|x| {
                x.trim()
                    .trim_start_matches("./")
                    .trim_end_matches('/')
                    .to_string()
            })
            .unwrap_or_default()
    };
    let mut out: Vec<(String, String)> = Vec::new();
    for (_, text) in workflows {
        let Ok(doc) = serde_yaml::from_str::<serde_yaml::Value>(text) else {
            continue;
        };
        let wf_dir = s(doc
            .get("defaults")
            .and_then(|d| d.get("run"))
            .and_then(|r| r.get("working-directory")));
        let Some(jobs) = doc.get("jobs").and_then(|j| j.as_mapping()) else {
            continue;
        };
        for (_, job) in jobs {
            let job_dir = s(job
                .get("defaults")
                .and_then(|d| d.get("run"))
                .and_then(|r| r.get("working-directory")));
            for step in job
                .get("steps")
                .and_then(|x| x.as_sequence())
                .into_iter()
                .flatten()
            {
                let Some(run) = step.get("run").and_then(|r| r.as_str()) else {
                    continue;
                };
                if run.contains("${{") {
                    continue;
                }
                let step_dir = s(step.get("working-directory"));
                let dir = [step_dir, job_dir.clone(), wf_dir.clone()]
                    .into_iter()
                    .find(|d| !d.is_empty())
                    .unwrap_or_default();
                for line in run.lines().map(str::trim) {
                    if !line.is_empty() && !line.starts_with('#') {
                        out.push((dir.clone(), line.to_string()));
                    }
                }
            }
        }
    }
    out
}

/// The type-check CI runs for the package in `dir`: a workflow line that is
/// a type-check and lands in that folder, its script read through and
/// present. A line naming a script the manifest doesn't have is never taken.
fn ci_typecheck(
    lines: &[(String, String)],
    dir: &str,
    tree: &[String],
    read: &dyn Fn(&str) -> Option<String>,
) -> Option<(String, String)> {
    lines.iter().find_map(|(at, line)| {
        if !super::is_typecheck_cmd(line)
            || line.contains("&&")
            || line.contains(';')
            || line.contains('$')
        {
            return None;
        }
        let first = line.split_whitespace().next().unwrap_or("");
        let lands = if matches!(first, "npm" | "pnpm" | "yarn" | "bun") {
            let (to, _) = common::test_env::resolve_script(line, at, tree, read)?;
            to
        } else {
            at.clone()
        };
        (lands.trim_end_matches('/') == dir).then(|| (at.clone(), line.clone()))
    })
}

pub(crate) fn scripts_of(manifest: Option<&str>) -> Vec<String> {
    manifest
        .and_then(|t| serde_json::from_str::<serde_json::Value>(t).ok())
        .and_then(|v| {
            v["scripts"]
                .as_object()
                .map(|o| o.keys().cloned().collect())
        })
        .unwrap_or_default()
}

pub(crate) fn run_word(m: test_package::Manager) -> &'static str {
    match m {
        test_package::Manager::Npm => "npm run",
        test_package::Manager::Pnpm => "pnpm run",
        test_package::Manager::Yarn => "yarn",
        test_package::Manager::Bun => "bun run",
    }
}

/// The verification run for the changed files at the pull request's head.
/// `tree` is every path at the head, `workflows` the CI workflow files as
/// `(path, text)`, and `read` a manifest's text.
pub fn plan(
    tree: &[String],
    changed: &[String],
    workflows: &[(String, String)],
    read: &dyn Fn(&str) -> Option<String>,
) -> Plan {
    let lines = workflow_lines(workflows);
    let mut packages: BTreeMap<String, (&'static str, Vec<String>)> = BTreeMap::new();
    // Prose no check reads (a readme, a changelog) starts nothing: a root
    // readme never runs the root package's checks.
    for f in changed.iter().filter(|f| !prose(f)) {
        if let Some((dir, manifest)) = package_of(tree, f) {
            packages
                .entry(dir)
                .or_insert_with(|| (manifest, Vec::new()))
                .1
                .push(f.clone());
        }
    }
    let mut out = Plan::default();
    for (dir, (manifest, files)) in &packages {
        match *manifest {
            "package.json" => node_package(&mut out, dir, files, tree, &lines, read),
            other => other_package(&mut out, dir, other, tree),
        }
    }
    out
}

/// A file only people read: no type-check, build or test reads it. A `.txt`
/// is prose only by a name people give prose (a readme, a changelog, a
/// license): any other `.txt` may be read by a build (`requirements.txt`,
/// `constraints.txt`, `CMakeLists.txt`) and is checked as usual.
pub(crate) fn prose(path: &str) -> bool {
    let name = path.rsplit('/').next().unwrap_or(path).to_ascii_lowercase();
    if [".md", ".markdown", ".rst", ".adoc"]
        .iter()
        .any(|e| name.ends_with(e))
    {
        return true;
    }
    let stem = name.strip_suffix(".txt").unwrap_or(&name);
    [
        "readme",
        "changelog",
        "changes",
        "license",
        "licence",
        "notice",
        "authors",
        "contributors",
        "copying",
    ]
    .contains(&stem)
}

/// Adds `step` unless the same command is already planned; its index.
fn push(out: &mut Plan, step: Step) -> usize {
    if let Some(i) = out.steps.iter().position(|s| s.cmd == step.cmd) {
        return i;
    }
    out.steps.push(step);
    out.steps.len() - 1
}

fn node_package(
    out: &mut Plan,
    dir: &str,
    files: &[String],
    tree: &[String],
    lines: &[(String, String)],
    read: &dyn Fn(&str) -> Option<String>,
) {
    let Some(pkg) = test_package::package_of(tree, &files[0], read) else {
        return;
    };
    let shown = shown_dir(dir);
    let install_at = test_package::install_dir(&pkg);
    let Some(install) = in_dir(&install_at, &test_package::install_cmd(&pkg)) else {
        out.left_out.push(format!(
            "`{shown}`: its folder can't be put on a command line"
        ));
        return;
    };
    let mut deps = vec![join(dir, "package.json")];
    deps.extend(pkg.lockfile.clone());
    deps.push(join(&install_at, "package.json"));
    // One install per folder: the workspace root's install covers every
    // member, so a member planned after it reuses it (and its dependency
    // files join it) instead of installing the workspace again.
    let install = match out
        .steps
        .iter()
        .position(|s| s.kind == Kind::Install && s.dir == shown_dir(&install_at))
    {
        Some(i) => {
            for d in deps {
                if !out.steps[i].deps.contains(&d) {
                    out.steps[i].deps.push(d);
                }
            }
            i
        }
        None => push(
            out,
            Step {
                kind: Kind::Install,
                dir: shown_dir(&install_at),
                cmd: install,
                needs: None,
                deps,
            },
        ),
    };
    let manifest = read(&join(dir, "package.json"));
    let scripts = scripts_of(manifest.as_deref());
    let check = if let Some((at, line)) = ci_typecheck(lines, dir, tree, read) {
        in_dir(&at, &line)
    } else if let Some(s) = TYPECHECK_SCRIPTS
        .iter()
        .find(|s| scripts.iter().any(|x| x == *s))
    {
        in_dir(dir, &format!("{} {s}", run_word(pkg.manager)))
    } else if tree.iter().any(|p| *p == join(dir, "tsconfig.json")) {
        in_dir(dir, "npx --no-install tsc --noEmit -p tsconfig.json")
    } else if scripts.iter().any(|x| x == "build") {
        in_dir(dir, &format!("{} build", run_word(pkg.manager)))
    } else {
        None
    };
    if let Some(cmd) = check {
        push(
            out,
            Step {
                kind: Kind::Check,
                dir: shown.clone(),
                cmd,
                needs: Some(install),
                deps: Vec::new(),
            },
        );
    }
    for f in files.iter().filter(|f| super::is_test_file(f)) {
        if super::habits_check::is_e2e_spec(tree, f, read) {
            out.left_out.push(format!(
                "`{f}` is an end-to-end spec: it runs against a preview, not in the review's \
                 sandbox, so the pull request's CI result stands for it"
            ));
            continue;
        }
        match common::test_env::package_test_command(f, tree, read) {
            Some(cmd) => {
                push(
                    out,
                    Step {
                        kind: Kind::Test,
                        dir: shown.clone(),
                        cmd,
                        needs: Some(install),
                        deps: Vec::new(),
                    },
                );
            }
            None => out.left_out.push(format!(
                "`{f}`: package `{shown}` has no unit-test script whose runner takes one file, \
                 so the pull request's CI result stands for it"
            )),
        }
    }
}

fn other_package(out: &mut Plan, dir: &str, manifest: &str, tree: &[String]) {
    let shown = shown_dir(dir);
    let lock = |name: &str| {
        let p = join(dir, name);
        tree.contains(&p).then_some(p)
    };
    let (install, check, deps): (Option<&str>, &str, Vec<String>) = match manifest {
        "Cargo.toml" => (
            None,
            "cargo build --locked && cargo test --no-run --locked",
            Vec::new(),
        ),
        "go.mod" => (None, "go build ./... && go vet ./...", Vec::new()),
        "pyproject.toml" => (
            Some("pip install -e ."),
            "python -m compileall -q .",
            [
                Some(join(dir, manifest)),
                lock("poetry.lock"),
                lock("uv.lock"),
            ]
            .into_iter()
            .flatten()
            .collect(),
        ),
        _ => (
            Some("pip install -r requirements.txt"),
            "python -m compileall -q .",
            vec![join(dir, manifest)],
        ),
    };
    let needs = install.and_then(|i| {
        let cmd = in_dir(dir, i)?;
        Some(push(
            out,
            Step {
                kind: Kind::Install,
                dir: shown.clone(),
                cmd,
                needs: None,
                deps,
            },
        ))
    });
    let Some(cmd) = in_dir(dir, check) else {
        out.left_out.push(format!(
            "`{shown}`: its folder can't be put on a command line"
        ));
        return;
    };
    push(
        out,
        Step {
            kind: Kind::Check,
            dir: shown,
            cmd,
            needs,
            deps: Vec::new(),
        },
    );
}

/// The marker each step's exit code is printed with.
pub const STEP_MARK: &str = "CODERHELM_VERIFY_STEP";

/// The step's output header in the script's output.
fn header(n: usize) -> String {
    format!("--- verify step {n} output ---")
}

/// Where the package managers keep their downloads in the sandbox. A
/// self-hosted install's sandbox keeps this folder between builds (the
/// buildspec's cache paths), so a workspace install fetches only what
/// changed; the hosted service starts each build without it.
pub const PM_CACHE: &str = "/root/.cache/coderhelm-pm";

/// The line that points npm, pnpm and yarn at [`PM_CACHE`], unless the
/// build already chose a place.
pub fn cache_line() -> String {
    format!(
        "export npm_config_cache=\"${{npm_config_cache:-{PM_CACHE}/npm}}\" \
         npm_config_store_dir=\"${{npm_config_store_dir:-{PM_CACHE}/pnpm-store}}\" \
         YARN_CACHE_FOLDER=\"${{YARN_CACHE_FOLDER:-{PM_CACHE}/yarn}}\"\n"
    )
}

/// One shell script for the sandbox: each step in order with its output in
/// its own log, a step whose install failed skipped, the tail of each
/// failing step under its own header, and one marker per step with its exit
/// code. It exits non-zero when any step failed. The installs use the
/// sandbox's package cache ([`cache_line`]).
pub fn script(steps: &[Step]) -> String {
    let per = 3_500 / steps.len().max(1);
    let mut out = if steps.iter().any(|s| s.kind == Kind::Install) {
        cache_line()
    } else {
        String::new()
    };
    for (i, s) in steps.iter().enumerate() {
        let n = i + 1;
        let run = format!("( {} ) > /tmp/ch-verify-{n}.log 2>&1; ch_v{n}=$?", s.cmd);
        match s.needs {
            Some(k) => out.push_str(&format!(
                "if [ \"$ch_v{}\" -eq 0 ]; then {run}; else ch_v{n}=-1; fi\n",
                k + 1
            )),
            None => out.push_str(&format!("{run}\n")),
        }
    }
    for n in 1..=steps.len() {
        out.push_str(&format!(
            "if [ \"$ch_v{n}\" -gt 0 ]; then echo \"{}\"; tail -c {per} /tmp/ch-verify-{n}.log; echo; fi\n",
            header(n)
        ));
    }
    for n in 1..=steps.len() {
        out.push_str(&format!("echo \"{STEP_MARK} {n} $ch_v{n}\"\n"));
    }
    let all: Vec<String> = (1..=steps.len())
        .map(|n| format!("[ \"$ch_v{n}\" -eq 0 ]"))
        .collect();
    out.push_str(&if all.is_empty() {
        "true".into()
    } else {
        all.join(" && ")
    });
    out
}

/// Each step's exit code (`-1`: skipped for its failed install) and what it
/// printed when it failed, from the script's output.
fn read_steps(output: &str, steps: usize) -> Vec<(Option<i32>, String)> {
    let mut codes = vec![None; steps];
    let mut texts = vec![String::new(); steps];
    let mut at: Option<usize> = None;
    for line in output.lines() {
        let mut parts = line.split_whitespace();
        if parts.next() == Some(STEP_MARK) {
            if let (Some(n), Some(c)) = (
                parts.next().and_then(|n| n.parse::<usize>().ok()),
                parts.next().and_then(|c| c.parse::<i32>().ok()),
            ) {
                if (1..=steps).contains(&n) {
                    codes[n - 1] = Some(c);
                }
            }
            at = None;
            continue;
        }
        if let Some(n) = (1..=steps).find(|n| line.trim() == header(*n)) {
            at = Some(n - 1);
            continue;
        }
        if let Some(i) = at {
            texts[i].push_str(line);
            texts[i].push('\n');
        }
    }
    codes.into_iter().zip(texts).collect()
}

/// What a tool prints when the step never started: the script, command or
/// runner isn't there, or the filter matched no test.
const NOT_STARTED: &[&str] = &[
    "missing script",
    "err_pnpm_no_script",
    "err_pnpm_recursive_exec_first_fail",
    "couldn't find a script named",
    "command not found",
    "no test files found",
    "no tests found",
    "cannot find module 'typescript",
];

/// Why a failing check or test never ran, from its exit code and output;
/// `None` when it ran and failed.
pub(crate) fn not_started(code: i32, output: &str) -> Option<String> {
    let low = output.to_ascii_lowercase();
    let line = |words: &[&str]| -> String {
        output
            .lines()
            .map(str::trim)
            .find(|l| {
                let l = l.to_ascii_lowercase();
                words.iter().any(|w| l.contains(w))
            })
            .unwrap_or("")
            .chars()
            .take(200)
            .collect()
    };
    if code == 137 {
        return Some("the sandbox ran out of memory (exit 137)".into());
    }
    if code == 127 || NOT_STARTED.iter().any(|m| low.contains(m)) {
        let l = line(NOT_STARTED);
        let l = if l.is_empty() {
            line(&["not found"])
        } else {
            l
        };
        return Some(if l.is_empty() {
            format!("the command couldn't start (exit {code})")
        } else {
            format!("the command couldn't start: `{}`", l.replace('`', "'"))
        });
    }
    if super::habits_check::runner_missing(output) {
        let l = line(&["not found", "enoent", "missing", "not recognized"]);
        return Some(format!(
            "its runner wasn't installed: `{}`",
            l.replace('`', "'")
        ));
    }
    None
}

/// How the verification run came out.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Outcome {
    /// Every planned step ran and passed.
    Passed,
    /// A check or test ran and failed: the change's.
    Failed,
    /// Nothing failed because of the change, but some of the run couldn't
    /// run: CoderHelm's own problem, never a hold.
    Incomplete,
}

/// The verification run's result for the review.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Verification {
    pub outcome: Outcome,
    /// The review's Verification section.
    pub md: String,
    /// The same run as data, for the review's session page.
    pub record: common::review_session::VerificationRecord,
}

impl Verification {
    /// Only a failure the change caused holds the merge.
    pub fn blocks(&self) -> bool {
        self.outcome == Outcome::Failed
    }

    /// The run as a whole couldn't run (the sandbox gave no result):
    /// CoderHelm's problem, said once.
    pub fn not_run(why: &str, left_out: &[String]) -> Self {
        let mut md = format!(
            "#### 🧪 Verification\n⚠️ CoderHelm's own verification couldn't run: {}. This is \
             CoderHelm's problem, not the change's: it doesn't hold the merge, and the pull \
             request's CI results stand for what it would have checked.",
            why.trim().trim_end_matches('.')
        );
        notes(&mut md, left_out);
        Self {
            outcome: Outcome::Incomplete,
            md,
            record: common::review_session::VerificationRecord {
                outcome: Outcome::Incomplete.word().to_string(),
                checks: Vec::new(),
                note: why.trim().trim_end_matches('.').to_string(),
                left_out: left_out.to_vec(),
            },
        }
    }
}

impl Outcome {
    /// The outcome's word on the session record: `passed`, `failed` or
    /// `incomplete`.
    pub fn word(&self) -> &'static str {
        match self {
            Outcome::Passed => common::review_session::VERIFY_PASSED,
            Outcome::Failed => common::review_session::VERIFY_FAILED,
            Outcome::Incomplete => common::review_session::VERIFY_INCOMPLETE,
        }
    }
}

/// One step's result as the session page shows it.
fn check_run(step: &Step, read: &StepRead) -> common::review_session::CheckRun {
    use common::review_session as rs;
    let (result, why) = match read {
        StepRead::Passed => (rs::CHECK_PASSED, String::new()),
        StepRead::Failed(code) => (rs::CHECK_FAILED, format!("it exited with code {code}")),
        StepRead::Own(why) => (rs::CHECK_COULDNT_RUN, why.clone()),
        StepRead::Skipped => (
            rs::CHECK_SKIPPED,
            "its install didn't finish, so it didn't run".to_string(),
        ),
    };
    rs::CheckRun {
        kind: step.kind.word().to_string(),
        dir: step.dir.clone(),
        cmd: step.cmd.clone(),
        result: result.to_string(),
        why,
    }
}

fn notes(md: &mut String, left_out: &[String]) {
    if !left_out.is_empty() {
        md.push_str("\n\nNot run here:");
        for l in left_out {
            md.push_str(&format!("\n- {l}"));
        }
    }
}

/// How one step came out, read from its exit code and what it printed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StepRead {
    /// It ran and passed.
    Passed,
    /// It ran and failed (this exit code): the change's.
    Failed(i32),
    /// It couldn't run, or failed for a reason the change has nothing to
    /// do with: CoderHelm's own problem, and why.
    Own(String),
    /// It didn't run because its install failed; said with the install.
    Skipped,
}

/// One step's result. `code` is its exit code (`None`: no result, `-1`:
/// skipped for its failed install), `deps` the dependency files whose
/// change can make an install fail, `changed` every file the change
/// changes. An install fails because of the change only when the change
/// touches one of its dependency files; a check or test that couldn't
/// start (`not_started`) is CoderHelm's.
pub fn read_step(
    kind: Kind,
    deps: &[String],
    code: Option<i32>,
    text: &str,
    changed: &[String],
) -> StepRead {
    match code {
        Some(0) => StepRead::Passed,
        None => StepRead::Own("the sandbox gave no result for it".into()),
        Some(-1) => StepRead::Skipped,
        Some(c) => match kind {
            Kind::Install if !deps.iter().any(|d| changed.contains(d)) => StepRead::Own(format!(
                "the install failed (exit {c}) and the change touches none of its dependency \
                 files"
            )),
            Kind::Install => StepRead::Failed(c),
            _ => match not_started(c, text) {
                Some(why) => StepRead::Own(why),
                None => StepRead::Failed(c),
            },
        },
    }
}

/// Reads the run's output step by step. `changed` is every file the pull
/// request changes: an install fails because of the change only when the
/// change touches its dependency files.
pub fn judge(plan: &Plan, changed: &[String], output: &str) -> Verification {
    let results = read_steps(output, plan.steps.len());
    let mut passed: Vec<&Step> = Vec::new();
    let mut failed: Vec<(&Step, i32, String)> = Vec::new();
    let mut own: Vec<(&Step, String)> = Vec::new();
    let mut checks = Vec::new();
    for (step, (code, text)) in plan.steps.iter().zip(&results) {
        let read = read_step(step.kind, &step.deps, *code, text, changed);
        checks.push(check_run(step, &read));
        match read {
            StepRead::Passed => passed.push(step),
            StepRead::Own(why) => own.push((step, why)),
            StepRead::Skipped => {}
            StepRead::Failed(c) => failed.push((step, c, text.clone())),
        }
    }
    // A step skipped for its install is the install's: said with it.
    let skipped = results.iter().filter(|(c, _)| *c == Some(-1)).count();
    let outcome = if !failed.is_empty() {
        Outcome::Failed
    } else if !own.is_empty() || skipped > 0 {
        Outcome::Incomplete
    } else {
        Outcome::Passed
    };
    let mut md = String::from("#### 🧪 Verification");
    for s in &passed {
        md.push_str(&format!(
            "\n✅ Ran `{}` in the sandbox: passed.",
            common::truncate_str(&s.cmd, 200)
        ));
    }
    for (s, code, text) in &failed {
        md.push_str(&format!(
            "\n🔴 Ran `{}`: **FAILED** (exit {code}).\n\n```\n{}\n```",
            common::truncate_str(&s.cmd, 200),
            common::head_tail_str(text.trim(), 3000)
        ));
    }
    if !own.is_empty() || skipped > 0 {
        md.push_str(
            "\n\n⚠️ Part of CoderHelm's own verification couldn't run. This is CoderHelm's \
             problem, not the change's: it doesn't hold the merge, and the pull request's CI \
             results stand for that part.",
        );
        for (s, why) in &own {
            let then = if s.kind == Kind::Install && skipped > 0 {
                ", so the steps after it in that package didn't run"
            } else {
                ""
            };
            md.push_str(&format!(
                "\n- `{}` in `{}` ({}): {why}{then}.",
                common::truncate_str(&s.cmd, 200),
                s.dir,
                s.kind.word()
            ));
        }
    }
    notes(&mut md, &plan.left_out);
    let record = common::review_session::VerificationRecord {
        outcome: outcome.word().to_string(),
        checks,
        note: String::new(),
        left_out: plan.left_out.clone(),
    };
    Verification {
        outcome,
        md,
        record,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tree(paths: &[&str]) -> Vec<String> {
        paths.iter().map(|p| p.to_string()).collect()
    }

    /// CI's line needs a value only CI has: the package's own type check
    /// runs instead.
    #[test]
    fn a_type_check_with_a_variable_is_left_to_ci() {
        let line = |cmd: &str| {
            let lines = [(String::new(), cmd.to_string())];
            ci_typecheck(&lines, "", &[], &|_| None).map(|(_, l)| l)
        };
        assert_eq!(line("tsc --noEmit").as_deref(), Some("tsc --noEmit"));
        assert_eq!(line("tsc --noEmit --tsBuildInfoFile $INFO"), None);
    }

    #[test]
    fn a_rust_crate_checks_in_its_own_folder_and_a_root_python_project_installs_first() {
        let t = tree(&[
            "svc/Cargo.toml",
            "svc/src/lib.rs",
            "requirements.txt",
            "a.py",
        ]);
        let p = plan(&t, &["svc/src/lib.rs".into(), "a.py".into()], &[], &|_| {
            None
        });
        let cmds: Vec<&str> = p.steps.iter().map(|s| s.cmd.as_str()).collect();
        assert_eq!(
            cmds,
            [
                "cd '.' && pip install -r requirements.txt",
                "cd '.' && python -m compileall -q .",
                "cd 'svc' && cargo build --locked && cargo test --no-run --locked",
            ]
        );
        assert_eq!(p.steps[1].needs, Some(0));
    }

    /// An invented pnpm workspace: two apps, and an end-to-end package
    /// whose `unit/` tests run under Vitest and `tests/` specs under
    /// Playwright.
    fn shop() -> (Vec<String>, std::collections::HashMap<String, String>) {
        let files: &[(&str, &str)] = &[
            (
                "package.json",
                r#"{"name":"shop","private":true,"scripts":{"check-types":"turbo run check-types"}}"#,
            ),
            ("pnpm-workspace.yaml", "packages:\n  - apps/*\n  - e2e\n"),
            ("pnpm-lock.yaml", ""),
            ("turbo.json", ""),
            (
                "apps/web/package.json",
                r#"{"name":"web","scripts":{"check-types":"tsc --noEmit"}}"#,
            ),
            ("apps/web/src/cart.ts", ""),
            (
                "apps/cms/package.json",
                r#"{"name":"cms","scripts":{"check-types":"tsc --noEmit"}}"#,
            ),
            (
                "e2e/package.json",
                r#"{"name":"e2e","scripts":{"check-types":"tsc --noEmit","test":"playwright test","test:unit":"vitest run"},"devDependencies":{"@playwright/test":"1","vitest":"2"}}"#,
            ),
            (
                "e2e/playwright.config.ts",
                "export default defineConfig({\n  testDir: './tests',\n  use: { baseURL: process.env.BASE_URL },\n});\n",
            ),
            (
                "e2e/vitest.config.ts",
                "export default defineConfig({\n  test: { include: ['unit/**/*.test.ts'] },\n});\n",
            ),
            ("e2e/unit/cart-total.test.ts", ""),
            ("e2e/unit/price-label.test.ts", ""),
            ("e2e/tests/checkout/flow.spec.ts", ""),
        ];
        (
            files.iter().map(|(p, _)| p.to_string()).collect(),
            files
                .iter()
                .filter(|(_, t)| !t.is_empty())
                .map(|(p, t)| (p.to_string(), t.to_string()))
                .collect(),
        )
    }

    #[test]
    fn a_workspace_root_check_installs_the_whole_workspace_once() {
        let (t, texts) = shop();
        let changed: Vec<String> = ["turbo.json", "e2e/unit/cart-total.test.ts"]
            .iter()
            .map(|s| s.to_string())
            .collect();
        let p = plan(&t, &changed, &[], &|f| texts.get(f).cloned());
        let installs: Vec<&Step> = p.steps.iter().filter(|s| s.kind == Kind::Install).collect();
        assert_eq!(installs.len(), 1, "{:#?}", p.steps);
        assert_eq!(installs[0].dir, ".");
        assert!(
            installs[0].cmd.ends_with("pnpm install --frozen-lockfile"),
            "{}",
            installs[0].cmd
        );
        assert!(!installs[0].cmd.contains("--ignore-workspace"));
        // Both packages' checks and the unit test hang on that one install.
        assert!(p
            .steps
            .iter()
            .all(|s| s.kind == Kind::Install || s.needs == Some(0)));
        let cmds: Vec<&str> = p.steps.iter().map(|s| s.cmd.as_str()).collect();
        assert!(cmds.contains(&"cd '.' && pnpm run check-types"), "{cmds:?}");
        assert!(
            cmds.contains(&"cd 'e2e' && pnpm run check-types"),
            "{cmds:?}"
        );
        // The install's dependency files are the root's and the member's.
        assert!(installs[0].deps.contains(&"e2e/package.json".to_string()));
        assert!(installs[0].deps.contains(&"pnpm-lock.yaml".to_string()));
        // The script points the install at the sandbox's package cache.
        assert!(script(&p.steps).starts_with(&cache_line()));
        // A root check that still prints a member's missing modules after
        // the install passed is the run's own problem, said once.
        let out = format!(
            "{}\nweb:check-types: WARN Local package.json exists, but node_modules missing\n{STEP_MARK} 1 0\n{STEP_MARK} 2 1\n{STEP_MARK} 3 0\n{STEP_MARK} 4 0\n",
            header(2)
        );
        let v = judge(&p, &changed, &out);
        assert!(!v.blocks());
    }

    #[test]
    fn unit_tests_in_the_e2e_folder_run_and_only_playwrights_specs_wait_for_a_preview() {
        let (t, texts) = shop();
        let changed: Vec<String> = [
            "e2e/unit/cart-total.test.ts",
            "e2e/unit/price-label.test.ts",
            "e2e/tests/checkout/flow.spec.ts",
        ]
        .iter()
        .map(|s| s.to_string())
        .collect();
        let p = plan(&t, &changed, &[], &|f| texts.get(f).cloned());
        let tests: Vec<&str> = p
            .steps
            .iter()
            .filter(|s| s.kind == Kind::Test)
            .map(|s| s.cmd.as_str())
            .collect();
        assert_eq!(
            tests,
            [
                "(cd e2e && npx --no-install vitest run unit/cart-total.test.ts)",
                "(cd e2e && npx --no-install vitest run unit/price-label.test.ts)",
            ]
        );
        assert_eq!(p.left_out.len(), 1, "{:?}", p.left_out);
        assert!(
            p.left_out[0].starts_with("`e2e/tests/checkout/flow.spec.ts` is an end-to-end spec")
        );
        assert!(!p.left_out.iter().any(|l| l.contains("unit/")));
    }

    #[test]
    fn a_skipped_step_and_a_step_with_no_result_are_coderhelms() {
        let p = Plan {
            steps: vec![
                Step {
                    kind: Kind::Install,
                    dir: "web".into(),
                    cmd: "cd 'web' && npm ci".into(),
                    needs: None,
                    deps: vec!["web/package.json".into()],
                },
                Step {
                    kind: Kind::Check,
                    dir: "web".into(),
                    cmd: "cd 'web' && npm run typecheck".into(),
                    needs: Some(0),
                    deps: vec![],
                },
            ],
            left_out: vec![],
        };
        let out = format!(
            "{}\nnpm ERR! network\n{STEP_MARK} 1 1\n{STEP_MARK} 2 -1\n",
            header(1)
        );
        let v = judge(&p, &["web/src/a.ts".into()], &out);
        assert_eq!(v.outcome, Outcome::Incomplete);
        assert!(!v.blocks());
        assert!(v
            .md
            .contains("the change touches none of its dependency files"));
        assert!(v
            .md
            .contains("the steps after it in that package didn't run"));
        // The same install failing on a change to its manifest is the change's.
        let v = judge(&p, &["web/package.json".into()], &out);
        assert!(v.blocks());
        // No marker at all: the sandbox's.
        let v = judge(&p, &["web/src/a.ts".into()], "");
        assert_eq!(v.outcome, Outcome::Incomplete);
    }

    #[test]
    fn out_of_memory_and_a_filter_matching_nothing_never_block() {
        assert!(not_started(137, "").is_some());
        assert!(not_started(1, "No test files found, exiting with code 1").is_some());
        assert!(not_started(1, "sh: 1: vitest: not found").is_some());
        assert!(not_started(1, "AssertionError: expected 2 to be 3").is_none());
        assert!(not_started(2, "src/a.ts(3,1): error TS2322").is_none());
    }

    #[test]
    fn script_skips_a_step_whose_install_failed_and_prints_each_code() {
        let s = script(&[
            Step {
                kind: Kind::Install,
                dir: ".".into(),
                cmd: "npm ci".into(),
                needs: None,
                deps: vec![],
            },
            Step {
                kind: Kind::Check,
                dir: ".".into(),
                cmd: "npm run typecheck".into(),
                needs: Some(0),
                deps: vec![],
            },
        ]);
        assert!(s.contains("if [ \"$ch_v1\" -eq 0 ]; then ( npm run typecheck )"));
        assert!(s.contains("else ch_v2=-1; fi"));
        assert!(s.contains(&format!("echo \"{STEP_MARK} 2 $ch_v2\"")));
        assert!(s.ends_with("[ \"$ch_v1\" -eq 0 ] && [ \"$ch_v2\" -eq 0 ]"));
    }
}
