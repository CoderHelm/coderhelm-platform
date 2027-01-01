//! The checks every CoderHelm path runs on a change, planned and judged one
//! way: the review's verification (`review_verify`), the coder's
//! run_checks and settle build, the dependency fix's probes and a bug fix's
//! unit test before and after.
//!
//! The coder paths used to read one command for the whole repository: the
//! root manifest's install and scripts, a type-check line from any workflow
//! and the first unit-test line of any workflow, with the changed test files
//! appended. A change in a subfolder package then ran at the root, with
//! script names the root manifest doesn't have, and an end-to-end spec went
//! to a unit-test runner. The command broke before testing anything, the
//! coder read that as its change failing, and spent a fix round on it.
//!
//! Now each path plans with [`Repo::plan`] (each changed file's package, its
//! install and checks in its folder, only scripts its manifest has, the line
//! CI runs for that folder) and reads the run with [`judge`]: a step that
//! couldn't start (a missing script or runner, an install the change has
//! nothing to do with, exit 127 or 137, a filter that matched no test) is
//! CoderHelm's own problem, reported once and never a failed check. Only a
//! check or test that ran and failed is the change's.

use std::collections::HashMap;

use common::browser_suite::{part_command, suite_of, Suite};
use common::e2e::test_package;

use super::checks::{self, CheckKind};
use super::review_verify::{self as rv, Kind, Plan, StepRead};
use crate::clients::github::GitHubClient;

/// What the planner reads of a repository at one commit: every path, the
/// CI workflows as `(path, text)`, and the manifests a plan reads.
#[derive(Debug, Clone, Default)]
pub struct Repo {
    pub tree: Vec<String>,
    pub workflows: Vec<(String, String)>,
    pub texts: HashMap<String, String>,
}

impl Repo {
    /// The repository at `git_ref`, with the manifests `changed` needs.
    /// `None` when its tree can't be read.
    pub async fn load(
        github: &GitHubClient,
        owner: &str,
        repo: &str,
        git_ref: &str,
        changed: &[String],
    ) -> Option<Self> {
        let tree: Vec<String> = github
            .get_tree(owner, repo, git_ref)
            .await
            .ok()?
            .into_iter()
            .map(|e| e.path)
            .collect();
        let workflows = read_workflows(github, owner, repo, git_ref).await;
        let mut texts: HashMap<String, String> = HashMap::new();
        for p in common::test_env::script_files(None, &tree, changed) {
            if let Ok(t) = github.read_file(owner, repo, &p, git_ref).await {
                texts.insert(p, t);
            }
        }
        Some(Self {
            tree,
            workflows,
            texts,
        })
    }

    pub fn read(&self, path: &str) -> Option<String> {
        self.texts.get(path).cloned()
    }

    /// The checks for `changed`, each in its package (`review_verify::plan`).
    pub fn plan(&self, changed: &[String]) -> Plan {
        rv::plan(&self.tree, changed, &self.workflows, &|p| self.read(p))
    }

    /// Adds to `plan` the install of each package folder in `dirs` it doesn't
    /// install yet. CI's lint runs in every package it covers, not only the
    /// changed one: without its packages, the linter isn't there to start.
    pub fn add_installs(&self, plan: &mut Plan, dirs: &[String]) {
        for dir in dirs {
            let manifest = rv::join(dir, "package.json");
            let Some(pkg) =
                test_package::package_of(&self.tree, &manifest, &|p: &str| self.read(p))
            else {
                continue;
            };
            let at = test_package::install_dir(&pkg);
            let shown = rv::shown_dir(&at);
            if plan
                .steps
                .iter()
                .any(|s| s.kind == Kind::Install && s.dir == shown)
            {
                continue;
            }
            let Some(cmd) = rv::in_dir(&at, &test_package::install_cmd(&pkg)) else {
                continue;
            };
            let mut deps = vec![manifest];
            deps.extend(pkg.lockfile.clone());
            plan.steps.push(rv::Step {
                kind: Kind::Install,
                dir: shown,
                cmd,
                needs: None,
                deps,
            });
        }
    }

    /// [`Self::plan`] with each changed Node package's whole unit suite
    /// added, through its own `test` script: a dependency bump reaches
    /// every caller, not only a changed test.
    pub fn plan_with_suites(&self, changed: &[String]) -> Plan {
        let mut plan = self.plan(changed);
        let read = |p: &str| self.read(p);
        let mut dirs: Vec<String> = Vec::new();
        for f in changed {
            if let Some((dir, "package.json")) = rv::package_of(&self.tree, f) {
                if !dirs.contains(&dir) {
                    dirs.push(dir);
                }
            }
        }
        for dir in dirs {
            let manifest = rv::join(&dir, "package.json");
            let Some(pkg) = test_package::package_of(&self.tree, &manifest, &read) else {
                continue;
            };
            // The sandbox's own reading of the package's suite: a browser
            // one is CI's (`common::browser_suite`).
            let text = self.read(&manifest).unwrap_or_default();
            let run = rv::run_word(pkg.manager);
            let pm = run.split(' ').next().unwrap_or("npm");
            let suite = match suite_of(&dir, &text) {
                Suite::Unit { name, .. } if name == "test" => format!("{run} test"),
                Suite::Unit { name, .. } => format!("{run} {name}"),
                Suite::Parts(parts) => parts
                    .iter()
                    .map(|p| part_command(pm, p))
                    .collect::<Vec<_>>()
                    .join(" && "),
                Suite::Browser => continue,
                Suite::None => {
                    plan.left_out.push(format!(
                        "`{}`: its manifest has no `test` script, so its unit suite isn't run \
                         here and CI's result stands for it",
                        rv::shown_dir(&dir)
                    ));
                    continue;
                }
            };
            let install = rv::in_dir(
                &test_package::install_dir(&pkg),
                &test_package::install_cmd(&pkg),
            );
            let needs = plan
                .steps
                .iter()
                .position(|s| Some(&s.cmd) == install.as_ref());
            let Some(cmd) = rv::in_dir(&dir, &suite) else {
                continue;
            };
            if !plan.steps.iter().any(|s| s.cmd == cmd) {
                plan.steps.push(rv::Step {
                    kind: Kind::Test,
                    dir: rv::shown_dir(&dir),
                    cmd,
                    needs,
                    deps: Vec::new(),
                });
            }
        }
        plan
    }

    /// The unit-test line CI runs in the package folder `dir` (its script
    /// read through and present), run in the folder CI runs it in. `None`
    /// when no workflow runs one there.
    pub fn ci_test_line(&self, dir: &str) -> Option<String> {
        let read = |p: &str| self.read(p);
        rv::workflow_lines(&self.workflows)
            .into_iter()
            .find_map(|(at, line)| {
                // With a variable only CI sets, a file added to the line can
                // land where its value belongs.
                if !super::is_test_cmd(&line)
                    || line.contains("&&")
                    || line.contains(';')
                    || line.contains('$')
                {
                    return None;
                }
                let first = line.split_whitespace().next().unwrap_or("");
                let lands = if matches!(first, "npm" | "pnpm" | "yarn" | "bun") {
                    common::test_env::resolve_script(&line, &at, &self.tree, &read)?.0
                } else {
                    at.clone()
                };
                (lands.trim_end_matches('/') == dir.trim_end_matches('/'))
                    .then(|| rv::in_dir(&at, &line))
                    .flatten()
            })
    }

    /// Whether the repository has anything the planner checks: a package
    /// manifest anywhere in it.
    pub fn has_packages(&self) -> bool {
        self.tree.iter().any(|p| {
            !p.contains("node_modules/")
                && rv::MANIFESTS
                    .iter()
                    .any(|m| p == m || p.ends_with(&format!("/{m}")))
        })
    }

    /// The root package's install, for a command the coder runs from the
    /// root: its package manager from the lockfile the root commits.
    pub fn root_install(&self) -> Option<String> {
        let has = |p: &str| self.tree.iter().any(|x| x == p);
        if has("package.json") {
            return Some(
                if has("pnpm-lock.yaml") {
                    "corepack enable && pnpm install --frozen-lockfile"
                } else if has("yarn.lock") {
                    "corepack enable && yarn install --frozen-lockfile"
                } else {
                    "npm ci --no-audit --no-fund"
                }
                .to_string(),
            );
        }
        if has("requirements.txt") {
            return Some("pip install -r requirements.txt".into());
        }
        if has("pyproject.toml") {
            return Some("pip install -e .".into());
        }
        None
    }
}

/// The CI workflow files at `git_ref`, as `(path, text)`.
pub async fn read_workflows(
    github: &GitHubClient,
    owner: &str,
    repo: &str,
    git_ref: &str,
) -> Vec<(String, String)> {
    let mut workflows: Vec<(String, String)> = Vec::new();
    if let Ok(entries) = github
        .list_directory(owner, repo, ".github/workflows", git_ref)
        .await
    {
        for e in entries
            .iter()
            .filter(|e| e.name.ends_with(".yml") || e.name.ends_with(".yaml"))
        {
            if let Ok(t) = github.read_file(owner, repo, &e.path, git_ref).await {
                workflows.push((e.path.clone(), t));
            }
        }
    }
    workflows
}

/// The unit-test line CI runs for `files`, to narrow to each file by its
/// path from the root: only when they all sit in the root package and CI
/// runs a unit-test line there ([`Repo::ci_test_line`]). A subfolder
/// package's file runs through its own package's script instead
/// (`common::test_env::package_test_command`), which narrows it by its
/// path in that folder.
pub fn ci_test_for(repo: &Repo, files: &[String]) -> Option<String> {
    if files.is_empty()
        || !files
            .iter()
            .all(|f| rv::package_of(&repo.tree, f).is_some_and(|(d, _)| d.is_empty()))
    {
        return None;
    }
    repo.ci_test_line("")
}

/// The plan for `changed` at `git_ref`, with the repository's Terraform
/// validated when no package check was planned. `suites`: each changed
/// package's whole unit suite too ([`Repo::plan_with_suites`]). `None` when
/// the tree can't be read.
pub async fn read(
    github: &GitHubClient,
    owner: &str,
    repo: &str,
    git_ref: &str,
    changed: &[String],
    suites: bool,
) -> Option<Plan> {
    let r = Repo::load(github, owner, repo, git_ref, changed).await?;
    let mut plan = if suites {
        r.plan_with_suites(changed)
    } else {
        r.plan(changed)
    };
    if !plan.steps.iter().any(|s| s.kind != Kind::Install) {
        // Infrastructure with no package manifest: validate its modules.
        if let Some(tf) = super::terraform::detect(github, owner, repo, git_ref, &[]).await {
            plan.steps.push(rv::Step {
                kind: Kind::Check,
                dir: ".".into(),
                cmd: tf.validate_cmd(),
                needs: None,
                deps: Vec::new(),
            });
        }
    }
    Some(plan)
}

/// [`Repo::add_installs`] for the folders CI's own `steps` run in, read at
/// `git_ref`. The plan is left as it is when the repository can't be read.
pub async fn install_for(
    github: &GitHubClient,
    (owner, repo, git_ref): (&str, &str, &str),
    plan: &mut Plan,
    steps: &[checks::Step],
) {
    let dirs = checks::node_dirs(steps);
    if dirs.is_empty() {
        return;
    }
    let manifests: Vec<String> = dirs.iter().map(|d| rv::join(d, "package.json")).collect();
    if let Some(r) = Repo::load(github, owner, repo, git_ref, &manifests).await {
        r.add_installs(plan, &dirs);
    }
}

/// The plan's steps as sandbox check steps, in order.
pub fn steps(plan: &Plan) -> Vec<checks::Step> {
    plan.steps.iter().map(step).collect()
}

fn step(s: &rv::Step) -> checks::Step {
    let (kinds, scope) = match s.kind {
        Kind::Install => (vec![], format!("package `{}`", s.dir)),
        Kind::Check => {
            let k = checks::kinds_of(&s.cmd);
            (
                if k.is_empty() {
                    vec![CheckKind::Build]
                } else {
                    k
                },
                format!("the changed package `{}`, in its folder", s.dir),
            )
        }
        Kind::Test => (
            vec![CheckKind::Tests],
            if s.cmd.ends_with(" test") {
                format!("package `{}`'s unit suite, with its own test script", s.dir)
            } else {
                format!(
                    "only the test files this change touched, with package `{}`'s own test \
                     script",
                    s.dir
                )
            },
        ),
    };
    checks::Step {
        kinds,
        cmd: s.cmd.clone(),
        scope: Some(scope),
    }
}

/// What a check run came to, step by step.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Judged {
    /// Each step's exit code as a verdict: `Some(0)` passed, `Some(n)`
    /// failed because of the change, `None` didn't run or couldn't (its
    /// reason is in `reads` and `own`).
    pub codes: Vec<Option<i32>>,
    pub reads: Vec<StepRead>,
    /// CoderHelm's own problems, one line each.
    pub own: Vec<String>,
    /// A build, type-check, test or install step failed because of the
    /// change. A lint or format step's failure is reported, never this.
    pub failed: bool,
    /// One of CoderHelm's own problems is on a step that isn't lint or
    /// format: that part of the change went unchecked.
    pub own_unchecked: bool,
}

/// Reads a run of `checks::script(steps)`. A step the plan made is read
/// with what the plan knows of it (its install, its dependency files); a
/// step from elsewhere (CI's lint line, the verification set) by its own
/// exit code and output. A step whose install didn't pass never ran on its
/// own terms, and is said with the install.
pub fn judge(plan: &Plan, steps: &[checks::Step], changed: &[String], output: &str) -> Judged {
    let codes = checks::step_results(output, steps.len());
    let texts = failing_texts(steps, &codes, output);
    let mut reads: Vec<StepRead> = Vec::with_capacity(steps.len());
    for (i, s) in steps.iter().enumerate() {
        let planned = plan.steps.iter().find(|p| p.cmd == s.cmd);
        let kind = planned.map(|p| p.kind).unwrap_or(if s.kinds.is_empty() {
            Kind::Install
        } else if s.kinds.contains(&CheckKind::Tests) {
            Kind::Test
        } else {
            Kind::Check
        });
        let install_down = planned
            .and_then(|p| p.needs)
            .and_then(|n| plan.steps.get(n))
            .and_then(|inst| steps[..i].iter().position(|x| x.cmd == inst.cmd))
            .is_some_and(|j| reads[j] != StepRead::Passed);
        let deps: &[String] = planned.map(|p| p.deps.as_slice()).unwrap_or(&[]);
        let read = if install_down && codes[i] != Some(0) {
            StepRead::Skipped
        } else {
            rv::read_step(kind, deps, codes[i], &texts[i], changed)
        };
        reads.push(read);
    }
    let mut own = Vec::new();
    let mut failed = false;
    let mut own_unchecked = false;
    for (s, r) in steps.iter().zip(&reads) {
        match r {
            StepRead::Failed(_) if !s.advisory() => failed = true,
            StepRead::Own(why) => {
                own_unchecked |= !s.advisory();
                own.push(format!(
                    "`{}` ({}): {why}",
                    common::truncate_str(&s.cmd, 200),
                    s.label()
                ));
            }
            _ => {}
        }
    }
    let codes = reads
        .iter()
        .map(|r| match r {
            StepRead::Passed => Some(0),
            StepRead::Failed(c) => Some(*c),
            _ => None,
        })
        .collect();
    Judged {
        codes,
        reads,
        own,
        failed,
        own_unchecked,
    }
}

/// Each step that reported a result, with the failures its output names:
/// what `common::whose_failure` compares with the code before the change. A
/// step that couldn't start, or whose install didn't pass, has none.
pub fn step_runs(
    steps: &[checks::Step],
    judged: &Judged,
    output: &str,
) -> Vec<super::proof::StepSeen> {
    let codes = checks::step_results(output, steps.len());
    let texts = failing_texts(steps, &codes, output);
    steps
        .iter()
        .zip(&judged.codes)
        .zip(&texts)
        .filter_map(|((s, c), text)| {
            Some(super::proof::StepSeen {
                kinds: s.kinds.clone(),
                run: common::whose_failure::StepRun::of(&s.cmd, (*c)?, text),
            })
        })
        .collect()
}

impl Judged {
    /// One line per step for the coder, the proof check and the pull
    /// request: a step that couldn't run says why, and whose problem it is.
    pub fn lines(&self, steps: &[checks::Step]) -> Vec<String> {
        steps
            .iter()
            .zip(&self.reads)
            .zip(&self.codes)
            .map(|((s, r), c)| match r {
                StepRead::Own(why) => format!(
                    "- {}: not run, CoderHelm's own problem ({why}), `{}`",
                    s.label(),
                    common::truncate_str(&s.cmd, 300)
                ),
                StepRead::Skipped => format!(
                    "- {}: not run, its package's install didn't pass, `{}`",
                    s.label(),
                    common::truncate_str(&s.cmd, 300)
                ),
                _ => checks::result_line(s, *c),
            })
            .collect()
    }

    /// The push gate's reason when part of the change went unchecked for
    /// CoderHelm's own problem: the commit says `Unverified:`, never red.
    pub fn unchecked_reason(&self) -> Option<String> {
        (self.own_unchecked && !self.failed).then(|| {
            format!(
                "CoderHelm's own check couldn't run ({})",
                self.own.join("; ")
            )
        })
    }
}

/// What the coder is told of CoderHelm's own problems not told before
/// (`told` keeps them): once each, as a tool problem, never as a failure
/// to fix. `None` when there is nothing new.
pub fn own_note(own: &[String], told: &mut Vec<String>) -> Option<String> {
    let new: Vec<&String> = own.iter().filter(|o| !told.contains(o)).collect();
    if new.is_empty() {
        return None;
    }
    let mut note = String::from(
        "Part of the checks couldn't run, and that is CoderHelm's own problem, not your \
         change's. Don't change code for it and don't call run_checks again for it: CoderHelm \
         reports it on the pull request, and CI runs that part.",
    );
    for o in new {
        note.push_str(&format!("\n- {o}"));
        told.push(o.clone());
    }
    Some(note)
}

/// Each step's output when it failed, from `checks::script`'s output: the
/// text under its `--- <label> failed (exit <n>), last output ---` header,
/// in step order. Empty for a step that passed or whose header the
/// output's tail no longer holds.
fn failing_texts(steps: &[checks::Step], codes: &[Option<i32>], output: &str) -> Vec<String> {
    let heads = steps
        .iter()
        .zip(codes)
        .map(|(s, c)| {
            c.filter(|c| *c != 0)
                .map(|c| format!("--- {} failed (exit {c}), last output ---", s.label()))
        })
        .collect();
    texts_under(heads, output, checks::SUMMARY)
}

/// The text under each step's header (`None`: no header to look for),
/// found in step order, up to the next header or `stop`.
fn texts_under(heads: Vec<Option<String>>, output: &str, stop: &str) -> Vec<String> {
    let mut found: Vec<(usize, usize, usize)> = Vec::new();
    let mut from = 0;
    for (i, head) in heads.iter().enumerate() {
        let Some(head) = head else { continue };
        if let Some(at) = output[from..].find(head.as_str()) {
            let start = from + at;
            found.push((i, start, start + head.len()));
            from = start + head.len();
        }
    }
    let mut texts = vec![String::new(); heads.len()];
    for (k, (i, _, body)) in found.iter().enumerate() {
        let end = found
            .get(k + 1)
            .map(|(_, s, _)| *s)
            .or_else(|| output[*body..].find(stop).map(|s| body + s))
            .unwrap_or(output.len());
        texts[*i] = output[*body..end].trim().to_string();
    }
    texts
}

/// The steps that run the changed unit tests of `plan` on their own, with
/// their packages' installs, for `test_package::sandbox_script` (kinds
/// `install` and `unit`). `Err` says why none can: no package test script
/// runs them, or they are end-to-end specs.
pub fn unit_steps(plan: &Plan) -> Result<Vec<test_package::Step>, String> {
    if !plan.steps.iter().any(|s| s.kind == Kind::Test) {
        return Err(plan.left_out.first().cloned().unwrap_or_else(|| {
            "no package's own test script runs the new tests on their own".to_string()
        }));
    }
    Ok(plan
        .steps
        .iter()
        .filter_map(|s| match s.kind {
            Kind::Install => Some(test_package::Step {
                kind: "install",
                cmd: s.cmd.clone(),
            }),
            Kind::Test => Some(test_package::Step {
                kind: "unit",
                cmd: s.cmd.clone(),
            }),
            Kind::Check => None,
        })
        .collect())
}

/// The new unit tests' result from a run of [`unit_steps`]: `Some(0)` all
/// passed, `Some(n)` one ran and failed. `Err` when CoderHelm couldn't run
/// them (an install the change has nothing to do with, a runner or script
/// missing, no result), and why: that is never a test that failed.
pub fn unit_result(
    plan: &Plan,
    steps: &[test_package::Step],
    codes: &[Option<i32>],
    output: &str,
    changed: &[String],
) -> Result<Option<i32>, String> {
    let heads = steps
        .iter()
        .zip(codes)
        .map(|(s, c)| {
            c.filter(|c| *c != 0)
                .map(|c| format!("--- {} failed (exit {c}) ---", s.kind))
        })
        .collect();
    let texts = texts_under(heads, output, test_package::STEP_MARK);
    let mut failed = None;
    for (i, s) in steps.iter().enumerate() {
        let planned = plan.steps.iter().find(|p| p.cmd == s.cmd);
        let kind = planned.map_or(Kind::Test, |p| p.kind);
        let deps: &[String] = planned.map(|p| p.deps.as_slice()).unwrap_or(&[]);
        let code = codes.get(i).copied().flatten();
        match rv::read_step(kind, deps, code, &texts[i], changed) {
            StepRead::Passed => {}
            StepRead::Own(why) => {
                return Err(format!(
                    "CoderHelm's own problem: `{}`: {why}",
                    common::truncate_str(&s.cmd, 200)
                ))
            }
            StepRead::Failed(c) if kind == Kind::Install => {
                // The change's install broke: no test ran to fail.
                return Err(format!(
                    "the install `{}` failed (exit {c})",
                    common::truncate_str(&s.cmd, 200)
                ));
            }
            StepRead::Failed(c) => {
                failed.get_or_insert(c);
            }
            StepRead::Skipped => {}
        }
    }
    Ok(Some(failed.unwrap_or(0)))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn repo(files: &[(&str, &str)], workflow: Option<&str>) -> Repo {
        Repo {
            tree: files.iter().map(|(p, _)| p.to_string()).collect(),
            workflows: workflow
                .map(|w| vec![(".github/workflows/ci.yml".to_string(), w.to_string())])
                .unwrap_or_default(),
            texts: files
                .iter()
                .filter(|(_, t)| !t.is_empty())
                .map(|(p, t)| (p.to_string(), t.to_string()))
                .collect(),
        }
    }

    fn run(steps: &[checks::Step], codes: &[(usize, i32, &str)]) -> String {
        let mut out = String::new();
        for (n, c, text) in codes {
            if *c != 0 {
                out.push_str(&format!(
                    "--- {} failed (exit {c}), last output ---\n{text}\n",
                    steps[*n - 1].label()
                ));
            }
        }
        out.push_str("=== CoderHelm check summary ===\n");
        for n in 1..=steps.len() {
            let c = codes.iter().find(|(k, _, _)| *k == n).map_or(0, |x| x.1);
            out.push_str(&format!("CODERHELM_STEP {n} {c}\n"));
        }
        out
    }

    #[test]
    fn a_missing_script_reads_as_coderhelms_and_a_type_error_as_the_changes() {
        let r = repo(
            &[
                ("package.json", r#"{"scripts":{}}"#),
                ("web/package.json", r#"{"scripts":{"typecheck":"tsc"}}"#),
                ("web/package-lock.json", ""),
                ("web/src/a.ts", ""),
            ],
            None,
        );
        let changed = vec!["web/src/a.ts".to_string()];
        let plan = r.plan(&changed);
        let steps = steps(&plan);
        assert_eq!(steps[1].cmd, "cd 'web' && npm run typecheck");
        assert_eq!(steps[1].kinds, vec![CheckKind::Typecheck]);

        let out = run(&steps, &[(2, 1, "npm error Missing script: \"typecheck\"")]);
        let j = judge(&plan, &steps, &changed, &out);
        assert!(!j.failed);
        assert_eq!(j.codes, vec![Some(0), None]);
        assert_eq!(j.own.len(), 1);
        assert!(j.unchecked_reason().unwrap().contains("Missing script"));
        let mut told = Vec::new();
        assert!(own_note(&j.own, &mut told).is_some());
        assert!(own_note(&j.own, &mut told).is_none(), "told once");

        let out = run(&steps, &[(2, 2, "src/a.ts(1,1): error TS2322")]);
        let j = judge(&plan, &steps, &changed, &out);
        assert!(j.failed);
        assert_eq!(j.codes, vec![Some(0), Some(2)]);
        assert!(j.unchecked_reason().is_none());
    }

    #[test]
    fn a_step_after_an_unrelated_failed_install_is_said_with_it() {
        let r = repo(
            &[
                ("web/package.json", r#"{"scripts":{"typecheck":"tsc"}}"#),
                ("web/src/a.ts", ""),
            ],
            None,
        );
        let changed = vec!["web/src/a.ts".to_string()];
        let plan = r.plan(&changed);
        let steps = steps(&plan);
        let out = run(
            &steps,
            &[(1, 1, "npm error network"), (2, 1, "sh: tsc: not found")],
        );
        let j = judge(&plan, &steps, &changed, &out);
        assert!(!j.failed);
        assert_eq!(j.reads[1], StepRead::Skipped);
        assert!(j.own[0].contains("touches none of its dependency files"));
        assert!(j.lines(&steps)[1].contains("its package's install didn't pass"));
    }

    #[test]
    fn suites_run_through_the_packages_own_test_script_and_ci_lines_by_folder() {
        let r = repo(
            &[
                ("api/package.json", r#"{"scripts":{"test":"vitest run"}}"#),
                ("api/package-lock.json", ""),
                ("e2e/package.json", r#"{"scripts":{"test":"playwright test"}}"#),
                ("e2e/package-lock.json", ""),
            ],
            Some(
                "on: pull_request\njobs:\n  t:\n    defaults:\n      run:\n        working-directory: api\n    steps:\n      - run: npm test\n",
            ),
        );
        let changed = vec![
            "api/package-lock.json".to_string(),
            "e2e/package-lock.json".to_string(),
        ];
        let plan = r.plan_with_suites(&changed);
        let tests: Vec<&str> = plan
            .steps
            .iter()
            .filter(|s| s.kind == Kind::Test)
            .map(|s| s.cmd.as_str())
            .collect();
        assert_eq!(tests, ["cd 'api' && npm run test"]);
        assert!(plan.steps.iter().all(|s| !s.cmd.contains("playwright")));
        assert_eq!(
            r.ci_test_line("api").as_deref(),
            Some("cd 'api' && npm test")
        );
        assert_eq!(r.ci_test_line("e2e"), None);
        assert_eq!(r.ci_test_line(""), None);
    }

    /// A file is added at the end of CI's test line. Where the line ends in
    /// an option whose value only CI has, the report would go to that file.
    #[test]
    fn a_test_line_with_a_variable_is_never_given_files() {
        let line = |run: &str| {
            let ci = format!("on: pull_request\njobs:\n  t:\n    steps:\n      - run: {run}\n");
            let files = [
                ("package.json", r#"{"scripts":{"test":"jest"}}"#),
                ("package-lock.json", ""),
            ];
            repo(&files, Some(&ci)).ci_test_line("")
        };
        assert!(line("npx jest --ci").is_some_and(|l| l.ends_with("npx jest --ci")));
        assert_eq!(line("npx jest --json --outputFile $REPORT"), None);
    }

    #[test]
    fn every_folder_the_ci_lint_runs_in_is_installed_once() {
        let r = repo(
            &[
                ("package.json", "{}"),
                ("pnpm-lock.yaml", ""),
                ("pnpm-workspace.yaml", "packages:\n  - apps/*\n"),
                (
                    "apps/web/package.json",
                    "{\"scripts\":{\"lint\":\"eslint .\"}}",
                ),
                ("apps/web/src/a.ts", ""),
                ("e2e/package.json", "{\"scripts\":{\"lint\":\"eslint .\"}}"),
                ("e2e/pnpm-lock.yaml", ""),
            ],
            None,
        );
        let lint = checks::Step {
            kinds: vec![CheckKind::Lint],
            cmd: "(cd 'e2e' && pnpm lint) &&\n(cd './apps/web' && pnpm lint) &&\npnpm --filter web lint".into(),
            scope: None,
        };
        let dirs = checks::node_dirs(std::slice::from_ref(&lint));
        assert_eq!(dirs, vec!["e2e", "apps/web", ""]);
        // A change in the app only: its workspace's install was planned, the
        // other package's was not, so its linter wasn't there.
        let mut plan = r.plan(&["apps/web/src/a.ts".to_string()]);
        let installs = |p: &Plan| -> Vec<String> {
            p.steps
                .iter()
                .filter(|s| s.kind == Kind::Install)
                .map(|s| s.dir.clone())
                .collect()
        };
        let before = installs(&plan);
        assert!(!before.contains(&"e2e".to_string()), "{before:?}");
        r.add_installs(&mut plan, &dirs);
        let after = installs(&plan);
        assert_eq!(after.len(), before.len() + 1, "{after:?}");
        assert!(after.contains(&"e2e".to_string()));
        // A command that runs no Node package needs none.
        let ruff = checks::Step {
            cmd: "(cd 'api' && ruff check .)".into(),
            ..lint
        };
        assert!(checks::node_dirs(&[ruff]).is_empty());
    }

    #[test]
    fn root_install_follows_the_root_lockfile() {
        let r = repo(&[("package.json", "{}"), ("pnpm-lock.yaml", "")], None);
        assert_eq!(
            r.root_install().as_deref(),
            Some("corepack enable && pnpm install --frozen-lockfile")
        );
        assert!(r.has_packages());
        let r = repo(&[("svc/go.mod", "")], None);
        assert!(r.root_install().is_none());
        assert!(r.has_packages());
        assert!(!repo(&[("main.tf", "")], None).has_packages());
    }
}
