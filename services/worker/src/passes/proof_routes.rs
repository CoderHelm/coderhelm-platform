//! Runs a test's repeat proof along its routes
//! (`common::e2e::proof_routes`): the sandbox against the preview, against
//! staging, against the app started in the sandbox, then CI. Each route's
//! result is kept on the run (`proof_routes`), one route per call for the
//! sandbox routes and one step per call for CI, so a sweep moves it on
//! without holding a look for long.

use std::collections::HashMap;

use common::e2e::proof_routes::{self as pr, CiNext, CiRun, Outcome, Plan, Route};
use common::e2e::test_package;
use serde_json::Value;
use tracing::{info, warn};

use super::attr_s;
use super::ci_repro::Target;
use crate::clients::github::GitHubClient;
use crate::WorkerState;

/// The plan kept on the run, if any.
pub(crate) async fn load(state: &WorkerState, team_id: &str, run_id: &str) -> Option<Plan> {
    let item = state
        .dynamo
        .get_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", attr_s(team_id))
        .key("run_id", attr_s(run_id))
        .projection_expression("#f")
        .expression_attribute_names("#f", pr::FIELD)
        .send()
        .await
        .ok()?;
    item.item()?
        .get(pr::FIELD)
        .and_then(|v| v.as_s().ok())
        .and_then(|j| Plan::of_json(j))
}

pub(crate) async fn save(state: &WorkerState, team_id: &str, run_id: &str, plan: &Plan) {
    if let Err(e) = state
        .dynamo
        .update_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", attr_s(team_id))
        .key("run_id", attr_s(run_id))
        .condition_expression("attribute_exists(run_id)")
        .update_expression("SET #f = :v")
        .expression_attribute_names("#f", pr::FIELD)
        .expression_attribute_values(":v", attr_s(&plan.to_json()))
        .send()
        .await
    {
        warn!(run_id, error = %aws_sdk_dynamodb::error::DisplayErrorContext(&e), "Could not keep the repeat proof's routes on the run");
    }
}

/// Moves the repeat proof of `tests` on `t.head` on by one route (or one CI
/// step) and keeps it. A new head starts a new plan.
pub(crate) async fn advance(
    state: &WorkerState,
    github: &GitHubClient,
    t: Target<'_>,
    tests: &[String],
    repeat: u32,
) -> Plan {
    let mut plan = load(state, t.team_id, t.run_id)
        .await
        .filter(|p| p.head == t.head)
        .unwrap_or_else(|| Plan::new(t.head, tests, repeat));
    let now = chrono::Utc::now().to_rfc3339();
    if let Some(route) = plan.next() {
        let outcome = match route {
            Route::Ci => start_ci(state, github, t, &mut plan).await,
            sandbox => sandbox_route(state, github, t, &plan, sandbox).await,
        };
        info!(
            run_id = t.run_id,
            ?route,
            ?outcome,
            "Repeat proof: a route was tried"
        );
        plan.record(route, outcome, &now);
    } else if matches!(plan.verdict(), pr::Verdict::Pending) {
        if let Some(outcome) = step_ci(github, t, &mut plan).await {
            info!(
                run_id = t.run_id,
                ?outcome,
                "Repeat proof: CI gave its result"
            );
            plan.record(Route::Ci, outcome, &now);
        }
    }
    save(state, t.team_id, t.run_id, &plan).await;
    plan
}

/// One sandbox route: the address it runs against, the command, the run.
async fn sandbox_route(
    state: &WorkerState,
    github: &GitHubClient,
    t: Target<'_>,
    plan: &Plan,
    route: Route,
) -> Outcome {
    let unavailable = |why: &str| Outcome::Unavailable { why: why.into() };
    if state.config.sandbox_bucket_name.is_empty() || state.config.sandbox_project_name.is_empty() {
        return unavailable("no sandbox in this install");
    }
    let (owner, repo, head) = (t.owner, t.repo, t.head);
    let test = plan.tests.first().cloned().unwrap_or_default();
    let (spec, title) = common::ci_repro::spec_and_title(&test);
    if spec.is_empty() {
        return unavailable("no test named to run");
    }
    let tree: Vec<String> = match github.get_tree(owner, repo, head).await {
        Ok(t) => t.into_iter().map(|e| e.path).collect(),
        Err(e) => return unavailable(&format!("the head's files couldn't be read ({e})")),
    };
    let Some(path) = tree
        .iter()
        .find(|p| p.ends_with(&spec) || p.ends_with(&format!("/{spec}")))
        .cloned()
    else {
        return unavailable(&format!("`{spec}` isn't a file on the head"));
    };
    let dir = test_package::package_dir(&tree, &path).unwrap_or_default();
    let mut texts: HashMap<String, String> = HashMap::new();
    let config = tree
        .iter()
        .find(|p| {
            p.starts_with(dir.as_str())
                && p.rsplit('/')
                    .next()
                    .unwrap_or("")
                    .starts_with("playwright.config")
        })
        .cloned();
    for p in [format!("{dir}/package.json"), "package.json".to_string()]
        .into_iter()
        .map(|p| p.trim_start_matches('/').to_string())
        .chain(config.clone())
    {
        if let Ok(text) = github.read_file(owner, repo, &p, head).await {
            texts.insert(p, text);
        }
    }
    let Some(pkg) = test_package::package_of(&tree, &path, &|p| texts.get(p).cloned())
        .filter(|p| p.runner == Some(test_package::Runner::Playwright))
    else {
        return unavailable("the spec's runner isn't Playwright, the one CoderHelm repeats");
    };
    let rel = path
        .strip_prefix(&format!("{}/", pkg.dir))
        .unwrap_or(&path)
        .to_string();
    let configured =
        super::ci_repro::test_address(state, t.team_id, &format!("{owner}/{repo}")).await;
    let (target, prelude) = match route {
        Route::Preview => {
            let preview = super::preview::load(state, t.team_id, t.run_id)
                .await
                .filter(|p| p.head == head && !p.url.trim().is_empty())
                .map(|p| p.url)
                .or_else(|| {
                    configured
                        .as_deref()
                        .filter(|c| c.contains("{pr}"))
                        .map(|c| c.replace("{pr}", &t.pr.to_string()))
                });
            match preview {
                Some(u) => (u, String::new()),
                None => return unavailable("no preview address for this head"),
            }
        }
        Route::Staging => {
            match super::ci_repro::base_address(
                github,
                (owner, repo, head),
                &tree,
                configured.as_deref(),
            )
            .await
            {
                Some(u) => (u, String::new()),
                None => {
                    return unavailable(
                        "no staging address in the Tests settings or the end-to-end setup",
                    )
                }
            }
        }
        _ => {
            let pkg_json = texts
                .get(format!("{}/package.json", pkg.dir).trim_start_matches('/'))
                .cloned()
                .unwrap_or_default();
            let cfg = config
                .as_ref()
                .and_then(|c| texts.get(c))
                .map(String::as_str);
            let Some(app) = pr::local_app(&pkg_json, cfg) else {
                return unavailable(
                    "the package has no dev, start or preview script to serve the app",
                );
            };
            let Some(prelude) = pr::local_prelude(
                &app,
                match pkg.manager {
                    test_package::Manager::Npm => "npm",
                    test_package::Manager::Pnpm => "pnpm",
                    test_package::Manager::Yarn => "yarn",
                    test_package::Manager::Bun => "bun",
                },
            ) else {
                return unavailable("the start script's name can't be run as is");
            };
            (format!("http://localhost:{}", app.port), prelude)
        }
    };
    let Some(cmd) = pr::repeat_cmd(&pkg.dir, &rel, &title, &target, plan.repeat, &prelude) else {
        return unavailable(&format!("`{target}` can't be run against"));
    };
    let install = test_package::install_cmd(&pkg);
    let ctx = common::agent_policy::GateCtx::new(t.team_id, common::agent_policy::Agent::Coder)
        .repo(&format!("{owner}/{repo}"))
        .run(t.run_id);
    let gate = crate::agent::policy::gate(state, ctx, None);
    for c in [&install, &cmd] {
        if !matches!(
            gate.check_command(c, "Repeat the affected test to prove the fix")
                .await,
            common::agent_policy::Outcome::Run { .. }
        ) {
            return unavailable("the team's agent permissions don't allow the repeat command");
        }
    }
    crate::agent::policy::learn_repo_hosts(state, github, t.team_id, owner, repo).await;
    let sandbox = crate::clients::sandbox::SandboxClient::new(
        &state.codebuild,
        &state.s3,
        &state.logs,
        &state.config.sandbox_bucket_name,
        &state.config.sandbox_project_name,
    )
    .with_egress(crate::agent::policy::sandbox_egress(state, t.team_id).await)
    .with_run_page(state, t.team_id, t.run_id);
    let source = match sandbox
        .ensure_source(t.run_id, head, || {
            github.download_tarball(owner, repo, head)
        })
        .await
    {
        Ok(k) => k,
        Err(e) => {
            return unavailable(&format!(
                "the branch couldn't be prepared in the sandbox ({e})"
            ))
        }
    };
    let script = common::ci_repro::script(&[("install", install), ("proof", cmd)]);
    let node = super::detect_node_version(github, owner, repo, t.branch).await;
    match sandbox
        .run_checks(
            &source,
            &script,
            node.as_deref(),
            None,
            crate::clients::sandbox::step_deadline(None),
        )
        .await
    {
        Ok(o) if o.ran => match common::ci_repro::split(&o.output, "proof") {
            Some(out) => pr::outcome_of(&out, plan.repeat),
            None => unavailable("the run printed nothing"),
        },
        Ok(o) => unavailable(&format!("the sandbox gave no result ({})", o.reason)),
        Err(e) => unavailable(&format!("the sandbox couldn't run ({e})")),
    }
}

/// The end-to-end workflow that tests the head: the workflow of a
/// test-related check on it, else a workflow file named for end-to-end
/// tests on the default branch.
async fn e2e_workflow(
    github: &GitHubClient,
    owner: &str,
    repo: &str,
    head: &str,
) -> Option<(String, Option<u64>)> {
    let runs = github
        .list_check_runs_for_ref(owner, repo, head)
        .await
        .ok()
        .and_then(|v| v["check_runs"].as_array().cloned())
        .unwrap_or_default();
    let checks = common::e2e::check_gate::checks(&runs, &[]);
    for c in checks
        .iter()
        .filter(|c| common::e2e::check_gate::is_test_related(&c.name))
    {
        let Some(run) = c.run_id else { continue };
        if let Ok(r) = github.get_workflow_run(owner, repo, run).await {
            if let Some(p) = r["path"].as_str().filter(|p| !p.is_empty()) {
                return Some((p.to_string(), Some(run)));
            }
        }
    }
    let tree = github.get_tree(owner, repo, head).await.ok()?;
    tree.into_iter()
        .map(|e| e.path)
        .find(|p| {
            let low = p.to_ascii_lowercase();
            low.starts_with(".github/workflows/")
                && (low.contains("e2e") || low.contains("playwright") || low.contains("end-to-end"))
        })
        .map(|p| (p, None))
}

/// Starts the CI route: finds the workflow, reads how it repeats, and makes
/// the first step.
async fn start_ci(
    state: &WorkerState,
    github: &GitHubClient,
    t: Target<'_>,
    plan: &mut Plan,
) -> Outcome {
    let _ = state;
    let Some((workflow, run_id)) = e2e_workflow(github, t.owner, t.repo, t.head).await else {
        return Outcome::Unavailable {
            why: "the repository has no end-to-end workflow to run it on".into(),
        };
    };
    let yaml = github
        .read_file(t.owner, t.repo, &workflow, t.head)
        .await
        .unwrap_or_default();
    let way = pr::ci_way(&yaml);
    if way == pr::CiWay::Reruns && run_id.is_none() {
        return Outcome::Unavailable {
            why: format!("`{workflow}` has no manual start and no run on this head to re-run"),
        };
    }
    plan.ci = Some(CiRun {
        workflow,
        way: Some(way),
        started_at: chrono::Utc::now().to_rfc3339(),
        run_id: run_id.unwrap_or(0),
        ..Default::default()
    });
    match step_ci(github, t, plan).await {
        Some(done) => done,
        None => Outcome::Started {
            at: chrono::Utc::now().to_rfc3339(),
        },
    }
}

/// One CI step: start more runs, re-run, or read the result. `Some` once
/// CI gave one.
async fn step_ci(github: &GitHubClient, t: Target<'_>, plan: &mut Plan) -> Option<Outcome> {
    let tests = plan.tests.clone();
    let repeat = plan.repeat;
    let ci = plan.ci.as_mut()?;
    let file = ci
        .workflow
        .rsplit('/')
        .next()
        .unwrap_or(&ci.workflow)
        .to_string();
    let runs: Vec<Value> = match ci.way {
        Some(pr::CiWay::Reruns) => github
            .get_workflow_run(t.owner, t.repo, ci.run_id)
            .await
            .map(|r| vec![r])
            .unwrap_or_default(),
        _ => github
            .list_workflow_runs(t.owner, t.repo, &file, t.branch)
            .await
            .unwrap_or_default(),
    };
    match pr::ci_step(ci, t.head, &runs, repeat) {
        CiNext::Done(o) => Some(o),
        CiNext::Wait => None,
        CiNext::Rerun(id) => match github.rerun_workflow_run(t.owner, t.repo, id).await {
            Ok(()) => None,
            Err(e) => Some(Outcome::Unavailable {
                why: common::e2e::workflow_gate::dispatch_refusal(&e.to_string()),
            }),
        },
        CiNext::Dispatch(n) => {
            let way = ci.way.clone().unwrap_or(pr::CiWay::Reruns);
            let inputs = Value::Object(pr::ci_inputs(&way, &tests, repeat));
            for _ in 0..n {
                if let Err(e) = github
                    .dispatch_workflow(t.owner, t.repo, &file, t.branch, &inputs)
                    .await
                {
                    return Some(Outcome::Unavailable {
                        why: common::e2e::workflow_gate::dispatch_refusal(&e.to_string()),
                    });
                }
                ci.dispatched += 1;
            }
            None
        }
    }
}
