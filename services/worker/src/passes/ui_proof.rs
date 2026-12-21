//! The UI proof of a pull request's head (`common::ui_proof` has the rules):
//! for a change that touches a screen, the model writes a short scenario
//! per acceptance criterion, CoderHelm's driver (`ui_proof/driver.mjs`)
//! runs it in the sandbox on the head and on the base, and the frames,
//! videos, GIFs and traces that pass the redaction are kept on CoderHelm's
//! own screenshots ref.
//!
//! - [`prove`] runs once per head, from the pull request watch, once the
//!   head's preview reading is settled. Each step is recorded on the run
//!   (`ui_proof`), whatever happens: a side that couldn't be reached, a
//!   budget cut, a dropped frame are all said.
//! - The head is the preview the watch found (`preview_find`), else the app
//!   started in the sandbox from the repository's own serve script, else the
//!   team's CI end-to-end job. The base is staging (the Tests settings or
//!   the end-to-end setup), else the base branch's own preview deployment,
//!   else the base started in the sandbox.
//! - [`check`] puts the "CoderHelm UI proof" check on the head: neutral
//!   unless the repository turned on "UI proof required".
//! - What fails on the head goes back to the coder with the head's frames
//!   (`common::ui_proof::present::coder_items`).

use std::collections::HashMap;

use base64::Engine as _;
use common::preview::State as PreviewState;
use common::ui_proof::driver::{self as drv, Config, DriverSide, Local};
use common::ui_proof::scenario::{self, Written};
use common::ui_proof::{self as ui, How, Side, State};
use tracing::{info, warn};

use super::attr_s;
use crate::clients::github::GitHubClient;
use crate::WorkerState;

/// The diff given to the scenario writer, in characters at most.
const MAX_DIFF: usize = 24_000;
/// Media kept on the screenshots ref per head, in bytes at most.
const MAX_MEDIA: usize = 150 * 1024 * 1024;

/// The proof kept on the run.
pub(crate) async fn load(state: &WorkerState, team_id: &str, run_id: &str) -> Option<State> {
    if run_id.is_empty() {
        return None;
    }
    let item = state
        .dynamo
        .get_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", attr_s(team_id))
        .key("run_id", attr_s(run_id))
        .projection_expression("#f")
        .expression_attribute_names("#f", ui::FIELD)
        .send()
        .await
        .ok()?
        .item?;
    State::from_json(item.get(ui::FIELD)?.as_s().ok()?)
}

async fn save(state: &WorkerState, team_id: &str, run_id: &str, st: &State) {
    if run_id.is_empty() {
        return;
    }
    if let Err(e) = state
        .dynamo
        .update_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", attr_s(team_id))
        .key("run_id", attr_s(run_id))
        .update_expression("SET #f = :v")
        .expression_attribute_names("#f", ui::FIELD)
        .expression_attribute_values(":v", attr_s(&st.to_json()))
        .send()
        .await
    {
        warn!(run_id, error = %e, "Could not keep the UI proof on the run");
    }
}

/// The team's hidden fields: the defaults and each data source's own.
async fn hidden_fields(state: &WorkerState, team_id: &str) -> Vec<String> {
    let lists: Vec<Vec<String>> = common::live::store::list_sources(
        &state.dynamo,
        &state.config.settings_table_name,
        team_id,
    )
    .await
    .unwrap_or_default()
    .into_iter()
    .map(|s| s.hidden_fields)
    .collect();
    ui::redact::hidden_fields(&lists)
}

/// The base branch's own preview: a deployment of the base commit that is
/// up, read the way the head's is (`preview_find::deployments`).
async fn base_preview(
    gh: &GitHubClient,
    owner: &str,
    repo: &str,
    base_sha: &str,
) -> Option<String> {
    let d = gh
        .deployments_with_statuses(owner, repo, base_sha)
        .await
        .ok()?;
    common::preview_find::deployments(&d, base_sha)
        .into_iter()
        .find(|s| s.ready == common::preview_find::Ready::Up && s.url.starts_with("https://"))
        .map(|s| s.url)
}

/// The package that serves the changed screen and how it is started there,
/// from the head's tree: the package of the first changed file a person
/// sees, its serve script and its manager.
async fn local_of(
    gh: &GitHubClient,
    (owner, repo, sha): (&str, &str, &str),
    tree: &[String],
    visible: &[String],
) -> Result<Local, String> {
    use common::e2e::test_package as tp;
    let file = visible
        .first()
        .ok_or("no changed file a person sees to find its app by")?;
    let dir = tp::package_dir(tree, file).ok_or("the changed files sit in no package")?;
    let pkg_path = format!("{dir}/package.json")
        .trim_start_matches('/')
        .to_string();
    let mut texts: HashMap<String, String> = HashMap::new();
    for p in [pkg_path.clone(), "package.json".to_string()] {
        if let Ok(t) = gh.read_file(owner, repo, &p, sha).await {
            texts.insert(p, t);
        }
    }
    let pkg = tp::package_of(tree, file, &|p| texts.get(p).cloned())
        .ok_or("the package couldn't be read")?;
    let app = common::e2e::proof_routes::local_app(
        texts.get(&pkg_path).map(String::as_str).unwrap_or(""),
        None,
    )
    .ok_or_else(|| {
        format!(
            "`{}` has no dev, start or preview script to serve the app",
            pkg_path
        )
    })?;
    Ok(Local {
        dir: pkg.dir,
        script: app.script,
        manager: match pkg.manager {
            tp::Manager::Npm => "npm",
            tp::Manager::Pnpm => "pnpm",
            tp::Manager::Yarn => "yarn",
            tp::Manager::Bun => "bun",
        }
        .to_string(),
        source: String::new(),
    })
}

/// The CI end-to-end job on the head, and its result in a few words, for
/// a head no browser could reach.
async fn ci_job(gh: &GitHubClient, owner: &str, repo: &str, head: &str) -> Option<String> {
    let runs = gh
        .list_check_runs_for_ref(owner, repo, head)
        .await
        .ok()?
        .get("check_runs")?
        .as_array()?
        .clone();
    common::e2e::check_gate::checks(&runs, &[])
        .into_iter()
        .find(|c| common::e2e::check_gate::is_test_related(&c.name))
        .map(|c| {
            let how = if c.conclusion.is_empty() {
                c.status.replace('_', " ")
            } else {
                c.conclusion.clone()
            };
            format!("`{}`, {how}", c.name)
        })
}

/// Asks the team's model for the scenarios.
async fn write_scenarios(
    state: &WorkerState,
    team_id: &str,
    prompt: &str,
) -> Result<serde_json::Value, String> {
    let provider = crate::agent::provider::ModelProvider::load_for_team(
        &state.dynamo,
        &state.config.settings_table_name,
        team_id,
    )
    .await
    .map_err(|e| format!("no model to write the scenarios with ({e})"))?;
    let mut usage = crate::models::TokenUsage::default();
    crate::agent::anthropic::converse_json(
        &provider.client(),
        provider.judgment_model_id(),
        scenario::SYSTEM,
        prompt,
        &scenario::schema(),
        true,
        common::stop_judge::JUDGMENT_EFFORT,
        8192,
        &mut usage,
    )
    .await
    .map_err(|e| format!("the scenario writer didn't answer ({e})"))
}

/// Reads the media archive the driver wrote in parts: every file in it,
/// path and bytes.
pub fn unpack_media(files: &[(String, String)]) -> Result<Vec<(String, Vec<u8>)>, String> {
    let mut parts: Vec<&(String, String)> = files
        .iter()
        .filter(|(n, _)| n.rsplit('/').next().unwrap_or("").starts_with("media.b64."))
        .collect();
    if parts.is_empty() {
        return Ok(Vec::new());
    }
    parts.sort_by(|a, b| a.0.cmp(&b.0));
    let b64: String = parts
        .iter()
        .flat_map(|(_, t)| t.chars().filter(|c| !c.is_whitespace()))
        .collect();
    let bytes = base64::engine::general_purpose::STANDARD
        .decode(b64)
        .map_err(|e| format!("the media didn't decode ({e})"))?;
    let mut ar = tar::Archive::new(flate2::read::GzDecoder::new(bytes.as_slice()));
    let mut out = Vec::new();
    let mut total = 0usize;
    for e in ar.entries().map_err(|e| e.to_string())? {
        let mut e = e.map_err(|e| e.to_string())?;
        if !e.header().entry_type().is_file() {
            continue;
        }
        let path = e
            .path()
            .map_err(|e| e.to_string())?
            .to_string_lossy()
            .trim_start_matches("./")
            .to_string();
        if path.split('/').any(|p| p == "..") {
            continue;
        }
        let mut buf = Vec::new();
        std::io::Read::read_to_end(&mut e, &mut buf).map_err(|e| e.to_string())?;
        total += buf.len();
        if total > MAX_MEDIA {
            return Err(format!(
                "the media came to more than {} MB",
                MAX_MEDIA / (1024 * 1024)
            ));
        }
        out.push((path, buf));
    }
    Ok(out)
}

/// Makes the UI proof of the head once, after the preview reading settled.
/// Returns the proof and whether it was made now.
pub(crate) async fn prove(
    state: &WorkerState,
    github: &GitHubClient,
    p: super::preview::Pr<'_>,
    pv: &PreviewState,
    pr: &serde_json::Value,
) -> (Option<State>, bool) {
    let kept = load(state, p.team_id, p.run_id).await;
    let visible = pv.stage != common::preview::Stage::NotNeeded;
    let settled = !pv.pending();
    let stored = kept.as_ref().map(State::to_json).unwrap_or_default();
    if !ui::due(&stored, &pv.head, settled, visible) {
        return (kept, false);
    }
    let repo_full = format!("{}/{}", p.owner, p.repo);
    let access = super::preview::load_access(state, p.team_id, &repo_full).await;
    let required = access.as_ref().is_some_and(|(a, _)| a.ui_proof_required);
    let head = pv.head.clone();
    let base_ref = pr["base"]["ref"].as_str().unwrap_or("main").to_string();
    let base_sha = pr["base"]["sha"].as_str().unwrap_or("").to_string();
    let mut st = State {
        head: head.clone(),
        base_ref: base_ref.clone(),
        at: chrono::Utc::now().to_rfc3339(),
        required,
        reader: ui::READER,
        ..Default::default()
    };
    // A run on a person's Mac proved a native app there and sent it with
    // its change (`ui_proof_native`): that proof is the head's.
    if let Some(mac) =
        super::ui_proof_native::from_mac(state, github, p, &head, &base_ref, required).await
    {
        save(state, p.team_id, p.run_id, &mac).await;
        return (Some(mac), true);
    }
    // What the change touches.
    let changed: Vec<(String, String, String)> = github
        .compare_files_with_patches(p.owner, p.repo, &base_ref, &head)
        .await
        .unwrap_or_default();
    let paths: Vec<String> = changed
        .iter()
        .filter(|(_, s, _)| s != "removed")
        .map(|(p, _, _)| p.clone())
        .collect();
    let graph = common::app_map::load_graph(&state.s3, &state.config.bucket_name, p.team_id).await;
    let reach = ui::screens::reach(graph.as_ref(), &repo_full, &paths);
    if !reach.any() {
        st.why = reach.line();
        save(state, p.team_id, p.run_id, &st).await;
        return (Some(st), true);
    }
    st.screen = true;
    let tree: Vec<String> = github
        .get_tree(p.owner, p.repo, &head)
        .await
        .map(|t| t.into_iter().map(|e| e.path).collect())
        .unwrap_or_default();
    let routes = ui::screens::pages(&reach, &common::preview::routes(&tree, &paths));
    // The criteria and their scenarios, written by the model.
    let criteria: Vec<common::e2e_proof::Criterion> =
        super::e2e_proof::criteria_of(state, p.team_id, p.run_id).await;
    let map = common::e2e_proof::parse_map(
        &super::e2e_proof::design_of(state, p.team_id, p.run_id, p.owner, p.repo).await,
    );
    if criteria.is_empty() {
        st.why = "the ticket and the plan name no criterion a person sees to show".into();
        save(state, p.team_id, p.run_id, &st).await;
        return (Some(st), true);
    }
    let diff: String = changed
        .iter()
        .filter(|(path, _, _)| {
            reach.visible.contains(path) || reach.screens.iter().any(|t| &t.by == path)
        })
        .map(|(path, _, patch)| format!("--- {path}\n{patch}\n"))
        .collect();
    let prompt = scenario::prompt(&criteria, &map, &routes, &diff, MAX_DIFF);
    let answer = match write_scenarios(state, p.team_id, &prompt).await {
        Ok(v) => v,
        Err(why) => {
            warn!(run_id = p.run_id, %why, "UI proof: no scenarios");
            serde_json::json!({"scenarios": []})
        }
    };
    let (written, cuts) = scenario::read(&answer, &criteria, &map);
    st.cut.extend(cuts);
    let mut scenarios = Vec::new();
    let mut none: Vec<(String, String, String)> = Vec::new();
    for (w, c) in written.into_iter().zip(criteria.iter()) {
        match w {
            Written::Ok(s) => scenarios.push(s),
            Written::No(why) => {
                none.push((c.text.clone(), c.page.clone().unwrap_or_default(), why))
            }
        }
    }
    // A native app: no simulator runs in the cloud. Its web build runs
    // below, labelled as such; an Electron app runs in its own window in
    // the sandbox; otherwise its screenshot tests, its mobile CI job, or
    // "not verified" (`ui_proof_native::cloud`).
    let native = super::ui_proof_native::app_of(github, (p.owner, p.repo, &head), &tree).await;
    let desktop = native
        .as_ref()
        .filter(|(a, _, _)| a.stack() == common::local_runs::api::native::Stack::Electron)
        .map(|(a, _, _)| a.clone());
    let mut web_build = String::new();
    if let Some((app, pkg, workflows)) = native.as_ref().filter(|_| desktop.is_none()) {
        let crit: Vec<(String, String)> = criteria
            .iter()
            .map(|c| (c.text.clone(), c.page.clone().unwrap_or_default()))
            .collect();
        let plan = super::ui_proof_native::cloud(
            github,
            (p.owner, p.repo, &head, &base_sha),
            (app, pkg.as_ref(), workflows),
            &tree,
            &paths,
            &crit,
            &mut st,
            false,
        )
        .await;
        match plan {
            common::local_runs::api::native::Cloud::WebBuild { script } => web_build = script,
            common::local_runs::api::native::Cloud::ScreenshotTests { .. } => {
                super::ui_proof_native::keep_pictures(github, (p.owner, p.repo, p.number), &mut st)
                    .await;
                save(state, p.team_id, p.run_id, &st).await;
                return (Some(st), true);
            }
            _ => {
                save(state, p.team_id, p.run_id, &st).await;
                return (Some(st), true);
            }
        }
    }
    // Each side: where it runs.
    let configured = super::ci_repro::test_address(state, p.team_id, &repo_full).await;
    let (head_url, mut head_why) = if pv.url.starts_with("https://") {
        (pv.url.clone(), String::new())
    } else {
        (
            String::new(),
            if pv.why.is_empty() {
                "no preview of this head was found".to_string()
            } else {
                format!("no preview of this head ({})", pv.why.trim_end_matches('.'))
            },
        )
    };
    let staging = super::ci_repro::base_address(
        github,
        (p.owner, p.repo, &head),
        &tree,
        configured.as_deref(),
    )
    .await;
    let (base_url, base_how, mut base_why) = match staging {
        Some(u) => (u, How::Staging, String::new()),
        None => match base_preview(github, p.owner, p.repo, &base_sha).await {
            Some(u) => (
                u,
                How::BasePreview,
                "no staging address in the Tests settings or the end-to-end setup".to_string(),
            ),
            None => (
                String::new(),
                How::None,
                "no staging address and no preview of the base commit".to_string(),
            ),
        },
    };
    let need_local = head_url.is_empty() || base_url.is_empty() || !web_build.is_empty();
    let local = if need_local {
        match local_of(github, (p.owner, p.repo, &head), &tree, &reach.visible).await {
            Ok(l) if !web_build.is_empty() => Some(Local {
                script: if web_build.contains(' ') {
                    "web".into()
                } else {
                    web_build.clone()
                },
                ..l
            }),
            Ok(l) => Some(l),
            Err(why) => {
                if head_url.is_empty() {
                    head_why =
                        format!("{head_why}; the app couldn't be started in the sandbox: {why}");
                }
                if base_url.is_empty() {
                    base_why =
                        format!("{base_why}; the base couldn't be started in the sandbox: {why}");
                }
                None
            }
        }
    } else {
        None
    };
    let preview_host = ui::host_of(&head_url);
    let sides = vec![
        DriverSide {
            name: "head".into(),
            url: head_url.clone(),
            how: if head_url.is_empty() {
                How::None
            } else {
                How::Preview
            },
            access: !head_url.is_empty(),
            why: head_why.clone(),
            local: head_url
                .is_empty()
                .then(|| {
                    local.clone().map(|l| Local {
                        source: "head".into(),
                        ..l
                    })
                })
                .flatten(),
        },
        DriverSide {
            name: "base".into(),
            url: base_url.clone(),
            how: base_how,
            // The preview's access goes to the base's preview only when it
            // is served from the same host family as the head's.
            access: base_how == How::BasePreview
                && preview_host
                    .as_deref()
                    .zip(ui::host_of(&base_url))
                    .is_some_and(|(a, b)| {
                        a.split_once('.').map(|x| x.1) == b.split_once('.').map(|x| x.1)
                    }),
            why: base_why.clone(),
            local: base_url
                .is_empty()
                .then(|| {
                    local.clone().map(|l| Local {
                        source: "base".into(),
                        ..l
                    })
                })
                .flatten(),
        },
    ];
    if scenarios.is_empty() {
        st.head_side = Side {
            how: How::None,
            why: head_why,
            ..Default::default()
        };
        st.criteria = drv::proofs(&[], &drv::Results::default(), &none);
        save(state, p.team_id, p.run_id, &st).await;
        return (Some(st), true);
    }
    if state.config.sandbox_bucket_name.is_empty() || state.config.sandbox_project_name.is_empty() {
        st.why = "this install has no sandbox to run a browser in".into();
        st.criteria = drv::proofs(&[], &drv::Results::default(), &none);
        for s in &scenarios {
            st.criteria.push(ui::CriterionProof {
                criterion: s.criterion.clone(),
                page: s.page.clone(),
                steps: s.words(),
                why: st.why.clone(),
                ..Default::default()
            });
        }
        save(state, p.team_id, p.run_id, &st).await;
        return (Some(st), true);
    }
    let (kind, secret) = match &access {
        Some((a, s)) if a.kind != common::preview_access::Kind::None && !s.is_empty() => {
            (a.kind, s.clone())
        }
        _ => (common::preview_access::Kind::None, String::new()),
    };
    let hidden = hidden_fields(state, p.team_id).await;
    // A desktop app: both sides are its window in the sandbox.
    let sides = if desktop.is_some() {
        super::ui_proof_native::desktop_sides()
    } else {
        sides
    };
    let cfg = Config::new(scenarios.clone(), sides, &hidden, kind);
    let sandbox = crate::clients::sandbox::SandboxClient::new(
        &state.codebuild,
        &state.s3,
        &state.logs,
        &state.config.sandbox_bucket_name,
        &state.config.sandbox_project_name,
    )
    .with_egress(crate::agent::policy::sandbox_egress(state, p.team_id).await);
    // The source archives, when an app is started in the sandbox.
    let mut sources: Vec<(&str, String)> = Vec::new();
    if local.is_some() || desktop.is_some() {
        for (name, sha, wanted) in [
            (
                "head",
                head.as_str(),
                head_url.is_empty() || desktop.is_some(),
            ),
            (
                "base",
                base_sha.as_str(),
                base_url.is_empty() || desktop.is_some(),
            ),
        ] {
            if !wanted || sha.is_empty() {
                continue;
            }
            let got = async {
                let key = sandbox
                    .ensure_source(p.run_id, sha, || {
                        github.download_tarball(p.owner, p.repo, sha)
                    })
                    .await?;
                sandbox.presign(&key).await
            }
            .await;
            match got {
                Ok(u) => sources.push((name, u)),
                Err(e) => {
                    warn!(run_id = p.run_id, error = %e, side = name, "UI proof: the source couldn't be handed to the sandbox")
                }
            }
        }
    }
    let held = ui::redact::held_values(&secret);
    let bundle = drv::secret_bundle(&secret, &held, &sources);
    let packed = match &desktop {
        Some(app) => super::skill_run::pack(&[
            (
                "electron.mjs".to_string(),
                super::ui_proof_native::DESKTOP_DRIVER.to_string(),
            ),
            (
                "config.json".to_string(),
                super::ui_proof_native::desktop_config(&scenarios, app, &cfg.masks).to_string(),
            ),
        ]),
        None => super::skill_run::pack(&[
            ("driver.mjs".to_string(), DRIVER.to_string()),
            ("config.json".to_string(), cfg.to_json()),
        ]),
    };
    let source = match packed {
        Ok(b) => b,
        Err(e) => {
            st.why = format!("the driver couldn't be packed ({e})");
            save(state, p.team_id, p.run_id, &st).await;
            return (Some(st), true);
        }
    };
    let key = format!("{}-ui-proof-{}", p.run_id, head.get(..12).unwrap_or(&head));
    let cmd = if desktop.is_some() {
        super::ui_proof_native::desktop_command()
    } else {
        ui::command()
    };
    let mut hosts = ui::egress_hosts(&head_url, &base_url, local.is_some() || desktop.is_some());
    if desktop.is_some() {
        hosts.extend(
            super::ui_proof_native::DESKTOP_HOSTS
                .iter()
                .map(|h| h.to_string()),
        );
    }
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(14 * 60);
    let out = sandbox
        .run_script(
            crate::clients::sandbox::ScriptRun {
                key: &key,
                source,
                cmd: &cmd,
                secret: Some(bundle.as_str()),
                hosts,
                max_files: crate::clients::sandbox::MAX_SCRIPT_FILES,
            },
            Some(deadline),
        )
        .await;
    let hide = |t: &str| {
        let mut t = t.to_string();
        for h in &held {
            t = t.replace(h.as_str(), "***");
        }
        t
    };
    let out = match out {
        Ok(o) if o.ran => o,
        Ok(o) => {
            st.why = format!(
                "the driver didn't run in the sandbox ({})",
                common::truncate_str(&hide(o.output.lines().last().unwrap_or("")), 160)
            );
            st.criteria = drv::proofs(&[], &drv::Results::default(), &none);
            save(state, p.team_id, p.run_id, &st).await;
            return (Some(st), true);
        }
        Err(e) => {
            st.why = format!(
                "the sandbox couldn't run the driver ({})",
                hide(&e.to_string())
            );
            st.criteria = drv::proofs(&[], &drv::Results::default(), &none);
            save(state, p.team_id, p.run_id, &st).await;
            return (Some(st), true);
        }
    };
    let results: serde_json::Value = out
        .files
        .iter()
        .find(|(n, _)| n.ends_with("results.json"))
        .and_then(|(_, b)| serde_json::from_str(b).ok())
        .unwrap_or_else(|| serde_json::json!({"error": "the driver wrote no results"}));
    let r = drv::read(&results, &cfg);
    st.head_side = r.head.clone();
    st.base_side = r.base.clone();
    // A native app's web build: said plainly on both sides.
    if !web_build.is_empty() {
        for side in [&mut st.head_side, &mut st.base_side] {
            if side.how.browsed() {
                side.how = How::WebBuild;
            }
        }
    }
    if !r.error.is_empty() {
        st.why = format!("the driver stopped: {}", hide(&r.error));
    }
    st.cut.extend(r.cut.clone());
    st.dropped.extend(r.dropped.clone());
    st.secs = r.secs;
    let mut criteria = drv::proofs(&scenarios, &r, &none);
    // A head no browser reached: the team's CI end-to-end job says what it
    // can, never a pass for the scenario.
    if !st.head_side.how.browsed() {
        if let Some(job) = ci_job(github, p.owner, p.repo, &head).await {
            st.head_side.how = How::Ci;
            st.head_side.ci = job.clone();
            for c in criteria
                .iter_mut()
                .filter(|c| !c.head.ran && c.why.is_empty())
            {
                c.head.why = format!(
                    "{}; only the CI end-to-end job ({job}) checked the head",
                    c.head.why.trim_end_matches('.')
                );
            }
        }
    }
    // Keep the media on the screenshots ref and link it.
    let media = match unpack_media(&out.files) {
        Ok(m) => m,
        Err(e) => {
            st.cut.push(format!(
                "the frames and videos couldn't be brought back ({e})"
            ));
            Vec::new()
        }
    };
    let wanted = drv::media_paths(&criteria);
    let short = head.get(..12).unwrap_or(&head).to_string();
    let files: Vec<(String, Vec<u8>)> = media
        .into_iter()
        .filter(|(path, _)| wanted.contains(path))
        .map(|(path, b)| (format!("pr-{}/{short}/ui-proof/{path}", p.number), b))
        .collect();
    let mut linked: HashMap<String, String> = HashMap::new();
    if !files.is_empty() {
        match super::preview::keep_on_ref(
            github,
            p.owner,
            p.repo,
            &format!("UI proof of #{} at {short}", p.number),
            &files,
        )
        .await
        {
            Ok(commit) => {
                for (path, _) in &files {
                    let rel = path
                        .split_once("/ui-proof/")
                        .map(|(_, r)| r.to_string())
                        .unwrap_or_default();
                    linked.insert(
                        rel,
                        super::preview::image_url(p.owner, p.repo, &commit, path),
                    );
                }
            }
            Err(e) => st.cut.push(format!(
                "the frames and videos couldn't be kept on the repository ({})",
                common::truncate_str(&e.to_string(), 120)
            )),
        }
    }
    drv::link(&mut criteria, &|path| linked.get(path).cloned());
    st.criteria = criteria;
    info!(
        run_id = p.run_id,
        pr = p.number,
        criteria = st.criteria.len(),
        dropped = st.dropped.len(),
        "UI proof made"
    );
    super::add_progress_note(
        state,
        p.team_id,
        p.run_id,
        &format!(
            "UI proof on `{}`: {}.",
            &head[..head.len().min(7)],
            ui::present::tally(&st)
        ),
    )
    .await;
    save(state, p.team_id, p.run_id, &st).await;
    (Some(st), true)
}

/// The driver run in the sandbox.
pub const DRIVER: &str = include_str!("../../ui_proof/driver.mjs");

/// Puts the "CoderHelm UI proof" check on the head, or updates the one
/// there. A refused check (the app has no checks:write) changes nothing
/// else.
pub(crate) async fn check(
    github: &GitHubClient,
    owner: &str,
    repo: &str,
    st: &State,
    run_url: &str,
) {
    if st.head.is_empty() || (!st.screen && !st.required) {
        return;
    }
    let body = ui::present::check_body(st, run_url);
    let existing = github
        .list_check_runs_for_ref(owner, repo, &st.head)
        .await
        .ok()
        .and_then(|v| {
            v["check_runs"].as_array().and_then(|a| {
                a.iter()
                    .find(|c| c["name"].as_str() == Some(ui::CHECK_NAME))
                    .and_then(|c| c["id"].as_u64())
            })
        });
    let r = match existing {
        Some(id) => github.update_check_run(owner, repo, id, &body).await,
        None => github
            .create_check_run(owner, repo, &body)
            .await
            .map(|_| ()),
    };
    if let Err(e) = r {
        warn!(owner, repo, error = %e, "UI proof: the check couldn't be put on the head");
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn pack(files: &[(&str, &[u8])]) -> Vec<(String, String)> {
        let gz = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
        let mut t = tar::Builder::new(gz);
        for (p, b) in files {
            let mut h = tar::Header::new_gnu();
            h.set_size(b.len() as u64);
            h.set_mode(0o644);
            h.set_cksum();
            t.append_data(&mut h, format!("./{p}"), *b).unwrap();
        }
        let bytes = t.into_inner().unwrap().finish().unwrap();
        let b64 = base64::engine::general_purpose::STANDARD.encode(bytes);
        // Split the way the driver does, out of order on purpose.
        let mid = b64.len() / 2;
        vec![
            ("media.b64.001".to_string(), b64[mid..].to_string()),
            ("results.json".to_string(), "{}".to_string()),
            ("media.b64.000".to_string(), b64[..mid].to_string()),
        ]
    }

    #[test]
    fn the_media_comes_back_from_its_parts_in_order() {
        let files = pack(&[
            ("s0/head/a0-desktop.png", b"png bytes"),
            ("s0/head/video.mp4", b"mp4 bytes"),
        ]);
        let got = unpack_media(&files).unwrap();
        assert_eq!(got.len(), 2);
        assert_eq!(
            got[0],
            ("s0/head/a0-desktop.png".to_string(), b"png bytes".to_vec())
        );
        assert!(unpack_media(&[("results.json".into(), "{}".into())])
            .unwrap()
            .is_empty());
    }

    #[test]
    fn the_driver_is_packed_as_written_and_reads_its_secret_once() {
        assert!(DRIVER.contains("delete process.env.GH_TOKEN"));
        // The model's scenario is data: the driver never evaluates it.
        assert!(!DRIVER.contains("eval("));
        assert!(!DRIVER.contains("new Function"));
        assert!(DRIVER.contains("getByRole"));
    }
}
