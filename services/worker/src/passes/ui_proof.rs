//! The UI proof of a pull request's head (`common::ui_proof` has the rules):
//! for a change that touches a screen, the model writes a short scenario
//! per acceptance criterion, CoderHelm's driver (`ui_proof/driver.mjs`)
//! runs it in the sandbox on the head and on the base, and the frames,
//! videos and traces that pass the redaction are kept in the install's own
//! bucket for a month (`common::ui_proof::media`), never on GitHub.
//!
//! - [`prove`] runs only for a repository that turned UI proof on, once per
//!   head, from the pull request watch, once the head's preview reading is
//!   settled and its CI is green. The plan is kept on the run before the
//!   browser starts. Each step is recorded on the run
//!   (`ui_proof`), whatever happens: a side that couldn't be reached, a
//!   budget cut, a dropped frame are all said.
//! - The head is the preview the watch found (`preview_find`), else the app
//!   started in the sandbox from the repository's own serve script, else the
//!   team's CI end-to-end job. The base is staging (the Tests settings or
//!   the end-to-end setup), else the base branch's own preview deployment,
//!   else the base started in the sandbox.
//! - [`check`] puts the "CoderHelm UI proof" check on the head: neutral
//!   unless the repository turned on "UI proof required".
//! - What fails on the head goes back to the coder with the steps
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
/// The changed screens' code given to the scenario writer, in characters at
/// most, and per file.
const MAX_SCREENS: usize = 48_000;
const MAX_SCREEN: usize = 16_000;
/// Media kept per head, in bytes at most.
const MAX_MEDIA: usize = 150 * 1024 * 1024;

/// What the run keeps of its UI proof.
#[derive(Debug, Default)]
struct Kept {
    proof: Option<State>,
    /// A person's ask for a video on this pull request.
    ask: Option<ui::Ask>,
    /// What the head's proof waits for.
    wait: Option<ui::Wait>,
}

/// Reads what the run keeps. A failed read is an error, never "nothing
/// kept": a proof would be made twice on its word.
async fn load(state: &WorkerState, team_id: &str, run_id: &str) -> Result<Kept, String> {
    let item = state
        .dynamo
        .get_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", attr_s(team_id))
        .key("run_id", attr_s(run_id))
        .projection_expression("#f, #a, #w")
        .expression_attribute_names("#f", ui::FIELD)
        .expression_attribute_names("#a", ui::ASK_FIELD)
        .expression_attribute_names("#w", ui::WAIT_FIELD)
        .consistent_read(true)
        .send()
        .await
        .map_err(|e| e.to_string())?
        .item
        .unwrap_or_default();
    let s = |k: &str| item.get(k).and_then(|v| v.as_s().ok()).map(String::as_str);
    Ok(Kept {
        proof: s(ui::FIELD).and_then(State::from_json),
        ask: s(ui::ASK_FIELD).and_then(|a| serde_json::from_str(a).ok()),
        wait: s(ui::WAIT_FIELD).and_then(ui::Wait::from_json),
    })
}

/// The ask was answered: with a video, or with why there is none.
async fn clear_ask(state: &WorkerState, team_id: &str, run_id: &str) {
    if let Err(e) = state
        .dynamo
        .update_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", attr_s(team_id))
        .key("run_id", attr_s(run_id))
        .update_expression("REMOVE #f")
        .expression_attribute_names("#f", ui::ASK_FIELD)
        .send()
        .await
    {
        warn!(run_id, error = %e, "UI proof: the ask couldn't be cleared");
    }
}

/// What claiming a proof came to.
#[derive(Debug, PartialEq, Eq)]
enum Claim {
    /// This look makes it; how many the pull request has had with it.
    Taken(u32),
    /// The pull request has had all of its proofs.
    Used,
    /// Another look is making it, or it couldn't be claimed.
    No,
}

/// Claims the proof named `key` and counts it for the pull request, in one
/// write, before anything is spent. `before`: how many the proof kept says
/// were made, for a run from before they were counted here.
async fn claim(state: &WorkerState, p: &super::preview::Pr<'_>, key: &str, before: u32) -> Claim {
    use aws_sdk_dynamodb::operation::update_item::UpdateItemError;
    use aws_sdk_dynamodb::types::{
        AttributeValue, ReturnValue, ReturnValuesOnConditionCheckFailure,
    };
    let n = |v: i64| AttributeValue::N(v.to_string());
    let count = |i: &HashMap<String, AttributeValue>| {
        i.get(ui::MADE_FIELD)
            .and_then(|v| v.as_n().ok())
            .and_then(|v| v.parse::<u32>().ok())
    };
    let now = chrono::Utc::now().timestamp();
    let sent = state
        .dynamo
        .update_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", attr_s(p.team_id))
        .key("run_id", attr_s(p.run_id))
        .update_expression("SET #c = :c, #t = :now, #m = if_not_exists(#m, :before) + :one")
        .condition_expression(ui::CLAIM_RULE)
        .expression_attribute_names("#c", ui::CLAIM_FIELD)
        .expression_attribute_names("#t", ui::CLAIM_AT_FIELD)
        .expression_attribute_names("#m", ui::MADE_FIELD)
        .expression_attribute_values(":c", attr_s(key))
        .expression_attribute_values(":now", n(now))
        .expression_attribute_values(":stale", n(now - ui::RECORDING_SECS))
        .expression_attribute_values(":before", n(before.into()))
        .expression_attribute_values(":one", n(1))
        .expression_attribute_values(":max", n(ui::MAX_PER_PR.into()))
        .return_values(ReturnValue::UpdatedNew)
        .return_values_on_condition_check_failure(ReturnValuesOnConditionCheckFailure::AllOld)
        .send()
        .await;
    match sent {
        Ok(o) => Claim::Taken(o.attributes.as_ref().and_then(count).unwrap_or(before + 1)),
        Err(e) => match e.as_service_error() {
            Some(UpdateItemError::ConditionalCheckFailedException(c)) => {
                match c.item().and_then(count) {
                    Some(made) if made >= ui::MAX_PER_PR => Claim::Used,
                    _ => Claim::No,
                }
            }
            _ => {
                warn!(run_id = p.run_id, error = %e, "UI proof: it couldn't be claimed");
                Claim::No
            }
        },
    }
}

/// Takes back the count of a claim nothing was made on.
async fn uncount(state: &WorkerState, p: &super::preview::Pr<'_>) {
    let n = |v: i64| aws_sdk_dynamodb::types::AttributeValue::N(v.to_string());
    if let Err(e) = state
        .dynamo
        .update_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", attr_s(p.team_id))
        .key("run_id", attr_s(p.run_id))
        .update_expression("ADD #m :back")
        .condition_expression("#m > :none")
        .expression_attribute_names("#m", ui::MADE_FIELD)
        .expression_attribute_values(":back", n(-1))
        .expression_attribute_values(":none", n(0))
        .send()
        .await
    {
        warn!(run_id = p.run_id, error = %e, "UI proof: a count couldn't be taken back");
    }
}

/// Counts one more proof for the team today; false, counting nothing, when
/// the day's are used up. A count that can't be kept is a no: the limit
/// holds when in doubt.
async fn count_today(state: &WorkerState, team_id: &str) -> bool {
    let now = chrono::Utc::now();
    let n = |v: i64| aws_sdk_dynamodb::types::AttributeValue::N(v.to_string());
    state
        .dynamo
        .update_item()
        .table_name(&state.config.settings_table_name)
        .key("pk", attr_s(team_id))
        .key(
            "sk",
            attr_s(&format!("UIPROOFDAY#{}", now.format("%Y%m%d"))),
        )
        .update_expression("ADD made :one SET #t = :ttl")
        .condition_expression("attribute_not_exists(made) OR made < :max")
        .expression_attribute_names("#t", "ttl")
        .expression_attribute_values(":one", n(1))
        .expression_attribute_values(":max", n(ui::MAX_PER_DAY.into()))
        .expression_attribute_values(":ttl", n(now.timestamp() + 3 * 86_400))
        .send()
        .await
        .is_ok()
}

/// Keeps the proof on the run; what it waited for is over with it.
pub(super) async fn save(state: &WorkerState, team_id: &str, run_id: &str, st: &State) {
    if run_id.is_empty() {
        return;
    }
    if let Err(e) = state
        .dynamo
        .update_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", attr_s(team_id))
        .key("run_id", attr_s(run_id))
        .update_expression("SET #f = :v REMOVE #w")
        .expression_attribute_names("#f", ui::FIELD)
        .expression_attribute_names("#w", ui::WAIT_FIELD)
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

/// Asks the team's model for the scenarios, under `system`'s rules: its
/// light model, or its strongest (`careful`), which the web asks only for
/// the rewrite, when the light one named something the code doesn't hold.
#[allow(clippy::too_many_arguments)]
pub(super) async fn write_scenarios(
    _go: &ui::Allowed,
    state: &WorkerState,
    team_id: &str,
    system: &str,
    prompt: &str,
    careful: bool,
    usage: &mut crate::models::TokenUsage,
) -> Result<serde_json::Value, String> {
    let provider = crate::agent::provider::ModelProvider::load_for_team(
        &state.dynamo,
        &state.config.settings_table_name,
        team_id,
    )
    .await
    .map_err(|e| format!("no model to write the scenarios with ({e})"))?;
    crate::agent::anthropic::converse_json(
        &provider.client(),
        if careful {
            provider.judgment_model_id()
        } else {
            provider.primary_model_id()
        },
        system,
        prompt,
        &scenario::schema(),
        true,
        common::stop_judge::JUDGMENT_EFFORT,
        8192,
        usage,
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

/// The changed screens' files on the head, whole, for the scenario writer:
/// the names of buttons and fields are often outside the changed lines.
async fn screens_code(
    gh: &GitHubClient,
    (owner, repo, head): (&str, &str, &str),
    paths: &[String],
) -> Vec<(String, String)> {
    let mut out = Vec::new();
    let mut left = MAX_SCREENS;
    for p in paths {
        if left == 0 || out.len() == 8 {
            break;
        }
        if let Ok(t) = gh.read_file(owner, repo, p, head).await {
            let t = common::truncate_str(&t, MAX_SCREEN.min(left)).to_string();
            left = left.saturating_sub(t.len());
            out.push((p.clone(), t));
        }
    }
    out
}

/// Keeps the media of a head in the install's bucket; the names kept.
async fn keep_media(
    _go: &ui::Allowed,
    state: &WorkerState,
    p: &super::preview::Pr<'_>,
    head: &str,
    files: Vec<(String, Vec<u8>)>,
) -> std::collections::HashSet<String> {
    let mut kept = std::collections::HashSet::new();
    for (name, bytes) in files {
        let (Some(key), Some(kind)) = (
            ui::media::key(p.team_id, p.run_id, head, &name),
            ui::media::content_type(&name),
        ) else {
            continue;
        };
        let put = state
            .s3
            .put_object()
            .bucket(&state.config.bucket_name)
            .key(key)
            .content_type(kind)
            .body(bytes.into())
            .send()
            .await;
        match put {
            Ok(_) => {
                kept.insert(name);
            }
            Err(e) => warn!(run_id = p.run_id, error = %e, "UI proof: a file couldn't be kept"),
        }
    }
    kept
}

/// What of the head's other checks isn't green yet, CoderHelm's own aside.
/// `None` when they couldn't be read.
async fn waits_for(gh: &GitHubClient, owner: &str, repo: &str, head: &str) -> Option<ui::Waits> {
    let listing = gh.list_check_runs_for_ref(owner, repo, head).await.ok()?;
    listing["check_runs"].as_array()?;
    Some(waits_of(&listing))
}

/// The same from the listing itself. Pure.
fn waits_of(listing: &serde_json::Value) -> ui::Waits {
    use super::reviewer_guide::State as Check;
    let mut waits = ui::Waits::default();
    for c in super::reviewer_guide::checks_of(listing) {
        if super::is_own_login(&c.name) {
            continue;
        }
        match c.state {
            Check::Failed => waits.red.push(c.name),
            Check::Running => waits.unfinished.push(c.name),
            _ => {}
        }
    }
    waits.red.sort();
    waits.unfinished.sort();
    waits
}

/// Keeps what the head's proof waits for, and says it on the head's check
/// when the repository requires the proof. Nothing when neither changed.
pub(super) async fn hold(
    state: &WorkerState,
    github: &GitHubClient,
    p: &super::preview::Pr<'_>,
    kept: Option<&ui::Wait>,
    (head, waits): (&str, &ui::Waits),
    required: bool,
) {
    let now = chrono::Utc::now().timestamp();
    let Some(next) = ui::wait_step(kept, head, waits, now) else {
        return;
    };
    if required {
        let body = ui::present::wait_body(&next, &run_url(state, p.run_id));
        if let Err(e) = put_check(github, p.owner, p.repo, head, &body).await {
            warn!(run_id = p.run_id, error = %e, "UI proof: what it waits for couldn't be said on the head");
            // Said on the next look, unless GitHub won't have it at all.
            if !common::review_check::is_refusal(&e) {
                return;
            }
        }
    }
    if let Err(e) = state
        .dynamo
        .update_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", attr_s(p.team_id))
        .key("run_id", attr_s(p.run_id))
        .update_expression("SET #w = :w")
        .condition_expression("attribute_exists(run_id)")
        .expression_attribute_names("#w", ui::WAIT_FIELD)
        .expression_attribute_values(":w", attr_s(&next.to_json()))
        .send()
        .await
    {
        warn!(run_id = p.run_id, error = %e, "UI proof: what it waits for couldn't be kept");
    }
}

/// The run's page; "" when this install has no address.
pub(super) fn run_url(state: &WorkerState, run_id: &str) -> String {
    let app = common::public_urls::app_url(&state.config.stage);
    if app.is_empty() || run_id.is_empty() {
        return String::new();
    }
    format!("{app}/runs/detail?id={run_id}")
}

/// What a proof over its pull request's limit says.
fn all_used() -> String {
    format!(
        "this pull request has used its {} UI proofs",
        ui::MAX_PER_PR
    )
}

/// Whether a proof may be made now: its count when it may (it is claimed
/// and counted), why not when a limit was reached, and nothing when another
/// look has it. `key` names this start of it.
async fn may_make(
    state: &WorkerState,
    p: &super::preview::Pr<'_>,
    key: &str,
    made: u32,
) -> Option<Result<u32, String>> {
    if made >= ui::MAX_PER_PR {
        return Some(Err(all_used()));
    }
    if super::check_budget_exceeded(state, p.team_id)
        .await
        .is_some()
    {
        return Some(Err(
            "the team has reached its token limit for this month".into()
        ));
    }
    let made = match claim(state, p, key, made).await {
        Claim::Taken(n) => n,
        Claim::Used => return Some(Err(all_used())),
        Claim::No => return None,
    };
    if count_today(state, p.team_id).await {
        return Some(Ok(made));
    }
    uncount(state, p).await;
    Some(Err(format!(
        "the team has used its {} UI proofs for today",
        ui::MAX_PER_DAY
    )))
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
    let (team_id, run_id) = (p.team_id, p.run_id);
    let kept = match load(state, team_id, run_id).await {
        Ok(k) => k,
        Err(e) => {
            // Nothing is made on a failed read; the next look reads again.
            warn!(run_id, error = %e, "UI proof: the run couldn't be read");
            return (None, false);
        }
    };
    let asked = kept.ask.is_some();
    let (st, fresh) = prove_wanted(state, github, p, pv, pr, kept).await;
    if fresh && asked {
        clear_ask(state, team_id, run_id).await;
    }
    (st, fresh)
}

async fn prove_wanted(
    state: &WorkerState,
    github: &GitHubClient,
    p: super::preview::Pr<'_>,
    pv: &PreviewState,
    pr: &serde_json::Value,
    kept: Kept,
) -> (Option<State>, bool) {
    let Kept {
        proof: kept,
        ask,
        wait,
    } = kept;
    let ask = ask.as_ref();
    let wait = wait.filter(|w| w.head == pv.head);
    let visible = pv.stage != common::preview::Stage::NotNeeded;
    let settled = !pv.pending();
    let stored = kept.as_ref().map(State::to_json).unwrap_or_default();
    if !ui::due(&stored, &pv.head, settled, ask.is_some()) {
        return (kept, false);
    }
    let repo_full = format!("{}/{}", p.owner, p.repo);
    // An app proved on a simulator has no page for a browser to open. Asked
    // before the web's own setting: "off" written down here would stand in
    // the way of the app's proof. An ask for a video from before Expo was
    // connected would otherwise wait for ever.
    match super::ui_proof_expo::connected(state, p.team_id, &repo_full).await {
        Ok(false) => {}
        Ok(true) => {
            if ask.is_some() {
                clear_ask(state, p.team_id, p.run_id).await;
            }
            return (kept, false);
        }
        // Not known is not off: nothing is written down, and it is asked
        // again on the next look.
        Err(_) => return (kept, false),
    }
    let Ok(access) = super::preview::load_access(state, p.team_id, &repo_full).await else {
        return (kept, false);
    };
    let required = access.as_ref().is_some_and(|(a, _)| a.ui_proof_required);
    let head = pv.head.clone();
    let go = ui::allowed(access.as_ref().map(|(a, _)| a), ask);
    let made = kept.as_ref().map_or(0, |k| k.made);
    let Some(go) = go else {
        // Off spends nothing: no model, no sandbox, no storage, no request
        // to GitHub. It is kept for this head, so the watch doesn't ask
        // again; turning it on takes effect with the next push.
        let st = State {
            head,
            off: true,
            required,
            made,
            at: chrono::Utc::now().to_rfc3339(),
            reader: ui::READER,
            ..Default::default()
        };
        save(state, p.team_id, p.run_id, &st).await;
        if required || wait.is_some() {
            // Branch protection may wait for the check since before UI proof
            // was off: a neutral one lets the merge go on.
            let body = ui::present::check_body(&st, "");
            if let Err(e) = put_check(github, p.owner, p.repo, &st.head, &body).await {
                warn!(run_id = p.run_id, error = %e, "UI proof: that it is off couldn't be said on the head");
            }
        }
        return (Some(st), false);
    };
    let film = go.video();
    let made_on = head.clone();
    if !visible && ask.is_none() {
        // No page to open: settled at once, and said where it is required.
        let st = State {
            head,
            why: "the change touches no page a person sees".into(),
            required,
            made,
            made_on,
            at: chrono::Utc::now().to_rfc3339(),
            reader: ui::READER,
            ..Default::default()
        };
        save(state, p.team_id, p.run_id, &st).await;
        return (Some(st), required);
    }
    match waits_for(github, p.owner, p.repo, &head).await {
        Some(w) if w.is_empty() => {}
        Some(w) => {
            hold(state, github, &p, wait.as_ref(), (&head, &w), required).await;
            return (kept, false);
        }
        None => return (kept, false),
    }
    let sign_in = access.as_ref().and_then(|(a, _)| a.sign_in.clone());
    let account = match &sign_in {
        Some(_) => match super::preview::load_account(state, p.team_id, &repo_full).await {
            Ok(a) => a,
            Err(_) => return (kept, false),
        },
        None => None,
    };
    let last = kept.clone();
    // A proof of this head that was cut off is tried once more, then said.
    let before = kept.filter(|k| k.head == head && k.recording);
    let tries = before.as_ref().map_or(0, |b| b.tries);
    if let Some(mut st) = before.filter(|_| tries >= ui::MAX_TRIES) {
        st.recording = false;
        st.why = "the recording was cut off twice before it finished".into();
        st.criteria = st
            .scenarios
            .iter()
            .map(|s| ui::CriterionProof {
                criterion: s.criterion.clone(),
                page: s.page.clone(),
                steps: s.words(),
                why: st.why.clone(),
                ..Default::default()
            })
            .collect();
        save(state, p.team_id, p.run_id, &st).await;
        return (Some(st), true);
    }
    let base_ref = pr["base"]["ref"].as_str().unwrap_or("main").to_string();
    let base_sha = pr["base"]["sha"].as_str().unwrap_or("").to_string();
    let mut st = State {
        head: head.clone(),
        base_ref: base_ref.clone(),
        at: chrono::Utc::now().to_rfc3339(),
        required,
        tries: tries + 1,
        video: film,
        asked_by: ask.map(|a| a.by.clone()).unwrap_or_default(),
        made,
        made_on,
        reader: ui::READER,
        ..Default::default()
    };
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
    let screens: Vec<(&str, &str)> = changed
        .iter()
        .filter(|(path, _, _)| {
            reach.visible.contains(path) || reach.screens.iter().any(|t| &t.by == path)
        })
        .map(|(path, _, patch)| (path.as_str(), patch.as_str()))
        .collect();
    st.screens = ui::fingerprint(&screens).unwrap_or_default();
    // A push that leaves the screens alone keeps the proof there is.
    if let Some(before) = last
        .clone()
        .filter(|b| ui::still_good(b, &st.screens, film))
    {
        let same = State {
            made_on: before.media_head().to_string(),
            head,
            required,
            ..before
        };
        save(state, p.team_id, p.run_id, &same).await;
        return (Some(same), true);
    }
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
    // The limits, before anything is spent, and one look at a time.
    let key = ui::claim_key(&head, tries, ask);
    match may_make(state, &p, &key, made).await {
        Some(Ok(n)) => st.made = n,
        Some(Err(limit)) => {
            st.limit = limit;
            save(state, p.team_id, p.run_id, &st).await;
            return (Some(st), true);
        }
        None => return (last, false),
    }
    let diff: String = changed
        .iter()
        .filter(|(path, _, _)| {
            reach.visible.contains(path) || reach.screens.iter().any(|t| &t.by == path)
        })
        .map(|(path, _, patch)| format!("--- {path}\n{patch}\n"))
        .collect();
    let screens = screens_code(github, (p.owner, p.repo, &head), &reach.visible).await;
    let code = scenario::Code {
        screens: &screens,
        diff: common::truncate_str(&diff, MAX_DIFF),
    };
    let signed_in = sign_in.is_some() && account.is_some();
    let prompt = scenario::prompt(&criteria, &map, &routes, signed_in, &code);
    let mut usage = crate::models::TokenUsage::default();
    let mut answer = match write_scenarios(
        &go,
        state,
        p.team_id,
        scenario::SYSTEM,
        &prompt,
        false,
        &mut usage,
    )
    .await
    {
        Ok(v) => v,
        Err(why) => {
            warn!(run_id = p.run_id, %why, "UI proof: no scenarios");
            serde_json::json!({"scenarios": []})
        }
    };
    // A name the code doesn't hold is asked about once: a guessed button
    // would read as a broken page.
    let guessed = scenario::unfounded(&scenario::read(&answer, &criteria, &map).0, &code);
    if !guessed.is_empty() {
        let again = format!("{prompt}{}", scenario::rewrite(&guessed));
        let again = write_scenarios(
            &go,
            state,
            p.team_id,
            scenario::SYSTEM,
            &again,
            true,
            &mut usage,
        );
        if let Ok(v) = again.await {
            answer = v;
        }
    }
    st.tokens = usage.total_tokens();
    let (written, cuts) = scenario::read(&answer, &criteria, &map);
    st.cut.extend(cuts);
    let mut scenarios = Vec::new();
    let mut none: Vec<(String, String, String)> = Vec::new();
    for (w, c) in written.into_iter().zip(criteria.iter()) {
        match w {
            Written::Ok(mut s) => {
                s.film &= film;
                scenarios.push(s)
            }
            Written::No(why) => {
                none.push((c.text.clone(), c.page.clone().unwrap_or_default(), why))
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
    let need_local = head_url.is_empty() || base_url.is_empty();
    let local = if need_local {
        match local_of(github, (p.owner, p.repo, &head), &tree, &reach.visible).await {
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
    let mut cfg = Config::new(scenarios.clone(), sides, &hidden, kind);
    cfg.base_ref = base_ref.clone();
    cfg.sign_in = sign_in.filter(|_| account.is_some());
    let sandbox = crate::clients::sandbox::SandboxClient::new(
        &state.codebuild,
        &state.s3,
        &state.logs,
        &state.config.sandbox_bucket_name,
        &state.config.sandbox_project_name,
    )
    .with_egress(crate::agent::policy::sandbox_egress(state, p.team_id).await)
    .with_setup(ui::setup_command(&go));
    // The source archives, when an app is started in the sandbox.
    let mut sources: Vec<(&str, String)> = Vec::new();
    if local.is_some() {
        for (name, sha, wanted) in [
            ("head", head.as_str(), head_url.is_empty()),
            ("base", base_sha.as_str(), base_url.is_empty()),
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
    let mut held = ui::redact::held_values(&secret);
    held.extend(account.iter().map(|a| a.password.clone()));
    let bundle = drv::secret_bundle(&secret, &held, &sources, account.as_ref());
    let source = match super::skill_run::pack(&[
        ("driver.mjs".to_string(), DRIVER.to_string()),
        ("config.json".to_string(), cfg.to_json()),
    ]) {
        Ok(b) => b,
        Err(e) => {
            st.why = format!("the driver couldn't be packed ({e})");
            save(state, p.team_id, p.run_id, &st).await;
            return (Some(st), true);
        }
    };
    let key = format!("{}-ui-proof-{}", p.run_id, head.get(..12).unwrap_or(&head));
    // The plan is on the run before anything is run: what is expected was
    // written first, and a step cut off here leaves its trace.
    st.scenarios = scenarios.clone();
    st.recording = true;
    save(state, p.team_id, p.run_id, &st).await;
    st.recording = false;
    let started = std::time::Instant::now();
    let deadline = started + std::time::Duration::from_secs(14 * 60);
    let out = sandbox
        .run_script(
            crate::clients::sandbox::ScriptRun {
                key: &key,
                source,
                cmd: ui::COMMAND,
                secret: Some(bundle.as_str()),
                hosts: ui::egress_hosts(&head_url, &base_url, local.is_some()),
                max_files: crate::clients::sandbox::MAX_SCRIPT_FILES,
            },
            Some(deadline),
        )
        .await;
    st.build_secs = started.elapsed().as_secs();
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
            st.why = match ui::setup_stopped(&o.output) {
                Some(why) => hide(&why),
                None => format!(
                    "the driver didn't run in the sandbox ({})",
                    common::truncate_str(&hide(o.output.lines().last().unwrap_or("")), 160)
                ),
            };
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
    // Keep the media, for a month, where only the run's own people read it.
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
    let files: Vec<(String, Vec<u8>)> = media
        .into_iter()
        .filter(|(path, _)| wanted.contains(path) && ui::media::name_ok(path))
        .collect();
    let count = files.len();
    let bytes: u64 = files.iter().map(|(_, b)| b.len() as u64).sum();
    let there = keep_media(&go, state, &p, &head, files).await;
    if there.len() < count {
        st.cut.push(format!(
            "{} of the {count} frames and videos couldn't be kept",
            count - there.len()
        ));
    }
    if !there.is_empty() {
        st.bytes = bytes;
        st.kept_until = ui::media::kept_until(chrono::Utc::now());
    }
    drv::only_kept(&mut criteria, &|name| there.contains(name));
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
/// there; its id. A refused check (the app has no checks:write) changes
/// nothing else.
pub(crate) async fn check(
    github: &GitHubClient,
    owner: &str,
    repo: &str,
    st: &State,
    run_url: &str,
) -> Option<u64> {
    if st.head.is_empty() || st.recording || (!st.screen && !st.required) {
        return None;
    }
    let body = ui::present::check_body(st, run_url);
    put_check(github, owner, repo, &st.head, &body)
        .await
        .map_err(|e| {
            warn!(owner, repo, error = %e, "UI proof: the check couldn't be put on the head");
        })
        .ok()
}

/// Writes the head's UI proof check, over the one there when it has one.
async fn put_check(
    github: &GitHubClient,
    owner: &str,
    repo: &str,
    head: &str,
    body: &serde_json::Value,
) -> Result<u64, String> {
    let there = github
        .list_named_checks(owner, repo, head, ui::CHECK_NAME)
        .await
        .map_err(|e| e.to_string())?;
    let existing = there["check_runs"]
        .as_array()
        .and_then(|a| a.iter().find_map(|c| c["id"].as_u64()));
    match existing {
        Some(id) => github
            .update_check_run(owner, repo, id, body)
            .await
            .map(|_| id),
        None => github.create_check_run(owner, repo, body).await,
    }
    .map_err(|e| e.to_string())
}

// Shared with any other test that needs the stand-in state.
#[cfg(test)]
#[allow(clippy::duplicate_mod)]
#[path = "../fake_aws_state.rs"]
mod fake_aws_state;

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

    /// No proof of any kind starts while its setting is off: leave
    /// (`ui::Allowed`) is given before anything that spends, and every pass
    /// that makes a proof asks for it.
    #[test]
    fn no_proof_of_any_kind_starts_while_its_setting_is_off() {
        assert_eq!(ui::allowed(None, None), None);
        assert_eq!(ui::allowed(Some(&Default::default()), None), None);
        // The simulator's own switch: off gives no leave, label or not.
        let off = ui::expo::ExpoProof {
            when: ui::expo::When::Off,
            ..Default::default()
        };
        let labels = [off.label.clone()];
        assert!(off.wants(&labels).is_err() && off.wants_from_person(&labels).is_none());
        let all = include_str!("ui_proof.rs");
        let code = &all[..all.find("mod tests").unwrap()];
        let start = code.find("async fn prove_wanted(").unwrap();
        let body = &code[start..];
        let leave = body.find("let Some(go) = go else").unwrap();
        for spends in [
            "waits_for(",
            "may_make(",
            "claim(",
            "compare_files_with_patches(",
            "write_scenarios(",
            "count_today(",
            ".run_script(",
            "ensure_source(",
            "keep_media(",
        ] {
            if let Some(at) = body.find(spends) {
                assert!(at > leave, "{spends} comes before leave is given");
            }
        }
        let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src/passes");
        for f in std::fs::read_dir(dir).unwrap() {
            let p = f.unwrap().path();
            let name = p.file_name().unwrap().to_string_lossy().to_string();
            if name.starts_with("ui_proof") && name.ends_with(".rs") {
                let text = std::fs::read_to_string(&p).unwrap();
                assert!(
                    text.contains("ui::Allowed"),
                    "{name} makes a proof without leave"
                );
            }
        }
    }

    /// An AWS stand-in that writes down each call. The settings row is the
    /// one given; every other read finds nothing.
    async fn recorder(
        settings: serde_json::Value,
    ) -> (String, std::sync::Arc<std::sync::Mutex<Vec<String>>>) {
        answering(settings, "", "").await
    }

    /// The same, answering the calls named `refused` (operation and table)
    /// with the error `why`.
    async fn answering(
        settings: serde_json::Value,
        refused: &'static str,
        why: &'static str,
    ) -> (String, std::sync::Arc<std::sync::Mutex<Vec<String>>>) {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let calls = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let log = calls.clone();
        tokio::spawn(async move {
            while let Ok((mut s, _)) = listener.accept().await {
                let mut got = Vec::new();
                let mut buf = [0u8; 8192];
                let (head, body) = loop {
                    let n = s.read(&mut buf).await.unwrap_or(0);
                    got.extend_from_slice(&buf[..n]);
                    let text = String::from_utf8_lossy(&got).to_string();
                    if let Some((h, b)) = text.split_once("\r\n\r\n") {
                        let len = h
                            .lines()
                            .find_map(|l| {
                                let (k, v) = l.split_once(':')?;
                                k.eq_ignore_ascii_case("content-length")
                                    .then(|| v.trim().parse::<usize>().ok())?
                            })
                            .unwrap_or(0);
                        if b.len() >= len || n == 0 {
                            break (h.to_string(), b.to_string());
                        }
                    }
                    if n == 0 {
                        break (text, String::new());
                    }
                };
                let what = head
                    .lines()
                    .find_map(|l| {
                        l.to_ascii_lowercase()
                            .split_once("x-amz-target:")
                            .map(|x| x.1.trim().to_string())
                    })
                    .unwrap_or_else(|| head.lines().next().unwrap_or("").to_string());
                let table = serde_json::from_str::<serde_json::Value>(&body)
                    .ok()
                    .and_then(|v| v["TableName"].as_str().map(str::to_string))
                    .unwrap_or_default();
                let answer = if what.ends_with("getitem") && table == "settings" {
                    settings.to_string()
                } else {
                    "{}".to_string()
                };
                let call = format!("{what} {table}");
                let refuse = !refused.is_empty() && call.ends_with(refused);
                let (status, answer) = if refuse {
                    ("400 Bad Request", why.to_string())
                } else {
                    ("200 OK", answer)
                };
                log.lock().unwrap().push(call);
                let _ = s
                    .write_all(
                        format!(
                            "HTTP/1.1 {status}\r\ncontent-type: application/x-amz-json-1.0\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{answer}",
                            answer.len()
                        )
                        .as_bytes(),
                    )
                    .await;
            }
        });
        (url, calls)
    }

    /// What one look at a settled, visible pull request does with a
    /// settings row.
    async fn one_look(settings: serde_json::Value) -> (Option<State>, bool, Vec<String>) {
        look_at(recorder(settings).await, common::preview::Stage::Checked).await
    }

    async fn look_at(
        (url, calls): (String, std::sync::Arc<std::sync::Mutex<Vec<String>>>),
        stage: common::preview::Stage,
    ) -> (Option<State>, bool, Vec<String>) {
        let state = super::fake_aws_state::state(&url);
        let gh = GitHubClient::new("1", "test-key", 0, &reqwest::Client::new()).unwrap();
        let p = super::super::preview::Pr {
            team_id: "TEAM#1",
            run_id: "run-1",
            owner: "fernway",
            repo: "shop",
            number: 7,
        };
        let pv = PreviewState {
            head: "abc1234def56".into(),
            stage,
            url: "https://pr-7.preview.fernway.example".into(),
            ..Default::default()
        };
        let (st, fresh) = prove(&state, &gh, p, &pv, &serde_json::json!({})).await;
        let calls = calls.lock().unwrap().clone();
        (st, fresh, calls)
    }

    /// Off is what a new team, an existing one and an updated install have.
    /// It reads whether the repository's proofs run on a simulator, then the
    /// setting, writes down that it is off, and that is all: no model,
    /// no sandbox, no storage.
    #[tokio::test]
    async fn off_spends_nothing_for_new_and_existing_teams() {
        let row = |level: Option<&str>| {
            let mut item =
                serde_json::json!({"repo": {"S": "fernway/shop"}, "kind": {"S": "none"}});
            if let Some(l) = level {
                item["ui_proof"] = serde_json::json!({ "S": l });
            }
            serde_json::json!({ "Item": item })
        };
        for (who, settings) in [
            ("a new team", serde_json::json!({})),
            ("a row from before the switch", row(None)),
            ("a row that says off", row(Some("off"))),
            ("a row this version can't read", row(Some("always"))),
        ] {
            let (st, fresh, calls) = one_look(settings).await;
            let st = st.unwrap_or_else(|| panic!("{who}: nothing was written down"));
            assert!(st.off && !fresh, "{who}");
            assert_eq!(
                (st.tokens, st.bytes, st.build_secs, st.made),
                (0, 0, 0, 0),
                "{who}"
            );
            assert_eq!(
                calls,
                [
                    "dynamodb_20120810.getitem runs",
                    "dynamodb_20120810.getitem settings",
                    "dynamodb_20120810.getitem settings",
                    "dynamodb_20120810.updateitem runs",
                ],
                "{who}"
            );
        }
        // Turned on, the same look goes on to the head's CI instead.
        let (st, _, _) = one_look(row(Some("screenshots"))).await;
        assert!(st.is_none(), "on is not written down as off");
    }

    const DENIED: &str =
        r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"x"}"#;

    /// A setting or a run that couldn't be read is not "off" and not
    /// "nothing made": nothing is written down, and the next look asks again.
    #[tokio::test]
    async fn a_failed_read_writes_nothing_down_and_makes_nothing() {
        for refused in ["getitem settings", "getitem runs"] {
            let server = answering(serde_json::json!({}), refused, DENIED).await;
            let (st, fresh, calls) = look_at(server, common::preview::Stage::Checked).await;
            assert!(st.is_none() && !fresh, "{refused}");
            assert!(
                !calls.iter().any(|c| c.contains("updateitem")),
                "{refused}: {calls:?}"
            );
        }
    }

    /// A repository that requires the proof isn't held by a change with no
    /// page to open.
    #[tokio::test]
    async fn a_change_without_a_page_settles_a_required_proof() {
        let row = serde_json::json!({"Item": {"repo": {"S": "fernway/shop"},
            "kind": {"S": "none"}, "ui_proof": {"S": "screenshots"},
            "ui_proof_required": {"BOOL": true}}});
        let (st, fresh, _) = look_at(recorder(row).await, common::preview::Stage::NotNeeded).await;
        let st = st.unwrap();
        assert!(fresh && st.required && !st.screen);
        assert_eq!(ui::present::conclusion(&st), "success");
    }

    /// Two looks at once make one proof, and the most a pull request gets
    /// holds whatever either of them read before.
    #[tokio::test]
    async fn a_proof_is_claimed_and_counted_in_one_write_before_it_is_made() {
        let p = || super::super::preview::Pr {
            team_id: "TEAM#1",
            run_id: "run-1",
            owner: "fernway",
            repo: "shop",
            number: 7,
        };
        let claimed = |why: &'static str| async move {
            let refused = if why.is_empty() {
                ""
            } else {
                "updateitem runs"
            };
            let (url, calls) = answering(serde_json::json!({}), refused, why).await;
            let state = super::fake_aws_state::state(&url);
            let got = may_make(&state, &p(), "abc@0", 1).await;
            let calls = calls.lock().unwrap().clone();
            (got, calls)
        };
        let (got, calls) = claimed("").await;
        assert_eq!(got, Some(Ok(2)));
        let run = calls.iter().position(|c| c.contains("updateitem runs"));
        let day = calls.iter().position(|c| c.contains("updateitem settings"));
        assert!(run.is_some() && run < day, "{calls:?}");
        // Another look has it, or the write failed: nothing is made or said.
        let taken = r#"{"__type":"com.amazonaws.dynamodb.v20120810#ConditionalCheckFailedException","Item":{"ui_proof_made":{"N":"2"}}}"#;
        for why in [taken, DENIED] {
            let (got, calls) = claimed(why).await;
            assert_eq!(got, None);
            assert!(!calls.iter().any(|c| c.contains("updateitem settings")));
        }
        let used = r#"{"__type":"com.amazonaws.dynamodb.v20120810#ConditionalCheckFailedException","Item":{"ui_proof_made":{"N":"3"}}}"#;
        let (got, _) = claimed(used).await;
        assert!(got.unwrap().unwrap_err().contains("used its 3 UI proofs"));
    }

    #[test]
    fn what_a_proof_waits_for_is_every_other_check_that_is_not_green() {
        let run = |name: &str, status: &str, conclusion: &str| {
            serde_json::json!({"name": name, "status": status, "conclusion": conclusion,
                "started_at": "2027-01-01T10:00:00Z"})
        };
        let w = waits_of(&serde_json::json!({"check_runs": [
            run("test", "completed", "failure"),
            run("deploy", "waiting", ""),
            run("lint", "completed", "success"),
            run("CoderHelm review", "in_progress", ""),
        ]}));
        assert_eq!(w.red, ["test"]);
        assert_eq!(w.unfinished, ["deploy"]);
        assert!(waits_of(&serde_json::json!({"check_runs": [
            run("lint", "completed", "success"),
        ]}))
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
