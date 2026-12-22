//! The UI proof of an Expo app's pull request on a hosted simulator
//! (`common::ui_proof::expo` has the rules), on the same check, block and
//! run page as the web's (`passes::ui_proof`).
//!
//! - [`queue_due`]: the pull request watch finds a head with no proof yet
//!   and queues one, so the minutes it takes are never the sweep's. A label
//!   being added queues one at once (the gateway's webhook).
//! - [`run`]: reads the pull request, waits for its other checks (one of them
//!   publishes the update the proof opens), claims the head, has the model
//!   write the steps and runs CoderHelm's driver in the sandbox. A head is
//!   proved once; adding the label again proves it again.

use std::collections::HashMap;

use aws_sdk_dynamodb::types::AttributeValue;
use common::messages::{ExpoProofMessage, WorkerMessage};
use common::ui_proof::driver as drv;
use common::ui_proof::expo::{self, ExpoProof, Secrets};
use common::ui_proof::scenario::{self, Written};
use common::ui_proof::{self as ui, How, Side, State};
use tracing::{info, warn};

use super::attr_s;
use super::pr_watch::{self, Candidate};
use crate::clients::github::GitHubClient;
use crate::WorkerState;

/// The driver run in the sandbox, beside the web's (its redaction).
pub const DRIVER: &str = include_str!("../../ui_proof/expo.mjs");
/// The diff given to the scenario writer, in characters at most.
const MAX_DIFF: usize = 24_000;
/// How long an ask waits for the head's checks, and how many times.
const WAIT_SECS: i32 = 5 * 60;
const MAX_WAITS: u32 = 12;
/// The proof's share of the worker's 15 minutes.
const DEADLINE_SECS: u64 = 14 * 60;

async fn record(
    state: &WorkerState,
    team_id: &str,
    repo: &str,
) -> Option<(ExpoProof, HashMap<String, AttributeValue>)> {
    let item = state
        .dynamo
        .get_item()
        .table_name(&state.config.settings_table_name)
        .key("pk", attr_s(team_id))
        .key("sk", attr_s(&expo::sk(repo)))
        .send()
        .await
        .map_err(|e| warn!(repo, error = %e, "Could not read the simulator proof's settings"))
        .ok()?
        .item?;
    Some((ExpoProof::from_item(&item)?, item))
}

/// Whether the repository's proofs run on a simulator.
pub(crate) async fn connected(state: &WorkerState, team_id: &str, repo: &str) -> bool {
    record(state, team_id, repo)
        .await
        .is_some_and(|(e, _)| e.when != expo::When::Off)
}

async fn secrets(
    state: &WorkerState,
    team_id: &str,
    repo: &str,
    item: &HashMap<String, AttributeValue>,
) -> Result<Secrets, String> {
    let sealed = item
        .get(expo::SECRET_ATTR)
        .and_then(|v| v.as_s().ok())
        .ok_or("no Expo access token is saved for the repository")?;
    let kms = common::mcp_credentials::Kms {
        client: &state.kms,
        key_id: &state.config.secrets_key_id,
    };
    expo::open(&kms, team_id, repo, sealed).await.map_err(|e| {
        warn!(repo, error = %e, "Could not open the simulator proof's secrets");
        "the saved Expo access token couldn't be opened".to_string()
    })
}

/// Queues the proof of `head` when the repository's run on a simulator and
/// none of this head is kept.
pub(crate) async fn queue_due(state: &WorkerState, c: &Candidate, head: &str) {
    if head.is_empty() || State::from_json(&c.ui_proof).is_some_and(|s| s.settled(head)) {
        return;
    }
    if !connected(state, &c.team_id, &format!("{}/{}", c.owner, c.repo)).await {
        return;
    }
    let msg = ExpoProofMessage {
        team_id: c.team_id.clone(),
        run_id: c.run_id.clone(),
        asked: false,
        waited: 0,
    };
    send(state, msg, 0).await;
}

async fn send(state: &WorkerState, msg: ExpoProofMessage, delay: i32) {
    let run_id = msg.run_id.clone();
    let Ok(body) = serde_json::to_string(&WorkerMessage::ExpoProof(msg)) else {
        return;
    };
    if let Err(e) = state
        .sqs
        .send_message()
        .queue_url(&state.config.ticket_queue_url)
        .message_body(body)
        .delay_seconds(delay)
        .send()
        .await
    {
        warn!(run_id = %run_id, error = %e, "Could not queue the simulator proof");
    }
}

/// The ask to send again when the head's checks are still running: only a
/// person's (the watch looks again by itself, and not at every run), and an
/// hour at most.
fn wait_again(msg: &ExpoProofMessage) -> Option<ExpoProofMessage> {
    (msg.asked && msg.waited < MAX_WAITS).then(|| ExpoProofMessage {
        waited: msg.waited + 1,
        ..msg.clone()
    })
}

/// Claims `head` for one proof, so two messages never start two sessions.
/// `asked`: a person added the label, which proves a head again; `kept` is
/// the claim that ask saw, and only one ask replaces it.
async fn claim(state: &WorkerState, c: &Candidate, head: &str, asked: bool) -> bool {
    let stamp = if asked {
        // One ask a minute: a label's event delivered twice is one ask.
        format!("{head}@{}", chrono::Utc::now().timestamp() / 60)
    } else {
        head.to_string()
    };
    let cond = if asked {
        "attribute_not_exists(#f) OR #f <> :v"
    } else {
        "attribute_not_exists(#f) OR NOT begins_with(#f, :v)"
    };
    state
        .dynamo
        .update_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", attr_s(&c.team_id))
        .key("run_id", attr_s(&c.run_id))
        .update_expression("SET #f = :v")
        .condition_expression(cond)
        .expression_attribute_names("#f", expo::CLAIM_FIELD)
        .expression_attribute_values(":v", attr_s(&stamp))
        .send()
        .await
        .is_ok()
}

async fn candidate(state: &WorkerState, msg: &ExpoProofMessage) -> Option<Candidate> {
    let item = state
        .dynamo
        .get_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", attr_s(&msg.team_id))
        .key("run_id", attr_s(&msg.run_id))
        .consistent_read(true)
        .send()
        .await
        .ok()?
        .item?;
    pr_watch::candidate_of(&item)
}

/// Proves the run's pull request on a simulator, when it is due.
pub async fn run(state: &WorkerState, msg: &ExpoProofMessage) {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(DEADLINE_SECS);
    let Some(c) = candidate(state, msg).await else {
        return;
    };
    let repo = format!("{}/{}", c.owner, c.repo);
    let Some((e, item)) = record(state, &c.team_id, &repo).await else {
        return;
    };
    let Some(github) = pr_watch::client(state, c.installation_id) else {
        return;
    };
    let Ok(pr) = github.get_pull_request(&c.owner, &c.repo, c.pr).await else {
        return;
    };
    let head = pr["head"]["sha"].as_str().unwrap_or("").to_string();
    if head.is_empty() || pr["state"].as_str() != Some("open") {
        return;
    }
    let proved = State::from_json(&c.ui_proof).is_some_and(|s| s.settled(&head));
    if proved && !msg.asked {
        return;
    }
    let labels: Vec<String> = pr["labels"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|l| l["name"].as_str().map(str::to_string))
        .collect();
    let mut st = State {
        head: head.clone(),
        base_ref: pr["base"]["ref"].as_str().unwrap_or("main").to_string(),
        at: chrono::Utc::now().to_rfc3339(),
        reader: ui::READER,
        ..Default::default()
    };
    if let Err(why) = e.wants(&labels) {
        // Said on the run page and settled: a label added later asks again.
        st.why = why;
        super::ui_proof::save(state, &c.team_id, &c.run_id, &st).await;
        return;
    }
    let checks = github
        .list_check_runs_for_ref(&c.owner, &c.repo, &head)
        .await
        .ok()
        .and_then(|v| v["check_runs"].as_array().cloned());
    if !checks.is_some_and(|runs| expo::checks_done(&runs)) {
        info!(run_id = %c.run_id, pr = c.pr, "Simulator proof: the head's checks are still running");
        if let Some(again) = wait_again(msg) {
            send(state, again, WAIT_SECS).await;
        }
        return;
    }
    if !claim(state, &c, &head, msg.asked).await {
        return;
    }
    st.required = super::preview::load_access(state, &c.team_id, &repo)
        .await
        .is_some_and(|(a, _)| a.ui_proof_required);
    prove(state, &github, &c, &e, &item, &mut st, deadline).await;
    super::ui_proof::save(state, &c.team_id, &c.run_id, &st).await;
    report(state, &github, &c, &st).await;
}

/// Puts the proof on the pull request, and hands what fails on it back to
/// the coder, as the web's.
async fn report(state: &WorkerState, github: &GitHubClient, c: &Candidate, st: &State) {
    super::description::rebuild_run(
        state, github, &c.team_id, &c.run_id, &c.owner, &c.repo, c.pr,
    )
    .await;
    let app = common::public_urls::app_url(&state.config.stage);
    let run_url = if app.is_empty() {
        String::new()
    } else {
        format!("{app}/runs/detail?id={}", c.run_id)
    };
    super::ui_proof::check(github, &c.owner, &c.repo, st, &run_url).await;
    let items = ui::present::coder_items(st);
    if !items.is_empty() {
        super::resume::queue_own_review_round(
            state, github, &c.team_id, &c.run_id, &st.head, &items,
        )
        .await;
    }
}

/// Fills `st` with the proof; whatever stops it is said in `st.why`.
async fn prove(
    state: &WorkerState,
    github: &GitHubClient,
    c: &Candidate,
    e: &ExpoProof,
    item: &HashMap<String, AttributeValue>,
    st: &mut State,
    deadline: std::time::Instant,
) {
    let repo = format!("{}/{}", c.owner, c.repo);
    let head = st.head.clone();
    let changed = match github
        .compare_files_with_patches(&c.owner, &c.repo, &st.base_ref, &head)
        .await
    {
        Ok(f) => f,
        Err(e) => {
            st.screen = true;
            st.why = format!(
                "the change couldn't be read from GitHub ({})",
                common::truncate_str(&e.to_string(), 120)
            );
            return;
        }
    };
    let paths: Vec<String> = changed
        .iter()
        .filter(|(_, s, _)| s != "removed")
        .map(|(p, _, _)| p.clone())
        .collect();
    let graph = common::app_map::load_graph(&state.s3, &state.config.bucket_name, &c.team_id).await;
    let reach = ui::screens::reach(graph.as_ref(), &repo, &paths);
    if !reach.any() {
        st.why = reach.line();
        return;
    }
    st.screen = true;
    let criteria = super::e2e_proof::criteria_of(state, &c.team_id, &c.run_id).await;
    if criteria.is_empty() {
        st.why = "the ticket and the plan name no criterion a person sees to show".into();
        return;
    }
    let secrets = match secrets(state, &c.team_id, &repo, item).await {
        Ok(s) => s,
        Err(why) => {
            st.why = why;
            return;
        }
    };
    if state.config.sandbox_bucket_name.is_empty() || state.config.sandbox_project_name.is_empty() {
        st.why = "this install has no sandbox to run the driver in".into();
        return;
    }
    // The steps, written by the model.
    let map = common::e2e_proof::parse_map(
        &super::e2e_proof::design_of(state, &c.team_id, &c.run_id, &c.owner, &c.repo).await,
    );
    let diff: String = changed
        .iter()
        .filter(|(p, _, _)| reach.visible.contains(p) || reach.screens.iter().any(|t| &t.by == p))
        .map(|(p, _, patch)| format!("--- {p}\n{patch}\n"))
        .collect();
    let prompt = expo::prompt(&scenario::prompt(&criteria, &map, &[], &diff, MAX_DIFF), e);
    let answer =
        match super::ui_proof::write_scenarios(state, &c.team_id, expo::SYSTEM, &prompt).await {
            Ok(v) => v,
            Err(why) => {
                st.why = why;
                return;
            }
        };
    let (written, cuts) = expo::read(&answer, &criteria);
    st.cut.extend(cuts);
    let mut scenarios = Vec::new();
    let mut none: Vec<(String, String, String)> = Vec::new();
    for (w, criterion) in written.into_iter().zip(criteria.iter()) {
        match w {
            Written::Ok(s) => scenarios.push(s),
            Written::No(why) => none.push((criterion.text.clone(), String::new(), why)),
        }
    }
    st.criteria = drv::proofs(&[], &drv::Results::default(), &none);
    if scenarios.is_empty() {
        st.head_side = Side {
            how: How::None,
            why: "no criterion could be written as steps on a simulator".into(),
            ..Default::default()
        };
        return;
    }
    // The driver, in the sandbox.
    let cfg = expo::config(e, scenarios.clone(), &st.base_ref);
    let source = match super::skill_run::pack(&[
        ("expo.mjs".to_string(), DRIVER.to_string()),
        (
            "driver.mjs".to_string(),
            super::ui_proof::DRIVER.to_string(),
        ),
        (
            "config.json".to_string(),
            expo::config_json(&cfg, e, c.pr, &head),
        ),
    ]) {
        Ok(b) => b,
        Err(e) => {
            st.why = format!("the driver couldn't be packed ({e})");
            return;
        }
    };
    let sandbox = crate::clients::sandbox::SandboxClient::new(
        &state.codebuild,
        &state.s3,
        &state.logs,
        &state.config.sandbox_bucket_name,
        &state.config.sandbox_project_name,
    )
    .with_egress(crate::agent::policy::sandbox_egress(state, &c.team_id).await);
    let key = format!(
        "{}-expo-proof-{}",
        c.run_id,
        head.get(..12).unwrap_or(&head)
    );
    let bundle = secrets.bundle();
    let cmd = expo::command();
    let out = sandbox
        .run_script(
            crate::clients::sandbox::ScriptRun {
                key: &key,
                source,
                cmd: &cmd,
                secret: Some(bundle.as_str()),
                hosts: expo::HOSTS.iter().map(|h| h.to_string()).collect(),
                max_files: crate::clients::sandbox::MAX_SCRIPT_FILES,
            },
            Some(deadline),
        )
        .await;
    let hide = |t: &str| {
        secrets
            .held()
            .iter()
            .fold(t.to_string(), |t, h| t.replace(h.as_str(), "***"))
    };
    let out = match out {
        Ok(o) if o.ran => o,
        Ok(o) => {
            st.why = format!(
                "the driver didn't run in the sandbox ({})",
                common::truncate_str(&hide(o.output.lines().last().unwrap_or("")), 160)
            );
            return;
        }
        Err(e) => {
            st.why = format!(
                "the sandbox couldn't run the driver ({})",
                hide(&e.to_string())
            );
            return;
        }
    };
    let results: serde_json::Value = out
        .files
        .iter()
        .find(|(n, _)| n.ends_with("results.json"))
        .and_then(|(_, b)| serde_json::from_str(b).ok())
        .unwrap_or_else(|| serde_json::json!({"error": "the driver wrote no results"}));
    let r = drv::read(&results, &cfg);
    if !r.error.is_empty() {
        st.why = format!("the driver stopped: {}", hide(&r.error));
    }
    st.head_side = r.head.clone();
    st.base_side = r.base.clone();
    st.cut.extend(r.cut.clone());
    st.dropped.extend(r.dropped.clone());
    st.secs = r.secs;
    st.criteria = drv::proofs(&scenarios, &r, &none);
    keep_frames(github, c, st, &out.files).await;
    info!(run_id = %c.run_id, pr = c.pr, criteria = st.criteria.len(), secs = st.secs, "Simulator proof made");
}

/// Keeps the frames on CoderHelm's own screenshots ref and links them.
async fn keep_frames(
    github: &GitHubClient,
    c: &Candidate,
    st: &mut State,
    files: &[(String, String)],
) {
    let media = match super::ui_proof::unpack_media(files) {
        Ok(m) => m,
        Err(e) => {
            st.cut
                .push(format!("the frames couldn't be brought back ({e})"));
            Vec::new()
        }
    };
    let wanted = drv::media_paths(&st.criteria);
    let short = st.head.get(..12).unwrap_or(&st.head).to_string();
    let dir = format!("pr-{}/{short}/ui-proof/", c.pr);
    let kept: Vec<(String, Vec<u8>)> = media
        .into_iter()
        .filter(|(p, _)| wanted.contains(p))
        .map(|(p, b)| (format!("{dir}{p}"), b))
        .collect();
    let mut linked: HashMap<String, String> = HashMap::new();
    if !kept.is_empty() {
        let title = format!("UI proof of #{} at {short}", c.pr);
        match super::preview::keep_on_ref(github, &c.owner, &c.repo, &title, &kept).await {
            Ok(commit) => {
                for (p, _) in &kept {
                    linked.insert(
                        p.trim_start_matches(&dir).to_string(),
                        super::preview::image_url(&c.owner, &c.repo, &commit, p),
                    );
                }
            }
            Err(e) => st.cut.push(format!(
                "the frames couldn't be kept on the repository ({})",
                common::truncate_str(&e.to_string(), 120)
            )),
        }
    }
    drv::link(&mut st.criteria, &|p| linked.get(p).cloned());
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_driver_takes_steps_as_data_and_reads_its_secret_once() {
        assert!(DRIVER.contains("delete process.env.GH_TOKEN"));
        assert!(!DRIVER.contains("eval("));
        assert!(!DRIVER.contains("new Function"));
        assert!(!DRIVER.contains("shell: true"));
        // Every way out of the session's block stops it.
        let end = DRIVER.split("} finally {").nth(1).unwrap();
        assert!(end[..200].contains("await stopSession(env);"));
    }

    #[test]
    fn an_ask_waits_for_the_checks_an_hour_and_the_watch_never_does() {
        let mut m = ExpoProofMessage {
            asked: true,
            ..Default::default()
        };
        for _ in 0..MAX_WAITS {
            m = wait_again(&m).unwrap();
        }
        assert_eq!((m.asked, m.waited), (true, MAX_WAITS));
        assert_eq!(wait_again(&m), None);
        assert_eq!(wait_again(&ExpoProofMessage::default()), None);
        assert_eq!(MAX_WAITS as i32 * WAIT_SECS, 3600);
    }

    #[test]
    fn the_drivers_pinned_client_is_the_one_installed() {
        let pin = DRIVER
            .split("const DEVICE_VERSION = '")
            .nth(1)
            .and_then(|r| r.split('\'').next())
            .unwrap();
        assert!(expo::PACKAGES.contains(&format!("agent-device@{pin}").as_str()));
    }
}
