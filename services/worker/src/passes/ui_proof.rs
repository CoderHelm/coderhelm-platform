//! The UI proof of a pull request's head (`common::ui_proof` has the rules):
//! for a change that touches a screen, the model writes a short scenario
//! per acceptance criterion, CoderHelm's driver (`ui_proof/driver.mjs`)
//! runs it in the sandbox on the head and on the base, and the frames,
//! videos and traces that pass the redaction are kept in the install's own
//! bucket for a month (`common::ui_proof::media`), never on GitHub.
//!
//! - [`prove`] runs only for a repository that turned UI proof on, once per
//!   head, from the pull request watch, once the head's preview reading is
//!   settled and its other checks are green; where the proof is required,
//!   once they have finished, red or not, or after an hour. The plan is kept on the run before the
//!   browser starts. Each step is recorded on the run
//!   (`ui_proof`), whatever happens: a side that couldn't be reached, a
//!   budget cut, a dropped frame are all said.
//! - The head is the preview the watch found (`preview_find`), else the app
//!   started in the sandbox from the repository's own serve script, else the
//!   team's CI end-to-end job. The base is staging (the Tests settings or
//!   the end-to-end setup), else the base branch's own preview deployment,
//!   else the base started in the sandbox.
//! - [`check`] puts the "CoderHelm UI proof" check on the head: neutral
//!   unless the repository turned on "UI proof required", and then holding
//!   until a finished proof of the head passes (`present::on_head`).
//! - [`follow`] brings a head's check in line with the setting when it
//!   changed since, with no push, and writes again a check that couldn't be
//!   written ([`say_kept`]).
//! - What fails on the head goes back to the coder with the steps
//!   (`common::ui_proof::Decision`, which has every say on what follows),
//!   unless a person asked for the video where the setting is off: that one
//!   is only shown ([`show`]).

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
    /// The ask as it is stored: only the one answered is cleared.
    ask_raw: String,
    /// What the head's proof waits for.
    wait: Option<ui::Wait>,
    /// The newest head written down for ([`ui::HEAD_FIELD`]).
    mark: String,
    /// The head whose check doesn't say yet what is kept here
    /// ([`ui::UNSAID_FIELD`]).
    unsaid: String,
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
        .projection_expression("#f, #a, #w, #h, #u")
        .expression_attribute_names("#f", ui::FIELD)
        .expression_attribute_names("#a", ui::ASK_FIELD)
        .expression_attribute_names("#w", ui::WAIT_FIELD)
        .expression_attribute_names("#h", ui::HEAD_FIELD)
        .expression_attribute_names("#u", ui::UNSAID_FIELD)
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
        ask_raw: s(ui::ASK_FIELD).unwrap_or("").to_string(),
        wait: s(ui::WAIT_FIELD).and_then(ui::Wait::from_json),
        mark: s(ui::HEAD_FIELD).unwrap_or("").to_string(),
        unsaid: s(ui::UNSAID_FIELD).unwrap_or("").to_string(),
    })
}

/// The ask `raw` was answered: with a video, or with why there is none. One
/// made since stays.
async fn clear_ask(state: &WorkerState, team_id: &str, run_id: &str, raw: &str) {
    let sent = state
        .dynamo
        .update_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", attr_s(team_id))
        .key("run_id", attr_s(run_id))
        .update_expression("REMOVE #f")
        .condition_expression("#f = :answered")
        .expression_attribute_names("#f", ui::ASK_FIELD)
        .expression_attribute_values(":answered", attr_s(raw))
        .send()
        .await;
    if let Err(e) = sent {
        if !refused(&e) {
            warn!(run_id, error = %e, "UI proof: the ask couldn't be cleared");
        }
    }
}

type UpdateError =
    aws_sdk_dynamodb::error::SdkError<aws_sdk_dynamodb::operation::update_item::UpdateItemError>;

/// The write's own condition turned it away.
fn refused(e: &UpdateError) -> bool {
    e.as_service_error()
        .is_some_and(|e| e.is_conditional_check_failed_exception())
}

/// What claiming a proof came to.
#[derive(Debug, PartialEq, Eq)]
enum Claim {
    /// This look makes it: how many the pull request has had with it, and
    /// the times it was started.
    Taken { made: u32, tries: u8 },
    /// The pull request has had all of its proofs.
    Used,
    /// It was cut off every time it was started.
    GaveUp,
    /// Another look is making it, or it couldn't be claimed.
    No,
}

/// Claims the proof named `key` and counts it for the pull request, in one
/// write, before anything is spent. One that was cut off is claimed again
/// without being counted again. `before`: how many the proof kept says were
/// made, for a run from before they were counted here.
async fn claim(
    state: &WorkerState,
    p: &super::preview::Pr<'_>,
    key: &str,
    before: u32,
    max: u32,
) -> Claim {
    use aws_sdk_dynamodb::operation::update_item::UpdateItemError;
    use aws_sdk_dynamodb::types::{
        AttributeValue, ReturnValue, ReturnValuesOnConditionCheckFailure,
    };
    let n = |v: i64| AttributeValue::N(v.to_string());
    let num = |i: &HashMap<String, AttributeValue>, k: &str| {
        i.get(k)
            .and_then(|v| v.as_n().ok())
            .and_then(|v| v.parse::<i64>().ok())
    };
    let now = chrono::Utc::now().timestamp();
    let row = || {
        state
            .dynamo
            .update_item()
            .table_name(&state.config.runs_table_name)
            .key("team_id", attr_s(p.team_id))
            .key("run_id", attr_s(p.run_id))
            .expression_attribute_names("#c", ui::CLAIM_FIELD)
            .expression_attribute_names("#t", ui::CLAIM_AT_FIELD)
            .expression_attribute_names("#n", ui::CLAIM_TRIES_FIELD)
            .expression_attribute_values(":c", attr_s(key))
            .expression_attribute_values(":now", n(now))
    };
    let sent = row()
        .update_expression(
            "SET #c = :c, #t = :now, #n = :one, #m = if_not_exists(#m, :before) + :one",
        )
        .condition_expression(ui::CLAIM_RULE)
        .expression_attribute_names("#m", ui::MADE_FIELD)
        .expression_attribute_values(":before", n(before.into()))
        .expression_attribute_values(":one", n(1))
        .expression_attribute_values(":max", n(max.into()))
        .return_values(ReturnValue::UpdatedNew)
        .return_values_on_condition_check_failure(ReturnValuesOnConditionCheckFailure::AllOld)
        .send()
        .await;
    let e = match sent {
        Ok(o) => {
            let made = o.attributes.as_ref().and_then(|i| num(i, ui::MADE_FIELD));
            return Claim::Taken {
                made: made.map_or(before + 1, |m| m as u32),
                tries: 1,
            };
        }
        Err(e) => e,
    };
    let there = match e.as_service_error() {
        Some(UpdateItemError::ConditionalCheckFailedException(c)) => {
            c.item().map(|i| ui::Claimed {
                key: i
                    .get(ui::CLAIM_FIELD)
                    .and_then(|v| v.as_s().ok())
                    .cloned()
                    .unwrap_or_default(),
                at: num(i, ui::CLAIM_AT_FIELD).unwrap_or(0),
                tries: num(i, ui::CLAIM_TRIES_FIELD).unwrap_or(1) as u8,
                made: num(i, ui::MADE_FIELD).unwrap_or(0) as u32,
            })
        }
        _ => {
            warn!(run_id = p.run_id, error = %e, "UI proof: it couldn't be claimed");
            None
        }
    };
    let Some(there) = there else {
        return Claim::No;
    };
    match there.turned(key, max, now) {
        ui::Turned::Used => Claim::Used,
        ui::Turned::GaveUp => Claim::GaveUp,
        ui::Turned::Busy => Claim::No,
        ui::Turned::Again => {
            let again = row()
                .update_expression("SET #t = :now, #n = :n")
                .condition_expression("#c = :c AND #t = :at")
                .expression_attribute_values(":n", n(i64::from(there.tries) + 1))
                .expression_attribute_values(":at", n(there.at))
                .send()
                .await;
            match again {
                Ok(_) => Claim::Taken {
                    made: there.made,
                    tries: there.tries + 1,
                },
                Err(_) => Claim::No,
            }
        }
    }
}

/// Gives back the claim `key` and its count: nothing was made on it.
async fn uncount(state: &WorkerState, p: &super::preview::Pr<'_>, key: &str) {
    let n = |v: i64| aws_sdk_dynamodb::types::AttributeValue::N(v.to_string());
    if let Err(e) = state
        .dynamo
        .update_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", attr_s(p.team_id))
        .key("run_id", attr_s(p.run_id))
        .update_expression("SET #m = #m - :one REMOVE #c, #t, #n")
        .condition_expression("#c = :c AND #m > :none")
        .expression_attribute_names("#m", ui::MADE_FIELD)
        .expression_attribute_names("#c", ui::CLAIM_FIELD)
        .expression_attribute_names("#t", ui::CLAIM_AT_FIELD)
        .expression_attribute_names("#n", ui::CLAIM_TRIES_FIELD)
        .expression_attribute_values(":c", attr_s(key))
        .expression_attribute_values(":one", n(1))
        .expression_attribute_values(":none", n(0))
        .send()
        .await
    {
        warn!(run_id = p.run_id, error = %e, "UI proof: a count couldn't be taken back");
    }
}

/// What counting a proof for the day came to.
#[derive(Debug, PartialEq, Eq)]
enum Today {
    Counted,
    /// The team has had the day's.
    Used,
    /// It couldn't be counted: nothing is known of the day.
    Unknown,
}

/// Counts one more proof for the team today, unless the day's are used up.
async fn count_today(state: &WorkerState, team_id: &str) -> Today {
    let now = chrono::Utc::now();
    let n = |v: i64| aws_sdk_dynamodb::types::AttributeValue::N(v.to_string());
    let sent = state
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
        .await;
    match sent {
        Ok(_) => Today::Counted,
        Err(e) if refused(&e) => Today::Used,
        Err(e) => {
            warn!(team_id, error = %e, "UI proof: the day's count couldn't be kept");
            Today::Unknown
        }
    }
}

/// When the run's record may be written for a head: nothing was written for
/// a newer one since it was read (`:read`).
const HEAD_RULE: &str =
    "attribute_exists(run_id) AND (attribute_not_exists(#h) OR #h = :read OR #h = :mine)";

/// The mark that `head`'s check is still to say what is kept in the same
/// write.
fn to_say(head: &str) -> String {
    ui::unsaid_mark(head, chrono::Utc::now().timestamp_millis())
}

/// Keeps the proof on the run; what it waited for is over with it. `mark`:
/// the newest head written down when the run was read. `says`: the head's
/// check is to say it ([`say_kept`]). False when it wasn't kept: a newer
/// head has the record, or the write failed.
async fn save(
    state: &WorkerState,
    p: &super::preview::Pr<'_>,
    mark: &str,
    st: &State,
    says: bool,
) -> bool {
    if p.run_id.is_empty() {
        return true;
    }
    let mut req = state
        .dynamo
        .update_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", attr_s(p.team_id))
        .key("run_id", attr_s(p.run_id))
        .update_expression(if says {
            "SET #f = :v, #h = :mine, #u = :u REMOVE #w"
        } else {
            "SET #f = :v, #h = :mine REMOVE #w"
        })
        .condition_expression(HEAD_RULE)
        .expression_attribute_names("#f", ui::FIELD)
        .expression_attribute_names("#h", ui::HEAD_FIELD)
        .expression_attribute_names("#w", ui::WAIT_FIELD)
        .expression_attribute_values(":v", attr_s(&st.to_json()))
        .expression_attribute_values(":read", attr_s(mark))
        .expression_attribute_values(":mine", attr_s(&st.head));
    if says {
        req = req
            .expression_attribute_names("#u", ui::UNSAID_FIELD)
            .expression_attribute_values(":u", attr_s(&to_say(&st.head)));
    }
    match req.send().await {
        Ok(_) => true,
        Err(e) => {
            if refused(&e) {
                info!(run_id = p.run_id, head = %st.head, "UI proof: a newer head has the run; this one's result stays on its own check");
            } else {
                warn!(run_id = p.run_id, error = %e, "Could not keep the UI proof on the run");
            }
            false
        }
    }
}

/// What a look at the proof came to.
#[derive(Debug, Default)]
pub(super) struct Made {
    /// The proof the run keeps now.
    pub st: Option<State>,
    /// It was made now: its check, the description and what fails on it
    /// follow.
    pub fresh: bool,
    /// What was asked for is answered: made, or said why not.
    answered: bool,
}

impl Made {
    /// Nothing was made or written down.
    fn nothing(kept: Option<State>) -> Made {
        Made {
            st: kept,
            ..Default::default()
        }
    }
}

/// Keeps what came of a proof, unless a finished one of this head stands
/// (`ui::settle`) or a newer head has the run. A fresh one is to be said on
/// its check by the caller ([`say_kept`]).
pub(super) async fn end(
    state: &WorkerState,
    github: &GitHubClient,
    p: &super::preview::Pr<'_>,
    mark: &str,
    kept: Option<&State>,
    st: State,
) -> Made {
    let waits = st.again_at > 0;
    let (next, replaced) = ui::settle(kept, st);
    let says = replaced && ui::present::on_head(None, ui::present::Next::Is(&next), "").is_some();
    if !save(state, p, mark, &next, says).await {
        // The older head still gets its own result.
        if replaced {
            check(github, p.owner, p.repo, &next, &run_url(state, p.run_id)).await;
        }
        return Made::default();
    }
    Made {
        st: Some(next),
        fresh: replaced,
        answered: !(replaced && waits),
    }
}

/// How a repository's proofs are set.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct Setting {
    /// Its proofs are made by themselves, of either kind.
    pub on: bool,
    /// A merge waits for the proof: required, and its kind of proof is on.
    pub required: bool,
    /// Its proofs run on a simulator.
    pub simulator: bool,
}

/// Reads it, in one read; an error when it couldn't be read, which is never
/// "off".
pub(crate) async fn setting(
    state: &WorkerState,
    team_id: &str,
    repo: &str,
) -> Result<Setting, String> {
    use aws_sdk_dynamodb::types::KeysAndAttributes;
    let table = &state.config.settings_table_name;
    let mut ask = KeysAndAttributes::builder();
    for sk in [common::preview_access::sk(repo), ui::expo::sk(repo)] {
        ask = ask.keys(HashMap::from([
            ("pk".to_string(), attr_s(team_id)),
            ("sk".to_string(), attr_s(&sk)),
        ]));
    }
    let got = state
        .dynamo
        .batch_get_item()
        .request_items(table, ask.build().map_err(|e| e.to_string())?)
        .send()
        .await
        .map_err(|e| {
            warn!(repo, error = %e, "UI proof: its settings couldn't be read");
            e.to_string()
        })?;
    if got.unprocessed_keys.is_some_and(|u| !u.is_empty()) {
        return Err("the UI proof's settings were read in part".into());
    }
    let rows = got
        .responses
        .and_then(|mut r| r.remove(table))
        .unwrap_or_default();
    Ok(setting_of(&rows))
}

/// The same from the repository's rows: its preview access and its
/// simulator's. Pure.
fn setting_of(rows: &[HashMap<String, aws_sdk_dynamodb::types::AttributeValue>]) -> Setting {
    let simulator = rows
        .iter()
        .find_map(ui::expo::ExpoProof::from_item)
        .is_some_and(|e| e.when != ui::expo::When::Off);
    let access = rows
        .iter()
        .filter(|r| {
            r.get("sk")
                .and_then(|v| v.as_s().ok())
                .is_some_and(|sk| sk.starts_with(&common::preview_access::sk("")))
        })
        .find_map(common::preview_access::PreviewAccess::from_item);
    let on = simulator || access.as_ref().is_some_and(|a| a.proof_on());
    Setting {
        on,
        required: on && access.is_some_and(|a| a.ui_proof_required),
        simulator,
    }
}

/// Brings the head's check and record in line with the setting when it
/// changed since they were written: turned off, a held merge lets go on
/// this look; turned on, a head without a proof holds and is due. A check
/// that doesn't say yet what the run keeps is written again. The proof the
/// run keeps from now on, `None` when nothing changed.
pub(crate) async fn follow(
    state: &WorkerState,
    github: &GitHubClient,
    c: &super::pr_watch::Candidate,
    head: &str,
    required: bool,
) -> Option<String> {
    let now = chrono::Utc::now();
    // Written down first, with the mark that the check is still to say it: a
    // look that changed it meanwhile has the say, and a check that couldn't
    // be written is written on the next look.
    let mut say = ui::unsaid_since(&c.ui_unsaid, head)
        .is_some_and(|at| now.timestamp_millis() - at >= ui::SAYING_SECS * 1000);
    let wait = ui::Wait::from_json(&c.ui_wait).filter(|w| w.head == head && w.said && !required);
    if let Some(w) = wait {
        let next = ui::Wait { said: false, ..w }.to_json();
        say |= swap(state, c, head, (ui::WAIT_FIELD, &c.ui_wait, &next)).await;
    }
    let mut kept = None;
    let next = State::from_json(&c.ui_proof)
        .filter(|s| s.head == head)
        .and_then(|s| s.resettled(required, now.timestamp()));
    if let Some(next) = next {
        let json = next.to_json();
        if swap(state, c, head, (ui::FIELD, &c.ui_proof, &json)).await {
            say = true;
            kept = Some(json);
        }
    }
    if say {
        let p = super::preview::Pr {
            team_id: &c.team_id,
            run_id: &c.run_id,
            owner: &c.owner,
            repo: &c.repo,
            number: c.pr,
        };
        say_kept(state, github, &p, head).await;
    }
    kept
}

/// Puts a proof's block in the pull request's description and changes
/// nothing else in it: no section is built again, no open item is recorded.
pub(super) async fn show(
    state: &WorkerState,
    github: &GitHubClient,
    p: &super::preview::Pr<'_>,
    st: &State,
) {
    let block = ui::present::block(st, &run_url(state, p.run_id)).unwrap_or_default();
    let put =
        super::description::put_ui_proof(github, p.owner, p.repo, p.number, &st.head, &block).await;
    if let Err(e) = put {
        warn!(run_id = p.run_id, pr = p.number, error = %e, "UI proof: its block couldn't be put in the description");
    }
}

/// Writes what the run keeps of `head` on its check, when the check doesn't
/// say it yet ([`ui::UNSAID_FIELD`]), and takes the mark away once it does.
/// One that couldn't be written keeps its mark for the next look; while
/// GitHub is known not to let CoderHelm write checks, nothing is sent.
pub(super) async fn say_kept(
    state: &WorkerState,
    github: &GitHubClient,
    p: &super::preview::Pr<'_>,
    head: &str,
) {
    // What is kept may change while it is being said: then it is said again.
    for _ in 0..3 {
        let kept = match load(state, p.team_id, p.run_id).await {
            Ok(k) => k,
            Err(e) => {
                warn!(run_id = p.run_id, error = %e, "UI proof: what its check is to say couldn't be read");
                return;
            }
        };
        if ui::unsaid_since(&kept.unsaid, head).is_none() || !may_write_checks(github) {
            return;
        }
        let url = run_url(state, p.run_id);
        let body = ui::present::kept_body(kept.proof.as_ref(), kept.wait.as_ref(), head, &url);
        if let Some(body) = body {
            if let Err(e) = put_check(github, p.owner, p.repo, head, &body).await {
                warn!(run_id = p.run_id, error = %e, "UI proof: the check couldn't be put on the head; the next look writes it");
                return;
            }
        }
        if said(state, p, head, &kept.unsaid).await {
            return;
        }
    }
}

/// Takes the mark `mark` off the run: the head's check says what was kept
/// with it. False when something else was kept since: the check may say the
/// older of the two, so it is marked again.
async fn said(state: &WorkerState, p: &super::preview::Pr<'_>, head: &str, mark: &str) -> bool {
    let row = || {
        state
            .dynamo
            .update_item()
            .table_name(&state.config.runs_table_name)
            .key("team_id", attr_s(p.team_id))
            .key("run_id", attr_s(p.run_id))
            .expression_attribute_names("#u", ui::UNSAID_FIELD)
    };
    let sent = row()
        .update_expression("REMOVE #u")
        .condition_expression("#u = :u")
        .expression_attribute_values(":u", attr_s(mark))
        .send()
        .await;
    match sent {
        Ok(_) => true,
        Err(e) if refused(&e) => {
            let again = row()
                .update_expression("SET #u = :u")
                .condition_expression("#h = :h")
                .expression_attribute_names("#h", ui::HEAD_FIELD)
                .expression_attribute_values(":h", attr_s(head))
                .expression_attribute_values(":u", attr_s(&to_say(head)))
                .send()
                .await;
            // A newer head has the run: this one's check is of no matter.
            again.is_err()
        }
        // The mark stays, and the next look writes the same text again.
        Err(e) => {
            warn!(run_id = p.run_id, error = %e, "UI proof: that its check says it couldn't be kept");
            true
        }
    }
}

/// Whether GitHub lets CoderHelm write checks, as far as is known: not
/// known is a yes, and the write finds out.
pub(crate) fn may_write_checks(github: &GitHubClient) -> bool {
    use common::github_grants::{write_grant, Grant};
    write_grant(github.installation_id(), "checks") != Grant::Missing
}

/// Writes `new` over `old` in the run's `field`, unless it changed since,
/// with the mark that `head`'s check is still to say it.
async fn swap(
    state: &WorkerState,
    c: &super::pr_watch::Candidate,
    head: &str,
    (field, old, new): (&str, &str, &str),
) -> bool {
    let sent = state
        .dynamo
        .update_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", attr_s(&c.team_id))
        .key("run_id", attr_s(&c.run_id))
        .update_expression("SET #f = :new, #u = :u")
        .condition_expression("#f = :old")
        .expression_attribute_names("#f", field)
        .expression_attribute_names("#u", ui::UNSAID_FIELD)
        .expression_attribute_values(":u", attr_s(&to_say(head)))
        .expression_attribute_values(":old", attr_s(old))
        .expression_attribute_values(":new", attr_s(new))
        .send()
        .await;
    if let Err(e) = &sent {
        if !refused(e) {
            warn!(run_id = %c.run_id, error = %e, "UI proof: the changed setting couldn't be kept");
        }
    }
    sent.is_ok()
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

/// How long one search of the repository may take, its download included: a
/// small part of the time a proof has.
const SEARCH_TIME: std::time::Duration = std::time::Duration::from_secs(45);

/// The repository at one commit, read only when a text a scenario looks for
/// isn't near the change, and then once.
pub(super) struct Rest<'a> {
    github: &'a GitHubClient,
    at: (&'a str, &'a str, &'a str),
    touched: &'a std::collections::HashSet<String>,
    read: Option<Option<crate::clients::repo_snapshot::RepoSnapshot>>,
    time: std::time::Duration,
}

impl<'a> Rest<'a> {
    /// `touched`: the files the change touches.
    pub(super) fn of(
        github: &'a GitHubClient,
        at: (&'a str, &'a str, &'a str),
        touched: &'a std::collections::HashSet<String>,
    ) -> Self {
        Rest {
            github,
            at,
            touched,
            read: None,
            time: SEARCH_TIME,
        }
    }

    /// Where the rest of the repository holds what `code` doesn't. One that
    /// can't be read holds nothing, and nor does what wasn't found in
    /// [`SEARCH_TIME`]: what isn't known to be real never makes a check fail.
    pub(super) async fn search(
        &mut self,
        code: &scenario::Code<'_>,
        written: &[Written],
    ) -> scenario::Elsewhere {
        let wanted = code.missing(written);
        if wanted.is_empty() {
            return Default::default();
        }
        let (owner, repo, sha) = self.at;
        let end = tokio::time::Instant::now() + self.time;
        if self.read.is_none() {
            let read = async {
                let b = self.github.download_tarball(owner, repo, sha).await?;
                // Unpacking takes a processor for seconds: on a thread of its own.
                tokio::task::spawn_blocking(move || {
                    crate::clients::repo_snapshot::RepoSnapshot::from_tarball(&b)
                })
                .await?
            };
            let got = match tokio::time::timeout_at(end, read).await {
                Ok(got) => got,
                Err(_) => Err("it took too long to read".into()),
            };
            self.read = Some(
                got.map_err(|e| warn!(owner, repo, error = %e, "UI proof: the repository couldn't be searched"))
                    .ok(),
            );
        }
        let mut search = scenario::Search::new(wanted, self.touched);
        if let Some(Some(all)) = &self.read {
            // A timer fires up to a millisecond late: no file is read past it.
            let mut each = |path: &str, text: &str| {
                if tokio::time::Instant::now() < end {
                    search.file(path, text)
                }
            };
            let looked = all.visit_slowly(&mut each);
            if tokio::time::timeout_at(end, looked).await.is_err() {
                warn!(
                    owner,
                    repo, "UI proof: the repository wasn't searched to its end"
                );
            }
        }
        search.found()
    }
}

/// A result kept where the setting is off now: as it is, read by this
/// version, and nothing follows from it.
fn stands(k: &State) -> State {
    State {
        reader: ui::READER,
        doubted: false,
        required: false,
        alone: true,
        ..k.clone()
    }
}

/// `st` under the setting as it is once the proof is made, which takes
/// minutes: turned on, or required, since, what it found counts as any other
/// proof's; turned off, nothing is left of it. Pure.
pub(super) fn as_set_now(
    st: State,
    setting: Option<&common::preview_access::PreviewAccess>,
    ask: Option<&ui::Ask>,
) -> State {
    if ui::allowed(setting, ask).is_none() {
        return turned_off(st);
    }
    State {
        required: setting.is_some_and(|a| a.ui_proof_required && a.proof_on()),
        alone: ui::alone(setting, ask),
        ..st
    }
}

/// What is left of a proof whose setting was turned off while it was made.
pub(super) fn turned_off(st: State) -> State {
    State {
        off: true,
        required: false,
        why: "UI proof was turned off while it was being made".into(),
        criteria: Default::default(),
        scenarios: Vec::new(),
        look: None,
        cut: Vec::new(),
        dropped: Vec::new(),
        ..st
    }
}

/// Reads the setting again and puts `st` under it. One that can't be read,
/// asked three times, is taken as it was when the proof started.
async fn under_the_setting(
    state: &WorkerState,
    team_id: &str,
    repo: &str,
    ask: Option<&ui::Ask>,
    st: State,
) -> State {
    for wait in [0, 1, 3] {
        tokio::time::sleep(std::time::Duration::from_secs(wait)).await;
        if let Ok(a) = super::preview::load_setting(state, team_id, repo).await {
            return as_set_now(st, a.as_ref(), ask);
        }
    }
    warn!(
        team_id,
        repo, "UI proof: its setting couldn't be read again"
    );
    st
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
/// when the repository requires the proof and the head has no finished one.
/// Nothing when neither changed. `wait`: what was kept of it.
pub(super) async fn hold(
    state: &WorkerState,
    github: &GitHubClient,
    p: &super::preview::Pr<'_>,
    mark: &str,
    (kept, wait): (Option<&State>, Option<&ui::Wait>),
    (head, waits): (&str, &ui::Waits),
    required: bool,
) {
    let now = chrono::Utc::now().timestamp();
    let says = required && !kept.is_some_and(|k| k.finished(head));
    let Some(next) = ui::wait_step(wait, head, waits, now, says) else {
        return;
    };
    // Said on an earlier look and not required any more: taken back.
    let back = !required && wait.is_some_and(|w| w.head == head && w.said);
    let to_be_said =
        back || ui::present::on_head(kept, ui::present::Next::Waits(&next), "").is_some();
    let mut req = state
        .dynamo
        .update_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", attr_s(p.team_id))
        .key("run_id", attr_s(p.run_id))
        .update_expression(if to_be_said {
            "SET #w = :w, #h = :mine, #u = :u"
        } else {
            "SET #w = :w, #h = :mine"
        })
        .condition_expression(HEAD_RULE)
        .expression_attribute_names("#w", ui::WAIT_FIELD)
        .expression_attribute_names("#h", ui::HEAD_FIELD)
        .expression_attribute_values(":w", attr_s(&next.to_json()))
        .expression_attribute_values(":read", attr_s(mark))
        .expression_attribute_values(":mine", attr_s(head));
    if to_be_said {
        req = req
            .expression_attribute_names("#u", ui::UNSAID_FIELD)
            .expression_attribute_values(":u", attr_s(&to_say(head)));
    }
    match req.send().await {
        Ok(_) if to_be_said => say_kept(state, github, p, head).await,
        Ok(_) => {}
        Err(e) if refused(&e) => {}
        Err(e) => {
            warn!(run_id = p.run_id, error = %e, "UI proof: what it waits for couldn't be kept")
        }
    }
}

/// Says on the head that its required proof is being made, unless a
/// finished one stands there.
pub(super) async fn say_it_starts(
    github: &GitHubClient,
    p: &super::preview::Pr<'_>,
    kept: Option<&State>,
    st: &State,
    url: &str,
) {
    if let Some(body) = ui::present::on_head(kept, ui::present::Next::Starts(st), url) {
        if let Err(e) = put_check(github, p.owner, p.repo, &st.head, &body).await {
            warn!(run_id = p.run_id, error = %e, "UI proof: that it starts couldn't be said on the head");
        }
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

/// Why no proof is made now, and when it is tried again by itself (epoch
/// seconds; 0: not).
#[derive(Debug, PartialEq, Eq)]
struct Limit {
    why: String,
    again_at: i64,
}

/// What a proof over its pull request's limit says.
fn all_used(max: u32) -> Limit {
    Limit {
        why: format!("this pull request has used its {max} UI proofs"),
        again_at: 0,
    }
}

/// The team's token limit for the month. A required proof looks again every
/// hour, since an admin may raise it before the month turns.
fn month_used(holds: bool, now: chrono::DateTime<chrono::Utc>) -> Limit {
    use common::token_room::{month_turn, utc_label};
    let why = "the team has reached its token limit for this month";
    if !holds {
        return Limit {
            why: why.into(),
            again_at: 0,
        };
    }
    Limit {
        why: format!(
            "{why}; it is tried again after {}, or once an admin raises the limit",
            utc_label(month_turn(now))
        ),
        again_at: now.timestamp() + ui::LIMIT_LOOK_SECS,
    }
}

/// The team's proofs for the day.
fn day_used(holds: bool, now: chrono::DateTime<chrono::Utc>) -> Limit {
    use common::token_room::{day_turn, utc_label};
    let why = format!(
        "the team has used its {} UI proofs for today",
        ui::MAX_PER_DAY
    );
    if !holds {
        return Limit { why, again_at: 0 };
    }
    let turn = day_turn(now);
    Limit {
        why: format!("{why}; it is tried again after {}", utc_label(turn)),
        again_at: turn.timestamp(),
    }
}

/// Whether a proof may be made now.
#[derive(Debug, PartialEq, Eq)]
enum May {
    /// It is claimed and counted: how many the pull request has had with
    /// it, and the times it was started.
    Yes {
        made: u32,
        tries: u8,
    },
    Limited(Limit),
    GaveUp,
    /// Another look has it, or it couldn't be counted: asked again on the
    /// next look.
    Busy,
}

/// Claims the proof `key` names when no limit is reached. `holds`: the
/// merge waits for it, so a limit that passes has it tried again.
async fn may_make(
    state: &WorkerState,
    p: &super::preview::Pr<'_>,
    key: &str,
    made: u32,
    (required, holds): (bool, bool),
) -> May {
    let now = chrono::Utc::now();
    let max = ui::max_per_pr(required);
    if super::check_budget_exceeded(state, p.team_id)
        .await
        .is_some()
    {
        return May::Limited(month_used(holds, now));
    }
    match claim(state, p, key, made, max).await {
        // Started again: the day has counted it.
        Claim::Taken { made, tries } if tries > 1 => May::Yes { made, tries },
        Claim::Taken { made, tries } => match count_today(state, p.team_id).await {
            Today::Counted => May::Yes { made, tries },
            Today::Used => {
                uncount(state, p, key).await;
                May::Limited(day_used(holds, now))
            }
            // Not known is not used up: the next look counts again.
            Today::Unknown => {
                uncount(state, p, key).await;
                May::Busy
            }
        },
        Claim::Used => May::Limited(all_used(max)),
        Claim::GaveUp => May::GaveUp,
        Claim::No => May::Busy,
    }
}

/// Makes the UI proof of the head once, after the preview reading settled.
pub(super) async fn prove(
    state: &WorkerState,
    github: &GitHubClient,
    p: super::preview::Pr<'_>,
    pv: &PreviewState,
    pr: &serde_json::Value,
) -> Made {
    let (team_id, run_id) = (p.team_id, p.run_id);
    let kept = match load(state, team_id, run_id).await {
        Ok(k) => k,
        Err(e) => {
            // Nothing is made on a failed read; the next look reads again.
            warn!(run_id, error = %e, "UI proof: the run couldn't be read");
            return Made::default();
        }
    };
    let asked = kept.ask.is_some().then(|| kept.ask_raw.clone());
    let made = prove_wanted(state, github, p, pv, pr, kept).await;
    if let Some(raw) = asked.filter(|_| made.answered) {
        clear_ask(state, team_id, run_id, &raw).await;
    }
    made
}

async fn prove_wanted(
    state: &WorkerState,
    github: &GitHubClient,
    p: super::preview::Pr<'_>,
    pv: &PreviewState,
    pr: &serde_json::Value,
    kept: Kept,
) -> Made {
    let Kept {
        proof: kept,
        ask,
        wait,
        mark,
        ..
    } = kept;
    let ask = ask.as_ref();
    let wait = wait.filter(|w| w.head == pv.head);
    let visible = pv.stage != common::preview::Stage::NotNeeded;
    let stored = kept.as_ref().map(State::to_json).unwrap_or_default();
    let repo_full = format!("{}/{}", p.owner, p.repo);
    let due = |simulator: bool| ui::due(&stored, &pv.head, !pv.pending(), ask.is_some(), simulator);
    if !due(false) && !due(true) {
        return Made::nothing(kept);
    }
    // An app proved on a simulator has no page for a browser to open. Asked
    // before the web's own setting: "off" written down here would stand in
    // the way of the app's proof. An ask for a video from before Expo was
    // connected would otherwise wait for ever.
    match super::ui_proof_expo::connected(state, p.team_id, &repo_full).await {
        Ok(false) => {}
        Ok(true) => {
            return Made {
                answered: ask.is_some(),
                ..Made::nothing(kept)
            }
        }
        // Not known is not off: nothing is written down, and it is asked
        // again on the next look.
        Err(_) => return Made::nothing(kept),
    }
    if !due(false) {
        return Made::nothing(kept);
    }
    let Ok(access) = super::preview::load_access(state, p.team_id, &repo_full).await else {
        return Made::nothing(kept);
    };
    let setting = access.as_ref().map(|(a, _)| a);
    // Required and off is not required: nothing would ever let it go.
    let required = setting.is_some_and(|a| a.ui_proof_required && a.proof_on());
    let head = pv.head.clone();
    let now = chrono::Utc::now();
    let made = kept.as_ref().map_or(0, |k| k.made);
    let base = State {
        head: head.clone(),
        required,
        made,
        made_on: head.clone(),
        at: now.to_rfc3339(),
        reader: ui::READER,
        // From the start: whatever comes of an ask where the setting is off,
        // a change with no screen included, nothing follows from it.
        asked_by: ask.map(|a| a.by.clone()).unwrap_or_default(),
        alone: ui::alone(setting, ask),
        ..Default::default()
    };
    let Some(go) = ui::allowed(setting, ask) else {
        // What was made for this head stays, read by this version's rules:
        // one a person asked for, and one from before it was turned off.
        // Nothing follows from it, and nothing is made in its place.
        if let Some(k) = kept
            .as_ref()
            .filter(|k| k.head == head && !k.off && !k.recording)
            .filter(|k| k.finished(&head) || !k.asked_by.is_empty())
        {
            let st = stands(k);
            if st != *k {
                save(state, &p, &mark, &st, false).await;
            }
            return Made::nothing(Some(st));
        }
        // Off spends nothing: no model, no sandbox, no storage, no request
        // to GitHub. It is kept for this head, so the watch doesn't ask
        // again; turning it on takes effect with the next push.
        let held = wait.is_some() || kept.as_ref().is_some_and(|k| k.head == head && k.recording);
        let st = State { off: true, ..base };
        // Branch protection may wait for the check since before UI proof was
        // off: a neutral one lets the merge go on.
        let says = held || setting.is_some_and(|a| a.ui_proof_required);
        if save(state, &p, &mark, &st, says).await && says {
            say_kept(state, github, &p, &st.head).await;
        }
        return Made::nothing(Some(st));
    };
    let film = go.video();
    if !visible && ask.is_none() && !required {
        // No page to open: settled at once.
        let st = State {
            why: "the change touches no page a person sees".into(),
            ..base
        };
        save(state, &p, &mark, &st, false).await;
        return Made::nothing(Some(st));
    }
    // A limit that stopped it and still holds: said with its new time, and
    // nothing else is read.
    if let Some(k) = kept
        .as_ref()
        .filter(|k| required && k.head == head && !k.limit.is_empty())
    {
        if super::check_budget_exceeded(state, p.team_id)
            .await
            .is_some()
        {
            let limit = month_used(required, now);
            let st = State {
                limit: limit.why,
                again_at: limit.again_at,
                ..k.clone()
            };
            let moved = st.limit != k.limit;
            let kept_now = save(state, &p, &mark, &st, moved).await;
            return Made {
                fresh: moved && kept_now,
                ..Made::nothing(Some(st))
            };
        }
    }
    // What the change touches. Not read is not "nothing": it is read again
    // on the next look.
    let base_ref = pr["base"]["ref"].as_str().unwrap_or("main").to_string();
    let base_sha = pr["base"]["sha"].as_str().unwrap_or("").to_string();
    let changed: Vec<(String, String, String)> = match github
        .compare_files_with_patches(p.owner, p.repo, &base_ref, &head)
        .await
    {
        Ok(c) => c,
        Err(e) => {
            warn!(run_id = p.run_id, error = %e, "UI proof: the change couldn't be read");
            return Made::nothing(kept);
        }
    };
    let paths: Vec<String> = changed
        .iter()
        .filter(|(_, s, _)| s != "removed")
        .map(|(p, _, _)| p.clone())
        .collect();
    let map = common::app_map::read_graph(&state.s3, &state.config.bucket_name, p.team_id).await;
    let graph = match map {
        Ok(g) => g.map(|(g, _)| g),
        Err(e) => {
            warn!(run_id = p.run_id, error = %e, "UI proof: the app map couldn't be read");
            // Not read is not "no map": a proof a merge waits for is settled
            // on the next look.
            if required {
                return Made::nothing(kept);
            }
            None
        }
    };
    let reach = ui::screens::reach_of(graph.as_ref(), &repo_full, &changed);
    let base = State {
        base_ref: base_ref.clone(),
        ..base
    };
    if !reach.any() {
        // Nothing to open: it waits for no check.
        let st = State {
            why: reach.line(),
            ..base
        };
        return end(state, github, &p, &mark, kept.as_ref(), st).await;
    }
    // The other checks: green where the proof is optional, since a red one
    // means the head will change; only finished where a merge waits for the
    // proof, and for an hour at most.
    let Some(mut waits) = waits_for(github, p.owner, p.repo, &head).await else {
        return Made::nothing(kept);
    };
    if required {
        waits.red.clear();
    }
    let waited = wait.as_ref().is_some_and(|w| w.past(now.timestamp()));
    if !waits.is_empty() && !(required && waited) {
        hold(
            state,
            github,
            &p,
            &mark,
            (kept.as_ref(), wait.as_ref()),
            (&head, &waits),
            required,
        )
        .await;
        return Made::nothing(kept);
    }
    let sign_in = access.as_ref().and_then(|(a, _)| a.sign_in.clone());
    let account = match &sign_in {
        Some(_) => match super::preview::load_account(state, p.team_id, &repo_full).await {
            Ok(a) => a,
            Err(_) => return Made::nothing(kept),
        },
        None => None,
    };
    let mut st = State {
        video: film,
        ..base
    };
    st.screen = true;
    let screens: Vec<(&str, &str)> = changed
        .iter()
        .filter(|(path, _, _)| {
            reach.visible.contains(path) || reach.screens.iter().any(|t| &t.by == path)
        })
        .map(|(path, _, patch)| (path.as_str(), patch.as_str()))
        .collect();
    // Files GitHub doesn't list may have changed a page too.
    if !reach.more {
        st.screens = ui::fingerprint(&screens).unwrap_or_default();
    }
    // A push that leaves the screens alone keeps the proof there is.
    if let Some(before) = kept
        .clone()
        .filter(|b| ui::still_good(b, &head, ask.is_some(), &st.screens, film))
    {
        let same = State {
            made_on: before.media_head().to_string(),
            head,
            required,
            alone: st.alone,
            not_made: String::new(),
            ..before
        };
        return end(state, github, &p, &mark, kept.as_ref(), same).await;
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
    // A person who asked for a video gets one of the page when nothing can be
    // checked on it.
    let look = ask.and_then(|_| {
        let named: Vec<String> = criteria.iter().filter_map(|c| c.page.clone()).collect();
        ui::screens::look_page(&routes, &named)
    });
    if criteria.is_empty() {
        st.why = "the ticket and the plan name no criterion a person sees to show".into();
        if look.is_none() {
            return end(state, github, &p, &mark, kept.as_ref(), st).await;
        }
    }
    // The limits, before anything is spent, and one look at a time.
    let key = ui::claim_key(&head, ask);
    // A finished proof of this head stands, whatever an ask for another
    // comes to: that one isn't tried again by itself.
    let holds = required && !kept.as_ref().is_some_and(|k| k.finished(&head));
    match may_make(state, &p, &key, made, (required, holds)).await {
        May::Yes { made, tries } => (st.made, st.tries) = (made, tries),
        May::Limited(limit) => {
            (st.limit, st.again_at) = (limit.why, limit.again_at);
            return end(state, github, &p, &mark, kept.as_ref(), st).await;
        }
        May::GaveUp => {
            st.why = "the recording was cut off twice before it finished".into();
            let planned = kept
                .iter()
                .filter(|k| k.head == head && k.recording)
                .flat_map(|k| &k.scenarios);
            st.criteria = ui::Proofs::default().not_run(planned, &st.why);
            return end(state, github, &p, &mark, kept.as_ref(), st).await;
        }
        May::Busy => return Made::nothing(kept),
    }
    // From here on minutes go by: what comes of it is decided under the
    // setting as it is at the end.
    let (to, name, read_at, stood) = (&p, repo_full.as_str(), mark.as_str(), kept.as_ref());
    let finish = |st: State| async move {
        let st = under_the_setting(state, to.team_id, name, ask, st).await;
        end(state, github, to, read_at, stood, st).await
    };
    let url = run_url(state, p.run_id);
    say_it_starts(github, &p, kept.as_ref(), &st, &url).await;
    let diff: String = changed
        .iter()
        .filter(|(path, _, _)| {
            reach.visible.contains(path) || reach.screens.iter().any(|t| &t.by == path)
        })
        .map(|(path, _, patch)| format!("--- {path}\n{patch}\n"))
        .collect();
    let screens = screens_code(github, (p.owner, p.repo, &head), &reach.visible).await;
    let before = screens_code(github, (p.owner, p.repo, &base_sha), &reach.visible).await;
    let mut code = scenario::Code {
        screens: &screens,
        before: &before,
        diff: common::truncate_str(&diff, MAX_DIFF),
        patches: &diff,
        ..Default::default()
    };
    let touched = changed.iter().map(|(path, _, _)| path.clone()).collect();
    let mut rest = Rest::of(github, (p.owner, p.repo, &head), &touched);
    let signed_in = sign_in.is_some() && account.is_some();
    let prompt = scenario::prompt(&criteria, &map, &routes, signed_in, &code);
    let mut usage = crate::models::TokenUsage::default();
    let mut answer = serde_json::json!({"scenarios": []});
    if !criteria.is_empty() {
        let first = write_scenarios(
            &go,
            state,
            p.team_id,
            scenario::SYSTEM,
            &prompt,
            false,
            &mut usage,
        );
        answer = match first.await {
            Ok(v) => v,
            Err(why) => {
                warn!(run_id = p.run_id, %why, "UI proof: no scenarios");
                // What the model's service answered stays in the log.
                serde_json::json!({
                    "scenarios": [],
                    "unwritten": "no scenario could be written for it, because the model gave no answer",
                })
            }
        };
    }
    // A name the code doesn't hold is asked about once: a guessed button
    // would read as a broken page.
    let first = scenario::read(&answer, &criteria).0;
    code.elsewhere = rest.search(&code, &first).await;
    let guessed = scenario::unfounded(&first, &code);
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
    let (written, cuts) = scenario::read(&answer, &criteria);
    if !guessed.is_empty() {
        code.elsewhere = rest.search(&code, &written).await;
    }
    drop(rest);
    let written = scenario::without_prose(written, &criteria, &map, &code);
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
    // What each check looks for is real, or its miss proves nothing.
    scenario::ground(&mut scenarios, &code);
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
        // A file still there says best which app to start.
        let mut shown = reach.visible.clone();
        shown.sort_by_key(|f| !paths.contains(f));
        match local_of(github, (p.owner, p.repo, &head), &tree, &shown).await {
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
    let reached = sides.iter().any(|s| !s.url.is_empty() || s.local.is_some());
    if scenarios.is_empty() && (look.is_none() || !reached) {
        st.head_side = Side {
            how: How::None,
            why: head_why,
            ..Default::default()
        };
        st.criteria = drv::proofs(&[], &drv::Results::default(), &none);
        return finish(st).await;
    }
    if state.config.sandbox_bucket_name.is_empty() || state.config.sandbox_project_name.is_empty() {
        st.why = "this install has no sandbox to run a browser in".into();
        st.criteria =
            drv::proofs(&[], &drv::Results::default(), &none).not_run(&scenarios, &st.why);
        return finish(st).await;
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
    cfg.take = ui::media::take(st.made);
    cfg.look = look.map(|page| drv::Look { page });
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
            return finish(st).await;
        }
    };
    let key = format!("{}-ui-proof-{}", p.run_id, head.get(..12).unwrap_or(&head));
    // The plan is on the run before anything is run: what is expected was
    // written first, and a step cut off here leaves its trace.
    st.scenarios = scenarios.clone();
    // A finished proof of this head stays there until the new one is.
    if !kept.as_ref().is_some_and(|k| k.finished(&head)) {
        st.recording = true;
        if !save(state, &p, &mark, &st, false).await {
            return Made::default();
        }
        st.recording = false;
    }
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
            return finish(st).await;
        }
        Err(e) => {
            st.why = format!(
                "the sandbox couldn't run the driver ({})",
                hide(&e.to_string())
            );
            st.criteria = drv::proofs(&[], &drv::Results::default(), &none);
            return finish(st).await;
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
            criteria.checked_by_ci(&job);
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
    let mut look = r.look.clone();
    let wanted = criteria.media(look.as_ref());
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
    criteria.only_kept(look.as_mut(), &|name| there.contains(name));
    st.criteria = criteria;
    st.look = look;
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
    finish(st).await
}

/// The driver run in the sandbox.
pub const DRIVER: &str = include_str!("../../ui_proof/driver.mjs");

/// Puts the "CoderHelm UI proof" check on the head, or updates the one
/// there; its id. For a pull request or a head no run keeps a proof of; what
/// a run keeps is said by [`say_kept`].
pub(crate) async fn check(
    github: &GitHubClient,
    owner: &str,
    repo: &str,
    st: &State,
    run_url: &str,
) -> Option<u64> {
    let body = ui::present::on_head(None, ui::present::Next::Is(st), run_url)?;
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
    .map_err(|e| {
        let e = e.to_string();
        // For want of the permission alone, and not a rate limit, which
        // answers with the same status: nothing is sent until a new token
        // has it.
        if e.contains("Resource not accessible by integration") {
            common::github_grants::refused_write(github.installation_id(), "checks");
        }
        e
    })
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
        let leave = body
            .find("let Some(go) = ui::allowed(setting, ask) else")
            .unwrap();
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
        let made = prove(&state, &gh, p, &pv, &serde_json::json!({})).await;
        let calls = calls.lock().unwrap().clone();
        (made.st, made.fresh, calls)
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

    /// What one look does with a proof already `kept` where the setting is
    /// off: what it gives back, and the calls it made.
    async fn off_with(kept: State) -> (State, Vec<String>) {
        let (url, calls) = recorder(serde_json::json!({})).await;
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
            stage: common::preview::Stage::Checked,
            ..Default::default()
        };
        let kept = Kept {
            proof: State::from_json(&kept.to_json()),
            ..Default::default()
        };
        let made = prove_wanted(&state, &gh, p, &pv, &serde_json::json!({}), kept).await;
        assert!(!made.fresh, "nothing was made");
        let calls = calls.lock().unwrap().clone();
        (made.st.unwrap(), calls)
    }

    /// A proof a person asked for stays when the repository has UI proof off,
    /// and so does one made before it was turned off: read by this version's
    /// rules, never replaced by "off" and never made again.
    #[tokio::test]
    async fn off_keeps_what_was_made_before() {
        let missed: ui::CriterionProof = serde_json::from_value(serde_json::json!({
            "criterion": "The cart shows one total line",
            "head": {"ran": true, "assertions": [{"says": "The total shows", "passed": false}]},
        }))
        .unwrap();
        for (who, by, reader) in [
            (
                "asked for, by an older reading",
                "ana@fernway.example",
                ui::READER - 1,
            ),
            ("asked for", "ana@fernway.example", ui::READER),
            ("the repository's own", "", ui::READER),
        ] {
            let before = State {
                head: "abc1234def56".into(),
                screen: true,
                asked_by: by.into(),
                criteria: vec![missed.clone()].into(),
                made: 1,
                reader,
                ..Default::default()
            };
            let (st, calls) = off_with(before).await;
            assert!(!st.off && st.criteria.len() == 1, "{who}: {st:?}");
            assert_eq!((st.made, st.required), (1, false), "{who}");
            assert_eq!(st.rows_to_show()[0].verdict, "unverified", "{who}");
            assert!(
                !calls.iter().any(|c| c.contains("s3") || c.contains("POST")),
                "{calls:?}"
            );
            // And it is settled: the next look has nothing to do with it.
            assert!(
                !ui::due(&st.to_json(), "abc1234def56", true, false, false),
                "{who}"
            );
        }
        // One of another head says nothing of this one.
        let (st, _) = off_with(State {
            head: "0000000".into(),
            reader: ui::READER,
            ..Default::default()
        })
        .await;
        assert!(st.off);
    }

    /// What isn't found in time is not known to be real, and the search lets
    /// other work go on meanwhile.
    #[tokio::test]
    async fn a_search_of_the_repository_ends_in_its_time() {
        let all = super::super::skill_run::pack(&[
            ("shop-1/src/a.tsx".into(), "<b>Tea sampler</b>".into()),
            ("shop-1/src/b.tsx".into(), "<b>Gift wrap</b>".into()),
        ])
        .unwrap();
        let gh = GitHubClient::new("1", "test-key", 0, &reqwest::Client::new()).unwrap();
        let none = std::collections::HashSet::new();
        let steps = |text: &str| {
            let criteria = [common::e2e_proof::Criterion {
                text: "It shows".into(),
                page: None,
                visible: true,
            }];
            let answer = serde_json::json!({"scenarios": [{"criterion": 1, "steps": [
                {"do": "goto", "path": "/cart"},
                {"do": "expect", "target": {"by": "text", "text": text}, "says": "It shows"},
                {"do": "expect", "target": {"by": "text", "text": text}, "says": "It stays"},
            ]}]});
            let written = scenario::read(&answer, &criteria).0;
            assert!(matches!(written[0], scenario::Written::Ok(_)));
            written
        };
        for (time, held) in [(SEARCH_TIME, true), (std::time::Duration::ZERO, false)] {
            let mut rest = Rest::of(&gh, ("fernway", "shop", "abc"), &none);
            rest.time = time;
            rest.read = Some(crate::clients::repo_snapshot::RepoSnapshot::from_tarball(&all).ok());
            for text in ["Tea sampler", "Gift wrap"] {
                let mut code = scenario::Code::default();
                code.elsewhere = rest.search(&code, &steps(text)).await;
                assert_eq!(
                    code.holds(common::ui_proof::code::On::Head, text),
                    held,
                    "{text}, {time:?}"
                );
            }
        }
        // The download counts too, and the sandbox has most of the time.
        const { assert!(SEARCH_TIME.as_secs() * 10 < 14 * 60) };
    }

    /// The setting is read again when the proof is there, minutes later.
    #[test]
    fn what_was_found_is_decided_under_the_setting_as_it_is_then() {
        use common::preview_access::PreviewAccess;
        let set = |level: &str, required: bool| {
            PreviewAccess::from_item(
                &[
                    (
                        "repo",
                        aws_sdk_dynamodb::types::AttributeValue::S("fernway/shop".into()),
                    ),
                    (
                        "kind",
                        aws_sdk_dynamodb::types::AttributeValue::S("none".into()),
                    ),
                    (
                        "ui_proof",
                        aws_sdk_dynamodb::types::AttributeValue::S(level.into()),
                    ),
                    (
                        "ui_proof_required",
                        aws_sdk_dynamodb::types::AttributeValue::Bool(required),
                    ),
                ]
                .into_iter()
                .map(|(k, v)| (k.to_string(), v))
                .collect(),
            )
        };
        let (off, on, held) = (set("off", true), set("video", false), set("video", true));
        let made = State {
            head: "abc".into(),
            screen: true,
            required: true,
            reader: ui::READER,
            ..Default::default()
        };
        let ask = ui::Ask::default();
        // Turned off meanwhile: nothing is left of it, unless it was asked for.
        let st = as_set_now(made.clone(), off.as_ref(), None);
        assert!(st.off && !st.required);
        let st = as_set_now(made.clone(), off.as_ref(), Some(&ask));
        assert!(!st.off && st.alone && !st.required);
        // Turned on meanwhile, and no longer required.
        let st = as_set_now(made.clone(), on.as_ref(), Some(&ask));
        assert!(!st.off && !st.alone && !st.required);
        assert!(as_set_now(State::default(), held.as_ref(), None).required);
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

    /// Where the proof is required, a preview that saw no page isn't enough
    /// to let the merge through: the change itself is read, and one that
    /// couldn't be read settles nothing.
    #[tokio::test]
    async fn a_required_proof_is_not_settled_on_what_the_preview_saw() {
        let row = |required: bool| {
            serde_json::json!({"Item": {"repo": {"S": "fernway/shop"},
                "kind": {"S": "none"}, "ui_proof": {"S": "screenshots"},
                "ui_proof_required": {"BOOL": required}}})
        };
        let stage = common::preview::Stage::NotNeeded;
        let (st, fresh, _) = look_at(recorder(row(false)).await, stage).await;
        assert!(!fresh && st.unwrap().no_screen());
        let (st, fresh, calls) = look_at(recorder(row(true)).await, stage).await;
        assert!(st.is_none() && !fresh);
        assert!(!calls.iter().any(|c| c.contains("updateitem")), "{calls:?}");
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
        let claimed = |why: &'static str, holds: bool| async move {
            let refused = if why.is_empty() {
                ""
            } else {
                "updateitem runs"
            };
            let (url, calls) = answering(serde_json::json!({}), refused, why).await;
            let state = super::fake_aws_state::state(&url);
            let got = may_make(&state, &p(), "abc@0", 1, (holds, holds)).await;
            let calls = calls.lock().unwrap().clone();
            (got, calls)
        };
        // The day's are used up: said. The day couldn't be counted: nothing
        // is said and nothing is made, and the next look counts again.
        // Either way the pull request's own count is given back.
        let full =
            r#"{"__type":"com.amazonaws.dynamodb.v20120810#ConditionalCheckFailedException"}"#;
        for (why, used) in [(full, true), (DENIED, false)] {
            let server = answering(serde_json::json!({}), "updateitem settings", why);
            let (url, calls) = server.await;
            let state = super::fake_aws_state::state(&url);
            let got = may_make(&state, &p(), "abc@0", 1, (true, true)).await;
            assert_eq!(matches!(got, May::Limited(_)), used, "{got:?}");
            assert_eq!(got == May::Busy, !used, "{got:?}");
            let calls = calls.lock().unwrap().clone();
            let runs = calls.iter().filter(|c| c.contains("updateitem runs"));
            assert_eq!(runs.count(), 2, "{calls:?}");
        }
        let (got, calls) = claimed("", false).await;
        assert_eq!(got, May::Yes { made: 2, tries: 1 });
        let run = calls.iter().position(|c| c.contains("updateitem runs"));
        let day = calls.iter().position(|c| c.contains("updateitem settings"));
        assert!(run.is_some() && run < day, "{calls:?}");
        // Another look has it, or the write failed: nothing is made or said.
        let taken = r#"{"__type":"com.amazonaws.dynamodb.v20120810#ConditionalCheckFailedException","Item":{"ui_proof_made":{"N":"2"}}}"#;
        for why in [taken, DENIED] {
            let (got, calls) = claimed(why, false).await;
            assert_eq!(got, May::Busy);
            assert!(!calls.iter().any(|c| c.contains("updateitem settings")));
        }
        let used = r#"{"__type":"com.amazonaws.dynamodb.v20120810#ConditionalCheckFailedException","Item":{"ui_proof_made":{"N":"3"}}}"#;
        let (got, _) = claimed(used, false).await;
        assert_eq!(got, May::Limited(all_used(3)));
        // A pull request that can't merge without its proof has more.
        let (got, _) = claimed(used, true).await;
        assert_eq!(got, May::Busy);
        // Cut off every time it was started: not started again.
        let cut = r#"{"__type":"com.amazonaws.dynamodb.v20120810#ConditionalCheckFailedException","Item":{"ui_proof_made":{"N":"1"},"ui_proof_claim":{"S":"abc@0"},"ui_proof_claim_at":{"N":"1"},"ui_proof_claim_tries":{"N":"2"}}}"#;
        let (got, calls) = claimed(cut, true).await;
        assert_eq!(got, May::GaveUp);
        assert!(!calls.iter().any(|c| c.contains("updateitem settings")));
    }

    /// What the setting says is read from the repository's two rows in one
    /// read, and a failed one is an error.
    #[tokio::test]
    async fn the_setting_is_one_read_and_a_failed_one_is_never_off() {
        let s = |v: &str| attr_s(v);
        let on = aws_sdk_dynamodb::types::AttributeValue::Bool(true);
        let access = |level: &str| {
            HashMap::from([
                ("sk".to_string(), s("PREVIEW_ACCESS#REPO#fernway/shop")),
                ("repo".to_string(), s("fernway/shop")),
                ("kind".to_string(), s("none")),
                ("ui_proof".to_string(), s(level)),
                ("ui_proof_required".to_string(), on.clone()),
            ])
        };
        let app = |when| {
            ui::expo::ExpoProof {
                repo: "fernway/shop".into(),
                when,
                ..Default::default()
            }
            .item("TEAM#1")
        };
        let got = |rows: &[HashMap<_, _>]| {
            let set = setting_of(rows);
            (set.required, set.simulator)
        };
        assert_eq!(got(&[]), (false, false));
        assert_eq!(got(&[access("screenshots")]), (true, false));
        // Required and off is not required, unless a simulator's is on.
        assert_eq!(got(&[access("off")]), (false, false));
        let label = app(ui::expo::When::Label);
        assert_eq!(got(&[access("off"), label.clone()]), (true, true));
        assert_eq!(got(&[label]), (false, true));
        assert_eq!(
            got(&[access("off"), app(ui::expo::When::Off)]),
            (false, false)
        );
        for (why, fails) in [("", false), (DENIED, true)] {
            let refused = if fails { "batchgetitem " } else { "" };
            let (url, calls) = answering(serde_json::json!({}), refused, why).await;
            let state = super::fake_aws_state::state(&url);
            let got = setting(&state, "TEAM#1", "fernway/shop").await;
            assert_eq!(got.is_err(), fails);
            let calls = calls.lock().unwrap().clone();
            assert!(calls.iter().all(|c| c.contains("batchgetitem")));
            assert!(fails || calls.len() == 1, "{calls:?}");
        }
    }

    /// What the check is to say is marked in the write that keeps it, and a
    /// check that couldn't be written keeps the mark, whatever GitHub's
    /// answer was: only the check saying it takes the mark away.
    #[test]
    fn a_check_that_could_not_be_written_is_written_on_the_next_look() {
        let all = include_str!("ui_proof.rs");
        let code = &all[..all.find("mod tests {").unwrap()];
        let of = |name: &str| {
            let rest = &code[code.find(name).unwrap()..];
            rest[..rest.find("\n}\n").unwrap()].to_string()
        };
        for writes in ["async fn save(", "async fn swap(", "async fn hold("] {
            assert!(of(writes).contains("#u = :u"), "{writes}");
        }
        let say = of("async fn say_kept(");
        let put = say.find("put_check(").unwrap();
        let fails = put + say[put..].find("return;").unwrap();
        assert!(fails < say.find("said(state").unwrap());
        // A rate limit answers as a refusal does: it ends nothing.
        assert!(!code.contains("is_refusal("));
        let follow = of("async fn follow(");
        assert!(follow.contains("unsaid_since(&c.ui_unsaid, head)"));
        // What a run keeps is never said past the mark.
        for (name, text) in [
            ("pr_watch", include_str!("pr_watch.rs")),
            ("prove_wanted", &of("async fn prove_wanted(")),
        ] {
            assert!(!text.contains("ui_proof::check("), "{name}");
            assert!(!text.contains("put_check("), "{name}");
            assert!(text.contains("say_kept("), "{name}");
        }
    }

    #[test]
    fn a_limit_says_when_it_is_tried_again_where_the_merge_waits() {
        let now = "2027-01-15T10:20:00Z".parse().unwrap();
        for limit in [month_used(false, now), day_used(false, now), all_used(10)] {
            assert_eq!(limit.again_at, 0);
            assert!(!limit.why.contains("again"), "{}", limit.why);
        }
        let day = day_used(true, now);
        assert!(day.why.ends_with("tried again after Jan 16, 00:00 UTC"));
        assert_eq!(day.again_at - now.timestamp(), (13 * 60 + 40) * 60);
        let month = month_used(true, now);
        assert!(month.why.contains("Feb 1, 00:00 UTC") && month.why.contains("raises the limit"));
        assert_eq!(month.again_at - now.timestamp(), ui::LIMIT_LOOK_SECS);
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
