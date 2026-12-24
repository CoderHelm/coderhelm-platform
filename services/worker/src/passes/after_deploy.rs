//! Watching a merged change after it deploys. `common::after_deploy` holds
//! what is compared and what it takes to say something; this pass writes
//! down what should change ([`written`]), starts the watch at the merge
//! ([`merged`]), finds the deploy that put the change in production, reads
//! the hours after it with the team's own read-only role, and says the
//! answer: on the run, on the pull request, and, when something got worse,
//! to one person.
//!
//! It never reverts and never merges. It starts a fix run by itself only
//! where the repository's setting says so, which is off until someone turns
//! it on.

use std::collections::HashMap;
use std::time::Duration;

use aws_sdk_dynamodb::types::AttributeValue;
use chrono::Utc;
use common::after_deploy::{
    self as ad, Expect, Fixed, Looked, Other, Place, QueryErr, Read, Signal, Span, Stage, Used,
    Watch, Who, Worse,
};
use common::log_findings as lf;
use common::messages::{AfterDeployMessage, AfterDeployStep};
use tracing::{info, warn};

use super::deploy_stats::Reached;
use crate::clients::github::GitHubClient;
use crate::models::{TicketMessage, TicketSource, WorkerMessage};
use crate::WorkerState;

type BoxErr = Box<dyn std::error::Error + Send + Sync>;

/// Looks sent in one sweep, the longest waiting first.
const SWEEP_LOOKS: usize = 100;
/// One look at a time for each change; a look ends well within it.
const LOOK_CLAIM_SECS: u64 = 14 * 60;
/// How long one log query may take.
const QUERY_WAIT: Duration = Duration::from_secs(50);

/// The repository's settings for the watch, read as the page shows them.
struct Settings {
    who: Who,
    hours: u64,
    auto_fix: bool,
    log_groups: Vec<String>,
}

async fn settings(state: &WorkerState, team: &str, repo: &str) -> Result<Settings, BoxErr> {
    let item = state
        .dynamo
        .get_item()
        .table_name(&state.config.settings_table_name)
        .key("pk", super::attr_s(team))
        .key("sk", super::attr_s(&common::review_config::sk(repo)))
        .send()
        .await?
        .item()
        .cloned()
        .unwrap_or_default();
    let v = common::review_config::view(&item);
    Ok(Settings {
        who: Who::parse(v["after_deploy"].as_str().unwrap_or("")),
        hours: ad::hours(v["after_deploy_hours"].as_u64().unwrap_or(0)),
        auto_fix: v["after_deploy_auto_fix"].as_bool().unwrap_or(false),
        log_groups: v["health_log_groups"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|g| g.as_str())
            .map(str::to_string)
            .filter(|g| lf::valid_log_group(g))
            .collect(),
    })
}

/// A message's work. An error is logged; the sweep sends the look again.
pub async fn run(state: &WorkerState, msg: AfterDeployMessage) -> Result<(), BoxErr> {
    let Some((owner, name)) = msg.repo.split_once('/') else {
        return Ok(());
    };
    let github = GitHubClient::new(
        &state.secrets.github_app_id,
        &state.secrets.github_private_key,
        msg.installation_id,
        &state.http,
    )?;
    match msg.step {
        AfterDeployStep::Open => written(state, &github, &msg, owner, name).await,
        AfterDeployStep::Merged => merged(state, &github, &msg, owner, name).await,
        AfterDeployStep::Look => look(state, &github, &msg, owner, name).await,
    }
}

/// Writes down what should change, while the pull request is open.
async fn written(
    state: &WorkerState,
    github: &GitHubClient,
    msg: &AfterDeployMessage,
    owner: &str,
    name: &str,
) -> Result<(), BoxErr> {
    let set = settings(state, &msg.team_id, &msg.repo).await?;
    let pr = github.get_pull_request(owner, name, msg.pr_number).await?;
    if let Some(w) = started(state, msg, &pr, &set).await {
        if w.stage == Stage::Written {
            ad::save(&state.dynamo, &state.config.settings_table_name, &w).await?;
        }
    }
    Ok(())
}

/// The record of a pull request the repository's setting covers, with what
/// should change written into it unless it already was.
async fn started(
    state: &WorkerState,
    msg: &AfterDeployMessage,
    pr: &serde_json::Value,
    set: &Settings,
) -> Option<Watch> {
    let t = |p: &str| {
        pr.pointer(p)
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .to_string()
    };
    let author = t("/user/login");
    if !set.who.takes(author.contains("coderhelm"))
        || t("/base/ref") != t("/base/repo/default_branch")
    {
        return None;
    }
    let table = &state.config.settings_table_name;
    let had = ad::load(
        &state.dynamo,
        table,
        &msg.team_id,
        &ad::sk(&msg.repo, msg.pr_number),
    )
    .await
    .unwrap_or_else(|e| {
        warn!(repo = %msg.repo, pr = msg.pr_number, error = %e, "After a deploy: record not read");
        None
    });
    let mut w = had.unwrap_or_default();
    if matches!(w.stage, Stage::Watching | Stage::Done) {
        return Some(w);
    }
    let (owner, name) = msg.repo.split_once('/')?;
    if w.run_id.is_empty() {
        w.run_id =
            super::review_pr::lookup_run_by_pr(state, &msg.team_id, owner, name, msg.pr_number)
                .await
                .unwrap_or_default();
    }
    w.team_id = msg.team_id.clone();
    w.installation_id = msg.installation_id;
    w.repo = msg.repo.clone();
    w.pr = msg.pr_number;
    w.title = common::truncate_str(&t("/title"), 200).to_string();
    w.url = t("/html_url");
    w.author = author;
    w.base_branch = t("/base/ref");
    w.hours = set.hours;
    w.auto_fix = set.auto_fix;
    // Read again only while nothing names the problem: once written, what
    // was expected stays as it was.
    if w.expect.signal == Signal::None {
        w.expect = expect(state, &w, &t("/body"), set).await;
    }
    Some(w)
}

/// What should change, from the run's ticket or the pull request's own links.
async fn expect(state: &WorkerState, w: &Watch, body: &str, set: &Settings) -> Expect {
    let ticket = ticket_of(state, &w.team_id, &w.run_id).await;
    let settings_table = &state.config.settings_table_name;
    let mut signal = Signal::None;
    let mut titled = w.title.clone();
    if let Some(rec) = lf::load_ticket(&state.dynamo, settings_table, &w.team_id, &ticket).await {
        let f = lf::load_finding(
            &state.dynamo,
            &state.config.aws_insights_table_name,
            &w.team_id,
            &rec.rec_id,
        )
        .await
        .ok()
        .flatten();
        if let Some(f) = f.filter(|f| !lf::is_secrets(f)) {
            if let Some(text) = lf::pattern_literal(&f.error_pattern) {
                signal = Signal::Log {
                    place: Place {
                        log_group: f.source_log_group,
                        account: f.source_account_id,
                    },
                    text,
                };
            }
        }
    } else if ticket.starts_with("ALERT-") {
        let items = ad::alert_items(&state.dynamo, settings_table, &w.team_id, now())
            .await
            .unwrap_or_default();
        if let Some(a) = ad::alerts_seen(&items, &w.repo, now())
            .into_iter()
            .find(|a| a.ticket == ticket)
        {
            titled = a.title;
        }
        signal = Signal::Alert { ticket };
    } else if let Some(url) = ad::issue_url(&format!("{}\n{body}", w.title)) {
        signal = Signal::Issue { url };
    }
    // The log groups: the problem's own, the repository's setting, then the
    // ones the team's log settings send to this repository.
    let mut places: Vec<Place> = Vec::new();
    if let Signal::Log { place, .. } = &signal {
        places.push(place.clone());
    }
    let chosen = lf::load_autofix(&state.dynamo, settings_table, &w.team_id)
        .await
        .map(|a| a.overrides)
        .unwrap_or_default();
    let more = set.log_groups.iter().cloned().chain(
        chosen
            .into_iter()
            .filter(|o| o.repo.eq_ignore_ascii_case(&w.repo) && lf::valid_log_group(&o.log_group))
            .map(|o| o.log_group),
    );
    for log_group in more {
        if !places.iter().any(|p| p.log_group == log_group) {
            places.push(Place {
                log_group,
                account: String::new(),
            });
        }
    }
    places.truncate(ad::MAX_GROUPS);
    Expect {
        what: ad::what(&signal, &titled),
        signal,
        places,
        written_at: Utc::now().to_rfc3339(),
    }
}

async fn ticket_of(state: &WorkerState, team: &str, run_id: &str) -> String {
    if run_id.is_empty() {
        return String::new();
    }
    let r = state
        .dynamo
        .get_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", super::attr_s(team))
        .key("run_id", super::attr_s(run_id))
        .projection_expression("ticket_id")
        .send()
        .await;
    match r {
        Ok(r) => r
            .item()
            .and_then(|i| i.get("ticket_id"))
            .and_then(|v| v.as_s().ok())
            .cloned()
            .unwrap_or_default(),
        Err(e) => {
            warn!(run_id, error = %e, "After a deploy: the run's ticket not read");
            String::new()
        }
    }
}

/// The merge: the watch starts, and the sweep looks for its deploy.
async fn merged(
    state: &WorkerState,
    github: &GitHubClient,
    msg: &AfterDeployMessage,
    owner: &str,
    name: &str,
) -> Result<(), BoxErr> {
    let set = settings(state, &msg.team_id, &msg.repo).await?;
    if set.who == Who::Off {
        return Ok(());
    }
    let pr = github.get_pull_request(owner, name, msg.pr_number).await?;
    if pr["merged"].as_bool() != Some(true) {
        return Ok(());
    }
    let Some(mut w) = started(state, msg, &pr, &set).await else {
        return Ok(());
    };
    // The same merge's event twice.
    if w.stage != Stage::Written {
        return Ok(());
    }
    w.stage = Stage::Merged;
    w.merge_sha = pr["merge_commit_sha"].as_str().unwrap_or("").to_string();
    w.merged_by = pr["merged_by"]["login"].as_str().unwrap_or("").to_string();
    w.merged_at = pr["merged_at"]
        .as_str()
        .and_then(|t| chrono::DateTime::parse_from_rfc3339(t).ok())
        .map_or_else(now, |t| t.timestamp());
    if w.merge_sha.is_empty() {
        return Ok(());
    }
    w.next_at = now() + 10 * 60;
    ad::save(&state.dynamo, &state.config.settings_table_name, &w).await?;
    note(
        state,
        &w,
        &format!(
            "Merged. After it deploys, CoderHelm checks: {}",
            w.expect.what
        ),
    )
    .await;
    Ok(())
}

fn now() -> i64 {
    Utc::now().timestamp()
}

async fn note(state: &WorkerState, w: &Watch, words: &str) {
    if !w.run_id.is_empty() {
        super::add_progress_note(state, &w.team_id, &w.run_id, words).await;
    }
}

/// Sends the looks that are due.
pub async fn sweep(state: &WorkerState) -> usize {
    let table = &state.config.settings_table_name;
    let members =
        match common::settings_index::members(&state.dynamo, table, &ad::index_spec()).await {
            Ok(m) => m,
            Err(e) => {
                warn!(error = %e, "After a deploy: could not read the index");
                return 0;
            }
        };
    let t = now();
    let mut due: Vec<Watch> = Vec::new();
    for m in members {
        let Some((team, sk)) = ad::of_member(&m) else {
            continue;
        };
        match ad::load(&state.dynamo, table, team, sk).await {
            Ok(Some(w)) if matches!(w.stage, Stage::Merged | Stage::Watching) => {
                if w.next_at <= t {
                    due.push(w);
                }
            }
            Ok(_) => common::settings_index::remove(&state.dynamo, table, ad::INDEX, &m).await,
            Err(e) => warn!(team_id = team, error = %e, "After a deploy: record not read"),
        }
    }
    due.sort_by_key(|w| w.next_at);
    let mut sent = 0;
    for w in due.into_iter().take(SWEEP_LOOKS) {
        let body = serde_json::to_string(&WorkerMessage::AfterDeploy(AfterDeployMessage {
            team_id: w.team_id,
            installation_id: w.installation_id,
            repo: w.repo,
            pr_number: w.pr,
            step: AfterDeployStep::Look,
        }))
        .unwrap_or_default();
        if super::deploy_stats::send(state, body, 0).await {
            sent += 1;
        }
    }
    sent
}

/// When to look for the deploy again: often at first, seldom later.
pub fn next_search(merged_at: i64, now: i64) -> i64 {
    now + match now - merged_at {
        a if a < 3 * 3_600 => 10 * 60,
        a if a < 86_400 => 3_600,
        _ => 6 * 3_600,
    }
}

/// One look at a change that merged.
async fn look(
    state: &WorkerState,
    github: &GitHubClient,
    msg: &AfterDeployMessage,
    owner: &str,
    name: &str,
) -> Result<(), BoxErr> {
    let table = &state.config.settings_table_name;
    let sk = ad::sk(&msg.repo, msg.pr_number);
    let lease = format!("LOOK#{sk}");
    if !super::review_pr::claim_once_ttl(state, &msg.team_id, &lease, LOOK_CLAIM_SECS).await {
        return Ok(());
    }
    let done = async {
        let Some(mut w) = ad::load(&state.dynamo, table, &msg.team_id, &sk).await? else {
            return Ok(());
        };
        if w.next_at > now() || !matches!(w.stage, Stage::Merged | Stage::Watching) {
            return Ok(());
        }
        // Turned off since: the watch ends without another read.
        let set = settings(state, &w.team_id, &w.repo).await?;
        if set.who == Who::Off {
            w.stage = Stage::Done;
            return ad::save(&state.dynamo, table, &w)
                .await
                .map_err(BoxErr::from);
        }
        w.auto_fix = set.auto_fix;
        if w.stage == Stage::Merged {
            find_deploy(state, github, &mut w, owner, name).await?;
        }
        if w.stage == Stage::Watching && w.next_at <= now() {
            read_and_say(state, github, &mut w, owner, name).await?;
        }
        ad::save(&state.dynamo, table, &w)
            .await
            .map_err(BoxErr::from)
    }
    .await;
    common::claim::release(&state.dynamo, table, &msg.team_id, &lease).await;
    done
}

/// Finds the deploy that put the merge in production, and times the looks.
async fn find_deploy(
    state: &WorkerState,
    github: &GitHubClient,
    w: &mut Watch,
    owner: &str,
    name: &str,
) -> Result<(), BoxErr> {
    let got = super::deploy_stats::reached(
        state,
        &w.team_id,
        github,
        (owner, name),
        &w.merge_sha,
        w.merged_at,
    )
    .await?;
    let t = now();
    match got {
        Reached::Production(d) => {
            info!(repo = %w.repo, pr = w.pr, "After a deploy: the change is in production");
            note(
                state,
                w,
                &format!(
                    "Deployed to {} {}. CoderHelm looks at the {} hours after it.",
                    d.env,
                    ad::when(d.at),
                    w.hours
                ),
            )
            .await;
            w.next_at = d.at + ad::SETTLE_SECS + ad::EARLY_SECS + ad::INGEST_SECS;
            w.deployed = Some(d);
            w.stage = Stage::Watching;
        }
        other if t - w.merged_at >= ad::WAIT_FOR_DEPLOY_SECS => {
            let elsewhere = match other {
                Reached::Elsewhere(e) => Some(e),
                _ => None,
            };
            let a = ad::not_deployed(t, elsewhere.as_deref());
            note(
                state,
                w,
                &format!("After the merge: couldn't tell. {}", a.fixed.why),
            )
            .await;
            w.answer = Some(a);
            w.stage = Stage::Done;
        }
        _ => w.next_at = next_search(w.merged_at, t),
    }
    Ok(())
}

/// When the last look is due.
fn last_at(w: &Watch) -> i64 {
    ad::last_look_at(w.deployed.as_ref().map_or(0, |d| d.at), w.hours)
}

/// Reads the hours after the deploy, and says what they show: the early
/// look only when something got worse, the last look always.
async fn read_and_say(
    state: &WorkerState,
    github: &GitHubClient,
    w: &mut Watch,
    owner: &str,
    name: &str,
) -> Result<(), BoxErr> {
    let Some(d) = w.deployed.clone() else {
        return Ok(());
    };
    let t = now();
    let end = last_at(w);
    let last = t >= end;
    // The last look reads the window itself, however late it is made.
    let at = if last { end } else { t };
    let looked = looked(state, w, d.at, at).await;
    let mut a = ad::answer(&w.expect, d.at, at, &looked);
    // Every read failed for a passing reason: look again before saying so.
    let nothing = looked.groups.is_empty() && !w.expect.places.is_empty();
    if last && nothing && w.tries < ad::TRIES {
        w.tries += 1;
        w.next_at = t + 30 * 60;
        return Ok(());
    }
    w.others = others(state, github, w, owner, name, d.at, at).await;
    let worse = a.worse.is == Worse::Yes;
    if !last {
        w.early = true;
        w.next_at = end;
        if !worse {
            return Ok(());
        }
    } else {
        w.stage = Stage::Done;
        if w.told_at > 0 && !worse {
            // It was said to be worse an hour in: say what became of it.
            a.worse.why = format!(
                "An hour after the deploy it looked worse. Over the whole {} hours: {}",
                w.hours, a.worse.why
            );
            ad::drop_notice(
                &state.dynamo,
                &state.config.settings_table_name,
                &w.team_id,
                &w.repo,
                w.pr,
            )
            .await;
        }
    }
    let first_worse = worse && w.told_at == 0;
    let verdict = a.verdict();
    let line = format!(
        "After the deploy: {}. {} {}",
        verdict.words().to_lowercase(),
        a.fixed.why,
        a.worse.why
    );
    w.answer = Some(a);
    if worse {
        w.told_at = t;
        let n = ad::Notice::of(w);
        if let Err(e) = ad::save_notice(
            &state.dynamo,
            &state.config.settings_table_name,
            &w.team_id,
            &n,
        )
        .await
        {
            warn!(repo = %w.repo, pr = w.pr, error = %e, "After a deploy: not put on For you");
        }
    }
    if first_worse && w.auto_fix {
        start_fix(state, w).await;
    }
    note(state, w, &line).await;
    if worth_a_comment(w) {
        if let Some(body) = w.comment() {
            let said = super::conversation::github(
                github,
                owner,
                name,
                w.pr,
                common::conversation::Say::status(&format!("after:{}", w.merge_sha), &body),
            )
            .await;
            if let Err(e) = said {
                warn!(repo = %w.repo, pr = w.pr, error = %e, "After a deploy: no comment on the pull request");
            }
        }
    }
    if first_worse {
        // Saved first: a second look never tells the person twice.
        ad::save(&state.dynamo, &state.config.settings_table_name, w).await?;
        tell(state, w).await;
    }
    info!(repo = %w.repo, pr = w.pr, verdict = verdict.as_str(), last, "After a deploy: looked");
    Ok(())
}

/// A pull request nothing could be looked at for gets no comment: its run
/// says so, and the settings say what is missing.
pub fn worth_a_comment(w: &Watch) -> bool {
    w.answer.as_ref().is_some_and(|a| {
        a.fixed.is != Fixed::CouldNotTell
            || a.worse.is != Worse::CouldNotTell
            || w.expect.signal != Signal::None
            || !a.read.is_empty()
    })
}

// ── Reading ────────────────────────────────────────────────────────────────

/// The accounts a log group may be in.
struct Accounts {
    ids: Vec<String>,
    open: HashMap<String, Option<common::live::aws::TeamSession>>,
}

impl Accounts {
    async fn session(
        &mut self,
        state: &WorkerState,
        team: &str,
        id: &str,
    ) -> Option<&common::live::aws::TeamSession> {
        if !self.open.contains_key(id) {
            let s = lf::session_for(
                &state.dynamo,
                &state.sts,
                &state.config.aws_insights_table_name,
                team,
                id,
            )
            .await
            .unwrap_or_else(|e| {
                warn!(team, error = %e, "After a deploy: an AWS account's role not taken on");
                None
            });
            self.open.insert(id.to_string(), s);
        }
        self.open.get(id).and_then(|s| s.as_ref())
    }
}

async fn looked(state: &WorkerState, w: &mut Watch, deployed_at: i64, at: i64) -> Looked {
    let mut out = Looked::default();
    let table = &state.config.settings_table_name;
    match ad::alert_items(&state.dynamo, table, &w.team_id, deployed_at).await {
        Ok(items) => {
            let until: Vec<_> = items.into_iter().filter(|i| received_by(i, at)).collect();
            out.alerts = ad::alerts_seen(&until, &w.repo, deployed_at);
        }
        Err(e) => {
            warn!(repo = %w.repo, error = %e, "After a deploy: alerts not read");
            out.missing
                .push("The team's alerts couldn't be read this time.".into());
        }
    }
    if let Signal::Issue { url } = &w.expect.signal {
        out.issue = Some(issue_last_seen(state, &w.team_id, url).await);
    }
    let Some(spans) = ad::windows(deployed_at, at) else {
        return out;
    };
    let ids = match common::live::aws_account::list(
        &state.dynamo,
        &state.config.aws_insights_table_name,
        &w.team_id,
    )
    .await
    {
        Ok(a) => a.into_iter().map(|a| a.account).collect(),
        Err(e) => {
            warn!(team_id = %w.team_id, error = %e, "After a deploy: AWS accounts not read");
            Vec::<String>::new()
        }
    };
    if ids.is_empty() {
        out.missing.push(
            "No AWS account is connected, so CoderHelm can't read the service's logs. Connect one \
             under Settings, Integrations."
                .into(),
        );
        return out;
    }
    if w.expect.places.is_empty() {
        out.missing.push(
            "No log group is set for this repository. Name its log groups in the repository's \
             After merge settings, and CoderHelm can say whether errors rose."
                .into(),
        );
        return out;
    }
    let mut accounts = Accounts {
        ids,
        open: HashMap::new(),
    };
    let day = ad::day_used(&state.dynamo, table, &w.team_id, at)
        .await
        .unwrap_or_default();
    let mut b = Budget {
        before: w.used,
        day,
        took: Used::default(),
    };
    let early = at < last_at(w);
    let mut places = std::mem::take(&mut w.expect.places);
    for p in &mut places {
        read_place(state, w, p, &spans, &mut accounts, &mut b, &mut out).await;
    }
    w.expect.places = places;
    // The problem's own text is counted once, at the last look.
    if let (false, Signal::Log { place, text }) = (early, w.expect.signal.clone()) {
        if let Some(q) = ad::signal_query(&text) {
            let mut reads: Vec<Read> = Vec::new();
            for s in &spans {
                match one(state, w, &place, &q, *s, &mut accounts, &mut b).await {
                    Ok(r) => reads.push(r),
                    // Without the hours after the deploy nothing can be said.
                    Err(e) if reads.is_empty() => {
                        missed(&mut out.missing, &place.log_group, e);
                        break;
                    }
                    Err(_) => {}
                }
            }
            if !reads.is_empty() {
                let after = reads.remove(0);
                out.signal = Some((after, reads));
            }
        }
    }
    w.used.queries += b.took.queries;
    w.used.bytes += b.took.bytes;
    ad::add_day(&state.dynamo, table, &w.team_id, at, b.took).await;
    out
}

fn received_by(i: &HashMap<String, AttributeValue>, at: i64) -> bool {
    i.get("received_at")
        .and_then(|v| v.as_s().ok())
        .and_then(|t| chrono::DateTime::parse_from_rfc3339(t).ok())
        .is_some_and(|t| t.timestamp() <= at)
}

/// What the queries may still take.
struct Budget {
    before: Used,
    day: Used,
    took: Used,
}

impl Budget {
    fn allows(&self, bytes: u64) -> bool {
        let plus = |u: Used| Used {
            queries: u.queries + self.took.queries,
            bytes: u.bytes + self.took.bytes,
        };
        ad::fits(plus(self.before), plus(self.day), 1, bytes)
    }
}

/// Why a window of a log group wasn't read.
enum Miss {
    Budget,
    Query(QueryErr),
}

fn missed(out: &mut Vec<String>, log_group: &str, m: Miss) {
    let line = match m {
        Miss::Budget => format!(
            "`{log_group}` was not read further: the log data CoderHelm reads for one change, or \
             for the team in a day, has a limit."
        ),
        Miss::Query(QueryErr::Missing) => {
            format!("`{log_group}` isn't in a connected AWS account.")
        }
        Miss::Query(QueryErr::Denied) => format!(
            "The connected AWS role can't search `{log_group}`. It needs logs:StartQuery, \
             logs:GetQueryResults and logs:StopQuery."
        ),
        Miss::Query(_) => format!("`{log_group}` couldn't be searched this time."),
    };
    if !out.contains(&line) {
        out.push(line);
    }
}

/// One query of one window, within the budget. Finds the account the log
/// group is in the first time, and keeps it.
async fn one(
    state: &WorkerState,
    w: &mut Watch,
    place: &Place,
    query: &str,
    span: Span,
    accounts: &mut Accounts,
    b: &mut Budget,
) -> Result<Read, Miss> {
    let hours = ((span.to - span.from) as u64).div_ceil(3_600).max(1);
    let guess = w
        .per_hour
        .get(&place.log_group)
        .copied()
        .unwrap_or(0)
        .saturating_mul(hours);
    let ids = if place.account.is_empty() {
        accounts.ids.clone()
    } else {
        vec![place.account.clone()]
    };
    let mut last = QueryErr::Missing;
    for id in ids {
        if !b.allows(guess) {
            return Err(Miss::Budget);
        }
        let Some(session) = accounts.session(state, &w.team_id, &id).await else {
            last = QueryErr::Other("role".into());
            continue;
        };
        b.took.queries += 1;
        match ad::query(session, &place.log_group, query, span, QUERY_WAIT).await {
            Ok((r, bytes)) => {
                b.took.bytes += bytes;
                w.per_hour.insert(place.log_group.clone(), bytes / hours);
                return Ok(r);
            }
            Err(QueryErr::Missing) => {}
            Err(e) => {
                if let QueryErr::Other(why) = &e {
                    warn!(team_id = %w.team_id, error = %why, "After a deploy: a log query failed");
                }
                return Err(Miss::Query(e));
            }
        }
    }
    Err(Miss::Query(last))
}

/// A log group's errors, after the deploy and in both earlier windows.
async fn read_place(
    state: &WorkerState,
    w: &mut Watch,
    place: &mut Place,
    spans: &[Span; 3],
    accounts: &mut Accounts,
    b: &mut Budget,
    out: &mut Looked,
) {
    if place.account.is_empty() {
        if let [only] = accounts.ids.as_slice() {
            place.account = only.clone();
        }
    }
    let mut query = ad::errors_query();
    let mut reads: Vec<Read> = Vec::new();
    for s in spans {
        let mut got = one(state, w, place, &query, *s, accounts, b).await;
        if matches!(got, Err(Miss::Query(QueryErr::Unsupported))) {
            // This log group's class counts lines but can't shape them.
            query = ad::errors_count_query();
            got = one(state, w, place, &query, *s, accounts, b).await;
        }
        match got {
            Ok(r) => reads.push(r),
            Err(m) => {
                missed(&mut out.missing, &place.log_group, m);
                if reads.is_empty() {
                    return;
                }
            }
        }
    }
    let after = reads.remove(0);
    out.groups.push((place.log_group.clone(), after, reads));
}

/// When the error tracker last saw an issue, through the team's connection.
async fn issue_last_seen(state: &WorkerState, team: &str, url: &str) -> Result<i64, String> {
    let missing = "no error tracker is connected, so CoderHelm can't see whether the issue \
                   happened again";
    let failed = "the error tracker didn't answer";
    let table = if state.config.mcp_configs_table_name.is_empty() {
        &state.config.settings_table_name
    } else {
        &state.config.mcp_configs_table_name
    };
    let rt = common::mcp_remote::runtime::Runtime::aws(
        state.dynamo.clone(),
        table,
        state.kms.clone(),
        &state.config.secrets_key_id,
        team,
    );
    let servers = rt.store.list_servers(team).await.map_err(|_| failed)?;
    let server = servers
        .iter()
        .find(|s| s.catalog_id == "sentry")
        .ok_or(missing)?;
    let tools = common::mcp_remote::tools::effective(server);
    // Reading one issue, and nothing else the connection can do.
    let tool = tools
        .iter()
        .find(|t| t.name == "get_issue_details")
        .or_else(|| tools.iter().find(|t| t.name == "get_sentry_resource"))
        .ok_or(missing)?;
    let arg = if tool.name == "get_issue_details" {
        "issueUrl"
    } else {
        "url"
    };
    let out = rt
        .call_tool(
            server,
            &common::mcp_remote::store::Owner::Team,
            &tool.name,
            &serde_json::json!({ arg: url }),
            "after deploy",
        )
        .await
        .map_err(|_| failed)?;
    if out.is_error {
        return Err(failed.into());
    }
    ad::last_seen(&out.text)
        .ok_or_else(|| "the error tracker didn't say when the issue was last seen".into())
}

/// The other changes of the same hours: what merged into the same branch
/// from a day before the deploy on, and what else the team deployed.
async fn others(
    state: &WorkerState,
    github: &GitHubClient,
    w: &Watch,
    owner: &str,
    name: &str,
    deployed_at: i64,
    until: i64,
) -> Vec<Other> {
    let secs = |t: &str| {
        chrono::DateTime::parse_from_rfc3339(t)
            .map(|d| d.timestamp())
            .unwrap_or(0)
    };
    let iso = |t: i64| {
        chrono::DateTime::from_timestamp(t, 0)
            .unwrap_or_default()
            .to_rfc3339_opts(chrono::SecondsFormat::Secs, true)
    };
    let from = deployed_at - 86_400;
    let mut out: Vec<Other> = match github
        .recent_commits(owner, name, &w.base_branch, 100)
        .await
    {
        Ok(c) => c
            .iter()
            .filter(|c| c["sha"].as_str() != Some(w.merge_sha.as_str()))
            .filter(|c| {
                let at = secs(c["commit"]["committer"]["date"].as_str().unwrap_or(""));
                at >= from && at <= until
            })
            .map(|c| Other {
                what: common::truncate_str(
                    c["commit"]["message"]
                        .as_str()
                        .unwrap_or("")
                        .lines()
                        .next()
                        .unwrap_or("")
                        .trim(),
                    120,
                )
                .to_string(),
                url: c["html_url"].as_str().unwrap_or("").to_string(),
            })
            .collect(),
        Err(e) => {
            warn!(repo = %w.repo, error = %e, "After a deploy: the branch's other changes not read");
            Vec::new()
        }
    };
    let deploys = lf::deploys_between(
        &state.dynamo,
        &state.config.settings_table_name,
        &w.team_id,
        &iso(deployed_at - 3_600),
        &iso(until),
    )
    .await
    .unwrap_or_default();
    let mut repos: Vec<String> = deploys
        .iter()
        .filter_map(|i| i.get("repo").and_then(|v| v.as_s().ok()).cloned())
        .filter(|r| !r.eq_ignore_ascii_case(&w.repo))
        .collect();
    repos.sort();
    repos.dedup();
    for r in repos {
        out.extend(
            lf::deploy_changes(&r, &deploys)
                .into_iter()
                .take(1)
                .map(|c| Other {
                    what: format!("{r} deployed"),
                    url: c.url,
                }),
        );
    }
    out.truncate(30);
    out
}

// ── Something got worse ────────────────────────────────────────────────────

/// Tells one person, once: by email when they are on the team, else the
/// team's channel for what needs a person.
async fn tell(state: &WorkerState, w: &Watch) {
    let Some(a) = &w.answer else { return };
    let app = super::skills::app_url(&state.config.stage);
    let who = ad::person(&w.merged_by, &w.author);
    let subject = format!("Something got worse after #{} was deployed", w.pr);
    let mut text = format!(
        "{} (#{} in {}) was deployed {}.\n\n{}\n",
        w.title,
        w.pr,
        w.repo,
        w.deployed
            .as_ref()
            .map(|d| ad::when(d.at))
            .unwrap_or_default(),
        a.worse.why.replace('`', ""),
    );
    for e in a.evidence.iter().take(6) {
        text.push_str(&format!("  {e}\n"));
    }
    if !w.others.is_empty() {
        text.push_str(&format!(
            "\n{} other changes were merged or deployed in those hours, so this may not be the \
             cause.\n",
            w.others.len()
        ));
    }
    text.push_str(&format!(
        "\nRevert it or start a fix: {app}/foryou/\nThe pull request: {}\n",
        w.url
    ));
    if let Some(login) = &who {
        if super::pr_notify::tell(state, &w.team_id, login, "after_deploy", &subject, &text).await {
            return;
        }
    }
    use common::notify::{Block, Button, Message, Size, Text, Tone};
    let mut blocks = vec![
        Block::Banner {
            text: subject.clone(),
            tone: Tone::Attention,
            size: Size::Medium,
        },
        Block::Text(Text::new(format!("{} ({})", w.title, w.repo))),
        Block::Text(Text::new(a.worse.why.replace('`', ""))),
    ];
    blocks.extend(
        a.evidence
            .iter()
            .take(3)
            .map(|e| Block::Text(Text::new(e.clone()).subtle())),
    );
    let message = Message {
        summary: subject,
        blocks,
        buttons: vec![
            Button::new("Open the pull request", w.url.clone()),
            Button::new("Revert or fix", format!("{app}/foryou/")),
        ],
        full_width: true,
    };
    let channels = super::security_fixes::team_channels(state, &w.team_id)
        .await
        .get(common::notify::route::Kind::Action);
    let sent = common::notify::deliver_recorded(
        &common::notify::Http(&state.http),
        &channels,
        &message,
        "after_deploy",
        &state.dynamo,
        &state.config.settings_table_name,
        &w.team_id,
    )
    .await;
    if !sent.any_ok() {
        info!(repo = %w.repo, pr = w.pr, "After a deploy: worse, and nobody to tell but For you");
    }
}

/// Starts the fix run by itself, where the repository's setting is on:
/// within the team's token limits and its daily limit of automatic fixes,
/// and never beside one a person already started.
async fn start_fix(state: &WorkerState, w: &mut Watch) {
    if let Some(why) = super::check_budget_exceeded(state, &w.team_id).await {
        info!(repo = %w.repo, pr = w.pr, %why, "After a deploy: no fix run, the token limit is reached");
        return;
    }
    let table = &state.config.settings_table_name;
    let key = ad::key(&w.repo, w.pr);
    let t = now();
    match common::foryou_signals::take_claim(
        &state.dynamo,
        table,
        &w.team_id,
        &key,
        "fix",
        "CoderHelm",
        common::foryou_signals::claim_words("fix"),
        t,
    )
    .await
    {
        Ok(true) => {}
        Ok(false) => return,
        Err(e) => {
            warn!(repo = %w.repo, error = %e, "After a deploy: the fix run not claimed");
            return;
        }
    }
    let claim = common::foryou_signals::claim_sk(&key, "fix");
    let cap = lf::load_autofix(&state.dynamo, table, &w.team_id)
        .await
        .map(|a| a.daily_cap)
        .unwrap_or(0);
    let (ticket, title, body) = w.fix_ticket_of();
    let (owner, name) = w.repo.split_once('/').unwrap_or_default();
    let msg = WorkerMessage::Ticket(TicketMessage {
        team_id: w.team_id.clone(),
        installation_id: w.installation_id,
        source: TicketSource::Alert,
        ticket_id: ticket.clone(),
        title,
        body,
        repo_owner: owner.to_string(),
        repo_name: name.to_string(),
        sender: "after deploy".into(),
        requester: Some(common::requester::Requester::coderhelm(
            common::requester::AFTER_DEPLOY,
        )),
        base_branch: w.base_branch.clone(),
        ..Default::default()
    });
    let sent = lf::take_daily_slot(&state.dynamo, table, &w.team_id, cap, Utc::now()).await
        && super::deploy_stats::send(state, serde_json::to_string(&msg).unwrap_or_default(), 0)
            .await;
    if sent {
        w.fix_ticket = ticket;
        note(state, w, "CoderHelm started a fix run for what got worse.").await;
    } else {
        common::claim::release(&state.dynamo, table, &w.team_id, &claim).await;
        info!(repo = %w.repo, pr = w.pr, "After a deploy: no automatic fix run today");
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use common::after_deploy::Verdict;

    #[test]
    fn the_search_for_a_deploy_slows_down() {
        assert_eq!(next_search(0, 600), 1_200);
        assert_eq!(next_search(0, 4 * 3_600), 5 * 3_600);
        assert_eq!(next_search(0, 3 * 86_400), 3 * 86_400 + 6 * 3_600);
    }

    #[test]
    fn a_change_nothing_could_be_read_for_gets_no_comment() {
        let mut w = Watch {
            answer: Some(ad::answer(
                &Expect::default(),
                0,
                90_000,
                &Looked::default(),
            )),
            ..Default::default()
        };
        assert_eq!(w.answer.as_ref().unwrap().verdict(), Verdict::CouldNotTell);
        assert!(!worth_a_comment(&w));
        w.expect.signal = Signal::Alert {
            ticket: "ALERT-1".into(),
        };
        assert!(
            worth_a_comment(&w),
            "it was for something: say it can't tell"
        );
    }

    #[test]
    fn a_query_stops_at_the_budget_with_what_it_already_took() {
        let b = Budget {
            before: Used {
                queries: ad::MERGE_QUERIES - 2,
                bytes: 0,
            },
            day: Used::default(),
            took: Used {
                queries: 1,
                bytes: 0,
            },
        };
        assert!(b.allows(0));
        let b = Budget {
            took: Used {
                queries: 2,
                bytes: 0,
            },
            ..b
        };
        assert!(!b.allows(0));
    }

    #[test]
    fn what_is_missing_is_said_once_with_what_would_help() {
        let mut out = Vec::new();
        missed(&mut out, "/ecs/shop-api", Miss::Query(QueryErr::Denied));
        missed(&mut out, "/ecs/shop-api", Miss::Query(QueryErr::Denied));
        assert_eq!(out.len(), 1);
        assert!(out[0].contains("logs:StartQuery"));
    }
}
