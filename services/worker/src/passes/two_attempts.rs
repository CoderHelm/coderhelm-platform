//! Two attempts at a risky ticket, carried through the pipeline
//! (`common::two_attempts` holds the rules; `common::rewards::attempts` the
//! decision, the budget split and the choice).
//!
//! The engine here is two functions over one trait, so the whole pair can
//! be driven on fakes in a test, and the same functions drive the real run:
//!
//! - [`begin`] runs right after triage. It asks the allocator's decision
//!   ([`attempts::decide`]) and, when two attempts pay, makes the pair's
//!   record (one per ticket, written once), starts the second attempt as its
//!   own run, and gives the first its half of the budget. Whatever fails on
//!   the way leaves the ticket with one attempt and its whole budget.
//! - [`select`] is the selection pass. It reads both attempts, asks the
//!   separate judge only when CI cannot tell them apart, and settles the pair
//!   once: the kept attempt goes through the normal ready, review and merge
//!   path, the other's pull request is closed with one short line and its
//!   branch deleted, its run ends as a sibling-lost handback, and the ticket
//!   hears one comment.
//!
//! The off switch is read only by [`begin`]: a pair already running always
//! finishes.

use crate::models::TicketMessage;
use crate::WorkerState;
use aws_sdk_dynamodb::types::AttributeValue as Av;
use common::rewards::attempts::{self, AttemptSettings, Ci, Decision};
use common::rewards::earned::{Caps, Stats};
use common::rewards::event::AGENT_CODER;
use common::rewards::{earned_store, models};
use common::run_ending::EndWrite;
use common::two_attempts::{
    self as ta, Link, Outcome, PairRecord, PairState, SideView, Step, LABEL,
};
use tracing::{info, warn};

// ── the engine ──────────────────────────────────────────────────────────

/// What the engine needs from the outside: records, GitHub, the queue, the
/// judge and the ticket. The worker's [`Live`] is the real one.
#[allow(async_fn_in_trait)]
pub trait World {
    /// Writes the pair's record unless a pair is open for the ticket.
    async fn create_pair(&self, rec: &PairRecord) -> bool;
    /// Sends the second attempt as its own run.
    async fn spawn_second(&self, rec: &PairRecord, link: &Link) -> bool;
    /// Takes back a record whose second attempt could not be started.
    async fn drop_pair(&self, rec: &PairRecord);
    /// Gives the first attempt its link, its half of the budget and its
    /// strategy.
    async fn rebudget_first(&self, rec: &PairRecord, link: &Link);

    /// One attempt as the selection sees it.
    async fn view(&self, run_id: &str) -> SideView;
    /// The change an attempt made, for the judge.
    async fn changes(&self, side: &SideView) -> String;
    /// The separate judge's preference between two changes (`0` for A, `1`
    /// for B); `None` when it is off, out of budget or unsure.
    async fn judge(&self, a: &str, b: &str) -> Option<usize>;
    /// Settles the pair, once: false when another pass settled it first.
    async fn settle(&self, rec: &PairRecord, s: &Settlement) -> bool;
    /// Comments one short line on the pull request, closes it and deletes
    /// its branch.
    async fn close_loser(&self, rec: &PairRecord, loser: &SideView, line: &str);
    /// Ends the run that was not kept, if it is still working or only
    /// waiting on its pull request.
    async fn end_run(&self, rec: &PairRecord, run: &SideView, kept: Option<&SideView>);
    /// The kept attempt: the label comes off and its pull request goes
    /// through the normal ready decision.
    async fn keep_winner(&self, rec: &PairRecord, winner: &SideView, note: &str);
    /// Why a run stopped, in a sentence.
    async fn reason_of(&self, run_id: &str) -> String;
    /// The pair's one comment on the ticket.
    async fn say(&self, rec: &PairRecord, text: &str);
}

/// How the pair was settled.
#[derive(Debug, Clone, PartialEq)]
pub struct Settlement {
    pub outcome: Outcome,
    /// The run that goes on; the first run for a pair where both stopped.
    pub speaker: String,
    pub why: String,
    pub prs: [u64; 2],
}

/// What [`begin`] reads: the decision's inputs and the guards on starting
/// at all.
pub struct Facts<'a> {
    pub settings: AttemptSettings,
    pub work: &'a str,
    pub lighter: &'a Stats,
    pub stronger: &'a Stats,
    pub earned_tokens: u64,
    pub caps: &'a Caps,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Began {
    Single(String),
    Paired { each_tokens: u64 },
}

/// Decides and, when two attempts pay, starts the pair. Never leaves a half
/// pair: the second attempt that cannot be started takes the record back.
pub async fn begin<W: World>(w: &W, f: &Facts<'_>, mut rec: PairRecord) -> Began {
    let each = match attempts::decide(
        &f.settings,
        f.work,
        f.lighter,
        f.stronger,
        f.earned_tokens,
        f.caps,
    ) {
        Decision::Single(why) => return Began::Single(why.to_string()),
        Decision::Two { each_tokens } => each_tokens,
    };
    rec.each_tokens = each;
    if !w.create_pair(&rec).await {
        return Began::Single("a pair is already open for this ticket".into());
    }
    let link = Link::second(&rec.first, each, &rec.key);
    if !w.spawn_second(&rec, &link).await {
        w.drop_pair(&rec).await;
        return Began::Single("the second attempt could not be started".into());
    }
    w.rebudget_first(&rec, &Link::first(&rec.first, each, &rec.key))
        .await;
    Began::Paired { each_tokens: each }
}

/// One pass over one open pair. Returns what it did.
pub async fn select<W: World>(w: &W, rec: &PairRecord, age_secs: i64) -> Step {
    let (a, b) = (w.view(&rec.first).await, w.view(&rec.second).await);
    let judge = if ta::needs_judge(&a, &b) {
        let (da, db) = (w.changes(&a).await, w.changes(&b).await);
        w.judge(&da, &db).await
    } else {
        None
    };
    let step = ta::step(&a, &b, age_secs, judge);
    let prs = [a.pr, b.pr];
    match step {
        Step::Wait => {}
        Step::Select { winner, why } => {
            let sides = [&a, &b];
            let (win, lose) = (sides[winner], sides[1 - winner]);
            let s = Settlement {
                outcome: Outcome::Picked,
                speaker: win.run_id.clone(),
                why: format!("{why:?}"),
                prs,
            };
            if !w.settle(rec, &s).await {
                return Step::Wait;
            }
            let smaller = win.lines > 0 && win.lines < lose.lines;
            w.close_loser(rec, lose, &ta::loser_line(win.pr, why, smaller))
                .await;
            w.end_run(rec, lose, Some(win)).await;
            w.keep_winner(rec, win, &ta::winner_note(win.pr, Some(why)))
                .await;
            w.say(rec, &ta::ticket_line(Outcome::Picked, win.pr, lose.pr, &[]))
                .await;
        }
        Step::Alone { winner } => {
            let sides = [&a, &b];
            let (win, out) = (sides[winner], sides[1 - winner]);
            let s = Settlement {
                outcome: Outcome::Alone,
                speaker: win.run_id.clone(),
                why: "the other attempt stopped".into(),
                prs,
            };
            if !w.settle(rec, &s).await {
                return Step::Wait;
            }
            // A straggler the pair timed out on is ended; one that already
            // stopped keeps its own ending.
            if out.working() {
                w.end_run(rec, out, Some(win)).await;
            }
            if win.pr > 0 {
                w.keep_winner(rec, win, &ta::winner_note(win.pr, None))
                    .await;
            }
            w.say(rec, &ta::ticket_line(Outcome::Alone, win.pr, 0, &[]))
                .await;
        }
        Step::BothFailed => {
            let s = Settlement {
                outcome: Outcome::BothFailed,
                speaker: rec.first.clone(),
                why: "neither attempt reached a pull request".into(),
                prs,
            };
            if !w.settle(rec, &s).await {
                return Step::Wait;
            }
            for side in [&a, &b] {
                if side.working() {
                    w.end_run(rec, side, None).await;
                }
            }
            let reasons = [
                w.reason_of(&rec.first).await,
                w.reason_of(&rec.second).await,
            ];
            w.say(rec, &ta::ticket_line(Outcome::BothFailed, 0, 0, &reasons))
                .await;
        }
    }
    step
}

// ── the real world ──────────────────────────────────────────────────────

fn s(v: &str) -> Av {
    Av::S(v.to_string())
}

fn teams_table(state: &WorkerState) -> &str {
    &state.config.teams_table_name
}

/// The pair record of a ticket, if it has one.
pub async fn pair_of(state: &WorkerState, team: &str, key: &str) -> Option<PairRecord> {
    if teams_table(state).is_empty() {
        return None;
    }
    let item = state
        .dynamo
        .get_item()
        .table_name(teams_table(state))
        .key("team_id", s(team))
        .key("sk", s(&ta::pair_sk(key)))
        .send()
        .await
        .ok()?
        .item?;
    PairRecord::from_item(&item)
}

async fn run_item(
    state: &WorkerState,
    team: &str,
    run_id: &str,
) -> Option<std::collections::HashMap<String, Av>> {
    state
        .dynamo
        .get_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", s(team))
        .key("run_id", s(run_id))
        .send()
        .await
        .ok()?
        .item
}

fn text(i: &std::collections::HashMap<String, Av>, k: &str) -> String {
    i.get(k)
        .and_then(|v| v.as_s().ok())
        .cloned()
        .unwrap_or_default()
}

fn number(i: &std::collections::HashMap<String, Av>, k: &str) -> f64 {
    i.get(k)
        .and_then(|v| v.as_n().ok())
        .and_then(|v| v.parse::<f64>().ok())
        .unwrap_or(0.0)
}

/// Whether `run_id`, a run of `team`'s ticket under `key`, says nothing on
/// the ticket (`PairRecord::muted`).
pub async fn muted(state: &WorkerState, team: &str, key: &str, run_id: &str) -> bool {
    if run_id.is_empty() {
        return false;
    }
    pair_of(state, team, key)
        .await
        .is_some_and(|p| p.muted(run_id))
}

/// Whether the pull request of `run_id` waits for the pair's choice, and
/// what it waits for. The ready decision's hold.
pub async fn ready_hold(state: &WorkerState, team: &str, run_id: &str) -> Option<String> {
    if run_id.is_empty() {
        return None;
    }
    let item = run_item(state, team, run_id).await?;
    let link = ta::link_of_item(&item)?;
    let pair = pair_of(state, team, &link.pair).await?;
    pair.holds_ready(run_id).then(|| {
        if pair.state == PairState::Open {
            "this is one of two attempts at the ticket, and only the one that is kept is marked ready; CoderHelm compares them once their checks have run".to_string()
        } else {
            "this is the attempt that was not kept".to_string()
        }
    })
}

/// A second attempt starts beside its live first run, once: the pair must
/// name this run. `Err` says why not and the run is dropped.
pub async fn admit(state: &WorkerState, msg: &TicketMessage, run_id: &str) -> Result<(), String> {
    let Some(link) = msg.attempt.as_ref() else {
        return Err("no link".into());
    };
    let Some(pair) = pair_of(state, &msg.team_id, &link.pair).await else {
        return Err("the ticket has no pair of attempts".into());
    };
    if ta::admits(Some(link), &pair.first, Some(&pair), run_id) {
        Ok(())
    } else {
        Err("this is not the second attempt of an open pair".into())
    }
}

/// Labels the pull request of an attempt, so people and CoderHelm's
/// reviewer read it as one of two and not a finished change.
pub async fn label_pr(
    state: &WorkerState,
    github: &crate::clients::github::GitHubClient,
    msg: &TicketMessage,
    run_id: &str,
    pr: u64,
) {
    if msg.attempt.is_none() {
        return;
    }
    match github
        .add_labels(&msg.repo_owner, &msg.repo_name, pr, &[LABEL.to_string()])
        .await
    {
        Ok(_) => {
            let n = msg.attempt.as_ref().map_or(0, |l| l.attempt);
            super::add_progress_note(
                state,
                &msg.team_id,
                run_id,
                &format!("This is attempt {n} of 2 at the ticket: its pull request stays a draft until the two are compared."),
            )
            .await;
        }
        Err(e) => warn!(run_id, pr, error = %e, "Could not label the attempt's pull request"),
    }
}

/// The records, GitHub and queue behind [`World`].
pub struct Live<'a> {
    pub state: &'a WorkerState,
    pub team: String,
    pub installation_id: u64,
    pub owner: String,
    pub name: String,
    pub base_branch: String,
    /// The first run's message: the second attempt is sent from it. Only a
    /// pair being started has it.
    pub msg: Option<&'a TicketMessage>,
    pub lighter_model: String,
}

impl Live<'_> {
    /// Whether a person has the attempt's run, or that couldn't be read: it
    /// is neither closed nor ended for them.
    async fn with_person(&self, rec: &PairRecord, run: &SideView) -> bool {
        let t = super::local_run::tables(self.state);
        match t.run_local(&rec.team, &run.run_id).await {
            Ok(r) => r.is_some_and(|r| super::local_run::fix_route::person_with(&r).is_some()),
            Err(e) => {
                warn!(run_id = %run.run_id, error = %e, "Whose the attempt is couldn't be read: it stays");
                true
            }
        }
    }

    fn github(&self) -> Option<crate::clients::github::GitHubClient> {
        crate::clients::github::GitHubClient::new(
            &self.state.secrets.github_app_id,
            &self.state.secrets.github_private_key,
            self.installation_id,
            &self.state.http,
        )
        .map_err(|e| warn!(team = %self.team, error = %e, "No GitHub client for the pair"))
        .ok()
    }
}

impl World for Live<'_> {
    async fn create_pair(&self, rec: &PairRecord) -> bool {
        let mut put = self
            .state
            .dynamo
            .put_item()
            .table_name(teams_table(self.state))
            .condition_expression("attribute_not_exists(sk) OR #st = :settled")
            .expression_attribute_names("#st", "state")
            .expression_attribute_values(":settled", s("settled"));
        for (k, v) in rec.to_item() {
            put = put.item(k, v);
        }
        match put.send().await {
            Ok(_) => true,
            Err(e) => {
                info!(error = %aws_sdk_dynamodb::error::DisplayErrorContext(&e), "No pair made for the ticket");
                false
            }
        }
    }

    async fn spawn_second(&self, rec: &PairRecord, link: &Link) -> bool {
        let Some(first) = self.msg else { return false };
        let mut m = first.clone();
        m.attempt = Some(link.clone());
        m.new_run_id = Some(rec.second.clone());
        m.continuation = 0;
        m.continuation_run_id = None;
        m.resume_from = None;
        m.model_retries = 0;
        m.retry_after_secs = 0;
        *m.github_wait = Default::default();
        super::send_ticket_after(self.state, &m, 0).await
    }

    async fn drop_pair(&self, rec: &PairRecord) {
        let _ = self
            .state
            .dynamo
            .delete_item()
            .table_name(teams_table(self.state))
            .key("team_id", s(&rec.team))
            .key("sk", s(&rec.sk()))
            .condition_expression("#st = :open")
            .expression_attribute_names("#st", "state")
            .expression_attribute_values(":open", s("open"))
            .send()
            .await;
    }

    async fn rebudget_first(&self, rec: &PairRecord, link: &Link) {
        let mut set = vec![
            "prompt_variant = :v".to_string(),
            "earned_model = :m".to_string(),
            "earned_tokens = :t".to_string(),
            "updated_at = :u".to_string(),
        ];
        let mut upd = self
            .state
            .dynamo
            .update_item()
            .table_name(&self.state.config.runs_table_name)
            .key("team_id", s(&rec.team))
            .key("run_id", s(&rec.first))
            .condition_expression("attribute_exists(run_id)")
            .expression_attribute_values(":v", s(models::LIGHTER))
            .expression_attribute_values(":m", s(&self.lighter_model))
            .expression_attribute_values(":t", Av::N(link.each_tokens.to_string()))
            .expression_attribute_values(":u", s(&chrono::Utc::now().to_rfc3339()));
        for (i, (k, v)) in link.run_fields().into_iter().enumerate() {
            set.push(format!("{k} = :f{i}"));
            upd = upd.expression_attribute_values(format!(":f{i}"), v);
        }
        if let Err(e) = upd
            .update_expression(format!("SET {}", set.join(", ")))
            .send()
            .await
        {
            warn!(run_id = %rec.first, error = %aws_sdk_dynamodb::error::DisplayErrorContext(&e), "Could not give the first attempt its half");
        }
        common::rewards::store::Store::new(
            &self.state.dynamo,
            &self.state.config.settings_table_name,
        )
        .count_pull(&rec.team, AGENT_CODER, models::LIGHTER)
        .await;
    }

    async fn view(&self, run_id: &str) -> SideView {
        let mut v = SideView::blank(run_id);
        let team = &self.team;
        let Some(item) = run_item(self.state, team, run_id).await else {
            v.status = common::run_status::FAILED.to_string();
            return v;
        };
        v.status = text(&item, "status");
        v.cost_usd = number(&item, "cost_usd");
        v.limit_hit = item.contains_key("earned_stop_at");
        v.branch = text(&item, "branch");
        let pr = number(&item, "pr_number") as u64;
        if pr == 0 {
            return v;
        }
        let Some(gh) = self.github() else {
            return v;
        };
        let (owner, name) = (&self.owner, &self.name);
        let Ok(pull) = gh.get_pull_request(owner, name, pr).await else {
            // Unread, so unsettled: the next pass reads it again.
            v.pr = pr;
            return v;
        };
        let merged = pull["merged"].as_bool().unwrap_or(false)
            || !pull["merged_at"].is_null() && pull["merged_at"].as_str().is_some();
        if pull["state"].as_str() == Some("closed") && !merged {
            // A person closed it: that attempt is out.
            v.status = common::run_status::CLOSED.to_string();
            return v;
        }
        v.pr = pr;
        v.lines = pull["additions"].as_u64().unwrap_or(0) + pull["deletions"].as_u64().unwrap_or(0);
        if v.branch.is_empty() {
            v.branch = pull["head"]["ref"].as_str().unwrap_or("").to_string();
        }
        let sha = pull["head"]["sha"].as_str().unwrap_or("");
        v.ci = match super::ready::ci_on(&gh, owner, name, sha).await {
            Ok(ci) if ci.green => Ci::Passed,
            Ok(ci) if ci.failing() => Ci::Failed,
            _ => Ci::Pending,
        };
        v.person_chose = merged
            || (!pull["draft"].as_bool().unwrap_or(true)
                && gh
                    .list_issue_timeline(owner, name, pr)
                    .await
                    .ok()
                    .is_some_and(|t| crate::clients::github::human_marked_ready(&t)));
        v
    }

    async fn changes(&self, side: &SideView) -> String {
        let Some(gh) = self.github() else {
            return String::new();
        };
        let (owner, name) = (&self.owner, &self.name);
        let Ok(cmp) = gh
            .get_diff(owner, name, &self.base_branch, &side.branch)
            .await
        else {
            return String::new();
        };
        cmp["files"]
            .as_array()
            .map(|files| {
                files
                    .iter()
                    .map(|f| {
                        format!(
                            "--- {}\n{}",
                            f["filename"].as_str().unwrap_or(""),
                            f["patch"].as_str().unwrap_or("")
                        )
                    })
                    .collect::<Vec<_>>()
                    .join("\n")
            })
            .unwrap_or_default()
    }

    async fn judge(&self, a: &str, b: &str) -> Option<usize> {
        let team = &self.team;
        let settings = common::rewards::judge::load(
            &self.state.dynamo,
            &self.state.config.settings_table_name,
            team,
        )
        .await;
        let now = chrono::Utc::now();
        if !settings.may_spend(super::earned::judge_spent_today(self.state, team, now).await) {
            return None;
        }
        let model = super::earned::judge_model(&self.lighter_model)?;
        let (system, user) = attempts::pair_prompt(a, b);
        let reply = super::earned::ask_judge(self.state, team, &model, &system, &user).await?;
        attempts::parse_pair(&reply, &user)
    }

    async fn settle(&self, rec: &PairRecord, st: &Settlement) -> bool {
        let winner = if st.outcome == Outcome::BothFailed {
            ""
        } else {
            st.speaker.as_str()
        };
        self.state
            .dynamo
            .update_item()
            .table_name(teams_table(self.state))
            .key("team_id", s(&rec.team))
            .key("sk", s(&rec.sk()))
            .update_expression(
                "SET #st = :settled, outcome = :o, winner = :w, why = :y, settled_at = :t, \
                 speaker = :sp, pr_first = :p1, pr_second = :p2",
            )
            .condition_expression("#st = :open")
            .expression_attribute_names("#st", "state")
            .expression_attribute_values(":settled", s("settled"))
            .expression_attribute_values(":open", s("open"))
            .expression_attribute_values(":o", s(st.outcome.code()))
            .expression_attribute_values(":w", s(winner))
            .expression_attribute_values(":y", s(&st.why))
            .expression_attribute_values(":t", s(&chrono::Utc::now().to_rfc3339()))
            .expression_attribute_values(":sp", s(&st.speaker))
            .expression_attribute_values(":p1", Av::N(st.prs[0].to_string()))
            .expression_attribute_values(":p2", Av::N(st.prs[1].to_string()))
            .send()
            .await
            .is_ok()
    }

    async fn close_loser(&self, rec: &PairRecord, loser: &SideView, line: &str) {
        if loser.pr == 0 {
            return;
        }
        if self.with_person(rec, loser).await {
            info!(run_id = %loser.run_id, "The attempt that was not kept stays with its person");
            return;
        }
        let Some(gh) = self.github() else { return };
        let (owner, name) = (&self.owner, &self.name);
        let say = common::conversation::Say::status("two_attempts_closed", line);
        if let Err(e) = super::conversation::github(&gh, owner, name, loser.pr, say).await {
            warn!(pr = loser.pr, error = %e, "Could not say why the attempt was closed");
        }
        let closed = match gh.close_pull_request(owner, name, loser.pr).await {
            Ok(pr) => pr,
            Err(e) => {
                warn!(pr = loser.pr, error = %e, "Could not close the attempt that was not kept");
                return;
            }
        };
        if !loser.branch.is_empty() {
            let base = closed["base"]["ref"].as_str().unwrap_or("");
            let at = (owner.as_str(), name.as_str(), loser.pr);
            let branch = (loser.branch.as_str(), base);
            let gone = super::pr_holder::drop_branch(self.state, &gh, &rec.team, at, branch).await;
            if let Err(e) = gone {
                warn!(branch = %loser.branch, error = %e, "Could not delete the attempt's branch");
            }
        }
    }

    async fn end_run(&self, rec: &PairRecord, run: &SideView, kept: Option<&SideView>) {
        let (winner_run, winner_pr) =
            kept.map_or((rec.first.as_str(), 0), |k| (k.run_id.as_str(), k.pr));
        if self.with_person(rec, run).await {
            return;
        }
        let now = chrono::Utc::now().to_rfc3339();
        let res = self
            .state
            .dynamo
            .update_item()
            .table_name(&self.state.config.runs_table_name)
            .key("team_id", s(&rec.team))
            .key("run_id", s(&run.run_id))
            .update_expression(
                "SET #s = :r, status_run_id = :sri, sibling_lost_at = :t, sibling_lost_to = :w, \
                 updated_at = :t",
            )
            .condition_expression("attribute_exists(run_id) AND #s <> :merged")
            .expression_attribute_names("#s", "status")
            .expression_attribute_values(":merged", s(common::run_status::MERGED))
            .run_status(
                ":r",
                &common::run_ending::gate(
                    &run.run_id,
                    &common::run_ending::sibling_lost(winner_run, winner_pr),
                ),
            )
            .expression_attribute_values(":t", s(&now))
            .expression_attribute_values(":w", Av::N(winner_pr.to_string()))
            .send()
            .await;
        match res {
            Ok(_) => {
                info!(run_id = %run.run_id, kept = winner_pr, "The attempt that was not kept ended as a handback");
                if winner_pr > 0 {
                    super::add_progress_note(
                        self.state,
                        &rec.team,
                        &run.run_id,
                        &format!("The other attempt (#{winner_pr}) was kept. This run is handed back; it counts for no strategy, for or against."),
                    )
                    .await;
                }
            }
            Err(e) => {
                warn!(run_id = %run.run_id, error = %aws_sdk_dynamodb::error::DisplayErrorContext(&e), "Could not end the attempt that was not kept");
            }
        }
    }

    async fn keep_winner(&self, rec: &PairRecord, winner: &SideView, note: &str) {
        let Some(gh) = self.github() else { return };
        let (owner, name) = (&self.owner, &self.name);
        let _ = gh.remove_label(owner, name, winner.pr, LABEL).await;
        super::add_progress_note(self.state, &rec.team, &winner.run_id, note).await;
        // The one ready decision: it marks the pull request ready when its
        // checks and review allow, and waits or holds with its reasons when
        // they do not. Its run's own flow decides again on every later step.
        super::resume::mark_pr_ready(self.state, &rec.team, &gh, owner, name, winner.pr).await;
    }

    async fn reason_of(&self, run_id: &str) -> String {
        let Some(item) = run_item(self.state, &self.team, run_id).await else {
            return String::new();
        };
        match item.get(common::run_ending::FIELD_ENDING) {
            Some(Av::M(m)) => m
                .get("evidence")
                .and_then(|v| v.as_s().ok())
                .cloned()
                .unwrap_or_default(),
            _ => String::new(),
        }
    }

    async fn say(&self, rec: &PairRecord, text: &str) {
        say_on_ticket(self.state, self.installation_id, rec, text).await;
    }
}

/// The pair's one comment, on the ticket's own tracker. Never bound to a
/// run, so the mute on the attempts does not apply to it.
async fn say_on_ticket(state: &WorkerState, installation_id: u64, rec: &PairRecord, text: &str) {
    use common::conversation::Say;
    let say = Say::status("two_attempts", text);
    let sent = match rec.source.as_str() {
        "jira" if !rec.ticket.is_empty() => {
            super::conversation::jira(state, &rec.team, &rec.ticket, say, "status", "Two attempts")
                .await
                .is_ok()
        }
        "github" if rec.issue > 0 => {
            let Ok(gh) = crate::clients::github::GitHubClient::new(
                &state.secrets.github_app_id,
                &state.secrets.github_private_key,
                installation_id,
                &state.http,
            ) else {
                return;
            };
            let (owner, name) = rec.repo.split_once('/').unwrap_or(("", ""));
            super::conversation::github(&gh, owner, name, rec.issue, say)
                .await
                .is_ok()
        }
        _ => false,
    };
    if sent {
        let _ = state
            .dynamo
            .update_item()
            .table_name(teams_table(state))
            .key("team_id", s(&rec.team))
            .key("sk", s(&rec.sk()))
            .update_expression("SET said = :t")
            .expression_attribute_values(":t", Av::Bool(true))
            .send()
            .await;
    } else {
        warn!(ticket = %rec.ticket, "The pair's comment was not posted");
    }
}

// ── starting a pair ─────────────────────────────────────────────────────

/// Right after triage: decides whether this ticket is tried twice and, when
/// it is, starts the second attempt and gives the first its half. Returns
/// true when `msg` now carries the first attempt's link (the caller loads
/// the run's strategy and budget again). Never fails the run.
pub async fn maybe_pair(
    state: &WorkerState,
    msg: &mut TicketMessage,
    run_id: &str,
    complexity: &str,
    continuing_pr: bool,
) -> bool {
    use common::messages::TicketSource;
    let agent = super::earned::agent_for_ticket(msg);
    if msg.attempt.is_some()
        || msg.same_run()
        || msg.resume_from.is_some()
        || continuing_pr
        || agent != AGENT_CODER
        // A voyage item gets two attempts like any ticket (spec 8: the run's
        // own retries come first); other internal runs keep one.
        || (matches!(msg.source, TicketSource::Alert) && !common::voyage_run::is_voyage_run(msg))
        || state.config.ticket_queue_url.is_empty()
        || teams_table(state).is_empty()
    {
        return false;
    }
    let work = super::earned::work_kind(complexity);
    if work != attempts::RISKY_WORK {
        return false;
    }
    let team = msg.team_id.clone();
    let repo = format!("{}/{}", msg.repo_owner, msg.repo_name);
    let Some(run) = run_item(state, &team, run_id).await else {
        return false;
    };
    // A message sent again after the pair was made: the run already is the
    // first attempt, and nothing is started twice.
    if let Some(link) = ta::link_of_item(&run) {
        msg.attempt = Some(link);
        return true;
    }
    let earned_tokens = number(&run, "earned_tokens") as u64;
    let settings = attempts::load(&state.dynamo, &state.config.settings_table_name, &team).await;
    let st = common::rewards::store::Store::new(&state.dynamo, &state.config.settings_table_name);
    let rows = st.stat_rows(&team, AGENT_CODER).await.unwrap_or_default();
    let rec = |key: &str| earned_store::record_of(&rows, AGENT_CODER, key, &repo, work);
    let (lighter, stronger) = (rec(models::LIGHTER), rec(models::STRONGER));
    let Some(lighter_model) = super::earned::lighter_model(state, &team, AGENT_CODER).await else {
        return false;
    };
    let caps = super::earned::caps_for(state, &team, AGENT_CODER, &repo, work, &rows).await;
    let key = super::one_run::ticket_key(state, msg).await;
    let mut pair = PairRecord::new(
        &team,
        &key,
        &msg.ticket_id,
        &repo,
        run_id,
        &ulid::Ulid::new().to_string(),
        0,
        &chrono::Utc::now().to_rfc3339(),
    );
    pair.source = match &msg.source {
        _ if common::voyage_run::is_voyage_run(msg) => "voyage",
        source => source.as_str(),
    }
    .to_string();
    pair.issue = msg.issue_number;
    let facts = Facts {
        settings,
        work,
        lighter: &lighter,
        stronger: &stronger,
        earned_tokens,
        caps: &caps,
    };
    let world = Live {
        state,
        team: team.clone(),
        installation_id: msg.installation_id,
        owner: msg.repo_owner.clone(),
        name: msg.repo_name.clone(),
        base_branch: msg.base_branch.clone(),
        msg: Some(&*msg),
        lighter_model,
    };
    let began = begin(&world, &facts, pair.clone()).await;
    match began {
        Began::Paired { each_tokens } => {
            msg.attempt = Some(Link::first(run_id, each_tokens, &key));
            super::add_progress_note(
                state,
                &team,
                run_id,
                &format!(
                    "A risky ticket: CoderHelm tries it twice on the lighter model, each attempt on its own branch with {each_tokens} tokens (half of the earned budget)."
                ),
            )
            .await;
            info!(run_id, second = %pair.second, each_tokens, "Two attempts started");
            true
        }
        Began::Single(why) => {
            info!(run_id, why = %why, "One attempt");
            false
        }
    }
}

/// The strategy and model of the second attempt: a prompt arm other than
/// the first attempt's, on the same lighter model.
pub async fn second_strategy(
    state: &WorkerState,
    team: &str,
    repo: &str,
) -> Option<(String, String)> {
    let model = super::earned::lighter_model(state, team, AGENT_CODER).await?;
    let st = common::rewards::store::Store::new(&state.dynamo, &state.config.settings_table_name);
    let rows = st.stat_rows(team, AGENT_CODER).await.unwrap_or_default();
    let arms: Vec<String> = common::rewards::strategies::builtin(AGENT_CODER)
        .into_iter()
        .map(|a| a.key)
        .collect();
    let refs: Vec<&str> = arms.iter().map(String::as_str).collect();
    let records: Vec<(String, Option<f64>)> = arms
        .iter()
        .map(|k| {
            (
                k.clone(),
                earned_store::record_of(&rows, AGENT_CODER, k, repo, attempts::RISKY_WORK)
                    .per_dollar(),
            )
        })
        .collect();
    let key = ta::second_arm(
        &refs,
        &records,
        common::rewards::strategies::default_key(AGENT_CODER),
    );
    Some((key, model))
}

// ── the selection pass ──────────────────────────────────────────────────

/// What one sweep did.
#[derive(Debug, Default)]
pub struct Report {
    pub open: usize,
    pub settled: usize,
}

/// Runs the selection over every team's open pairs. Called from the
/// maintenance tick; each pair is settled once.
pub async fn sweep(state: &WorkerState) -> Report {
    let mut report = Report::default();
    if teams_table(state).is_empty() {
        return report;
    }
    for team in super::learning_wait::teams(state).await {
        let Ok(out) = state
            .dynamo
            .query()
            .table_name(teams_table(state))
            .key_condition_expression("team_id = :t AND begins_with(sk, :p)")
            .filter_expression("#st = :open")
            .expression_attribute_names("#st", "state")
            .expression_attribute_values(":t", s(&team))
            .expression_attribute_values(":p", s(ta::PAIR_SK))
            .expression_attribute_values(":open", s("open"))
            .send()
            .await
        else {
            continue;
        };
        for item in out.items().iter().take(20) {
            let Some(rec) = PairRecord::from_item(item) else {
                continue;
            };
            report.open += 1;
            if settle_one(state, &rec).await {
                report.settled += 1;
            }
        }
    }
    info!(
        open = report.open,
        settled = report.settled,
        "Two attempts sweep done"
    );
    report
}

/// One open pair, read from its first run's record for the installation
/// and base branch.
async fn settle_one(state: &WorkerState, rec: &PairRecord) -> bool {
    let Some(item) = run_item(state, &rec.team, &rec.first).await else {
        return false;
    };
    let (owner, name) = rec.repo.split_once('/').unwrap_or(("", ""));
    let lighter_model = super::earned::lighter_model(state, &rec.team, AGENT_CODER)
        .await
        .unwrap_or_default();
    let world = Live {
        state,
        team: rec.team.clone(),
        installation_id: number(&item, "installation_id") as u64,
        owner: owner.to_string(),
        name: name.to_string(),
        base_branch: match text(&item, "base_branch") {
            b if b.is_empty() => "main".to_string(),
            b => b,
        },
        msg: None,
        lighter_model,
    };
    let age = chrono::DateTime::parse_from_rfc3339(&rec.started_at)
        .map(|t| chrono::Utc::now().signed_duration_since(t).num_seconds())
        .unwrap_or(0);
    !matches!(select(&world, rec, age).await, Step::Wait)
}
