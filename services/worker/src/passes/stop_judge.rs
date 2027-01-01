//! The worker's side of the stop judge (`common::stop_judge`).
//!
//! [`decide`] is the one call every costly decision makes: it puts the
//! picture to the strongest configured model at high effort, keeps the
//! decision with what it saw (`common::decision_log`) and returns the
//! [`Judged`] that the code doing the costly thing must hold:
//!
//! - writing `needs_input` on a run, and recording or posting a question for
//!   a person, happen only in functions that take a `Judged`;
//! - "changes requested" is posted only with a `Judged` that holds
//!   (`review_verdict::post`);
//! - a fix cycle beyond the first starts only with a [`CycleLicence`], and the
//!   one way to get one after the first cycle is a `Judged` that holds.
//!
//! The test at the bottom reads the worker's sources and fails when any of
//! these happens another way.

use common::decision_log::{self, Record, Subject};
use common::run_ending::EndWrite;
use common::stop_judge::{self as judge, JudgeModel, JUDGMENT_EFFORT};
pub use common::stop_judge::{Budget, Evidence, Judged, Kind, Picture, Related, Thread};
use serde_json::Value;
use std::sync::Mutex;
use tracing::{info, warn};

use crate::agent::provider::ModelProvider;
use crate::models::{TicketMessage, TokenUsage};
use crate::WorkerState;

/// Output room for one answer: the schema's fields, a question with four
/// options, and the thinking high effort spends before it.
const MAX_TOKENS: i32 = 8_000;

/// The judge's model calls, through the worker's metered client.
struct ModelJudge<'a> {
    provider: &'a ModelProvider,
    model: String,
    usage: Mutex<TokenUsage>,
}

impl JudgeModel for ModelJudge<'_> {
    async fn answer(&self, system: &str, prompt: &str, schema: &Value) -> Result<Value, String> {
        let mut usage = TokenUsage::default();
        let out = crate::agent::anthropic::converse_json(
            &self.provider.client(),
            &self.model,
            system,
            prompt,
            schema,
            true,
            JUDGMENT_EFFORT,
            MAX_TOKENS,
            &mut usage,
        )
        .await
        .map_err(|e| e.to_string());
        if let Ok(mut u) = self.usage.lock() {
            u.merge(&usage);
        }
        out
    }
}

/// Puts a costly decision to the judge, keeps it, and returns it. Never
/// fails: an unusable answer falls back inside `common::stop_judge::judge`.
#[allow(clippy::too_many_arguments)]
pub async fn decide(
    state: &WorkerState,
    provider: &ModelProvider,
    usage: &mut TokenUsage,
    team_id: &str,
    subject: &Subject,
    head_sha: &str,
    picture: Picture,
) -> Judged {
    let model = ModelJudge {
        provider,
        model: provider.judgment_model_id().to_string(),
        usage: Mutex::new(TokenUsage::default()),
    };
    let mut picture = picture;
    if picture.overturned.is_empty() {
        picture.overturned = overturned(state, team_id, &picture).await;
    }
    if picture.memories.is_empty() {
        picture.memories = repo_memories(state, team_id, subject, &picture).await;
    }
    // What the run already reaches: never asked of a person.
    if picture.connected.is_empty() {
        picture.connected = super::followups::reaches(state, team_id).await;
    }
    // AWS reads this run was refused, each with what grants it: an ask for
    // AWS access becomes one plain question with a grant button.
    if picture.aws_needs.is_empty() {
        if let Subject::Run { run_id } = subject {
            picture.aws_needs = common::aws_access::store::needs_for_run(
                &state.dynamo,
                &state.config.settings_table_name,
                team_id,
                run_id,
            )
            .await;
        }
    }
    let picture = picture.with_ids();
    // The person's machine decided to ask, with the code in front of it: the
    // rules read its question here, and no model second-guesses it.
    let judged = if provider.on_machine() {
        judge::judge(&NoModel(ON_MACHINE.into()), picture.clone()).await
    } else {
        judge::judge(&model, picture.clone()).await
    };
    if let Ok(u) = model.usage.lock() {
        usage.merge(&u);
    }
    keep(state, team_id, subject, head_sha, &picture, &judged).await;
    judged
}

/// Why no model reads a question a person's machine asks.
const ON_MACHINE: &str = "planned on the person's machine";

/// Decides by the rules alone.
struct NoModel(String);

impl JudgeModel for NoModel {
    async fn answer(&self, _: &str, _: &str, _: &Value) -> Result<Value, String> {
        Err(self.0.clone())
    }
}

/// The repository's memories that bear on the decision, as lines for the
/// judge's picture (context, never evidence: see `common::stop_judge`).
/// Best effort: empty when the repository is unknown or has none.
async fn repo_memories(
    state: &WorkerState,
    team_id: &str,
    subject: &Subject,
    picture: &Picture,
) -> Vec<String> {
    let (repo, run_ref) = match subject {
        Subject::Pr { repo, number } => (repo.clone(), format!("PR #{number}")),
        Subject::Run { run_id } => {
            let repo = state
                .dynamo
                .get_item()
                .table_name(&state.config.runs_table_name)
                .key(
                    "team_id",
                    aws_sdk_dynamodb::types::AttributeValue::S(team_id.to_string()),
                )
                .key(
                    "run_id",
                    aws_sdk_dynamodb::types::AttributeValue::S(run_id.clone()),
                )
                .projection_expression("#r")
                .expression_attribute_names("#r", "repo")
                .send()
                .await
                .ok()
                .and_then(|o| o.item()?.get("repo")?.as_s().ok().cloned())
                .unwrap_or_default();
            (repo, run_id.clone())
        }
    };
    let Some((owner, name)) = repo.split_once('/') else {
        return Vec::new();
    };
    let query = format!(
        "{}\n{}\n{}",
        picture.ticket_title,
        picture.reason,
        common::truncate_str(&picture.diff_summary, 1500)
    );
    crate::memory::recall::for_agent(
        state,
        crate::memory::recall::Agent::StopJudge,
        team_id,
        owner,
        name,
        &query,
        &run_ref,
        &picture.ticket_title,
    )
    .await
    .lines
}

/// Days of the outcome log the judge remembers.
const OVERTURNED_DAYS: i64 = 60;
/// Pages of the light decision query read for it.
const OVERTURNED_PAGES: usize = 3;

/// The team's recent decisions of this kind that people's acts showed
/// wrong, for the judge's picture: the outcome log closes the loop instead
/// of only feeding analytics. Best effort: empty on any failure.
async fn overturned(state: &WorkerState, team_id: &str, picture: &Picture) -> Vec<String> {
    let since = (chrono::Utc::now() - chrono::Duration::days(OVERTURNED_DAYS)).to_rfc3339();
    let records = decision_log::since_light(
        &state.dynamo,
        &state.config.settings_table_name,
        team_id,
        &since,
        OVERTURNED_PAGES,
    )
    .await;
    let lines = decision_log::overturned_lines(&records, picture.kind().as_str(), &picture.step);
    if !lines.is_empty() {
        info!(team_id, step = %picture.step, overturned = lines.len(), "Stop judge given the decisions people overturned");
    }
    lines
}

/// Records a judged decision (best effort).
async fn keep(
    state: &WorkerState,
    team_id: &str,
    subject: &Subject,
    head_sha: &str,
    picture: &Picture,
    judged: &Judged,
) {
    let rec = Record::new(subject, judged, picture, head_sha);
    // The one report of a judge that failed: CoderHelm's own problem, with
    // what failed. The words a person reads say only that it failed
    // (`common::stop_judge::JUDGE_FAILED`), and the step's verdict was not
    // weakened for it (`common::stop_judge::fallback`).
    if let judge::Source::Fallback(why) = judged.source() {
        warn!(
            team_id,
            step = judged.step(),
            kind = judged.kind().as_str(),
            verdict = judged.verdict().as_str(),
            why = %why,
            "CoderHelm's stop judge failed; the step's own decision stands"
        );
    }
    info!(
        team_id,
        kind = judged.kind().as_str(),
        step = judged.step(),
        verdict = judged.verdict().as_str(),
        "stop_judge_decision"
    );
    decision_log::record(
        &state.dynamo,
        &state.config.settings_table_name,
        team_id,
        &rec,
    )
    .await;
}

/// A decision that is settled before judgment because going on is
/// impossible (the repository isn't connected, the run's ceiling is spent):
/// still recorded, no model call.
pub async fn cannot_proceed(
    state: &WorkerState,
    team_id: &str,
    subject: &Subject,
    kind: Kind,
    step: &str,
    why: &str,
) -> Judged {
    struct NoModel;
    impl JudgeModel for NoModel {
        async fn answer(&self, _: &str, _: &str, _: &Value) -> Result<Value, String> {
            Err("not called".into())
        }
    }
    let mut picture = Picture::new(kind, step, why);
    picture.cannot_proceed = why.to_string();
    let picture = picture.with_ids();
    let judged = judge::judge(&NoModel, picture.clone()).await;
    keep(state, team_id, subject, "", &picture, &judged).await;
    judged
}

/// [`decide`] for a step that holds no provider: the team's own, loaded
/// here. A team with no model configured gets the fallback (proceed for
/// reversible work), never a question.
pub async fn decide_for_team(
    state: &WorkerState,
    usage: &mut TokenUsage,
    team_id: &str,
    subject: &Subject,
    head_sha: &str,
    picture: Picture,
) -> Judged {
    match ModelProvider::load_for_team(&state.dynamo, &state.config.settings_table_name, team_id)
        .await
    {
        Ok(provider) => decide(state, &provider, usage, team_id, subject, head_sha, picture).await,
        Err(e) => {
            let picture = picture.with_ids();
            let judged = judge::judge(&NoModel(e.to_string()), picture.clone()).await;
            keep(state, team_id, subject, head_sha, &picture, &judged).await;
            judged
        }
    }
}

/// A picture for a question a step would ask: the ticket, the questions as
/// the proposal (what was tried, the options), and what each cites as
/// evidence (unchecked: a question's citations are why it asks, not proof).
pub fn ask_picture(
    step: &str,
    reason: &str,
    msg: &TicketMessage,
    questions: &[common::run_questions::Question],
) -> Picture {
    let mut p = ticket_picture(Kind::Ask, step, reason, msg);
    p.question = Some(common::stop_judge::ProposedQuestion {
        question: questions
            .iter()
            .map(|q| q.question.trim().to_string())
            .collect::<Vec<_>>()
            .join(" / "),
        tried: questions.iter().flat_map(|q| q.checked.clone()).collect(),
        options: questions
            .iter()
            .flat_map(|q| q.suggestions.clone())
            .collect(),
    });
    for q in questions {
        for e in q.evidence.iter().chain(q.written_at.iter()) {
            p.evidence.push(Evidence {
                source: "the question's citation".into(),
                finding: q.question.clone(),
                location: e.clone(),
                checked: false,
                ..Default::default()
            });
        }
        if !q.changes.trim().is_empty() {
            p.evidence.push(Evidence {
                source: "how the fix differs by answer".into(),
                finding: q.changes.clone(),
                ..Default::default()
            });
        }
    }
    p.related = msg
        .answers
        .iter()
        .map(|a| Related {
            ticket: "earlier answer".into(),
            summary: format!("{} -> {}", a.question, a.answer),
            ..Default::default()
        })
        .collect();
    p
}

/// A step of run `run_id` other than the plan (a fix round) that changed
/// nothing and was refused AWS reads since `since_ms`: when its work needs
/// them ([`needs_aws_reads`]), the run is marked as needing a person and its
/// notes say which read to grant and where. The round's own end is written
/// over the mark and the grant isn't kept on the run, so granting the read
/// starts nothing by itself. A read it didn't need is one line in the
/// run's notes too. `true` when the round needs the read.
#[allow(clippy::too_many_arguments)]
pub async fn hold_for_aws_access(
    state: &WorkerState,
    provider: &ModelProvider,
    usage: &mut TokenUsage,
    team_id: &str,
    run_id: &str,
    step: &str,
    since_ms: i64,
    url: &str,
    work: &Work<'_>,
) -> bool {
    if run_id.is_empty() {
        return false;
    }
    let needs = common::aws_access::store::needs_since(
        &state.dynamo,
        &state.config.settings_table_name,
        team_id,
        run_id,
        since_ms,
    )
    .await;
    let Some(picture) = aws_ask_picture(step, &needs) else {
        return false;
    };
    // A step that changed nothing has shown no way on without the read: when
    // the decision can't be read, it asks.
    let asked = aws_reads_picture(work, &needs);
    if !needs_aws_reads(state, provider, usage, team_id, run_id, asked, true).await {
        let note = aws_reads_note(
            work.what,
            &needs,
            common::public_urls::app_url(&state.config.stage),
        );
        super::add_progress_note(state, team_id, run_id, &note).await;
        return false;
    }
    let judged = decide(
        state,
        provider,
        usage,
        team_id,
        &run_subject(run_id),
        "",
        picture,
    )
    .await;
    let Some(why) = common::handback::HandBack::of_judged(&judged) else {
        return false;
    };
    let questions = questions_for(&judged, &[]);
    let wait = wait_for(&judged, &questions, None, url);
    use common::run_wait::NeedsInput;
    let wrote = state
        .dynamo
        .update_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", attr(team_id))
        .key("run_id", attr(run_id))
        .update_expression("SET #s = :s, status_run_id = :sri, waiting_on = :wo, updated_at = :t")
        .condition_expression("#s = :running")
        .expression_attribute_names("#s", "status")
        .expression_attribute_values(":running", attr("running"))
        .expression_attribute_values(":t", attr(&chrono::Utc::now().to_rfc3339()))
        .needs_input(run_id, &wait, &why)
        .send()
        .await
        .is_ok();
    if wrote {
        info!(run_id, step, "The step needs an AWS read it was refused");
        let note = aws_reads_wanted(
            work.what,
            &needs,
            common::public_urls::app_url(&state.config.stage),
        );
        super::add_progress_note(state, team_id, run_id, &note).await;
        super::webhooks::emit_run(state, team_id, run_id, "needs_input").await;
    }
    wrote
}

/// The step name of the decision whether a plan needs the AWS reads it was
/// refused.
pub const AWS_READS: &str = "aws_reads";

/// The same for a fix round that changed nothing.
pub const AWS_READS_ROUND: &str = "aws_reads_round";

/// `text` in at most `max` bytes, saying so when some of it is left out: a
/// judge that doesn't know reads a cut plan as an unfinished one.
pub fn cut(text: &str, max: usize) -> String {
    let text = text.trim();
    let shown = common::truncate_str(text, max);
    match text[shown.len()..].chars().count() {
        0 => shown.to_string(),
        more => format!("{shown}\n(cut here to fit: {more} more characters are written)"),
    }
}

/// What the judge decides about work that was refused AWS reads.
const AWS_READS_QUESTION: &str = "Can this work be finished as it is written here without the AWS \
reads it was refused? Decide only that, from the work itself. Proceed when it can: the change and \
its cause are settled by what was read, and the refused read would only have confirmed them or \
added detail. Ask for access only when the right change can't be known without the read: the work \
guesses at what it would have shown, or leaves the change open until somebody reads it. When you \
proceed, `assumption` says in one sentence what the work rests on instead: it can stand in a \
public pull request, so it names no account number and no AWS resource.";

/// Work that was refused AWS reads, as the judge reads it.
pub struct Work<'a> {
    /// The decision's step: [`AWS_READS`], [`AWS_READS_ROUND`].
    pub step: &'a str,
    /// `plan`, `fix round`.
    pub what: &'a str,
    pub title: &'a str,
    pub body: &'a str,
    /// The plan as written, or what the step did and said.
    pub written: &'a str,
}

/// Pure: the decision whether `work` needs the AWS reads in `needs`.
pub fn aws_reads_picture(work: &Work<'_>, needs: &[common::aws_access::Need]) -> Picture {
    use common::aws_access::{and_list, Grant};
    let grants = Grant::by_account(needs);
    let mut labels: Vec<String> = Vec::new();
    for l in grants.iter().flat_map(Grant::labels) {
        if !labels.contains(&l) {
            labels.push(l);
        }
    }
    let mut p = Picture::new(
        Kind::Ask,
        work.step,
        &format!(
            "The {} was made without reading {}, which AWS refused to CoderHelm's role",
            work.what,
            and_list(&labels)
        ),
    );
    p.ticket_title = work.title.to_string();
    p.ticket_body = work.body.to_string();
    p.acceptance = acceptance(work.body);
    p.plan = work.written.to_string();
    p.question = Some(judge::ProposedQuestion {
        question: AWS_READS_QUESTION.to_string(),
        tried: Vec::new(),
        options: Vec::new(),
    });
    p.evidence = grants
        .iter()
        .flat_map(|g| {
            g.refused()
                .into_iter()
                .map(|r| format!("{r} in account {}", g.account))
        })
        .map(|finding| Evidence {
            source: "AWS".into(),
            finding,
            checked: true,
            ..Default::default()
        })
        .collect();
    p.aws_needs = needs.to_vec();
    p
}

/// Pure: what the judge decided about [`aws_reads_picture`]: the work needs
/// the reads, or it doesn't. Any ask or hold is a "don't go on", whatever it
/// asks about and also when it broke a rule of its form. `None` when the
/// model gave no decision at all.
pub fn aws_reads_needed(judged: &Judged) -> Option<bool> {
    use judge::{Source, Verdict};
    let stops = |r: &Value| matches!(r["verdict"].as_str(), Some("ask" | "hold"));
    // With no answer that kept the rules, each one counts; else the last.
    let said = match judged.source() {
        Source::Fallback(_) => judged.replies().iter().any(stops),
        _ => judged.replies().last().is_some_and(stops),
    };
    if said {
        return Some(true);
    }
    match (judged.verdict(), judged.source()) {
        (_, Source::Fallback(_)) => None,
        (Verdict::Proceed { .. }, _) => Some(false),
        (Verdict::Ask(_) | Verdict::Hold(_), _) => Some(true),
    }
}

/// Whether work goes no further without the AWS reads it was refused.
/// `unread`: the answer when the judge gave none.
pub async fn needs_aws_reads(
    state: &WorkerState,
    provider: &ModelProvider,
    usage: &mut TokenUsage,
    team_id: &str,
    run_id: &str,
    picture: Picture,
    unread: bool,
) -> bool {
    let judged = decide(
        state,
        provider,
        usage,
        team_id,
        &run_subject(run_id),
        "",
        picture,
    )
    .await;
    aws_reads_needed(&judged).unwrap_or(unread)
}

/// The refused reads by account, and where each is granted.
fn refused_and_links(needs: &[common::aws_access::Need], app: &str) -> (String, String) {
    use common::aws_access::{and_list, Grant};
    let grants = Grant::by_account(needs);
    let refused: Vec<String> = grants
        .iter()
        .map(|g| format!("{} in account {}", and_list(&g.labels()), g.account))
        .collect();
    let links: Vec<String> = grants
        .iter()
        .map(|g| format!("{}{}", app.trim_end_matches('/'), g.path()))
        .collect();
    (and_list(&refused), and_list(&links))
}

/// Pure: the run's one line about AWS reads its work went on without, with
/// where they are granted.
pub fn aws_reads_note(what: &str, needs: &[common::aws_access::Need], app: &str) -> String {
    let (refused, links) = refused_and_links(needs, app);
    format!(
        "AWS refused CoderHelm's role a read of {refused}. The {what} goes on without it; the \
         read can be granted for later runs at {links}"
    )
}

/// Pure: the run's one line about AWS reads its work can't be done without.
pub fn aws_reads_wanted(what: &str, needs: &[common::aws_access::Need], app: &str) -> String {
    let (refused, links) = refused_and_links(needs, app);
    format!(
        "The {what} needs a read AWS refused CoderHelm's role: {refused}. Grant it at {links}, \
         then comment on the pull request to start the {what} again"
    )
}

/// Pure: what the pull request says about AWS reads the plan was built
/// without: which, and what the plan rests on instead. A pull request can
/// be public, so account numbers and resource names are taken out, and the
/// judge's sentence with them when they can't be told apart.
pub fn aws_reads_item(r: &Record) -> String {
    let needs = serde_json::from_str::<Picture>(&r.picture).map(|p| p.aws_needs);
    let rests_on = match &needs {
        Ok(n) if !r.source.starts_with("fallback:") => {
            common::aws_access::without_names(r.detail.trim().trim_end_matches('.'), n)
        }
        _ => "The plan rests on what was read".to_string(),
    };
    format!(
        "{}. {rests_on}. The read can be granted under Settings, Integrations, AWS; this change \
         doesn't wait for it.",
        r.reason.trim().trim_end_matches('.')
    )
}

/// Pure: the ask a step proposes for the AWS reads it was refused, in the
/// grant's own words; `None` when nothing was refused.
pub fn aws_ask_picture(step: &str, needs: &[common::aws_access::Need]) -> Option<Picture> {
    let g = common::aws_access::Grant::of(needs)?;
    let mut p = Picture::new(
        judge::Kind::Ask,
        step,
        &format!("the {step} step was refused AWS reads it needs"),
    );
    p.question = Some(judge::ProposedQuestion {
        question: g.question(),
        tried: g.refused(),
        options: Vec::new(),
    });
    p.aws_needs = needs.to_vec();
    Some(p)
}

fn attr(v: &str) -> aws_sdk_dynamodb::types::AttributeValue {
    aws_sdk_dynamodb::types::AttributeValue::S(v.to_string())
}

/// The questions to post for a judged ask: the judge's own (with options,
/// a default and a deadline), else what the step proposed.
pub fn questions_for(
    judged: &Judged,
    proposed: &[common::run_questions::Question],
) -> Vec<common::run_questions::Question> {
    match judged.run_question() {
        Some(q) => vec![q],
        None => proposed.to_vec(),
    }
}

/// The text a judged stop posts: the judge's question (what was tried, the
/// options, the default and when it is taken), or the named blocker.
pub fn stop_text(judged: &Judged, fallback: &str) -> String {
    if let Some(md) = judged.question_markdown() {
        return md;
    }
    match judged.hold_words() {
        Some(h) => format!("**Blocked:** {h}"),
        None => fallback.to_string(),
    }
}

/// Answers that record a judged assumption for each proposed question, so a
/// re-plan reads them like a person's answers.
pub fn assumed_answers(
    judged: &Judged,
    questions: &[common::run_questions::Question],
) -> Vec<common::run_questions::Answer> {
    let Some(a) = judged.assumption() else {
        return Vec::new();
    };
    let now = chrono::Utc::now().to_rfc3339();
    let qs: Vec<common::run_questions::Question> = if questions.is_empty() {
        vec![common::run_questions::Question {
            id: "q1".into(),
            question: "What should the run assume?".into(),
            ..Default::default()
        }]
    } else {
        questions.to_vec()
    };
    qs.iter()
        .map(|q| common::run_questions::Answer {
            question_id: q.id.clone(),
            question: q.question.clone(),
            answer: format!("Not asked; assumed: {}", a.trim()),
            author: "CoderHelm (stop judge)".into(),
            answered_at: now.clone(),
            decision: String::new(),
        })
        .collect()
}

/// Keeps a judged question's default and deadline on the run, so the
/// stuck-run sweep can take the default once the deadline passes on
/// reversible work (`lambda/stuck-run-cleanup`).
pub async fn keep_ask_deadline(state: &WorkerState, team_id: &str, run_id: &str, judged: &Judged) {
    // Access has no default to take: nothing for the sweep to answer.
    let Some(q) = judged.question().filter(|q| q.has_default()) else {
        return;
    };
    let due = chrono::Utc::now() + chrono::Duration::hours(i64::from(q.deadline_hours));
    if let Err(e) = state
        .dynamo
        .update_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", super::attr_s(team_id))
        .key("run_id", super::attr_s(run_id))
        .update_expression("SET ask_default = :d, ask_deadline = :t, ask_question = :q")
        .condition_expression("attribute_exists(run_id)")
        .expression_attribute_values(":d", super::attr_s(&q.default))
        .expression_attribute_values(":t", super::attr_s(&due.to_rfc3339()))
        .expression_attribute_values(":q", super::attr_s(&q.question))
        .send()
        .await
    {
        warn!(run_id, error = %e, "Could not keep the question's default and deadline");
    }
}

/// The assumptions the judge proceeded on in this run, as Open items for
/// the pull request description: each one a person can correct.
pub async fn assumptions(
    state: &WorkerState,
    team_id: &str,
    run_id: &str,
) -> Vec<super::proof::Finding> {
    let records = decision_log::for_subject(
        &state.dynamo,
        &state.config.settings_table_name,
        team_id,
        &run_subject(run_id),
    )
    .await;
    assumption_items(&records)
}

/// Items from decision records, for the settle stage's gate
/// (`common::person_gate`): one per decision, in its newest wording. A
/// proceed the judge made on its reading is a decision CoderHelm made: the
/// gate keeps it as a note, settled by what the judge cited or decided,
/// and lets it reach a person only for a listed reason. Never an
/// instruction to edit or delete CoderHelm's own text.
pub fn assumption_items(records: &[Record]) -> Vec<super::proof::Finding> {
    let mut out: Vec<super::proof::Finding> = Vec::new();
    for r in records.iter().filter(|r| r.verdict == "proceed") {
        // A round that changed nothing has nothing to tell a reviewer.
        if r.step == AWS_READS_ROUND {
            continue;
        }
        let detail = if r.step == AWS_READS {
            aws_reads_item(r)
        } else {
            r.detail.clone()
        };
        let detail = detail.split_whitespace().collect::<Vec<_>>().join(" ");
        if detail.is_empty() {
            continue;
        }
        let f = super::proof::Finding {
            point: super::proof::JUDGE_ASSUMPTION.to_string(),
            topic: r.step.replace('_', " "),
            detail,
            ..Default::default()
        };
        let ask = super::settle::ask_of(&f);
        match out
            .iter()
            .position(|k| common::person_gate::same_decision(&super::settle::ask_of(k), &ask))
        {
            Some(i) => out[i] = f,
            None => out.push(f),
        }
    }
    out
}

/// What a waiting run shows for a judged stop: the questions to answer, or
/// the named blocker as the action.
pub fn wait_for(
    judged: &Judged,
    questions: &[common::run_questions::Question],
    where_asked: Option<&str>,
    url: &str,
) -> common::run_wait::WaitingOn {
    let fallback = common::run_wait::WaitingOn::fixed(
        "Unblock the run",
        &judged
            .hold_words()
            .unwrap_or_else(|| "the stop judge named what is needed".into()),
        url,
    );
    if judged.hold().is_some() {
        return fallback;
    }
    common::run_wait::WaitingOn::answer_or(questions, where_asked, fallback)
}

/// A picture for handing a run to a person: the ticket, the reason, and
/// what the checks left open as evidence (a check that didn't pass is
/// checked evidence; the rest is what remains unproven).
pub fn handoff_picture(
    msg: &TicketMessage,
    step: &str,
    reason: &str,
    open: &[super::proof::Finding],
) -> Picture {
    let mut p = ticket_picture(Kind::Handoff, step, reason, msg);
    p.evidence = open
        .iter()
        .map(|f| Evidence {
            source: format!("check ({})", f.point),
            finding: f.detail.clone(),
            location: f.check.clone(),
            checked: f.point == "check_blocked" || f.point == "rule_failing",
            ..Default::default()
        })
        .collect();
    p
}

/// The ticket of a waiting run, started again with `answers` (the default
/// once a question's deadline passed): the same message a person's Retry
/// builds from the run record.
pub fn restart_message(
    item: &std::collections::HashMap<String, aws_sdk_dynamodb::types::AttributeValue>,
    answers: Vec<common::run_questions::Answer>,
) -> Option<TicketMessage> {
    let s = |k: &str| {
        item.get(k)
            .and_then(|v| v.as_s().ok())
            .cloned()
            .unwrap_or_default()
    };
    let n = |k: &str| {
        item.get(k)
            .and_then(|v| v.as_n().ok())
            .and_then(|v| v.parse::<u64>().ok())
            .unwrap_or(0)
    };
    let (owner, name) = s("repo")
        .split_once('/')
        .map(|(a, b)| (a.to_string(), b.to_string()))?;
    let source = crate::models::TicketSource::parse(s("ticket_source").as_str());
    let carries_body = !matches!(source, crate::models::TicketSource::Github);
    let (repo_owner, repo_name) = if matches!(source, crate::models::TicketSource::Jira) {
        (String::new(), String::new())
    } else {
        (owner, name)
    };
    Some(TicketMessage {
        team_id: s("team_id"),
        installation_id: n("installation_id"),
        source,
        ticket_id: s("ticket_id"),
        title: s("title"),
        body: if carries_body {
            s("ticket_body")
        } else {
            String::new()
        },
        repo_owner,
        repo_name,
        issue_number: n("issue_number"),
        sender: "coderhelm".into(),
        requester: Some(common::requester::Requester::coderhelm("deadline")),
        answers,
        new_run_id: Some(ulid::Ulid::new().to_string()),
        voyage_item: common::voyage_run::voyage_item_of(item),
        ..Default::default()
    })
    .map(|mut m| {
        // The waiting run's route, for when the tracker can't be read
        // (`local_runs::assignee::settle` asks it first).
        common::local_runs::route::carry_route(&mut m, s);
        m
    })
}

/// A judged question's deadline passed with no answer (the stuck-run sweep
/// claimed it): reversible work goes ahead with the recommended default.
/// The waiting run is marked started again, and its ticket is queued with
/// the default as the answer.
pub async fn take_default(state: &WorkerState, team_id: &str, run_id: &str) {
    let Ok(out) = state
        .dynamo
        .get_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", super::attr_s(team_id))
        .key("run_id", super::attr_s(run_id))
        .send()
        .await
    else {
        return;
    };
    let Some(item) = out.item else {
        return;
    };
    let text = |k: &str| {
        item.get(k)
            .and_then(|v| v.as_s().ok())
            .cloned()
            .unwrap_or_default()
    };
    if text("status") != common::run_status::NEEDS_INPUT || text("ask_default").trim().is_empty() {
        return;
    }
    // Its person took it over instead of answering.
    if text("local_state") == "taken_over" {
        return;
    }
    let answer = common::run_questions::Answer {
        question_id: "q1".into(),
        question: text("ask_question"),
        answer: text("ask_default"),
        author: "CoderHelm (no answer by the deadline; the recommended option)".into(),
        answered_at: chrono::Utc::now().to_rfc3339(),
        decision: String::new(),
    };
    let Some(mut ticket) = restart_message(&item, vec![answer]) else {
        warn!(
            run_id,
            "Deadline passed but the run's ticket couldn't be rebuilt"
        );
        return;
    };
    ticket.team_id = team_id.to_string();
    let new_run = ticket.new_run_id.clone().unwrap_or_default();
    // Only while it still waits: an answer that arrived first wins.
    let claimed = state
        .dynamo
        .update_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", super::attr_s(team_id))
        .key("run_id", super::attr_s(run_id))
        .update_expression("SET #s = :r, status_run_id = :sri, retried_as = :n, updated_at = :t")
        .condition_expression(format!(
            "#s = :ni AND {}",
            common::local_runs::store::NOT_TAKEN
        ))
        .expression_attribute_values(":taken", super::attr_s(common::local_runs::store::TAKEN))
        .expression_attribute_names("#s", "status")
        .run_status(
            ":r",
            &common::run_ending::gate(run_id, &common::run_ending::superseded(&new_run)),
        )
        .expression_attribute_values(":n", super::attr_s(&new_run))
        .expression_attribute_values(":t", super::attr_s(&chrono::Utc::now().to_rfc3339()))
        // A condition, not a write: only while it still waits.
        .expression_attribute_values(
            ":ni",
            aws_sdk_dynamodb::types::AttributeValue::S(common::run_status::NEEDS_INPUT.into()),
        )
        .send()
        .await
        .is_ok();
    if !claimed {
        return;
    }
    let Ok(body) = serde_json::to_string(&crate::models::WorkerMessage::Ticket(ticket)) else {
        return;
    };
    match state
        .sqs
        .send_message()
        .queue_url(&state.config.ticket_queue_url)
        .message_body(body)
        .send()
        .await
    {
        Ok(_) => {
            super::add_progress_note(
                state,
                team_id,
                run_id,
                &format!(
                    "No answer by the deadline: going ahead with the recommended option ({}) in run {new_run}",
                    text("ask_default")
                ),
            )
            .await
        }
        Err(e) => warn!(run_id, error = %e, "Could not queue the ticket with the default answer"),
    }
}

/// The run a ticket message belongs to, as a decision subject.
pub fn run_subject(run_id: &str) -> Subject {
    Subject::Run {
        run_id: run_id.to_string(),
    }
}

/// A pull request, as a decision subject.
pub fn pr_subject(owner: &str, name: &str, number: u64) -> Subject {
    Subject::Pr {
        repo: format!("{owner}/{name}"),
        number,
    }
}

/// The ticket's part of a picture: title, body, and the acceptance criteria
/// the body lists (lines under an "Acceptance" heading, or checkbox lines).
pub fn ticket_picture(kind: Kind, step: &str, reason: &str, msg: &TicketMessage) -> Picture {
    let mut p = Picture::new(kind, step, reason);
    p.ticket_title = msg.title.clone();
    p.ticket_body = msg.body.clone();
    p.acceptance = acceptance(&msg.body);
    p
}

/// Acceptance criteria a ticket body lists (`common::jira_text::acceptance`).
pub use common::jira_text::acceptance;

/// Leave to start a fix cycle. The first cycle of a check needs none; any
/// later one only from a judged hold (the judge named the blocker worth one
/// more cycle).
#[derive(Debug)]
pub struct CycleLicence {
    _sealed: (),
}

impl CycleLicence {
    /// The first cycle of a check.
    pub fn first(rounds_done: u32) -> Option<Self> {
        (rounds_done == 0).then_some(Self { _sealed: () })
    }

    /// A later cycle, when the judge held on a named blocker.
    pub fn judged(j: &Judged) -> Option<Self> {
        (j.kind() == Kind::ExtraCycle && j.hold().is_some()).then_some(Self { _sealed: () })
    }

    /// For a test that drives a ledger directly.
    #[cfg(test)]
    pub fn for_test() -> Self {
        Self { _sealed: () }
    }
}

/// Plays back recorded answers, in order (the replay suite and tests).
/// [`next_cycle`] for a check that holds no provider: the licence for its
/// next fix cycle, or `None` to deliver what exists with what is still open
/// listed (the judge's assumption joins the Open items).
#[allow(clippy::too_many_arguments)]
pub async fn cycle_licence(
    state: &WorkerState,
    msg: &TicketMessage,
    run_id: &str,
    step: &str,
    rounds_done: u32,
    max_rounds: u32,
    open: &[Evidence],
) -> Option<CycleLicence> {
    if let Some(l) = CycleLicence::first(rounds_done) {
        return Some(l);
    }
    let mut p = ticket_picture(
        Kind::ExtraCycle,
        step,
        &format!(
            "the {} check still reports {} open item(s) after {rounds_done} fix cycle(s)",
            step.replace('_', " "),
            open.len()
        ),
        msg,
    );
    p.evidence = open.to_vec();
    p.budget = Budget {
        cycles: rounds_done,
        cycle_cap: max_rounds,
        ..Default::default()
    };
    let mut usage = TokenUsage::default();
    let j = decide_for_team(state, &mut usage, &msg.team_id, &run_subject(run_id), "", p).await;
    CycleLicence::judged(&j)
}

/// A check's open items as evidence: what the check ran found, so checked.
pub fn evidence_lines(source: &str, items: &[String]) -> Vec<Evidence> {
    items
        .iter()
        .map(|i| Evidence {
            source: source.to_string(),
            finding: i.clone(),
            checked: true,
            ..Default::default()
        })
        .collect()
}

#[cfg(test)]
pub struct Recorded(pub Mutex<Vec<Result<Value, String>>>);

#[cfg(test)]
impl Recorded {
    pub fn new(answers: Vec<Value>) -> Self {
        Self(Mutex::new(answers.into_iter().rev().map(Ok).collect()))
    }
}

#[cfg(test)]
impl JudgeModel for Recorded {
    async fn answer(&self, _: &str, _: &str, _: &Value) -> Result<Value, String> {
        self.0
            .lock()
            .unwrap()
            .pop()
            .unwrap_or_else(|| Err("no recorded answer left".into()))
    }
}

/// A judged decision from recorded answers, for tests.
#[cfg(test)]
pub fn judged_from(picture: Picture, answers: Vec<Value>) -> Judged {
    let model = Recorded::new(answers);
    tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap()
        .block_on(judge::judge(&model, picture))
}

/// A hold on evidence E1 for `kind`, for tests.
#[cfg(test)]
pub fn test_hold(kind: Kind) -> Judged {
    let mut p = Picture::new(kind, "test", "a checked problem");
    p.evidence = vec![Evidence {
        source: "ci".into(),
        finding: "tests fail".into(),
        location: "src/a.rs:1".into(),
        checked: true,
        ..Default::default()
    }];
    judged_from(
        p,
        vec![
            serde_json::json!({"verdict":"hold","assumption":"","question":"","person_only":"",
            "tried":[],"options":[],"default":"","deadline_hours":0,"blocker":"tests fail",
            "evidence":["E1"],"category":"correctness","location":"src/a.rs:1"}),
        ],
    )
}

/// A run over its token ceiling waits on a person, named. This is the one
/// hand-off decided by code, not by the judge (a ceiling is a count, and a
/// judge call is itself a model call), so it lives here with the others;
/// nothing wakes it by itself (a comment, CI, the pull request's
/// watch or the self-heal sweep). Only the person's Retry starts it again.
pub(crate) async fn hand_to_person_at_ceiling(
    state: &WorkerState,
    team_id: &str,
    run_id: &str,
    reason: &str,
    judged: &Judged,
) {
    // The decision is a rule's (`cannot_proceed`, no model call): the reason
    // it holds is what the run page says.
    let held = judged.hold_words();
    let reason: &str = held.as_deref().unwrap_or(reason);
    use super::attr_s;
    use common::run_status::EndedValues;
    use common::run_wait::NeedsInput;
    let hand_back = super::supervisor::HandBack::of(super::supervisor::HumanOnly::PersonAction);
    let now = chrono::Utc::now().to_rfc3339();
    let (number, url) = super::run_guard::run_pr(state, team_id, run_id).await;
    let wait = super::stop_pr::review_wait(number, &url, reason);
    match state
        .dynamo
        .update_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", attr_s(team_id))
        .key("run_id", attr_s(run_id))
        .update_expression(
            "SET #s = :s, status_run_id = :sri, waiting_on = :wo, error_message = :em, \
             updated_at = :t, current_pass = :cp",
        )
        .condition_expression(common::run_status::not_ended("#s"))
        .ended_values()
        .expression_attribute_names("#s", "status")
        .needs_input(run_id, &wait, &hand_back)
        .expression_attribute_values(":em", attr_s(reason))
        .expression_attribute_values(":t", attr_s(&now))
        .expression_attribute_values(":cp", attr_s("done"))
        .send()
        .await
    {
        Ok(_) => {
            if super::run_guard::claim_notification(state, team_id, run_id).await {
                super::webhooks::emit_run(state, team_id, run_id, common::run_status::NEEDS_INPUT)
                    .await;
            }
        }
        // Already ended (a person's, or an earlier stop): nothing to add.
        Err(e) if common::run_fail::is_condition_failed(&e) => {}
        Err(e) => warn!(run_id, error = %e, "Run ceiling: could not hand the run to a person"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A fix round (or any step past the plan) that was refused an AWS read
    /// asks for it in the grant's own words: settled by rule as the grant,
    /// with no model call, and handed back as AWS access.
    #[tokio::test]
    async fn a_fix_rounds_refused_aws_read_is_the_grant_by_rule() {
        assert!(aws_ask_picture("feedback", &[]).is_none());
        let needs =
            vec![common::aws_access::need_for("123456789012", "ce:GetCostAndUsage", "").unwrap()];
        for step in ["feedback", "implement", "review"] {
            let p = aws_ask_picture(step, &needs).unwrap();
            let j = judge::judge(&Recorded::new(vec![]), p).await;
            let q = j.question().expect(step);
            assert!(q.aws_grant.is_some(), "{step}");
            assert!(
                q.question.contains("Cost Explorer in account 123456789012"),
                "{step}"
            );
            assert!(
                common::handback::HandBack::of_judged(&j).is_some(),
                "{step}"
            );
        }
    }

    fn refused(action: &str) -> Vec<common::aws_access::Need> {
        vec![common::aws_access::need_for("123456789012", action, "").unwrap()]
    }

    fn a_round<'a>(written: &'a str) -> Work<'a> {
        Work {
            step: AWS_READS_ROUND,
            what: "fix round",
            title: "Show the gift note",
            body: "The note shows in the cart.",
            written,
        }
    }

    fn answer(verdict: &str, person_only: &str, evidence: &[&str]) -> Value {
        serde_json::json!({"verdict": verdict, "assumption": "the code read settles it",
            "question": "Can someone allow the read this rests on?",
            "person_only": person_only, "tried": ["made the read: refused"],
            "options": ["Allow it", "Skip it"], "default": "Allow it", "deadline_hours": 4,
            "blocker": "", "evidence": evidence, "category": "", "location": ""})
    }

    async fn judged(answers: Vec<Value>, needs: &[common::aws_access::Need]) -> Judged {
        let p = aws_reads_picture(&a_round("Nothing changed."), needs);
        judge::judge(&Recorded::new(answers), p).await
    }

    /// The decision is the judge's, never a rule's or a word's: the same
    /// refused read is needed or not by what the judge says of the work. Any
    /// ask or hold is a "don't go on", also one about something else and one
    /// that broke the rules twice; only no decision at all is unread.
    #[tokio::test]
    async fn the_judge_says_whether_the_work_needs_a_refused_read() {
        // One read a scope grants, one only an added statement does.
        for action in ["apigateway:GET", "sqs:ListQueues"] {
            let needs = refused(action);
            let no = judged(vec![answer("proceed", "", &[])], &needs).await;
            assert_eq!(aws_reads_needed(&no), Some(false));
            let mut ask = answer("ask", "access", &[]);
            ask["question"] = format!("Can someone allow {action} for CoderHelm?").into();
            let yes = judged(vec![ask], &needs).await;
            assert_eq!(aws_reads_needed(&yes), Some(true), "{:?}", yes.source());
            let other = judged(vec![answer("ask", "product_choice", &[])], &needs).await;
            assert_eq!(aws_reads_needed(&other), Some(true));
            let readings = judged(vec![answer("ask", "divergent_readings", &[])], &needs).await;
            assert_eq!(aws_reads_needed(&readings), Some(true));
            let mut hold = answer("hold", "", &["E1"]);
            hold["blocker"] = "nobody knows yet what the total is made of".into();
            let hold = judged(vec![hold], &needs).await;
            assert!(hold.hold().is_some(), "{:?}", hold.source());
            assert_eq!(aws_reads_needed(&hold), Some(true));
            let mut broken = answer("ask", "product_choice", &[]);
            broken["options"] = serde_json::json!([]);
            let broken = judged(vec![broken.clone(), broken], &needs).await;
            assert!(matches!(broken.source(), judge::Source::Fallback(_)));
            assert_eq!(aws_reads_needed(&broken), Some(true));
            let mut empty = answer("proceed", "", &[]);
            empty["assumption"] = "".into();
            let mut first = answer("ask", "product_choice", &[]);
            first["options"] = serde_json::json!([]);
            let first = judged(vec![first, empty.clone()], &needs).await;
            assert!(matches!(first.source(), judge::Source::Fallback(_)));
            assert_eq!(
                aws_reads_needed(&first),
                Some(true),
                "the first answer asked"
            );
            let none = judged(vec![empty.clone(), empty], &needs).await;
            assert_eq!(aws_reads_needed(&none), None);
            assert_eq!(aws_reads_needed(&judged(vec![], &needs).await), None);
        }
    }

    /// The pull request says which read a plan was built without, always, as
    /// a note and never as a person's item. It can be public: no account
    /// number and no resource name reaches it, the judge's own words
    /// included. A fix round that changed nothing tells it nothing.
    #[tokio::test]
    async fn the_pull_request_names_the_read_and_nothing_private() {
        let arn = "arn:aws:s3:::fernway-orders-export/2026/totals.csv";
        let needs = vec![common::aws_access::Need {
            account: "123456789012".into(),
            action: "s3:ListBucket".into(),
            resource: arn.into(),
            ..Default::default()
        }];
        let item = |j: &Judged, step: &str| {
            let mut work = a_round("- [ ] `src/cart.ts`: [modify] Show the note");
            (work.step, work.what) = (step, "plan");
            let p = aws_reads_picture(&work, &needs);
            let mut r = Record::new(&run_subject("01RUN"), j, &p, "");
            r.step = step.to_string();
            assumption_items(&[r])
        };
        let mut says = answer("proceed", "", &[]);
        says["assumption"] = format!(
            "the code sums the lines, as {arn} in account 123456789012 (1234-5678-9012) and the \
             bucket fernway-orders-export would show"
        )
        .into();
        let told = judged(vec![says], &needs).await;
        assert!(item(&told, AWS_READS_ROUND).is_empty());
        for (j, words) in [
            (told, "the code sums the lines, as"),
            (judged(vec![], &needs).await, "rests on what was read"),
        ] {
            let items = item(&j, AWS_READS);
            assert_eq!(items.len(), 1);
            let d = &items[0].detail;
            assert!(d.contains("The plan was made without reading"), "{d}");
            assert!(d.contains(words), "{d}");
            assert!(d.contains("doesn't wait for it"), "{d}");
            for private in ["123456789012", "1234-5678-9012", "arn:", "totals.csv"] {
                assert!(!d.contains(private), "{private} in {d}");
            }
            assert!(!d.to_lowercase().contains("fernway-orders"), "{d}");
            let (open, noted) = super::super::settle::gate_assumptions(&items);
            assert!(open.is_empty(), "{open:?}");
            assert_eq!(noted.len(), 1);
        }
    }

    /// A judge is told when what it reads was cut, so it doesn't take a cut
    /// plan for an unfinished one.
    #[test]
    fn a_cut_text_says_so() {
        assert_eq!(cut(" - [ ] one ", 20), "- [ ] one");
        let long = cut(&"é".repeat(30), 21);
        assert!(long.starts_with(&"é".repeat(10)));
        assert!(long.contains("20 more characters are written"), "{long}");
    }

    #[test]
    fn the_note_names_every_account_and_where_to_grant() {
        let mut needs = refused("apigateway:GET");
        needs.push(
            common::aws_access::need_for("210987654321", "securityhub:GetFindings", "").unwrap(),
        );
        let n = aws_reads_note("plan", &needs, "https://app.example/");
        assert!(
            n.contains("API Gateway in account 123456789012 and "),
            "{n}"
        );
        assert!(n.contains("in account 210987654321"), "{n}");
        assert!(n.contains(
            "https://app.example/settings/integrations/aws/access/?account=123456789012"
        ));
        assert!(!n.contains('\n'));
        let w = aws_reads_wanted("fix round", &needs, "https://app.example/");
        assert!(
            w.contains("in account 210987654321. Grant it at https://app.example/"),
            "{w}"
        );
        assert!(w.contains("comment on the pull request"), "{w}");
    }

    /// A fix round that changed nothing (it answered a comment) asks for a
    /// refused read only when its work needs it; with no answer it asks, as
    /// the round showed no way on without it.
    #[tokio::test]
    async fn a_fix_round_asks_only_for_a_read_it_needs() {
        for (says, waits) in [
            (answer("proceed", "", &[]).to_string(), false),
            (answer("ask", "access", &[]).to_string(), true),
            (answer("ask", "product_choice", &[]).to_string(), true),
            ("nothing anyone can read".to_string(), true),
        ] {
            let aws = crate::fake_aws::start().await;
            let state = crate::fake_aws_state::state(&aws.url);
            let key = format!("replay-{}", ulid::Ulid::new());
            let text = says.clone();
            crate::replay_local::serve_model(
                &key,
                std::sync::Arc::new(move |_: &Value| crate::replay_local::streamed(&text)),
            )
            .await;
            let s = |v: &str| serde_json::json!(v);
            aws.store.put(
                "settings",
                &[
                    ("pk", s("T1")),
                    ("sk", s("SETTINGS#MODEL_PROVIDER")),
                    ("api_key", s(&key)),
                ],
            );
            aws.store.put(
                "runs",
                &[
                    ("team_id", s("T1")),
                    ("run_id", s("01RUN")),
                    ("status", s("running")),
                ],
            );
            let need = refused("apigateway:GET").remove(0);
            common::aws_access::store::record_need(&state.dynamo, "settings", "T1", "01RUN", &need)
                .await
                .unwrap();
            let provider = ModelProvider::load_for_team(&state.dynamo, "settings", "T1")
                .await
                .unwrap();
            let held = hold_for_aws_access(
                &state,
                &provider,
                &mut TokenUsage::default(),
                "T1",
                "01RUN",
                "feedback",
                0,
                "https://github.com/fernway/shop/pull/1",
                &a_round("Answered why the note is above the total."),
            )
            .await;
            assert_eq!(held, waits, "{says}");
            let row = aws.store.rows("runs").remove(0);
            let status = if waits { "needs_input" } else { "running" };
            assert_eq!(row["status"], s(status), "{says}");
            let notes = row["progress_notes"].to_string();
            assert_eq!(notes.contains("goes on without it"), !waits, "{row:#}");
            assert_eq!(notes.contains("Grant it at "), waits, "{row:#}");
            assert_eq!(notes.matches("AWS refused").count(), 1, "{row:#}");
        }
    }

    use std::path::{Path, PathBuf};

    fn walk(dir: &Path, out: &mut Vec<PathBuf>) {
        for e in std::fs::read_dir(dir).unwrap().flatten() {
            let p = e.path();
            if p.is_dir() {
                walk(&p, out);
            } else if p.extension().is_some_and(|x| x == "rs") {
                out.push(p);
            }
        }
    }

    /// One function of a source file: its signature line and its body.
    struct Func {
        sig: String,
        body: String,
        line: usize,
    }

    fn starts_fn(line: &str) -> bool {
        let t = line
            .trim_start()
            .trim_start_matches("pub(crate) ")
            .trim_start_matches("pub(super) ")
            .trim_start_matches("pub ")
            .trim_start_matches("async ");
        t.starts_with("fn ")
    }

    /// The non-test functions of a file, each with its signature (up to the
    /// opening brace) and body.
    fn functions(src: &str) -> Vec<Func> {
        // Test modules (`#[cfg(test)]` then `mod x {`, to its closing brace
        // at column 0) are blanked; a declaration of a test-only file
        // (`mod x;`) is not one.
        let all: Vec<&str> = src.lines().collect();
        let mut lines: Vec<&str> = Vec::with_capacity(all.len());
        let mut i = 0;
        while i < all.len() {
            let opens = all[i].trim() == "#[cfg(test)]"
                && all.get(i + 1).is_some_and(|n| {
                    n.trim_start().starts_with("mod ") && n.trim_end().ends_with('{')
                });
            if opens {
                while i < all.len() && all[i] != "}" {
                    lines.push("");
                    i += 1;
                }
            }
            if i < all.len() {
                lines.push(if opens { "" } else { all[i] });
            }
            i += 1;
        }
        let starts: Vec<usize> = (0..lines.len()).filter(|&i| starts_fn(lines[i])).collect();
        let mut out = Vec::new();
        for (k, &s) in starts.iter().enumerate() {
            let end = starts.get(k + 1).copied().unwrap_or(lines.len());
            let sig_end = (s..end).find(|&j| lines[j].contains('{')).unwrap_or(s);
            out.push(Func {
                sig: lines[s..=sig_end].join("\n"),
                body: lines[s..end].join("\n"),
                line: s + 1,
            });
        }
        out
    }

    /// What doing a costly thing looks like in source. Since every
    /// `needs_input` write goes through `common::run_wait::NeedsInput`, the
    /// call is the write.
    const NEEDS_INPUT_WRITES: &[&str] = &[".needs_input(", "attr_s(\"needs_input\")"];

    /// A line that is only the status, as an argument or a value
    /// (`complete_run_with_status(.., NEEDS_INPUT, ..)`, `else { "needs_input" }`).
    fn bare_status(line: &str) -> bool {
        matches!(
            line.trim().trim_end_matches(','),
            "\"needs_input\"" | "run_status::NEEDS_INPUT" | "common::run_status::NEEDS_INPUT"
        )
    }
    const ASKS: &[&str] = &[
        "run_questions::FIELD_QUESTIONS",
        "record_questions(",
        "ask_on_ticket(",
    ];

    /// The function is handed a judged decision.
    fn takes_judged(sig: &str) -> bool {
        sig.contains("Judged")
    }

    /// Problems in one file.
    fn check(rel: &str, src: &str) -> Vec<String> {
        let mut problems = Vec::new();
        for f in functions(src) {
            let code: String = f
                .body
                .lines()
                .filter(|l| !l.trim_start().starts_with("//"))
                .collect::<Vec<_>>()
                .join("\n");
            let name = f.sig.lines().next().unwrap_or("").trim().to_string();
            let defines = |pat: &str| {
                let fn_name = pat.trim_end_matches('(');
                name.contains(&format!("fn {fn_name}"))
            };
            let bare = code.lines().any(bare_status);
            if bare && !takes_judged(&f.sig) {
                problems.push(format!(
                    "{rel}:{}: `{name}` sets needs_input without a judged decision",
                    f.line
                ));
            }
            for pat in NEEDS_INPUT_WRITES {
                if code.contains(pat) && !takes_judged(&f.sig) {
                    problems.push(format!(
                        "{rel}:{}: `{name}` writes needs_input without a judged decision",
                        f.line
                    ));
                }
            }
            // Asking a person goes through the ask helpers, which take a
            // judged decision (so every call has one, or doesn't compile);
            // writing the questions on the run happens only with one.
            for pat in ASKS {
                let defined = defines(pat);
                let writes = *pat == "run_questions::FIELD_QUESTIONS" && code.contains(pat);
                if (defined || writes) && !takes_judged(&f.sig) {
                    problems.push(format!(
                        "{rel}:{}: `{name}` asks a person (`{pat}`) without a judged decision",
                        f.line
                    ));
                }
            }
            if code.contains(".start_fix(")
                && !code.contains("CycleLicence")
                && !code.contains("stop_judge::cycle_licence(")
                && !takes_judged(&f.sig)
            {
                problems.push(format!(
                    "{rel}:{}: `{name}` starts a fix cycle without a CycleLicence",
                    f.line
                ));
            }
        }
        problems
    }

    #[test]
    fn every_costly_decision_goes_through_the_judge() {
        let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
        let mut files = Vec::new();
        walk(&root, &mut files);
        assert!(files.len() > 50, "found the sources");
        let mut problems = Vec::new();
        for f in files {
            let rel = f
                .strip_prefix(&root)
                .unwrap()
                .to_string_lossy()
                .replace('\\', "/");
            if rel.starts_with("passes/incidents/")
                || rel.starts_with("passes/replay/")
                || rel == "passes/stop_judge.rs"
            {
                continue;
            }
            problems.extend(check(&rel, &std::fs::read_to_string(&f).unwrap()));
        }
        assert!(
            problems.is_empty(),
            "costly decisions made without the stop judge:\n{}",
            problems.join("\n")
        );
    }

    #[test]
    fn the_check_catches_each_way_around_the_judge() {
        let bad = "async fn stop(state: &S) {\n    update.needs_input(run_id, &wait);\n}\n";
        assert_eq!(check("a.rs", bad).len(), 1);
        let good = "async fn stop(state: &S, judged: &Judged) {\n    update.needs_input(run_id, &wait);\n}\n";
        assert!(check("a.rs", good).is_empty());
        let ask = "async fn ask_on_ticket(state: &S, q: &[Q]) {\n    post(q).await;\n}\n";
        assert_eq!(check("a.rs", ask).len(), 1);
        let write = "async fn keep(state: &S) {\n    let n = run_questions::FIELD_QUESTIONS;\n}\n";
        assert_eq!(check("a.rs", write).len(), 1);
        let def = "async fn record_questions(state: &S, judged: &Judged) {\n    let _ = run_questions::FIELD_QUESTIONS;\n}\n";
        assert!(check("a.rs", def).is_empty());
        let cycle = "fn f(l: &L) {\n    l.update(|l| l.proof.start_fix());\n}\n";
        assert_eq!(check("a.rs", cycle).len(), 1);
        let licensed =
            "fn f(l: &L, lic: CycleLicence) {\n    l.update(|l| l.proof.start_fix(lic));\n}\n";
        assert!(check("a.rs", licensed).is_empty());
        // Test modules are not scanned; a test-only file's declaration is
        // not a test module.
        let test = "fn real() {}\n#[cfg(test)]\nmod t {\n    fn x() { u.needs_input(r, &w); }\n}\n";
        assert!(check("a.rs", test).is_empty());
        let decl = "#[cfg(test)]\nmod cases;\nfn f() {\n    u.needs_input(r, &w);\n}\n";
        assert_eq!(check("a.rs", decl).len(), 1);
    }

    #[test]
    fn the_review_post_refuses_changes_requested_without_a_judged_hold() {
        let src = include_str!("review_verdict.rs");
        let post = src
            .split("pub async fn post(")
            .nth(1)
            .expect("review_verdict::post");
        let sig = &post[..post.find('{').unwrap()];
        assert!(sig.contains("judged: Option<&Judged>"), "{sig}");
        assert!(post.contains("may_post(event, verdict, judged)"));
    }

    /// Every judgment step, by file and function: each must run on the
    /// strongest configured model (`judgment_model_id`) and never at an
    /// effort below high. A cheaper model or a lower effort here is a
    /// downgrade the replay suite must clear first (`passes::replay`).
    const JUDGMENT_STEPS: &[(&str, &str, &str)] = &[
        (
            "passes/plan_judge.rs",
            "pub async fn judge(",
            "the plan's own check",
        ),
        (
            "passes/triage.rs",
            "pub async fn run(",
            "triage (route and size)",
        ),
        (
            "passes/triage.rs",
            "pub async fn select_repo(",
            "triage (which repository)",
        ),
        (
            "passes/mod.rs",
            "async fn validate_plan(",
            "the plan's repository check",
        ),
        (
            "passes/stop_gate.rs",
            "pub async fn screen_questions(",
            "question screening",
        ),
        (
            "passes/stop_gate.rs",
            "pub async fn existing_work(",
            "covered-by-PR check",
        ),
        (
            "passes/resolved.rs",
            "pub async fn judge(",
            "settled-question check",
        ),
        (
            "passes/review_severity.rs",
            "pub async fn second_pass(",
            "severity check",
        ),
        (
            "passes/review_pr.rs",
            "async fn classify_ask(",
            "ask classification",
        ),
        (
            "passes/review_pr.rs",
            "async fn reply_conclusion(",
            "a reply's verdict",
        ),
        (
            "passes/jira_comment.rs",
            "async fn classify(",
            "ticket comment intent",
        ),
        (
            "passes/open_pr_choice.rs",
            "async fn classify(",
            "a person's choice",
        ),
        (
            "passes/branch_update.rs",
            "pub(crate) async fn asked(",
            "branch update asks",
        ),
        (
            "passes/feature/reuse.rs",
            "pub async fn judge(",
            "duplicate-helper check",
        ),
        (
            "passes/planned_cases.rs",
            "pub async fn judge(",
            "which test cases nobody asked for",
        ),
        (
            "passes/security.rs",
            "pub async fn run(",
            "the security review",
        ),
    ];

    fn fn_body<'a>(src: &'a str, sig: &str) -> &'a str {
        let i = src.find(sig).unwrap_or_else(|| panic!("{sig} not found"));
        let rest = &src[i..];
        &rest[..rest.find("\n}\n").map(|j| j + 3).unwrap_or(rest.len())]
    }

    #[test]
    fn judgment_steps_run_on_the_strongest_model_at_high_effort() {
        let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
        for (file, sig, what) in JUDGMENT_STEPS {
            let src = std::fs::read_to_string(root.join(file)).unwrap();
            let body = fn_body(&src, sig);
            assert!(
                body.contains("judgment_model_id()"),
                "{what} ({file}) must run on judgment_model_id()"
            );
            for low in [
                "primary_model_id()",
                "light_model_id",
                "Some(\"low\")",
                "Some(\"medium\")",
                "\n        \"low\",",
                "\n        \"medium\",",
            ] {
                assert!(
                    !body.contains(low),
                    "{what} ({file}) uses {low}: a judgment step runs on the strongest model at high effort"
                );
            }
        }
        // The planner and its decision block run on the team's planning model
        // (`common::plan_model`: the strongest unless the team chose one),
        // never a lighter route.
        let plan = std::fs::read_to_string(root.join("passes/plan.rs")).unwrap();
        for sig in ["pub async fn run(", "async fn reask_decision("] {
            let body = fn_body(&plan, sig);
            assert!(
                body.contains("plan_ladder()") || body.contains("plan_model_id()"),
                "the planner ({sig}) must run on the planning model"
            );
            assert!(!body.contains("primary_model_id()") && !body.contains("light_model_id"));
        }
        // Review writing and the reviewer's critic too.
        let provider = std::fs::read_to_string(root.join("agent/provider.rs")).unwrap();
        let review = fn_body(&provider, "pub fn review_model_id(");
        assert!(review.contains("self.judgment_model_id()"));
        let skills = std::fs::read_to_string(root.join("passes/skills.rs")).unwrap();
        assert!(fn_body(&skills, "pub fn review_effort(").contains("JUDGMENT_EFFORT"));
        assert_eq!(JUDGMENT_EFFORT, "high");
    }

    #[test]
    fn a_cycle_after_the_first_needs_a_judged_hold() {
        assert!(CycleLicence::first(0).is_some());
        assert!(CycleLicence::first(1).is_none());
    }

    #[test]
    fn acceptance_criteria_are_read_from_the_body() {
        let body = "Make exports work.\n\n## Acceptance criteria\n- CSV download\n- Totals row\n\nNotes:\n- not this\n- [ ] boxes count anywhere";
        assert_eq!(
            acceptance(body),
            vec!["CSV download", "Totals row", "boxes count anywhere"]
        );
    }

    /// A Jira body in plain text: a bare heading line and one criterion per
    /// line, no bullets.
    #[test]
    fn plain_jira_acceptance_criteria_are_read() {
        let body = "Acceptance Criteria\nRemove the new-tab link\nDon't freeze the header, allow the user to scroll\n\nNotes:\nnot this";
        assert_eq!(
            acceptance(body),
            vec![
                "Remove the new-tab link",
                "Don't freeze the header, allow the user to scroll"
            ]
        );
    }
}
