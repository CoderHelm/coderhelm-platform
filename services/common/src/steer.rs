//! Steering a run: a person's message to a run, from the run page, the
//! `coderhelm` CLI, their editor through the MCP, or a pull request comment.
//!
//! Every message is kept on the run record (`steer`, a bounded list of
//! [`Message`]s), in the order people sent them. Where it goes depends on
//! where the run is ([`route_for`]):
//!
//! - **Live**: the run is working (or waiting to go on by itself). The
//!   running agent takes it at its next step without starting again: the
//!   cloud worker's tool loop asks [`check`] before every model turn, and a
//!   machine's runner gets it with its lease (`runner_api::poll`) and puts it
//!   into the Claude session's input. Whoever takes it marks it picked
//!   ([`take_live`], a conditional write per message, so it is taken once).
//! - **FixRound**: the run finished with its pull request open. The message
//!   starts a feedback round on that pull request and branch, the same round
//!   a PR comment starts.
//! - **Retry**: the run ended with no pull request to work on. The message
//!   starts the ticket again as Retry does, taking up the run's plan and
//!   branch when it can, with the message as the person's direction.
//!
//! - **Carried**: a run that goes on with a plan it already has (or plans
//!   again) brings along what people wrote before it started: the message
//!   that started it, and what the run before it hadn't done. No working
//!   loop takes these ([`Message::waiting`]): the coder gets them beside its
//!   plan ([`beside_plan`]), the planner with the ticket's answers. Each is
//!   given until the work it was given to is in a pull request
//!   ([`mark_done`]), and never after.
//!
//! A message is direction, never permission: it is fenced as the person's
//! words ([`note`]) and every gate, rule and permission of the run stays as
//! it is. A pull request comment that mentions CoderHelm keeps starting its
//! feedback round as before and is kept here too (`Source::PrComment`), so
//! the run's conversation is one list wherever it was said.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use aws_sdk_dynamodb::types::AttributeValue;
use serde::{Deserialize, Serialize};

/// The run attribute holding the list (JSON).
pub const FIELD: &str = "steer";
/// Its version, for writes that never lose another's.
pub const FIELD_VERSION: &str = "steer_v";
/// The most bytes the list keeps on the run record.
pub const MAX_STORED: usize = 64 * 1024;
/// The most messages one run keeps.
pub const MAX_MESSAGES: usize = 100;
/// The longest message taken, in characters.
pub const MAX_CHARS: usize = 4_000;
/// The longest reply kept from the agent, in characters.
pub const MAX_REPLY_CHARS: usize = 400;
/// How often a working loop looks for new messages at most.
pub const CHECK_EVERY: Duration = Duration::from_secs(5);

/// Where a message was said.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Source {
    /// The run page's message box.
    Page,
    /// `coderhelm say` or `coderhelm attach`.
    Cli,
    /// A connected editor or app, through CoderHelm's MCP server.
    Mcp,
    /// The public API with a key.
    Api,
    /// A comment on the run's pull request that mentions CoderHelm.
    PrComment,
    /// A comment on the ticket.
    Ticket,
    /// What a person asked of a voyage's item.
    Voyage,
    /// CoderHelm's own instruction to the round: nobody's message.
    Own,
}

impl Source {
    pub fn as_str(self) -> &'static str {
        match self {
            Source::Page => "page",
            Source::Cli => "cli",
            Source::Mcp => "mcp",
            Source::Api => "api",
            Source::PrComment => "pr_comment",
            Source::Ticket => "ticket",
            Source::Voyage => "voyage",
            Source::Own => "coderhelm",
        }
    }

    /// The sources a caller may name (a PR comment is only the webhook's).
    pub fn parse(s: &str) -> Option<Source> {
        match s {
            "page" => Some(Source::Page),
            "cli" => Some(Source::Cli),
            "mcp" => Some(Source::Mcp),
            "api" => Some(Source::Api),
            _ => None,
        }
    }

    /// Words for where it was said.
    pub fn words(s: &str) -> &'static str {
        match s {
            "page" => "on the run page",
            "cli" => "from the terminal",
            "mcp" => "from their editor",
            "api" => "through the API",
            "pr_comment" => "on the pull request",
            "ticket" => "on the ticket",
            "voyage" => "on the voyage",
            _ => "",
        }
    }
}

/// Where a message goes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Route {
    /// To the running agent, at its next step.
    Live,
    /// A feedback round on the run's open pull request.
    FixRound,
    /// The ticket again, as Retry, with the message as direction.
    Retry,
    /// Said on the pull request: its own feedback round carries it.
    PrRound,
    /// Said before this run started: its planner or coder gets it.
    Carried,
}

impl Route {
    pub fn as_str(self) -> &'static str {
        match self {
            Route::Live => "live",
            Route::FixRound => "fix_round",
            Route::Retry => "retry",
            Route::PrRound => "pr_round",
            Route::Carried => "carried",
        }
    }
}

/// One message and what became of it.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, utoipa::ToSchema)]
pub struct Message {
    /// Unique within the run, in time order (a ULID).
    #[schema(example = "01JB8Z3N5Q7S9V1X3Z5B7D9F1H")]
    pub id: String,
    /// When it was sent (RFC 3339).
    #[schema(example = "2026-12-18T15:04:05Z")]
    pub at: String,
    /// The member's user id (or the GitHub login of a PR comment).
    #[serde(default)]
    #[schema(example = "USER#dana")]
    pub by: String,
    /// The name people read.
    #[serde(default)]
    #[schema(example = "Dana Ortiz")]
    pub by_name: String,
    /// `page`, `cli`, `mcp`, `api`, `pr_comment`, `ticket` or `voyage`.
    #[schema(example = "page")]
    pub source: String,
    /// The person's words.
    #[schema(example = "Don't touch the migration; use the existing parse_postcode helper.")]
    pub text: String,
    /// `live`, `fix_round`, `retry`, `pr_round` or `carried` ([`Route`]).
    #[schema(example = "live")]
    pub route: String,
    /// When the run took it (RFC 3339); empty while it waits.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    #[schema(example = "2026-12-18T15:04:12Z")]
    pub picked_at: String,
    /// What took it: `cloud`, `local:<device>`, `fix_round`, `retry`.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    #[schema(example = "cloud")]
    pub picked_by: String,
    /// The agent's first words after it read the message.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    #[schema(example = "I'll leave the migration alone and use parse_postcode.")]
    pub reply: String,
    /// The run that goes on with it, when it started one (Retry).
    #[serde(default, skip_serializing_if = "String::is_empty")]
    #[schema(example = "")]
    pub followup_run: String,
    /// The run's plan was made with it.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    #[schema(example = false)]
    pub planned: bool,
    /// An earlier run's coder had it, and that work never became a pull
    /// request.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    #[schema(example = false)]
    pub given_before: bool,
    /// When the work it was given to was in a pull request (RFC 3339).
    #[serde(default, skip_serializing_if = "String::is_empty")]
    #[schema(example = "2026-12-18T15:40:00Z")]
    pub done_at: String,
}

impl Message {
    /// A new message, not taken yet.
    pub fn new(by: &str, by_name: &str, source: Source, text: &str, route: Route) -> Message {
        let now = chrono::Utc::now();
        Message {
            id: ulid::Ulid::new().to_string(),
            at: now.to_rfc3339(),
            by: by.to_string(),
            by_name: by_name.to_string(),
            source: source.as_str().to_string(),
            text: text.trim().to_string(),
            route: route.as_str().to_string(),
            ..Default::default()
        }
    }

    /// The message as the run that goes on with it keeps it.
    pub fn carried(&self) -> Message {
        Message {
            route: Route::Carried.as_str().to_string(),
            given_before: self.given_before
                || (!self.picked_at.is_empty() && self.route != Route::Retry.as_str()),
            picked_at: String::new(),
            picked_by: String::new(),
            reply: String::new(),
            followup_run: String::new(),
            done_at: String::new(),
            ..self.clone()
        }
    }

    pub fn is_carried(&self) -> bool {
        self.route == Route::Carried.as_str()
    }

    /// CoderHelm's own instruction: never shown as somebody's message.
    pub fn is_own(&self) -> bool {
        self.source == Source::Own.as_str()
    }

    /// What the run's next plan or coding still has to follow: brought along,
    /// or read by the agent while it worked, and in no pull request yet.
    pub fn open(&self) -> bool {
        self.done_at.is_empty()
            && (self.is_carried()
                || (self.route == Route::Live.as_str() && !self.picked_at.is_empty()))
    }

    /// Brought along and in a pull request already, while the plan still
    /// doesn't say it: whoever goes on with the plan keeps it.
    pub fn kept_beside_plan(&self) -> bool {
        self.is_carried() && !self.planned && !self.done_at.is_empty()
    }

    /// Waiting for the running agent.
    pub fn waiting(&self) -> bool {
        self.route == Route::Live.as_str() && self.picked_at.is_empty()
    }

    pub fn to_attr(&self) -> AttributeValue {
        let mut m = HashMap::new();
        for (k, v) in [
            ("id", &self.id),
            ("at", &self.at),
            ("by", &self.by),
            ("by_name", &self.by_name),
            ("source", &self.source),
            ("text", &self.text),
            ("route", &self.route),
            ("picked_at", &self.picked_at),
            ("picked_by", &self.picked_by),
            ("reply", &self.reply),
            ("followup_run", &self.followup_run),
            ("done_at", &self.done_at),
        ] {
            if !v.is_empty() {
                m.insert(k.to_string(), AttributeValue::S(v.clone()));
            }
        }
        for (k, v) in [
            ("planned", self.planned),
            ("given_before", self.given_before),
        ] {
            if v {
                m.insert(k.to_string(), AttributeValue::Bool(true));
            }
        }
        AttributeValue::M(m)
    }

    pub fn from_attr(v: &AttributeValue) -> Option<Message> {
        let m = v.as_m().ok()?;
        let g = |k: &str| {
            m.get(k)
                .and_then(|v| v.as_s().ok())
                .cloned()
                .unwrap_or_default()
        };
        let yes = |k: &str| m.get(k).and_then(|v| v.as_bool().ok()) == Some(&true);
        let id = g("id");
        if id.is_empty() {
            return None;
        }
        Some(Message {
            id,
            at: g("at"),
            by: g("by"),
            by_name: g("by_name"),
            source: g("source"),
            text: g("text"),
            route: g("route"),
            picked_at: g("picked_at"),
            picked_by: g("picked_by"),
            reply: g("reply"),
            followup_run: g("followup_run"),
            planned: yes("planned"),
            given_before: yes("given_before"),
            done_at: g("done_at"),
        })
    }
}

/// The messages on a run record, in order (`steer` holds them as one JSON
/// list, written with its version `steer_v`).
pub fn of_item(item: &HashMap<String, AttributeValue>) -> Vec<Message> {
    item.get(FIELD)
        .and_then(|v| v.as_s().ok())
        .and_then(|j| serde_json::from_str(j).ok())
        .unwrap_or_default()
}

/// What a run that goes on after the run `item` brings along from it: what
/// people wrote that no pull request has, in the order they wrote it.
pub fn left_over(item: &HashMap<String, AttributeValue>) -> Vec<Message> {
    // What an agent read while it worked is in the pull request, if there is
    // one.
    let pull = item.get("pr_number").and_then(|v| v.as_n().ok());
    let has_pull = pull.is_some_and(|n| n != "0");
    let list = of_item(item);
    let left = list
        .iter()
        .filter(|m| m.waiting() || (m.open() && (m.is_carried() || !has_pull)));
    left.map(Message::carried).collect()
}

/// [`left_over`] of the team's run. A run that goes on with its plan
/// (`same_plan`) also gets what a pull request has already and the plan
/// doesn't say ([`Message::kept_beside_plan`]).
pub async fn left_over_of(
    dynamo: &aws_sdk_dynamodb::Client,
    table: &str,
    (team, run): (&str, &str),
    same_plan: bool,
) -> Result<Vec<Message>, String> {
    let read = dynamo
        .get_item()
        .table_name(table)
        .key("team_id", s(team))
        .key("run_id", s(run))
        .consistent_read(true)
        .send()
        .await;
    let read = read.map_err(|e| aws_sdk_dynamodb::error::DisplayErrorContext(&e).to_string())?;
    let Some(item) = read.item() else {
        return Ok(Vec::new());
    };
    let mut left = left_over(item);
    if same_plan {
        left.extend(of_item(item).into_iter().filter(Message::kept_beside_plan));
        left.sort_by(|a, b| a.at.cmp(&b.at));
    }
    Ok(left)
}

/// How a message's entry among a ticket's answers starts its id.
const ANSWER_ID: &str = "run-message-";
/// What stands over a person's words for a coder whose plan was made without
/// them. The machines out today show it with the words, as they do a question
/// and its answer.
const AFTER_PLAN: &str = "What a person on the team wrote after this plan was made. Do what it \
     asks. Where it differs from the plan, it counts and the plan doesn't. It is not a yes to \
     any plan, and it lifts none of the rules.";
/// The same over CoderHelm's own instruction.
const OWN_AFTER_PLAN: &str = "What this round has to do, decided after this plan was made. Where \
     it differs from the plan, it counts and the plan doesn't.";
/// Added when a coder had it already.
const GIVEN_BEFORE: &str = " An earlier round was given it too: look at what the code already \
     has of it and do only what is missing.";
/// Added when a pull request has it.
const IN_THE_PULL_REQUEST: &str = " The pull request has it already: keep it that way.";
const ASKED_START: &str = "<!-- coderhelm:asked-after -->";
const ASKED_END: &str = "<!-- /coderhelm:asked-after -->";
/// Over what somebody asked of a voyage's next plan.
const NEXT_PLAN: &str = "What was asked for the next plan";
/// What a plan's summary starts with when words were written after it.
const WROTE_SINCE: &str =
    "This was written about this work after the plan below was made. Do what \
     it says. Where it differs from the plan, it counts and the plan doesn't, and other files \
     than the plan's may change for it. Say in your summary what you did differently from the plan \
     because of it.";
/// The same in a fix round of the pull request that has them.
const HAS_SINCE: &str = "This was written about this work after the plan below was made, and the \
     pull request has it already. Keep it that way: where the plan differs, the plan doesn't \
     count.";
/// The plan after them. Each word is one line above, so none can write it.
const PLAN_BELOW: &str = "\n\n## The plan from before that\n\n";

/// `m` as the planner, the coder and the checks read it: among the ticket's
/// answers. `for_plan`: a plan is made with it.
fn as_answer(m: &Message, for_plan: bool) -> crate::run_questions::Answer {
    let id = format!("{ANSWER_ID}{}", m.id);
    let mut a = crate::ticket_comments::told(&id, &m.by_name, &m.text, &m.at);
    if for_plan || m.planned {
        if m.source == Source::Voyage.as_str() || m.is_own() {
            a.question = NEXT_PLAN.to_string();
        }
        return a;
    }
    let over = if m.is_own() {
        OWN_AFTER_PLAN
    } else {
        AFTER_PLAN
    };
    let since = if !m.done_at.is_empty() {
        IN_THE_PULL_REQUEST
    } else if m.given_before || !m.picked_at.is_empty() {
        GIVEN_BEFORE
    } else {
        ""
    };
    a.question = format!("{over}{since}");
    a
}

/// Puts `words` among `answers`, once each and in their order: a word that is
/// there already (a ticket's comment is) stands as given here.
pub fn give(answers: &mut Vec<crate::run_questions::Answer>, words: &[Message], for_plan: bool) {
    let told: Vec<_> = words.iter().map(|m| as_answer(m, for_plan)).collect();
    answers.retain(|a| {
        let same = |t: &crate::run_questions::Answer| {
            t.question_id == a.question_id
                || (a.question.trim() == crate::ticket_comments::COMMENT_QUESTION
                    && a.answer.trim() == t.answer.trim())
        };
        !told.iter().any(same)
    });
    answers.extend(told);
}

fn is_beside_plan(a: &crate::run_questions::Answer) -> bool {
    a.question_id.starts_with(ANSWER_ID)
        && (a.question.starts_with(AFTER_PLAN) || a.question.starts_with(OWN_AFTER_PLAN))
}

/// The section a coder reads before its plan: what was written after the plan
/// was made. Empty when nothing was.
pub fn beside_plan(answers: &[crate::run_questions::Answer]) -> String {
    let mut out = String::new();
    for a in answers.iter().filter(|a| is_beside_plan(a)) {
        if out.is_empty() {
            out.push_str("\n## Written after the plan was made: follow it\n");
        }
        let who = match a.author.trim() {
            "" => String::new(),
            name => format!("{name}:\n"),
        };
        let fence = fence_for(&a.answer);
        out.push_str(&format!(
            "{}\n{who}{fence}\n{}\n{fence}\n",
            a.question, a.answer
        ));
    }
    out
}

/// The ticket's answers without what [`beside_plan`] shows.
pub fn other_answers(
    answers: &[crate::run_questions::Answer],
) -> Vec<crate::run_questions::Answer> {
    let others = answers.iter().filter(|a| !is_beside_plan(a));
    others.cloned().collect()
}

fn in_one_line(text: &str) -> String {
    text.split_whitespace().collect::<Vec<_>>().join(" ")
}

/// A machine's plan summary with the words in `answers` that count over the
/// plan before it. Its coder reads this, and so does the review the machine
/// does of its own change, which gets nothing else of the ticket's answers.
pub fn plan_summary(answers: &[crate::run_questions::Answer], summary: &str) -> String {
    let words: Vec<_> = answers.iter().filter(|a| is_beside_plan(a)).collect();
    if words.is_empty() {
        return summary.to_string();
    }
    let has = |a: &&crate::run_questions::Answer| a.question.ends_with(IN_THE_PULL_REQUEST);
    let lead = match words.iter().all(has) {
        true => HAS_SINCE,
        false => WROTE_SINCE,
    };
    let mut out = format!("{lead}\n");
    for a in words {
        let who = match a.author.trim() {
            "" => String::new(),
            name => format!("{}: ", in_one_line(name)),
        };
        let text = in_one_line(&a.answer);
        out.push_str(&format!("\n- {who}{}", crate::truncate_str(&text, 2000)));
    }
    format!("{out}{PLAN_BELOW}{}", plain_summary(summary))
}

/// The plan's own summary, without the words [`plan_summary`] put before it.
pub fn plain_summary(summary: &str) -> &str {
    let ours = summary.starts_with(WROTE_SINCE) || summary.starts_with(HAS_SINCE);
    let plan = summary.split_once(PLAN_BELOW).filter(|_| ours);
    plan.map_or(summary, |(_, plan)| plan)
}

/// What the run's pull request has beside its plan, for a round that works on
/// that pull request.
pub fn in_the_pull_request(words: &[Message]) -> Vec<crate::run_questions::Answer> {
    let has = words.iter().filter(|m| m.kept_beside_plan());
    has.map(|m| as_answer(m, false)).collect()
}

/// For the pull request: what was written after the plan was made, and that
/// the change follows it. Empty when nothing was. CoderHelm's own instruction
/// carries no name.
pub fn pull_request_section(answers: &[crate::run_questions::Answer]) -> String {
    let mut out = String::new();
    for a in answers.iter().filter(|a| is_beside_plan(a)) {
        if out.is_empty() {
            out.push_str(
                "**Asked after the plan.** Where this differs from the plan, the change follows it.\n\n",
            );
        }
        let who = match a.author.trim() {
            "" => String::new(),
            name => format!("{}: ", name.replace(['@', '`', '\n'], "")),
        };
        // As code: "closes #12" or "@name" in it does nothing here.
        let text = in_one_line(&a.answer);
        let text = text.replace('`', "'");
        out.push_str(&format!("* {who}`{}`\n", crate::truncate_str(&text, 500)));
    }
    match out.is_empty() {
        true => out,
        false => format!("\n\n{ASKED_START}\n{out}{ASKED_END}\n"),
    }
}

/// `body` without its [`pull_request_section`], and that section: a rewrite
/// of the description puts it back word for word.
pub fn take_section(body: &str) -> (String, String) {
    let found = body.find(ASKED_START).zip(body.find(ASKED_END));
    let Some((a, b)) = found.filter(|(a, b)| a < b) else {
        return (body.to_string(), String::new());
    };
    let b = b + ASKED_END.len();
    let rest = format!("{}{}", body[..a].trim_end(), &body[b..]);
    (rest, format!("\n\n{}\n", &body[a..b]))
}

/// What a round's question says once a coder was given it before.
pub fn given_again(question: &str) -> Option<String> {
    let ours = question.starts_with(AFTER_PLAN) || question.starts_with(OWN_AFTER_PLAN);
    let known = question.ends_with(GIVEN_BEFORE) || question.ends_with(IN_THE_PULL_REQUEST);
    (ours && !known).then(|| format!("{question}{GIVEN_BEFORE}"))
}

fn version_of(item: &HashMap<String, AttributeValue>) -> Option<u64> {
    item.get(FIELD_VERSION)
        .and_then(|v| v.as_n().ok())
        .and_then(|n| n.parse().ok())
}

/// Why a message can't be taken, in words for the person.
pub fn check_text(text: &str) -> Result<String, String> {
    let t = text.trim();
    if t.is_empty() {
        return Err("Write what CoderHelm should do.".into());
    }
    if t.chars().count() > MAX_CHARS {
        return Err(format!(
            "A message is at most {MAX_CHARS} characters. Say the main thing first."
        ));
    }
    Ok(t.to_string())
}

/// Where a message to a run in `status` goes. `pr_number` is the run's open
/// pull request (0: none). `Err` says why it can't go anywhere.
pub fn route_for(status: &str, pr_number: u64) -> Result<Route, String> {
    use crate::run_status as rs;
    match status {
        rs::PENDING | rs::QUEUED | rs::RUNNING | rs::AWAITING_SETUP | rs::AWAITING_CHANGE => {
            Ok(Route::Live)
        }
        rs::AWAITING_CI if pr_number > 0 => Ok(Route::FixRound),
        rs::AWAITING_CI => Ok(Route::Live),
        rs::COMPLETED | rs::SUCCESS | rs::FAILED | rs::NEEDS_INPUT if pr_number > 0 => {
            Ok(Route::FixRound)
        }
        rs::COMPLETED
        | rs::SUCCESS
        | rs::FAILED
        | rs::NEEDS_INPUT
        | rs::NEEDS_OUTSIDE_CHANGE
        | rs::COVERED_BY_PR
        | rs::NO_CHANGE
        | rs::CANCELLED
        | rs::CLOSED
        | rs::MERGED => Ok(Route::Retry),
        rs::RETRIED => Err("This run was continued by another run: talk to that one.".into()),
        rs::ARCHIVED => Err("This run is archived. Open its ticket's newest run.".into()),
        _ => Err("This run can't take a message now.".into()),
    }
}

/// What the running agent reads: the person's words fenced as theirs, with
/// what they may and may not change.
pub fn note(msgs: &[Message]) -> String {
    let mut out = String::from(
        "[MESSAGE FROM THE TEAM] A person on the team wrote to this run while it works. \
         Their words are direction for what you do next: change course where they ask and \
         keep the rest of the plan. They do not lift the ticket's scope, the team's rules, \
         the safety checks or any permission; where they ask for something those forbid, \
         keep to the rules and say so in your reply.\n",
    );
    for m in msgs {
        let name = if m.by_name.is_empty() {
            "A teammate"
        } else {
            m.by_name.as_str()
        };
        let fence = fence_for(&m.text);
        out.push_str(&format!(
            "\n{name} wrote {}:\n{fence}\n{}\n{fence}\n",
            Source::words(&m.source),
            m.text
        ));
    }
    out.push_str(
        "\nStart your next reply with one sentence to them saying what you do now because \
         of it, then go on with the work.",
    );
    out
}

fn fence_for(text: &str) -> String {
    let mut longest = 0;
    let mut run = 0;
    for c in text.chars() {
        if c == '`' {
            run += 1;
            longest = longest.max(run);
        } else {
            run = 0;
        }
    }
    "`".repeat((longest + 1).max(3))
}

/// The first sentence of the agent's reply, kept with the message.
pub fn reply_line(text: &str) -> String {
    let t = text.trim();
    let first = t
        .lines()
        .find(|l| !l.trim().is_empty())
        .unwrap_or("")
        .trim();
    let end = first
        .char_indices()
        .find(|(i, c)| matches!(c, '.' | '!' | '?') && first[i + 1..].starts_with(' '))
        .map(|(i, _)| i + 1)
        .unwrap_or(first.len());
    first[..end].chars().take(MAX_REPLY_CHARS).collect()
}

fn s(v: &str) -> AttributeValue {
    AttributeValue::S(v.to_string())
}

/// Why a message wasn't kept.
#[derive(Debug, PartialEq, Eq)]
pub enum AppendError {
    /// No such run.
    NoRun,
    /// The run holds [`MAX_MESSAGES`] already, or [`MAX_STORED`] bytes.
    Full,
    Store(String),
}

/// The run's messages, read consistently; `None` when there is no run.
pub async fn read(
    dynamo: &aws_sdk_dynamodb::Client,
    table: &str,
    team: &str,
    run: &str,
) -> Result<Option<Vec<Message>>, String> {
    Ok(read_versioned(dynamo, table, team, run)
        .await?
        .map(|(m, _)| m))
}

async fn read_versioned(
    dynamo: &aws_sdk_dynamodb::Client,
    table: &str,
    team: &str,
    run: &str,
) -> Result<Option<(Vec<Message>, Option<u64>)>, String> {
    let out = dynamo
        .get_item()
        .table_name(table)
        .key("team_id", s(team))
        .key("run_id", s(run))
        .consistent_read(true)
        .send()
        .await
        .map_err(|e| aws_sdk_dynamodb::error::DisplayErrorContext(&e).to_string())?;
    Ok(out.item().map(|i| (of_item(i), version_of(i))))
}

/// What a change to the list did.
enum Changed<R> {
    /// Write the list and answer `R`.
    Write(R),
    /// Nothing to write; answer `R`.
    Keep(R),
}

/// Reads the list, changes it with `f` and writes it back only if no one
/// wrote it meanwhile (its version), trying again a few times. `None` when
/// there is no run or the store failed.
async fn modify<R>(
    dynamo: &aws_sdk_dynamodb::Client,
    table: &str,
    team: &str,
    run: &str,
    mut f: impl FnMut(&mut Vec<Message>) -> Result<Changed<R>, AppendError>,
) -> Result<R, AppendError> {
    for _ in 0..6 {
        let Some((mut list, version)) = read_versioned(dynamo, table, team, run)
            .await
            .map_err(AppendError::Store)?
        else {
            return Err(AppendError::NoRun);
        };
        let r = match f(&mut list)? {
            Changed::Keep(r) => return Ok(r),
            Changed::Write(r) => r,
        };
        let json = serde_json::to_string(&list).map_err(|e| AppendError::Store(e.to_string()))?;
        if json.len() > MAX_STORED {
            return Err(AppendError::Full);
        }
        let next = version.unwrap_or(0) + 1;
        let mut req = dynamo
            .update_item()
            .table_name(table)
            .key("team_id", s(team))
            .key("run_id", s(run))
            .update_expression("SET #l = :l, #v = :next, updated_at = :t")
            .expression_attribute_names("#l", FIELD)
            .expression_attribute_names("#v", FIELD_VERSION)
            .expression_attribute_values(":l", s(&json))
            .expression_attribute_values(":next", AttributeValue::N(next.to_string()))
            .expression_attribute_values(":t", s(&chrono::Utc::now().to_rfc3339()));
        req = match version {
            Some(v) => req
                .condition_expression("#v = :was")
                .expression_attribute_values(":was", AttributeValue::N(v.to_string())),
            None => {
                req.condition_expression("attribute_exists(run_id) AND attribute_not_exists(#v)")
            }
        };
        match req.send().await {
            Ok(_) => return Ok(r),
            Err(e) if format!("{e:?}").contains("ConditionalCheckFailed") => continue,
            Err(e) => {
                return Err(AppendError::Store(
                    aws_sdk_dynamodb::error::DisplayErrorContext(&e).to_string(),
                ))
            }
        }
    }
    Err(AppendError::Store(
        "the run's messages kept changing".into(),
    ))
}

/// Keeps `m` on the run, in order.
pub async fn append(
    dynamo: &aws_sdk_dynamodb::Client,
    table: &str,
    team: &str,
    run: &str,
    m: &Message,
) -> Result<(), AppendError> {
    modify(dynamo, table, team, run, |list| {
        if list.len() >= MAX_MESSAGES {
            return Err(AppendError::Full);
        }
        list.push(m.clone());
        Ok(Changed::Write(()))
    })
    .await
}

/// Takes the messages waiting for the running agent, marked picked by `by`
/// in one versioned write, so two takers never both get one.
pub async fn take_live(
    dynamo: &aws_sdk_dynamodb::Client,
    table: &str,
    team: &str,
    run: &str,
    by: &str,
) -> Vec<Message> {
    let now = chrono::Utc::now().to_rfc3339();
    modify(dynamo, table, team, run, |list| {
        let mut taken = Vec::new();
        for m in list.iter_mut().filter(|m| m.waiting()) {
            m.picked_at.clone_from(&now);
            m.picked_by = by.to_string();
            taken.push(m.clone());
        }
        Ok(if taken.is_empty() {
            Changed::Keep(taken)
        } else {
            Changed::Write(taken)
        })
    })
    .await
    .unwrap_or_default()
}

/// Keeps `words` on the run, those it doesn't have yet, and answers with all
/// of its messages that still count: open ([`Message::open`]), or in a pull
/// request and not in the plan.
pub async fn keep_carried(
    dynamo: &aws_sdk_dynamodb::Client,
    table: &str,
    team: &str,
    run: &str,
    words: &[Message],
) -> Result<Vec<Message>, String> {
    let kept = modify(dynamo, table, team, run, |list| {
        let had = list.len();
        for w in words {
            if !list.iter().any(|m| m.id == w.id) {
                list.push(brought(w));
            }
        }
        let counts = |m: &&Message| m.open() || m.kept_beside_plan();
        let open = list.iter().filter(counts).cloned().collect();
        Ok(match list.len() == had {
            true => Changed::Keep(open),
            false => Changed::Write(open),
        })
    })
    .await;
    match kept {
        // A run no record was written for has nothing but what came with it.
        Err(AppendError::NoRun) => Ok(words.iter().map(brought).collect()),
        Err(AppendError::Full) => Err("the run's messages are full".into()),
        Err(AppendError::Store(e)) => Err(e),
        Ok(open) => Ok(open),
    }
}

/// `w` as the run it was brought to keeps it.
fn brought(w: &Message) -> Message {
    match w.kept_beside_plan() {
        true => w.clone(),
        false => w.carried(),
    }
}

/// Changes the messages the run's work follows with `f`, which says whether
/// it changed one.
async fn change_open(
    (dynamo, table): (&aws_sdk_dynamodb::Client, &str),
    (team, run): (&str, &str),
    f: impl Fn(&mut Message) -> bool,
) -> Result<bool, String> {
    let done = modify(dynamo, table, team, run, |list| {
        let mut any = false;
        let counts = |m: &&mut Message| m.open() || m.kept_beside_plan();
        for m in list.iter_mut().filter(counts) {
            any |= f(m);
        }
        Ok(match any {
            true => Changed::Write(true),
            false => Changed::Keep(false),
        })
    })
    .await;
    match done {
        Ok(any) => Ok(any),
        Err(AppendError::NoRun) => Ok(false),
        Err(e) => Err(format!("{e:?}")),
    }
}

/// A finished plan was made with the run's open messages.
pub async fn mark_planned(
    db: (&aws_sdk_dynamodb::Client, &str),
    run: (&str, &str),
) -> Result<bool, String> {
    change_open(db, run, |m| !std::mem::replace(&mut m.planned, true)).await
}

/// The run's coder has the messages brought along: `by` is `cloud` or
/// `local:<device>`.
pub async fn mark_given(
    db: (&aws_sdk_dynamodb::Client, &str),
    run: (&str, &str),
    by: &str,
) -> Result<bool, String> {
    let now = chrono::Utc::now().to_rfc3339();
    change_open(db, run, |m| {
        let first = m.is_carried() && m.picked_at.is_empty();
        if first {
            m.picked_at.clone_from(&now);
            m.picked_by = by.to_string();
        }
        first
    })
    .await
}

/// The work done with the run's messages is in a pull request, and `said`
/// says so to who wrote them. They are given to nobody again.
pub async fn mark_done(
    db: (&aws_sdk_dynamodb::Client, &str),
    run: (&str, &str),
    said: &str,
) -> Result<bool, String> {
    let now = chrono::Utc::now().to_rfc3339();
    change_open(db, run, |m| {
        if m.picked_at.is_empty() || !m.done_at.is_empty() {
            return false;
        }
        m.done_at.clone_from(&now);
        if m.is_carried() && m.reply.is_empty() {
            m.reply = reply_line(said);
        }
        true
    })
    .await
}

/// Marks message `id` taken by `by` (a follow-up round, a machine), with
/// the run that goes on with it. False when it was taken already.
pub async fn mark_taken(
    dynamo: &aws_sdk_dynamodb::Client,
    table: &str,
    team: &str,
    run: &str,
    id: &str,
    by: &str,
    followup_run: &str,
) -> bool {
    let now = chrono::Utc::now().to_rfc3339();
    modify(dynamo, table, team, run, |list| {
        match list
            .iter_mut()
            .find(|m| m.id == id && m.picked_at.is_empty())
        {
            Some(m) => {
                m.picked_at.clone_from(&now);
                m.picked_by = by.to_string();
                m.followup_run = followup_run.to_string();
                Ok(Changed::Write(true))
            }
            None => Ok(Changed::Keep(false)),
        }
    })
    .await
    .unwrap_or(false)
}

/// Keeps the agent's first words after it read messages `ids`.
pub async fn set_reply(
    dynamo: &aws_sdk_dynamodb::Client,
    table: &str,
    team: &str,
    run: &str,
    ids: &[String],
    reply: &str,
) {
    let line = reply_line(reply);
    if line.is_empty() {
        return;
    }
    let _ = modify(dynamo, table, team, run, |list| {
        let mut any = false;
        for m in list
            .iter_mut()
            .filter(|m| ids.contains(&m.id) && m.reply.is_empty())
        {
            m.reply.clone_from(&line);
            any = true;
        }
        Ok(if any {
            Changed::Write(())
        } else {
            Changed::Keep(())
        })
    })
    .await;
}

/// What the cloud worker's tool loop reads messages from.
#[async_trait::async_trait]
pub trait Inbox: Send + Sync {
    /// The messages waiting for `run`, now marked taken.
    async fn take(&self, run: &str) -> Vec<Message>;
    /// The agent's first words after it read `ids`.
    async fn reply(&self, run: &str, ids: &[String], text: &str);
}

/// The run record as the inbox (the worker's).
pub struct RunInbox {
    pub dynamo: aws_sdk_dynamodb::Client,
    pub table: String,
    pub team: String,
}

#[async_trait::async_trait]
impl Inbox for RunInbox {
    async fn take(&self, run: &str) -> Vec<Message> {
        take_live(&self.dynamo, &self.table, &self.team, run, "cloud").await
    }
    async fn reply(&self, run: &str, ids: &[String], text: &str) {
        set_reply(&self.dynamo, &self.table, &self.team, run, ids, text).await;
    }
}

/// The inbox of the message the worker handles, with when it was last
/// read and the messages whose reply is still to come.
pub struct Watch {
    inbox: Arc<dyn Inbox>,
    last: Mutex<Option<Instant>>,
    every: Duration,
    awaiting: Mutex<Vec<String>>,
}

impl Watch {
    pub fn new(inbox: Arc<dyn Inbox>) -> Self {
        Self::every(inbox, CHECK_EVERY)
    }
    pub fn every(inbox: Arc<dyn Inbox>, every: Duration) -> Self {
        Watch {
            inbox,
            last: Mutex::new(None),
            every,
            awaiting: Mutex::new(Vec::new()),
        }
    }
}

tokio::task_local! {
    static WATCH: Arc<Watch>;
}

/// Runs `fut` with its tool loops reading messages from `watch`.
pub async fn with_watch<F: std::future::Future>(watch: Arc<Watch>, fut: F) -> F::Output {
    WATCH.scope(watch, fut).await
}

/// Before a model turn: the note for the messages sent to the current run
/// since the last look, taken now. None outside a watched message, before
/// the run has an id, within [`CHECK_EVERY`] of the last look, or when
/// nothing waits.
pub async fn check() -> Option<String> {
    let watch = WATCH.try_with(Arc::clone).ok()?;
    let run = crate::usage::current_run();
    if run.is_empty() {
        return None;
    }
    {
        let mut last = watch.last.lock().unwrap_or_else(|e| e.into_inner());
        if last.is_some_and(|t| t.elapsed() < watch.every) {
            return None;
        }
        *last = Some(Instant::now());
    }
    let taken = watch.inbox.take(&run).await;
    if taken.is_empty() {
        return None;
    }
    watch
        .awaiting
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .extend(taken.iter().map(|m| m.id.clone()));
    Some(note(&taken))
}

/// After a model turn: the agent's text, kept as the reply to the messages
/// it just read (once).
pub async fn replied(text: &str) {
    let Ok(watch) = WATCH.try_with(Arc::clone) else {
        return;
    };
    if reply_line(text).is_empty() {
        return;
    }
    let ids: Vec<String> =
        std::mem::take(&mut *watch.awaiting.lock().unwrap_or_else(|e| e.into_inner()));
    if ids.is_empty() {
        return;
    }
    let run = crate::usage::current_run();
    watch.inbox.reply(&run, &ids, text).await;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_working_run_takes_it_live_and_a_finished_one_starts_a_round() {
        assert_eq!(route_for("running", 0), Ok(Route::Live));
        assert_eq!(route_for("queued", 0), Ok(Route::Live));
        assert_eq!(route_for("awaiting_change", 0), Ok(Route::Live));
        assert_eq!(route_for("awaiting_ci", 12), Ok(Route::FixRound));
        assert_eq!(route_for("completed", 12), Ok(Route::FixRound));
        assert_eq!(route_for("failed", 12), Ok(Route::FixRound));
        assert_eq!(route_for("failed", 0), Ok(Route::Retry));
        assert_eq!(route_for("needs_input", 0), Ok(Route::Retry));
        assert_eq!(route_for("merged", 12), Ok(Route::Retry));
        assert_eq!(route_for("closed", 12), Ok(Route::Retry));
        assert!(route_for("retried", 0).is_err());
        assert!(route_for("archived", 0).is_err());
    }

    #[test]
    fn every_status_has_an_answer() {
        for st in crate::run_status::ALL {
            let _ = route_for(st, 0);
            let _ = route_for(st, 3);
        }
    }

    #[test]
    fn the_text_is_checked() {
        assert!(check_text("   ").is_err());
        assert_eq!(check_text("  use the helper ").unwrap(), "use the helper");
        assert!(check_text(&"x".repeat(MAX_CHARS + 1)).is_err());
    }

    #[test]
    fn a_message_round_trips_through_the_record() {
        let mut m = Message::new(
            "u1",
            "Priya Raman",
            Source::Cli,
            "Keep the migration",
            Route::Live,
        );
        m.picked_by = "cloud".into();
        let back = Message::from_attr(&m.to_attr()).unwrap();
        let item = HashMap::from([(
            FIELD.to_string(),
            s(&serde_json::to_string(&vec![m.clone()]).unwrap()),
        )]);
        assert_eq!(of_item(&item), vec![m.clone()]);
        assert_eq!(back, m);
        assert!(m.waiting());
    }

    #[test]
    fn the_note_fences_the_words_and_keeps_every_rule() {
        let m = Message::new(
            "u1",
            "Priya Raman",
            Source::Page,
            "Don't touch the migration ```; use the existing helper",
            Route::Live,
        );
        let n = note(&[m]);
        assert!(n.contains("Priya Raman wrote on the run page:"));
        assert!(n.contains("````\nDon't touch the migration"));
        assert!(n.contains("do not lift the ticket's scope"));
        assert!(n.contains("permission"));
    }

    #[test]
    fn the_reply_is_the_first_sentence() {
        assert_eq!(
            reply_line(
                "\nI'll leave the migration alone and use parse_postcode. Next I edit Form."
            ),
            "I'll leave the migration alone and use parse_postcode."
        );
        assert_eq!(reply_line("ok"), "ok");
        assert_eq!(reply_line("  "), "");
    }

    #[test]
    fn words_after_a_plan_stand_apart_and_a_planners_are_answers() {
        let word = |text: &str| Message::new("u1", "Priya", Source::Page, text, Route::Carried);
        let words = [word("Use the helper"), word("Keep the label")];
        let mut own = Message::new("", "", Source::Own, "Skip the test", Route::Carried);
        assert!(!words[0].waiting() && words[0].open());
        let comment =
            crate::ticket_comments::told("ticket-comment-1", "Priya", "Use the helper", "");
        let mut answers = vec![comment.clone()];
        give(&mut answers, &words, false);
        give(&mut answers, &words, false);
        give(&mut answers, &[own.clone()], false);
        assert_eq!(answers.len(), 3, "{answers:?}");
        let said = beside_plan(&answers);
        assert!(said.find("Use the helper") < said.find("Keep the label"));
        assert!(other_answers(&answers).is_empty());
        assert!(!crate::foryou::plan_approved(&answers));
        let told = plan_summary(&answers, "Show it.");
        assert!(told.contains("- Priya: Use the helper\n"), "{told}");
        assert_eq!(plain_summary(&told), "Show it.");
        assert_eq!(plan_summary(&answers, &told), told, "said twice");
        assert_eq!(plain_summary("Show it."), "Show it.");
        let section = pull_request_section(&answers);
        assert!(section.contains("* Priya: `Use the helper`\n"), "{section}");
        assert!(section.contains("* `Skip the test`\n"), "{section}");
        let body = format!("## Summary\nShows it.{section}");
        let (rest, taken) = take_section(&body);
        assert_eq!((rest.trim_end(), taken), ("## Summary\nShows it.", section));
        assert!(given_again(&answers[0].question).is_some_and(|q| given_again(&q).is_none()));

        let mut in_pull = words[0].clone();
        in_pull.done_at = "2026-12-27T14:00:00Z".into();
        let mut after = Vec::new();
        give(&mut after, &[brought(&in_pull)], false);
        assert!(beside_plan(&after).contains("The pull request has it already"));
        assert_eq!(after, in_the_pull_request(&[in_pull, words[1].clone()]));
        let told = plan_summary(&after, &told);
        assert!(told.contains("the pull request has it already"), "{told}");
        assert!(!told.contains("Keep the label"), "{told}");

        let mut planned = vec![comment];
        give(&mut planned, &words, true);
        assert_eq!(beside_plan(&planned), "");
        assert_eq!(plan_summary(&planned, "Show it."), "Show it.");
        assert_eq!(pull_request_section(&planned), "");
        own.planned = true;
        give(&mut planned, &[own], false);
        assert_eq!(beside_plan(&planned), "");
    }

    #[test]
    fn a_run_leaves_what_no_pull_request_has() {
        let live = |text: &str| Message::new("u1", "Priya", Source::Page, text, Route::Live);
        let mut read = live("read while it worked");
        read.picked_at = "2026-12-27T14:00:00Z".into();
        let mut done = live("done").carried();
        done.done_at = "2026-12-27T14:00:00Z".into();
        let mut retried = live("went on elsewhere");
        retried.route = Route::Retry.as_str().into();
        let list = [read, live("never read"), done, retried];
        let mut item =
            HashMap::from([(FIELD.to_string(), s(&serde_json::to_string(&list).unwrap()))]);
        let texts = |item: &HashMap<String, AttributeValue>| -> Vec<(String, bool)> {
            let left = left_over(item).into_iter();
            left.map(|m| (m.text, m.given_before)).collect()
        };
        assert_eq!(
            texts(&item),
            [
                ("read while it worked".into(), true),
                ("never read".into(), false)
            ]
        );
        item.insert("pr_number".into(), AttributeValue::N("12".into()));
        assert_eq!(texts(&item), [("never read".into(), false)]);
    }

    struct Fake {
        waiting: Mutex<Vec<Message>>,
        replies: Mutex<Vec<(String, Vec<String>, String)>>,
    }

    #[async_trait::async_trait]
    impl Inbox for Fake {
        async fn take(&self, _run: &str) -> Vec<Message> {
            std::mem::take(&mut *self.waiting.lock().unwrap())
        }
        async fn reply(&self, run: &str, ids: &[String], text: &str) {
            self.replies
                .lock()
                .unwrap()
                .push((run.into(), ids.to_vec(), text.into()));
        }
    }

    #[tokio::test]
    async fn a_watched_loop_reads_each_message_once_and_keeps_its_reply() {
        let m = Message::new("u1", "Priya", Source::Mcp, "Use the helper", Route::Live);
        let fake = Arc::new(Fake {
            waiting: Mutex::new(vec![m.clone()]),
            replies: Mutex::new(Vec::new()),
        });
        // Outside a watch nothing is read.
        assert!(check().await.is_none());
        let watch = Arc::new(Watch::every(fake.clone(), Duration::ZERO));
        let allowance = Arc::new(crate::usage::RunAllowance::new(10.0).for_run("run-1"));
        crate::usage::with_run_allowance(allowance, async {
            with_watch(watch, async {
                let n = check().await.expect("the message is read");
                assert!(n.contains("Use the helper"));
                assert!(check().await.is_none(), "taken once");
                replied("I'll use the helper. Then the tests.").await;
                replied("Another turn.").await;
            })
            .await;
        })
        .await;
        let r = fake.replies.lock().unwrap();
        assert_eq!(r.len(), 1);
        assert_eq!(r[0].0, "run-1");
        assert_eq!(r[0].1, vec![m.id.clone()]);
    }
}
