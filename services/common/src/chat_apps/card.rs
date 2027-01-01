//! The one message a thread keeps: what was asked, where it runs, the plan,
//! what it waits on, the pull request and how it ended. Built from the
//! thread and the run's record, the same for Slack and Teams, which each
//! draw it their own way.
//!
//! Everything in it is words CoderHelm or its agent wrote about the run; the
//! drawing escapes all of it.

use std::collections::HashMap;

use aws_sdk_dynamodb::types::AttributeValue;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use super::store::{Stage, Thread};
use crate::plan_view::PlanView;
use crate::run_questions::{Asked, Question};
use crate::run_status as st;

type Item = HashMap<String, AttributeValue>;

/// The most plan steps shown.
pub const MAX_STEPS: usize = 10;
const MAX_TITLE: usize = 150;
const MAX_LINE: usize = 600;

/// What a press asks for. The words are the wire's (a button's id).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Press {
    /// Stop the run.
    Stop,
    Approve,
    /// One of a question's own suggestions.
    Suggest {
        question: String,
        choice: usize,
    },
    /// Every answer filled in on the message.
    Answers,
    /// Work in another repository (or the one to start in).
    Repo,
}

impl Press {
    pub fn id(&self) -> String {
        match self {
            Press::Stop => "ch_stop".into(),
            Press::Approve => "ch_approve".into(),
            Press::Suggest { question, choice } => format!("ch_suggest:{question}:{choice}"),
            Press::Answers => "ch_answers".into(),
            Press::Repo => "ch_repo".into(),
        }
    }

    pub fn parse(id: &str) -> Option<Press> {
        Some(match id {
            "ch_stop" => Press::Stop,
            "ch_approve" => Press::Approve,
            "ch_answers" => Press::Answers,
            "ch_repo" => Press::Repo,
            _ => {
                let (question, choice) = id.strip_prefix("ch_suggest:")?.rsplit_once(':')?;
                Press::Suggest {
                    question: question.to_string(),
                    choice: choice.parse().ok()?,
                }
            }
        })
    }
}

/// A link with its words.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Link {
    pub text: String,
    pub url: String,
}

/// What the message shows.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Card {
    pub title: String,
    /// The run's page.
    pub url: String,
    pub repo: String,
    /// Where it stands, in a few words.
    pub state: String,
    /// More about it: what it waits on, why it ended.
    pub detail: String,
    /// Plan steps and whether each is done.
    pub steps: Vec<(String, bool)>,
    pub more_steps: usize,
    pub questions: Vec<Question>,
    /// The run waits for a yes to its plan.
    pub approve: bool,
    pub pr: Option<Link>,
    /// The run every button here is about.
    pub run: String,
    pub can_stop: bool,
    /// Repositories to choose from; empty shows no choice.
    pub repos: Vec<String>,
    /// Nothing started yet: choosing starts it.
    pub choosing: bool,
}

impl Card {
    /// What the message is known by: it is edited only when this changes.
    pub fn hash(&self) -> String {
        let text = serde_json::to_string(self).unwrap_or_default();
        hex::encode(&Sha256::digest(text.as_bytes())[..12])
    }

    /// One line for a notification or a client that can't draw the rest.
    pub fn line(&self) -> String {
        if self.title.is_empty() {
            return self.state.clone();
        }
        format!("{}: {}", self.title, self.state)
    }
}

pub fn clip(s: &str, max: usize) -> String {
    let s = s.trim();
    if s.chars().count() <= max {
        return s.to_string();
    }
    let mut out: String = s.chars().take(max.saturating_sub(3)).collect();
    while out.ends_with(char::is_whitespace) {
        out.pop();
    }
    out.push_str("...");
    out
}

/// Words for the message: what looks like a secret is taken out first, while
/// it is whole, and then they are cut.
fn shown(text: &str, max: usize) -> String {
    clip(&crate::left_out::tidied(text), max)
}

/// The first line of what was asked.
fn title_of(text: &str) -> String {
    let text = crate::left_out::tidied(text);
    clip(
        text.lines().find(|l| !l.trim().is_empty()).unwrap_or(""),
        MAX_TITLE,
    )
}

/// A question as the message shows it. What is pressed or picked names a
/// suggestion by its place, so the run gets its own words back.
fn shown_question(q: &Question) -> Question {
    let clean = |t: &String| crate::left_out::tidied(t);
    Question {
        question: clean(&q.question),
        why: clean(&q.why),
        suggestions: q.suggestions.iter().map(clean).collect(),
        ..q.clone()
    }
}

/// The message before there is a run: asked, or choosing.
pub fn waiting(t: &Thread) -> Card {
    let mut c = Card {
        title: title_of(&t.text),
        repo: t.repo.clone(),
        detail: shown(&t.note, MAX_LINE),
        ..Default::default()
    };
    match t.stage {
        Stage::Choosing => {
            c.state = "Which repository?".into();
            c.repos = t.offered.clone();
            c.choosing = true;
        }
        Stage::Asked | Stage::Started => c.state = "Starting".into(),
    }
    c
}

fn s(item: &Item, k: &str) -> String {
    item.get(k)
        .and_then(|v| v.as_s().ok())
        .cloned()
        .unwrap_or_default()
}

/// The state's words, and whether the run can still be stopped.
fn state_words(status: &str, has_pr: bool) -> (&'static str, bool) {
    match status {
        st::PENDING | st::QUEUED => ("Starting", true),
        st::RUNNING => ("Working on it", true),
        st::AWAITING_CI => ("Pull request open, checks running", true),
        st::AWAITING_SETUP => ("Waiting for access an admin sets up", true),
        st::AWAITING_CHANGE => ("Waiting for another change to merge", true),
        st::NEEDS_INPUT => ("Waiting for you", true),
        st::NEEDS_OUTSIDE_CHANGE => ("Needs a change outside the code", true),
        st::COVERED_BY_PR => ("Another pull request already does this", false),
        st::NO_CHANGE => ("Nothing to change", false),
        st::COMPLETED | st::SUCCESS if has_pr => ("Pull request ready for review", false),
        st::COMPLETED | st::SUCCESS => ("Done", false),
        st::MERGED => ("Merged", false),
        st::FAILED => ("Didn't finish", false),
        st::CANCELLED => ("Stopped", false),
        st::CLOSED => ("Closed", false),
        st::RETRIED => ("Going on", false),
        _ => ("Working on it", false),
    }
}

/// The message of a run: `asked` is what it asks while it waits, `plan` the
/// plan it wrote.
pub fn of_run(t: &Thread, item: &Item, asked: Option<&Asked>, plan: &PlanView, url: &str) -> Card {
    let status = s(item, "status");
    let pr_url = s(item, "pr_url");
    let (state, can_stop) = state_words(&status, !pr_url.is_empty());
    let title = s(item, "title");
    let mut c = Card {
        title: if title.trim().is_empty() {
            title_of(&t.text)
        } else {
            shown(&title, MAX_TITLE)
        },
        url: url.to_string(),
        repo: Some(s(item, "repo"))
            .filter(|r| !r.is_empty())
            .unwrap_or_else(|| t.repo.clone()),
        state: state.into(),
        run: s(item, "run_id"),
        can_stop,
        ..Default::default()
    };
    if !pr_url.is_empty() {
        let n = item
            .get("pr_number")
            .and_then(|v| v.as_n().ok())
            .cloned()
            .unwrap_or_default();
        c.pr = Some(Link {
            text: if n.is_empty() {
                "Pull request".into()
            } else {
                format!("Pull request #{n}")
            },
            url: pr_url,
        });
    }
    // Someone works on it: nothing is asked and nothing can be pressed.
    if let Some(why) = crate::local_runs::store::person_has(item) {
        c.state = "Taken over".into();
        c.detail = shown(&why, MAX_LINE);
        c.can_stop = false;
        return c;
    }
    let wait = crate::run_wait::WaitingOn::of_item(item);
    match status.as_str() {
        st::NEEDS_INPUT => {
            let qs = asked.map(|a| a.questions.as_slice()).unwrap_or_default();
            c.approve = qs
                .iter()
                .any(|q| q.question.trim() == crate::foryou::PLAN_QUESTION);
            if c.approve {
                c.state = "Plan ready for your OK".into();
            } else if !qs.is_empty() {
                c.questions = qs.iter().map(shown_question).collect();
            } else if let Some(w) = wait {
                c.detail = shown(&w.sentences(), MAX_LINE);
            }
        }
        st::AWAITING_SETUP | st::AWAITING_CHANGE | st::NEEDS_OUTSIDE_CHANGE => {
            c.detail = wait
                .map(|w| shown(&w.sentences(), MAX_LINE))
                .unwrap_or_default();
        }
        st::FAILED | st::CANCELLED | st::CLOSED => {
            c.detail = shown(&s(item, "error_message"), MAX_LINE);
        }
        st::NO_CHANGE => c.detail = shown(&s(item, "no_change"), MAX_LINE),
        _ => {}
    }
    // The plan while it is what the run works from or waits on.
    if c.approve || matches!(status.as_str(), st::RUNNING | st::AWAITING_CI) {
        let steps: Vec<_> = plan.repos.iter().flat_map(|r| r.steps.iter()).collect();
        c.more_steps = steps.len().saturating_sub(MAX_STEPS);
        c.steps = steps
            .iter()
            .take(MAX_STEPS)
            .map(|x| (shown(&x.text, 200), x.done))
            .collect();
    }
    // Why this repository, and another one while there is nothing to lose.
    if c.can_stop && c.pr.is_none() {
        if c.detail.is_empty() && matches!(status.as_str(), st::PENDING | st::QUEUED) {
            c.detail = shown(&t.note, MAX_LINE);
        }
        c.repos = t
            .offered
            .iter()
            .filter(|r| **r != c.repo)
            .cloned()
            .collect();
    }
    c
}

/// The answers in a reply to several questions: lines that start with a
/// question's number ("1. ..." or "2) ..."), each going on until the next.
/// `None` when it doesn't start with a number that was asked.
pub fn numbered(reply: &str, asked: usize) -> Option<Vec<(usize, String)>> {
    let mut out: Vec<(usize, String)> = Vec::new();
    for line in reply.trim().lines() {
        let l = line.trim();
        let digits: String = l.chars().take_while(char::is_ascii_digit).collect();
        let rest = &l[digits.len()..];
        let n = digits.parse::<usize>().ok().filter(|n| {
            (1..=asked).contains(n) && (rest.starts_with('.') || rest.starts_with(')'))
        });
        match (n, out.last_mut()) {
            (Some(n), _) => out.push((n - 1, rest[1..].trim().to_string())),
            (None, Some((_, text))) => {
                text.push('\n');
                text.push_str(l);
            }
            (None, None) => return None,
        }
    }
    (!out.is_empty()).then_some(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::plan_view;

    fn av(v: &str) -> AttributeValue {
        AttributeValue::S(v.into())
    }

    fn run(status: &str) -> Item {
        HashMap::from([
            ("run_id".into(), av("R1")),
            ("status".into(), av(status)),
            ("title".into(), av("Keep the postcode")),
            ("repo".into(), av("fernway/web")),
        ])
    }

    fn thread() -> Thread {
        Thread {
            text: "keep the postcode on the form\nplease".into(),
            repo: "fernway/web".into(),
            note: "It names the address form.".into(),
            offered: vec!["fernway/web".into(), "fernway/api".into()],
            stage: Stage::Started,
            ..Default::default()
        }
    }

    fn asked(q: &str, n: usize) -> Asked {
        Asked {
            questions: (1..=n)
                .map(|i| Question {
                    id: format!("q{i}"),
                    question: q.into(),
                    ..Default::default()
                })
                .collect(),
            ..Default::default()
        }
    }

    #[test]
    fn a_plan_waiting_for_a_yes_shows_its_steps_and_can_be_approved() {
        let plan = plan_view::parse("- [x] Read the form\n- [ ] Keep the value\n", "");
        let a = asked(crate::foryou::PLAN_QUESTION, 1);
        let c = of_run(&thread(), &run(st::NEEDS_INPUT), Some(&a), &plan, "u");
        assert!(c.approve && c.can_stop);
        assert!(
            c.questions.is_empty(),
            "the plan question is the button, not a question"
        );
        assert_eq!(c.steps.len(), 2);
        assert!(c.steps[0].1 && !c.steps[1].1);
    }

    #[test]
    fn the_repository_can_change_until_there_is_a_pull_request() {
        let none = PlanView::default();
        let c = of_run(&thread(), &run(st::RUNNING), None, &none, "u");
        assert_eq!(c.repos, ["fernway/api"]);
        let mut i = run(st::RUNNING);
        i.insert("pr_url".into(), av("https://github.com/fernway/web/pull/3"));
        i.insert("pr_number".into(), AttributeValue::N("3".into()));
        let c = of_run(&thread(), &i, None, &none, "u");
        assert!(c.repos.is_empty());
        assert_eq!(c.pr.unwrap().text, "Pull request #3");
    }

    #[test]
    fn a_run_someone_has_says_who_and_offers_nothing_to_press() {
        let none = PlanView::default();
        let plan = asked(crate::foryou::PLAN_QUESTION, 1);
        let other = asked("Which one?", 1);
        for (status, a) in [
            (st::NEEDS_INPUT, Some(&plan)),
            (st::NEEDS_INPUT, Some(&other)),
            (st::RUNNING, None),
        ] {
            let mut i = run(status);
            i.insert("local_state".into(), av("taken_over"));
            i.insert("runner_person_name".into(), av("Mara Ek"));
            let c = of_run(&thread(), &i, a, &none, "u");
            assert!(c.detail.starts_with("Mara Ek took this run over"));
            assert_eq!(c.state, "Taken over");
            assert!(!c.approve && !c.can_stop, "{status}");
            assert!(c.questions.is_empty() && c.repos.is_empty(), "{status}");
        }
        // Once it ended it is nobody's.
        let mut i = run(st::MERGED);
        i.insert("local_state".into(), av("taken_over"));
        assert_eq!(of_run(&thread(), &i, None, &none, "u").state, "Merged");
    }

    #[test]
    fn nothing_the_message_shows_looks_like_a_secret() {
        let key = format!("AKIA{}", "Q3EGRIPLJ7ZT5XWN");
        let text = format!("use {key} here");
        let mut i = run(st::NEEDS_INPUT);
        i.insert("title".into(), av(&text));
        let mut a = asked(&text, 1);
        a.questions[0].why = text.clone();
        a.questions[0].suggestions = vec![text.clone()];
        let none = PlanView::default();
        let mut cards = vec![of_run(&thread(), &i, Some(&a), &none, "u")];
        i.insert("status".into(), av(st::FAILED));
        // Cut in the middle of it, half of it would show.
        let long = format!("{} {key}", "x".repeat(MAX_LINE - 15));
        i.insert("error_message".into(), av(&long));
        cards.push(of_run(&thread(), &i, None, &none, "u"));
        i.insert("status".into(), av(st::RUNNING));
        let plan = plan_view::parse(&format!("- [ ] {text}\n"), "");
        cards.push(of_run(&thread(), &i, None, &plan, "u"));
        cards.push(waiting(&Thread {
            text: text.clone(),
            note: text.clone(),
            ..Default::default()
        }));
        for c in cards {
            let all = serde_json::to_string(&c).unwrap();
            assert!(!all.contains("AKIA"), "{all}");
        }
    }

    #[test]
    fn a_finished_run_offers_nothing_to_press() {
        for status in [
            st::MERGED,
            st::FAILED,
            st::CANCELLED,
            st::CLOSED,
            st::NO_CHANGE,
        ] {
            let c = of_run(&thread(), &run(status), None, &PlanView::default(), "u");
            assert!(!c.can_stop && !c.approve && c.repos.is_empty(), "{status}");
        }
    }

    #[test]
    fn every_status_has_words() {
        for status in st::ALL {
            assert!(!state_words(status, false).0.is_empty());
        }
    }

    #[test]
    fn the_message_is_edited_only_when_it_shows_something_new() {
        let none = PlanView::default();
        let a = of_run(&thread(), &run(st::RUNNING), None, &none, "u");
        let mut again = run(st::RUNNING);
        again.insert("updated_at".into(), av("later"));
        assert_eq!(a.hash(), of_run(&thread(), &again, None, &none, "u").hash());
        assert_ne!(
            a.hash(),
            of_run(&thread(), &run(st::MERGED), None, &none, "u").hash()
        );
    }

    #[test]
    fn numbered_answers_are_read() {
        assert_eq!(
            numbered("1. Production\n2) Yes,\nboth", 2).unwrap(),
            [(0, "Production".to_string()), (1, "Yes,\nboth".to_string())]
        );
        assert!(numbered("Use production", 2).is_none());
        assert!(numbered("3. no such question", 2).is_none());
        assert!(numbered("2 of them", 2).is_none());
    }

    #[test]
    fn a_press_reads_back() {
        for p in [
            Press::Stop,
            Press::Approve,
            Press::Answers,
            Press::Repo,
            Press::Suggest {
                question: "q1".into(),
                choice: 2,
            },
        ] {
            assert_eq!(Press::parse(&p.id()), Some(p));
        }
        assert_eq!(Press::parse("something"), None);
    }
}
