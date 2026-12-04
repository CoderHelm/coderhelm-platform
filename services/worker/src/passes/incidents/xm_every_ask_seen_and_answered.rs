//! xm. The owner commented `@CoderHelm re-review` on a person's pull
//! request and nothing visibly happened. He asked again, pasting the
//! mention, and GitHub's editor had turned it into the link it rendered:
//! `https://github.com/CoderHelm re-review`. That comment wasn't read as
//! addressed to CoderHelm at all.
//!
//! Why: the parser only knew the text `@coderhelm`, so the pasted link was
//! no command. And an accepted command showed nothing in the conversation
//! until its answer posted: a re-review that waited behind another review
//! of the same commit, or ran long, looked exactly like one that was lost.
//! A command refused for its author's standing, or because the reviewer is
//! off for the repository, was refused in a log line only, and a person
//! whose login contains the name was taken for the app.
//!
//! Guarantee: every way a person addresses CoderHelm counts: `@coderhelm`,
//! `@CoderHelm`, `@coderhelm[bot]`, the app's slug, the pasted link to the
//! organization or the app, a Markdown link to either, in any case, with
//! any punctuation around it. A link alone, or in a sentence, is not a
//! command, and neither is an email address or a repository link. An
//! accepted command gets 👀 from the gateway before its work is queued; the
//! review that answers it swaps 👀 for 🚀. A refused one gets one short
//! reply saying why. A re-review ask that comes while an identical review
//! of the commit is running is answered by that review's verdict: two quick
//! asks are one review, never zero. A person's re-review ask is always a
//! fresh model review, even when nothing on the commit changed; only
//! automatic triggers return the standing verdict without one. An edit that
//! makes a comment a command runs it, under its own job key.

use super::fixture::fn_src;
use crate::passes::review_policy::{claim_still_running, start, Start};
use crate::passes::review_sweep::ReviewRecord;
use common::address::{ask_added_by_edit, ask_key, parse_ask};
use common::review_ack::{
    ack_sk, collapsed, refusal_line, see, swap, to_settle, Ack, Reactions, Refusal, Waiting,
    ANSWERED, SEEN,
};
use std::sync::Mutex;

const OWNER: &str = "acme-shop";
const REPO: &str = "storefront";
const PR: u64 = 214;
const HEAD: &str = "c0ffee1d00d2";

fn webhook() -> &'static str {
    include_str!("../../../../gateway/src/routes/github_webhook.rs")
}
fn reviewer() -> &'static str {
    include_str!("../review_pr.rs")
}

/// GitHub's reactions on the person's comments, as a list of calls.
#[derive(Default)]
struct Comments {
    calls: Mutex<Vec<String>>,
    on: Mutex<Vec<(u64, String)>>,
}

impl Comments {
    fn reactions_on(&self, comment: u64) -> Vec<String> {
        self.on
            .lock()
            .unwrap()
            .iter()
            .filter(|(c, _)| *c == comment)
            .map(|(_, r)| r.clone())
            .collect()
    }
}

impl Reactions for Comments {
    async fn add(&self, _o: &str, _r: &str, ack: &Ack, content: &str) -> Option<u64> {
        let mut on = self.on.lock().unwrap();
        on.push((ack.comment_id, content.to_string()));
        self.calls
            .lock()
            .unwrap()
            .push(format!("add {content} {}", ack.comment_id));
        Some(on.len() as u64)
    }
    async fn remove(&self, _o: &str, _r: &str, ack: &Ack, id: u64) -> bool {
        let mut on = self.on.lock().unwrap();
        // Reaction ids are positions here; drop the one asked for.
        if let Some(slot) = on.get_mut(id as usize - 1) {
            slot.1 = format!("removed {}", slot.1);
        }
        self.calls
            .lock()
            .unwrap()
            .push(format!("remove {id} {}", ack.comment_id));
        true
    }
}

fn record(head: &str, at: &str) -> ReviewRecord {
    ReviewRecord {
        verdict: "APPROVE".into(),
        posted_as: "APPROVE".into(),
        head_sha: head.into(),
        created_at: at.into(),
        body: "Looks right.".into(),
        fingerprint: None,
        holding: Vec::new(),
        posted_body: String::new(),
        reviewer_build: crate::passes::review_build::REVIEWER_BUILD.into(),
    }
}

fn waiting(ack: &Ack, head: &str) -> Waiting {
    Waiting {
        sk: ack_sk(OWNER, REPO, PR, ack),
        ack: ack.clone(),
        head: head.into(),
        answered: false,
    }
}

#[test]
fn both_of_the_owners_comments_are_re_review_commands() {
    // The two comments as written.
    for body in [
        "@CoderHelm re-review",
        "https://github.com/CoderHelm re-review",
    ] {
        let ask = parse_ask(body).unwrap_or_else(|| panic!("{body} was not read as a command"));
        assert!(
            ask.rereview && !ask.bare && ask.question.is_none(),
            "{body}"
        );
    }
}

#[test]
fn every_way_to_address_coderhelm_counts() {
    for body in [
        "@coderhelm re-review",
        "@CoderHelm re-review",
        "@CODERHELM Re-Review",
        "@coderhelm[bot] re-review",
        "@coderhelm-app re-review",
        "@CoderHelm, re-review.",
        "(@CoderHelm) re-review!",
        "re-review @CoderHelm",
        "https://github.com/CoderHelm re-review",
        "https://github.com/CoderHelm/ re-review",
        "github.com/CoderHelm re-review",
        "<https://github.com/CoderHelm> re-review",
        "https://github.com/apps/coderhelm re-review",
        "[@CoderHelm](https://github.com/CoderHelm) re-review",
        "[CoderHelm](https://github.com/apps/coderhelm) re-review",
        "> earlier words\nhttps://github.com/CoderHelm re-review",
        "/coderhelm re-review",
    ] {
        assert!(
            parse_ask(body).is_some_and(|a| a.rereview),
            "{body:?} should be the re-review command"
        );
    }
    // Words after the link are a question for the model, as after a mention.
    let q = parse_ask("https://github.com/CoderHelm is the null check needed?").unwrap();
    assert_eq!(q.question.as_deref(), Some("is the null check needed?"));
}

#[test]
fn a_reference_is_not_a_command() {
    for body in [
        "https://github.com/CoderHelm",
        "[CoderHelm](https://github.com/CoderHelm)",
        "the review came from https://github.com/CoderHelm, thanks",
        "https://github.com/CoderHelm/storefront re-review",
        "mail help@coderhelm.dev to re-review",
        "> @CoderHelm re-review\nthat was the old ask",
        "`@CoderHelm re-review`",
    ] {
        assert_eq!(parse_ask(body), None, "{body:?} is not a command");
    }
}

#[test]
fn an_edit_that_makes_a_command_runs_once_under_its_own_key() {
    assert!(ask_added_by_edit("lgtm", "https://github.com/CoderHelm re-review").is_some());
    assert!(ask_added_by_edit("@CoderHelm why this?", "@CoderHelm re-review").is_some());
    assert!(ask_added_by_edit("@CoderHelm re-review", "@CoderHelm re-review.").is_none());
    // The comment's first version and the edit are two jobs; a repeat
    // delivery of either is the same job.
    let first = ask_key(1501, None);
    let edit = ask_key(1501, Some("2030-05-02T10:04:00Z"));
    assert_ne!(first, edit);
    assert_eq!(edit, ask_key(1501, Some("2030-05-02T10:04:00Z")));
    // The gateway keys both surfaces' asks this way.
    let hook = webhook();
    assert!(
        hook.matches("common::address::ask_key(comment_id, edited_at(payload))")
            .count()
            >= 2
    );
}

#[tokio::test]
async fn an_accepted_ask_is_seen_then_answered() {
    let gh = Comments::default();
    let mut ack = Ack::new(1501, false, true);
    see(&gh, OWNER, REPO, &mut ack).await;
    assert_eq!(gh.reactions_on(1501), vec![SEEN]);
    // The review posts its verdict on the head the person asked about.
    let settle = to_settle(
        OWNER,
        REPO,
        PR,
        &[waiting(&ack, HEAD)],
        Some(&ack),
        HEAD,
        true,
    );
    assert_eq!(settle.len(), 1);
    for w in &settle {
        swap(&gh, OWNER, REPO, &w.ack).await;
    }
    assert_eq!(
        gh.reactions_on(1501),
        vec![format!("removed {SEEN}"), ANSWERED.to_string()]
    );
}

#[tokio::test]
async fn two_quick_asks_are_one_review_never_zero() {
    let gh = Comments::default();
    // First ask starts the review; the second comes while it runs.
    let mut first = Ack::new(1501, false, true);
    let mut second = Ack::new(1502, false, true);
    see(&gh, OWNER, REPO, &mut first).await;
    see(&gh, OWNER, REPO, &mut second).await;
    let on_record = vec![waiting(&first, HEAD), waiting(&second, HEAD)];

    // The second ask finds the commit's claim taken after the last finished
    // review: the review is running, so it waits for it with its 👀.
    let earlier = vec![record(HEAD, "2030-05-02T09:00:00Z")];
    assert!(claim_still_running(
        Some("2030-05-02T10:00:00Z"),
        &earlier,
        HEAD
    ));
    assert!(claim_still_running(None, &[], HEAD));

    // The first review posts its verdict: both asks are answered by it.
    let settled = to_settle(OWNER, REPO, PR, &on_record, Some(&first), HEAD, true);
    let ids: Vec<u64> = settled.iter().map(|w| w.ack.comment_id).collect();
    assert_eq!(ids, vec![1501, 1502]);
    for w in &settled {
        swap(&gh, OWNER, REPO, &w.ack).await;
    }
    for c in [1501, 1502] {
        assert_eq!(
            gh.reactions_on(c).last().map(String::as_str),
            Some(ANSWERED)
        );
    }

    // The second ask's job looks again: answered, so no second review.
    let mut answered = waiting(&second, HEAD);
    answered.answered = true;
    assert!(collapsed(&second, Some(&answered)));

    // The claim is now older than the finished review: a third ask runs.
    let done = vec![record(HEAD, "2030-05-02T10:06:00Z")];
    assert!(!claim_still_running(
        Some("2030-05-02T10:00:00Z"),
        &done,
        HEAD
    ));
}

#[test]
fn a_persons_reask_is_a_fresh_review_even_when_nothing_changed() {
    // The commit was reviewed and nothing it rests on changed since.
    let done = vec![record(HEAD, "2030-05-02T10:06:00Z")];
    // A person asking, by comment or by GitHub's re-request: a fresh review.
    assert_eq!(start("reply", HEAD, "", &done), Start::Review);
    assert_eq!(start("rerequest", HEAD, "", &done), Start::Review);
    // An automatic trigger keeps the cheap path: the verdict stands.
    assert!(matches!(
        start("synchronize", HEAD, "", &done),
        Start::ReturnExisting { .. }
    ));
    // No path in the review answers a person's ask from the standing
    // verdict without a model review.
    let once = fn_src(reviewer(), "async fn run_once(");
    assert!(!once.contains("standing_answer("));
    assert!(!once.contains("answers_from_standing("));
}

#[test]
fn an_ask_the_running_review_didnt_answer_runs_its_own() {
    let ask = Ack::new(1502, false, true);
    let on_record = vec![waiting(&ask, HEAD)];
    // The running review failed: nothing stored, nothing settled.
    assert!(!collapsed(&ask, on_record.first()));
    // It reviewed another commit: the ask isn't answered by it.
    assert!(to_settle(OWNER, REPO, PR, &on_record, None, "beef0000", true).is_empty());
    // It posted nothing new (an automatic review with no news).
    assert!(to_settle(OWNER, REPO, PR, &on_record, None, HEAD, false).is_empty());
    // A question is answered only by its own job, never by a verdict.
    let question = Ack::new(1503, false, false);
    assert!(to_settle(
        OWNER,
        REPO,
        PR,
        &[waiting(&question, HEAD)],
        None,
        HEAD,
        true
    )
    .is_empty());
    // After its waits the ask runs anyway (`deferred_ask` stops deferring).
    let mut msg = crate::models::ReviewMessage {
        trigger: "reply".into(),
        dedup_key: "reply#1502".into(),
        ..Default::default()
    };
    for _ in 0..crate::passes::review_policy::ASK_MAX_WAITS {
        msg = crate::passes::review_policy::deferred_ask(&msg).expect("waits");
    }
    assert!(crate::passes::review_policy::deferred_ask(&msg).is_none());
}

#[test]
fn a_refused_command_is_told_why_once() {
    for r in [Refusal::NoStanding, Refusal::ReviewerOff] {
        let line = refusal_line(r);
        assert!(!line.is_empty() && !line.contains('\n'));
    }
    let hook = webhook();
    // Said once per comment, on both surfaces, for both reasons.
    let refuse = fn_src(hook, "pub(crate) async fn refuse(");
    assert!(refuse.contains("refusal_sk") && refuse.contains("Claim::Held"));
    let issue = fn_src(hook, "async fn handle_issue_comment(");
    assert!(issue.contains("Refusal::NoStanding") && issue.contains("Refusal::ReviewerOff"));
    let line = fn_src(hook, "async fn handle_review_comment(");
    assert!(line.contains("Refusal::NoStanding") && line.contains("Refusal::ReviewerOff"));
}

#[test]
fn the_gateway_sees_the_ask_before_queueing_and_the_review_answers_it() {
    let hook = webhook();
    let send = fn_src(hook, "pub(crate) async fn send_review_job(");
    let seen = send.find("acknowledge(").expect("👀 in send_review_job");
    let recorded = send
        .find("review_ack::register(")
        .expect("the ask recorded");
    let queued = send.find("send_to_queue_after(").expect("queued");
    assert!(seen < queued && recorded < queued);
    // Both surfaces carry the ask to the job.
    let issue = fn_src(hook, "async fn handle_issue_comment(");
    assert!(
        issue.contains("ack: Some(common::review_ack::Ack::new(comment_id, false, is_rereview))")
    );
    let line = fn_src(hook, "async fn handle_review_comment(");
    assert!(
        line.contains("ack: Some(common::review_ack::Ack::new(comment_id, true, ask.rereview))")
    );
    // A person whose login contains the name is a person.
    assert!(issue.contains("is_coderhelm_user(&payload[\"comment\"][\"user\"])"));
    assert!(!issue.contains("commenter.contains(\"coderhelm\")"));

    let rev = reviewer();
    let store = fn_src(rev, "async fn store_review_record(");
    assert!(store.contains("settle_acks("));
    let once = fn_src(rev, "async fn run_once(");
    assert!(once.contains("collapsed_ask(state, &msg)"));
    assert!(once.contains("claim_still_running("));
}
