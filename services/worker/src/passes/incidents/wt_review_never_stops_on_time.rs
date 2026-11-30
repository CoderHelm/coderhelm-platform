//! wt. A pull request that rewrote a bookstore's test data (dozens of
//! files, nearly all fixtures, tests and docs) was reviewed in one pass. The pass
//! ran past the review job's time budget. The job counted that as a service
//! error and was retried into the same wall; when the retries were spent it
//! left a note on the pull request: "Review of hit the 780s time budget and
//! didn't complete, no verdict yet. Comment `@coderhelm re-review` to
//! trigger it now, or push a new commit." The commit was missing from the
//! sentence, the note handed the work to a person, its stored gist said "a
//! service error" while the text said the time budget, and the check showed
//! the review as skipped. No verdict came.
//!
//! Guarantees: a review never ends without a verdict because of time. The
//! work is sized before the reading starts and split into parts that each
//! fit the budget; code gets the full pass, tests, test data, docs and
//! generated files a lighter one. Parts are read across as many invocations
//! as they need, from a checkpoint the job carries (the parts done, the
//! head commit, and where each finished part's answers are kept outside the
//! queue message, which stays small however many parts there are), and
//! merged into one review with one verdict on that head. A part that runs
//! out of time while it reads is made smaller and read again in the next
//! invocation; the parts already read
//! are never read again. Only a real error is a failure: it is retried with
//! backoff from the checkpoint, and after the last retry CoderHelm says so
//! once, as its own problem, with the same reason on the pull request, in
//! its stored gist and on the check, and runs the review again itself. The
//! check waits, queued, for every review CoderHelm still owes. Nothing a
//! review shows has an empty slot.

use common::review_parts::{
    self as rp, Changed, Checkpoint, PartRead, PartReader, Reading, AFTER_READING_SECS, BUDGET_SECS,
};
use serde_json::{json, Value};

use crate::models::ReviewMessage;
use crate::passes::{review_agent, review_pr, review_session, review_sweep};

const HEAD: &str = "4e1d9a07c2b35f6e8d0a1b2c3d4e5f60718293a4";

/// The rewrite: three files of code, and the bookstore's test data, tests and
/// docs rewritten around them.
fn the_rewrite() -> Vec<Changed> {
    let mut files = vec![
        Changed {
            path: "src/catalog/price.ts".into(),
            additions: 40,
            deletions: 12,
        },
        Changed {
            path: "src/catalog/shelf.ts".into(),
            additions: 25,
            deletions: 8,
        },
        Changed {
            path: "src/orders/checkout.ts".into(),
            additions: 30,
            deletions: 10,
        },
    ];
    files.extend((0..27).map(|i| Changed {
        path: format!("tests/fixtures/books/book_{i:02}.json"),
        additions: 14,
        deletions: 9,
    }));
    files.extend((0..9).map(|i| Changed {
        path: format!("tests/catalog/shelf_{i}.test.ts"),
        additions: 12,
        deletions: 3,
    }));
    files.extend((0..5).map(|i| Changed {
        path: format!("docs/catalog/page_{i}.md"),
        additions: 8,
        deletions: 2,
    }));
    files
}

fn job() -> ReviewMessage {
    ReviewMessage {
        team_id: "team-acme".into(),
        installation_id: 4242,
        repo_owner: "acme".into(),
        repo_name: "bookstore".into(),
        pr_number: 31,
        head_sha: HEAD.into(),
        label: "ch-review".into(),
        trigger: "label".into(),
        dedup_key: format!("head#{HEAD}"),
        ..Default::default()
    }
}

/// The reviewer's answer for a part: a line of the overview for each of its
/// files, and one finding in the price code.
fn answer_for(files: &[String]) -> Value {
    let findings: Vec<Value> = files
        .iter()
        .filter(|f| f.as_str() == "src/catalog/price.ts")
        .map(|f| {
            json!({
                "file": f,
                "line": 12,
                "severity": "blocking",
                "category": "correctness",
                "title": "A discount above the list price makes the total negative",
                "body": "The total subtracts the discount without a floor.",
                "evidence": "verified-defect"
            })
        })
        .collect();
    json!({
        "verdict": "COMMENT",
        "summary": format!("Read {} files.", files.len()),
        "findings": findings,
        "overview": {
            "summary": "Rewrites the catalog's test data.",
            "files": files.iter().map(|f| json!({"path": f, "description": "rewritten"})).collect::<Vec<_>>()
        }
    })
}

fn one_answer(files: &[String]) -> Vec<Value> {
    vec![answer_for(files)]
}

/// One invocation's clock and a model that takes the time it takes: a fake
/// reader, the same one the job's own reader stands in for.
struct Invocation<'a> {
    /// Seconds used so far in this invocation (the review's setup counts).
    now: u64,
    /// How long the model takes over a part, by its files.
    takes: &'a (dyn Fn(&rp::Part) -> u64 + Sync),
    /// Every part read, by its files, across every invocation.
    reads: &'a mut Vec<Vec<String>>,
    /// A part whose read fails for a real error.
    fails: Option<&'a str>,
    /// What the model answers for a part, by its files.
    answers: fn(&[String]) -> Vec<Value>,
    progress: Option<(Checkpoint, Option<usize>)>,
}

#[async_trait::async_trait]
impl PartReader for Invocation<'_> {
    fn left_secs(&self) -> u64 {
        (BUDGET_SECS - AFTER_READING_SECS).saturating_sub(self.now)
    }
    fn progress(&mut self, ck: &Checkpoint, reading: Option<usize>) {
        self.progress = Some((ck.clone(), reading));
    }
    async fn read(&mut self, ck: &Checkpoint, index: usize) -> PartRead {
        let part = &ck.parts[index];
        if let Some(bad) = self.fails {
            if part.files.iter().any(|f| f == bad) {
                return PartRead::Failed("the model call failed: model API 529 overloaded".into());
            }
        }
        let left = self.left_secs();
        let took = (self.takes)(part);
        if took > left {
            self.now += left;
            return PartRead::OutOfTime;
        }
        self.now += took;
        self.reads.push(part.files.clone());
        PartRead::Read((self.answers)(&part.files))
    }
}

/// The review job, invocation after invocation, as `review_pr::run` drives
/// it: each one starts from the checkpoint the last one sent on (through
/// the queue, as JSON), with a fresh budget and two minutes of setup.
async fn review_until_done(
    files: &[Changed],
    takes: &(dyn Fn(&rp::Part) -> u64 + Sync),
    reads: &mut Vec<Vec<String>>,
    answers: fn(&[String]) -> Vec<Value>,
) -> (Checkpoint, u32, usize) {
    let store = rp::MemoryAnswers::default();
    let mut msg = job();
    let mut invocations = 0;
    let mut largest = 0;
    loop {
        invocations += 1;
        assert!(
            invocations <= 12,
            "the review keeps going on without ending"
        );
        let mut ck = rp::resume_or_plan(msg.review_checkpoint.as_ref(), HEAD, files);
        let mut inv = Invocation {
            now: 120,
            takes,
            reads,
            fails: None,
            answers,
            progress: None,
        };
        match rp::read_parts(&mut ck, files, &mut inv, &store).await {
            Ok(Reading::Done) => return (ck, invocations, largest),
            Ok(Reading::Continue) => {
                let next = review_pr::continue_message(&msg, HEAD, ck.step_on().unwrap());
                assert_eq!(next.attempt, msg.attempt, "time spends no attempt");
                assert_eq!(next.head_sha, HEAD, "the same head");
                // The body the queue gets, as `enqueue_review` sends it.
                let body = review_sweep::review_job_body(&next);
                assert!(
                    body.len() < rp::MAX_MESSAGE_BYTES,
                    "the next step's message is {} bytes",
                    body.len()
                );
                largest = largest.max(body.len());
                let crate::models::WorkerMessage::Review(back) =
                    serde_json::from_str(&body).unwrap()
                else {
                    panic!("not a review job: {body}");
                };
                msg = back;
            }
            Err(why) => panic!("time is not a failure: {why}"),
        }
    }
}

/// A slow model: the full pass a minute and a half a file, the lighter one
/// fifteen seconds. The whole rewrite in one pass would take well over the
/// budget of one invocation.
fn slow(part: &rp::Part) -> u64 {
    let per_file = match part.depth {
        rp::Depth::Full => 90,
        rp::Depth::Light => 15,
    };
    30 + per_file * part.files.len() as u64
}

#[tokio::test]
async fn a_big_rewrite_finishes_across_steps_with_one_verdict() {
    let files = the_rewrite();
    let whole: u64 = slow(&rp::Part {
        files: files.iter().map(|f| f.path.clone()).collect(),
        depth: rp::Depth::Full,
        ..Default::default()
    });
    assert!(whole > BUDGET_SECS, "one pass can't fit: {whole}s");
    let plan = rp::plan(&files);
    assert!(plan.len() > 1);
    assert_eq!(plan[0].depth, rp::Depth::Full, "code first, in full");
    assert!(plan[0].files.iter().all(|f| f.starts_with("src/")));
    assert!(plan[1..].iter().all(|p| p.depth == rp::Depth::Light));

    let mut reads = Vec::new();
    let (ck, invocations, _) = review_until_done(&files, &slow, &mut reads, one_answer).await;
    assert!(invocations > 1, "more than one invocation");
    // Every file read exactly once: no part read again after a step.
    let mut read: Vec<String> = reads.concat();
    read.sort();
    let mut all: Vec<String> = files.iter().map(|f| f.path.clone()).collect();
    all.sort();
    assert_eq!(read, all);

    // One review, one verdict, on the same head.
    assert_eq!(ck.head_sha, HEAD);
    let review = review_agent::review_from_answers(&ck.answers()).expect("one review");
    assert_eq!(review.findings.len(), 1);
    assert_eq!(review.overview.files.len(), files.len(), "every file in it");
    let verdict = review_agent::decide_verdict(&review.findings, 0, &[], false);
    assert_eq!(verdict, "REQUEST_CHANGES");
}

/// A full-size answer for a part, twice (a pass that ran out of tool steps
/// and went on in a second one): a long summary, an overview line per file
/// and a finding for each file, so the merge shows it saw every part.
fn full_size_answers(files: &[String]) -> Vec<Value> {
    let long = "The part reads the order flow end to end. ".repeat(900);
    let pass = |n: usize| {
        json!({
            "verdict": "COMMENT",
            "summary": format!("Pass {n}. {long}"),
            "findings": files.iter().map(|f| json!({
                "file": f,
                "line": 3 + n,
                "severity": "low",
                "category": "correctness",
                "title": format!("Pass {n} of {f}: the retry has no ceiling"),
                "body": long.clone(),
                "evidence": "verified-defect"
            })).collect::<Vec<_>>(),
            "overview": {
                "summary": "Rewrites the order flow.",
                "files": files.iter().map(|f| json!({"path": f, "description": "rewritten"})).collect::<Vec<_>>()
            }
        })
    };
    vec![pass(1), pass(2)]
}

/// Many parts, each answering at full size: the queue message that carries
/// the review on stays small (the answers are kept outside it), and the
/// merge at the end still sees every part.
#[tokio::test]
async fn many_full_size_answers_never_outgrow_the_queue_message() {
    // Two parts fit each step; the review takes seven steps.
    let files: Vec<Changed> = (0..14)
        .map(|i| Changed {
            path: format!("src/orders/flows/a_rather_long_module_path_{i:02}/handler.ts"),
            additions: 200,
            deletions: 50,
        })
        .collect();
    let plan = rp::plan(&files);
    assert_eq!(plan.len(), files.len(), "each file a part of its own");
    let raw: usize = plan
        .iter()
        .map(|p| {
            serde_json::to_string(&full_size_answers(&p.files))
                .unwrap()
                .len()
        })
        .sum();
    assert!(
        raw > 4 * rp::MAX_MESSAGE_BYTES,
        "the answers alone are far past the limit: {raw} bytes"
    );

    let quick = |_: &rp::Part| 100;
    let mut reads = Vec::new();
    let (ck, invocations, largest) =
        review_until_done(&files, &quick, &mut reads, full_size_answers).await;
    assert!(invocations > 3, "carried across many steps: {invocations}");
    assert!(
        largest > 0 && largest < 16 * 1024,
        "the message stays small: {largest} bytes"
    );
    assert_eq!(reads.len(), files.len(), "every part read once");

    assert_eq!(ck.done(), ck.total());
    assert_eq!(ck.answers().len(), 2 * files.len(), "every part's answers");
    let review = review_agent::review_from_answers(&ck.answers()).expect("one review");
    for f in &files {
        assert!(
            review.findings.iter().any(|x| x.file == f.path),
            "the merge saw {}",
            f.path
        );
    }
    assert_eq!(review.overview.files.len(), files.len(), "every file in it");
}

#[tokio::test]
async fn a_part_that_runs_out_of_time_resumes_from_the_checkpoint() {
    let files = the_rewrite();
    let code: Vec<Changed> = files[..3].to_vec();
    // The price code alone, for a model that takes far longer than the
    // estimate on the first file it opens.
    let takes = |p: &rp::Part| -> u64 {
        if p.files.len() == 3 {
            BUDGET_SECS
        } else {
            40 * p.files.len() as u64
        }
    };
    let mut reads = Vec::new();
    let mut ck = rp::resume_or_plan(None, HEAD, &code);
    assert!(ck.whole(), "three files of code fit one part");
    let mut inv = Invocation {
        now: 120,
        takes: &takes,
        reads: &mut reads,
        fails: None,
        answers: one_answer,
        progress: None,
    };
    let store = rp::MemoryAnswers::default();
    let got = rp::read_parts(&mut ck, &code, &mut inv, &store).await;
    assert_eq!(got, Ok(Reading::Continue), "out of time is not a failure");
    assert_eq!(ck.total(), 2, "the part that ran out of time is split");
    assert_eq!(ck.done(), 0);
    // The next invocation reads the two halves and is done.
    let next = review_pr::continue_message(&job(), HEAD, ck.step_on().unwrap());
    let (ck, _) = {
        let mut msg = next;
        let mut ck = rp::resume_or_plan(msg.review_checkpoint.as_ref(), HEAD, &code);
        let mut inv = Invocation {
            now: 120,
            takes: &takes,
            reads: &mut reads,
            fails: None,
            answers: one_answer,
            progress: None,
        };
        let r = rp::read_parts(&mut ck, &code, &mut inv, &store).await;
        assert_eq!(r, Ok(Reading::Done));
        msg.review_checkpoint = Some(ck.clone());
        (ck, msg)
    };
    assert_eq!(ck.done(), 2);
    assert_eq!(reads.len(), 2, "each half once");

    // A job its budget stops from outside, mid-part: it goes on from what
    // it had read, the part in flight made smaller.
    let mut mid = Checkpoint::new(HEAD, rp::plan(&files));
    let total = mid.total();
    mid.finish(0, vec![answer_for(&mid.parts[0].files)]);
    let in_flight = 1;
    let carried = rp::after_timeout(
        Some(rp::Progress {
            checkpoint: mid.clone(),
            reading: Some(in_flight),
            files: files.clone(),
        }),
        None,
        HEAD,
    )
    .unwrap();
    assert_eq!(carried.done(), 1, "the part already read is kept");
    assert_eq!(carried.parts[0], mid.parts[0]);
    assert!(carried.total() >= total);
    assert_eq!(carried.steps, 2);
    // The job's own budget path uses it, and no longer fails on time.
    let src = include_str!("../review_pr.rs");
    let f = src.find("\nasync fn run_budgeted(").unwrap();
    let body = &src[f..f + src[f..].find("\nfn stopped_at_budget(").unwrap()];
    assert!(body.contains("stopped_at_budget(&job, reviewed_head, live_job)"));
    assert!(!src.contains("ran past its {REVIEW_BUDGET_SECS}s budget"));
}

#[tokio::test]
async fn a_service_error_retries_then_reports_once_truthfully() {
    let files = the_rewrite();
    let mut reads = Vec::new();
    let mut ck = rp::resume_or_plan(None, HEAD, &files);
    let failing = ck.parts[1].files[0].clone();
    let quick = |_: &rp::Part| 60;
    let mut inv = Invocation {
        now: 120,
        takes: &quick,
        reads: &mut reads,
        fails: Some(&failing),
        answers: one_answer,
        progress: None,
    };
    let store = rp::MemoryAnswers::default();
    let reason = rp::read_parts(&mut ck, &files, &mut inv, &store)
        .await
        .unwrap_err();
    assert!(reason.contains("529"));
    let (progress, _) = inv.progress.clone().unwrap();
    assert_eq!(
        progress.done(),
        1,
        "the code part was read before the error"
    );

    // Retried with backoff, from the parts already read.
    let mut m = job();
    m.review_checkpoint = Some(progress.clone());
    let mut delays = vec![];
    while let review_pr::FailurePlan::Retry { delay_secs } = review_pr::failure_plan(m.attempt) {
        let (next, _) = review_pr::retry_message(&m, HEAD, delay_secs);
        let carried = next.review_checkpoint.as_ref().unwrap();
        assert_eq!(carried.done(), 1, "a retry goes on from the checkpoint");
        assert_eq!(carried.steps, 1, "with a new try's steps");
        delays.push(delay_secs);
        m = next;
    }
    assert!(
        delays.len() >= 2 && delays.windows(2).all(|w| w[0] < w[1]),
        "{delays:?}"
    );

    // Then said once, truthfully, as CoderHelm's own problem.
    let now = 1_795_000_000;
    let note = review_pr::gave_up_note(&m, HEAD, &reason, now);
    let why = review_pr::plain_reason(&reason);
    assert!(note.contains("`4e1d9a0`"), "{note}");
    assert!(note.contains(&why), "{note}");
    assert!(note.contains("CoderHelm's side"), "{note}");
    assert!(note.contains("runs the review again on its own"), "{note}");
    for handed in [
        "re-review",
        "push a new commit",
        "Comment",
        "@coderhelm",
        "Ask again",
    ] {
        assert!(!note.contains(handed), "{handed}: {note}");
    }
    // The gist stored with it is its own first sentence: the same reason.
    let gist = common::conversation::gist_of(&note);
    assert!(gist.contains(&why), "{gist}");
    // The check waits for the sweep that runs it again, with that reason.
    let (title, summary) = review_session::sweep_wait(&reason, &review_pr::runs_again(&m, now));
    assert!(title.contains("model API 529 overloaded"), "{title}");
    assert!(summary.contains(&why), "{summary}");
    assert!(!summary.contains("re-review"));
    // Never the old wording.
    for old in [
        "service error, so there's no new",
        "time budget",
        "didn't complete",
    ] {
        assert!(!note.contains(old) && !summary.contains(old), "{old}");
    }
}

#[test]
fn no_review_status_has_an_empty_slot() {
    use review_session::{check_close, not_reviewed, CheckEnd, NotReviewed};
    let now = 1_795_000_000;
    let reasons = [
        "the model call failed: model API 529 overloaded",
        "the model's answer had no readable review (0 chars)\nmore detail",
        "  spaced   out , error  ",
        "",
    ];
    let mut texts: Vec<String> = Vec::new();
    for head in [HEAD, ""] {
        for question in [None, Some("why is the shelf sorted twice?".to_string())] {
            for trigger in ["label", "sweep"] {
                let mut m = job();
                m.question = question.clone();
                m.trigger = trigger.into();
                for r in reasons {
                    texts.push(review_pr::gave_up_note(&m, head, r, now));
                }
            }
        }
    }
    for r in reasons {
        for end in [
            CheckEnd::Retrying { reason: r },
            CheckEnd::Failed { reason: r },
            CheckEnd::Skipped {
                reason: "Nothing to review.",
            },
        ] {
            let c = check_close(end, "pr", "session");
            texts.push(c.title);
            texts.push(c.summary);
        }
        let (t, s) = review_session::retry_wait(r, now);
        texts.extend([t, s]);
        let (t, s) = review_session::sweep_wait(r, "by 14:05 UTC");
        texts.extend([t, s]);
    }
    for formal in [
        review_pr::FormalResult::Posted(Some("APPROVE")),
        review_pr::FormalResult::Posted(Some("REQUEST_CHANGES")),
        review_pr::FormalResult::Posted(Some("COMMENT")),
        review_pr::FormalResult::Posted(None),
        review_pr::FormalResult::Continuing,
        review_pr::FormalResult::Failed,
    ] {
        texts.push(review_pr::reply_after_formal(
            "The shelf is sorted once.",
            HEAD,
            formal,
        ));
    }
    let files = the_rewrite();
    let mut ck = Checkpoint::new(HEAD, rp::plan(&files));
    ck.finish(0, vec![]);
    texts.push(rp::continuing_title(HEAD, &ck));
    texts.push(rp::continuing_summary(HEAD, &ck));
    for i in 0..ck.total() {
        texts.push(rp::part_note(&ck, i));
    }
    texts.push(common::review_check::stopped_close("u").summary);
    for why in [
        NotReviewed::Superseded { newer: HEAD },
        NotReviewed::AlreadyReviewed {
            head: HEAD,
            verdict: "APPROVE",
        },
        NotReviewed::HeldByAnotherReview { head: HEAD },
        NotReviewed::Answered { head: HEAD },
    ] {
        texts.push(not_reviewed(why).1);
    }
    for t in &texts {
        assert_eq!(common::rendered::empty_slot(t), None, "{t}");
    }
    // The incident's own text would not pass.
    assert!(common::rendered::empty_slot(
        "Review of hit the 780s time budget and didn't complete, no verdict yet."
    )
    .is_some());
    // And nothing a failed or continuing review says hands its work over.
    for t in texts
        .iter()
        .filter(|t| t.contains("didn't finish") || t.contains("parts"))
    {
        assert!(
            !t.contains("re-review") && !t.contains("push a new commit"),
            "{t}"
        );
    }
}
