//! A person answering one of the reviewer's findings, with or without
//! mentioning CoderHelm: a reply in a thread CoderHelm started (trigger
//! `thread_reply`), or a PR-conversation comment that quotes its review
//! (trigger `quote_reply`).
//!
//! The gateway sends every such reply on a PR CoderHelm reviewed; here the
//! worker checks it answers CoderHelm (the thread's first comment is
//! CoderHelm's, or the quote is from its review), so a reply in a person's
//! own thread is left alone unless it addressed CoderHelm. The answer is
//! acknowledged in place, the finding is recorded as answered, and when the
//! reply concludes the answer settles it the thread is resolved (or, when
//! the app may not resolve it, the reply says so in one line). A settled
//! finding while CoderHelm's standing verdict requests changes re-runs the
//! formal review, so the verdict follows the answer.
//!
//! The answer is a light pass ([`answer_light`]): the finding, its thread,
//! the reply and the code around the finding's line at the head, on the
//! team's light model with a few read-only lookups. It was once a full
//! re-read of the pull request (every diff, every tool, the strongest
//! model) for what is a one-paragraph answer. A reply produces a new
//! verdict only when it changes a finding (it settles it while the verdict
//! requests changes); otherwise the standing verdict stays
//! ([`needs_new_verdict`]).

use crate::clients::github::{BotReviewThread, GitHubClient};
use crate::models::ReviewMessage;
use crate::WorkerState;
use aws_sdk_dynamodb::types::AttributeValue;
use tracing::{info, warn};

pub const TRIGGER_THREAD: &str = "thread_reply";
pub const TRIGGER_QUOTE: &str = "quote_reply";

/// A reply trigger that may answer one of CoderHelm's findings.
pub fn is_answer_trigger(trigger: &str) -> bool {
    trigger == TRIGGER_THREAD || trigger == TRIGGER_QUOTE
}

/// The finding a person answered.
#[derive(Debug, Clone)]
pub struct AnsweredFinding {
    /// The finding as CoderHelm wrote it.
    pub finding: String,
    /// Its inline thread, when it has one (a quote of a review body has none).
    pub thread: Option<BotReviewThread>,
}

impl AnsweredFinding {
    /// The record key: the thread's first comment, or the quoting comment.
    fn key(&self, msg: &ReviewMessage) -> String {
        match &self.thread {
            Some(t) if t.root_id != 0 => format!("thread#{}", t.root_id),
            _ => format!("quote#{}", msg.dedup_key),
        }
    }
}

/// Letters and digits only, lower case: quotes keep or drop markdown, so
/// matching ignores it.
fn key_text(s: &str) -> String {
    s.chars()
        .filter(|c| c.is_alphanumeric())
        .flat_map(char::to_lowercase)
        .collect()
}

/// The quoted lines of a comment (`> …`), without the markers.
pub fn quoted_lines(body: &str) -> Vec<String> {
    body.lines()
        .map(str::trim_start)
        .filter(|l| l.starts_with('>'))
        .map(|l| l.trim_start_matches('>').trim().to_string())
        .filter(|l| !l.is_empty())
        .collect()
}

/// A quoted line long enough to say where it came from is in `text`.
pub fn quote_is_from(body: &str, text: &str) -> bool {
    let hay = key_text(text);
    if hay.is_empty() {
        return false;
    }
    quoted_lines(body).iter().any(|l| {
        let k = key_text(l);
        k.len() >= 12 && hay.contains(&k)
    })
}

/// CoderHelm's thread whose first comment is `root`.
pub fn thread_for_root(threads: &[BotReviewThread], root: u64) -> Option<&BotReviewThread> {
    (root != 0)
        .then(|| threads.iter().find(|t| t.root_id == root))
        .flatten()
}

/// The review a reply answers, written into the reply's prompt: the
/// newest finished review of this head (else the newest review), its
/// verdict, what held the merge and its findings as posted. A reply is
/// never written without them: "I don't have the review's finding in front
/// of me" left a person's reasoned rebuttal unanswered.
pub fn review_section(records: &[super::review_sweep::ReviewRecord], head: &str) -> String {
    let own = |r: &&super::review_sweep::ReviewRecord| r.is_review() && !r.failed();
    let Some(r) = records
        .iter()
        .filter(own)
        .find(|r| r.head_sha == head)
        .or_else(|| records.iter().find(own))
    else {
        return String::new();
    };
    let short = &r.head_sha[..r.head_sha.len().min(7)];
    let mut s = format!(
        "\n\n## Your latest review (on `{short}`, {})\nThis is your own review: its findings are below, so answer from them and never say you don't have them or tell a person to look them up.\n",
        r.verdict
    );
    if !r.holding.is_empty() {
        s.push_str("Holding the merge:\n");
        for h in r.holding.iter().take(12) {
            s.push_str(&format!("- {}\n", common::truncate_str(h.trim(), 400)));
        }
    }
    let body = if r.posted_body.trim().is_empty() {
        r.body.trim()
    } else {
        r.posted_body.trim()
    };
    s.push('\n');
    s.push_str(common::truncate_str(body, 6000));
    s.push('\n');
    s
}

/// What the reviewer is asked to answer: its finding, the thread so far,
/// and the person's reply.
pub fn answer_prompt(f: &AnsweredFinding, author: &str, reply: &str) -> String {
    let mut s = String::from(
        "A person is answering one of your review findings. Acknowledge the answer in one or two \
         sentences. If it settles the finding, say so plainly, starting with \"Settled\" \
         (\"Settled, thanks: the bucket uses a customer-managed KMS key.\"). If something about \
         the finding is still open, say exactly what. If a fact in the answer can be checked with \
         your tools (the repository, a connected AWS account, a data source), check it first and \
         say what you found.\n\n## Your finding\n",
    );
    s.push_str(common::truncate_str(f.finding.trim(), 4000));
    if let Some(t) = &f.thread {
        if !t.path.is_empty() {
            s.push_str(&format!("\n(on `{}` line {})", t.path, t.line));
        }
        let earlier: Vec<String> = t
            .replies
            .iter()
            .filter(|r| r.body.trim() != reply.trim())
            .map(|r| {
                format!(
                    "- {}: {}",
                    if r.by_bot {
                        "CoderHelm"
                    } else {
                        r.author.as_str()
                    },
                    common::truncate_str(r.body.trim(), 1200).replace('\n', " ")
                )
            })
            .collect();
        if !earlier.is_empty() {
            s.push_str("\n\n## Earlier in the thread (oldest first)\n");
            s.push_str(&earlier.join("\n"));
        }
    }
    s.push_str(&format!(
        "\n\n## The answer from {author}\n{}",
        common::truncate_str(reply.trim(), 4000)
    ));
    s
}

/// The line added when the answer settled the finding but its thread
/// couldn't be resolved.
pub const COULD_NOT_RESOLVE: &str =
    "I couldn't mark this thread resolved (the app may not have permission here), so please resolve it.";

/// Finds what the reply answers. `Ok(None)`: it doesn't answer CoderHelm.
pub async fn find(
    github: &GitHubClient,
    msg: &ReviewMessage,
) -> Result<Option<AnsweredFinding>, Box<dyn std::error::Error + Send + Sync>> {
    let threads = github
        .list_bot_review_threads(&msg.repo_owner, &msg.repo_name, msg.pr_number)
        .await?;
    if msg.trigger == TRIGGER_THREAD {
        return Ok(
            thread_for_root(&threads, msg.thread_root_id.unwrap_or(0)).map(|t| AnsweredFinding {
                finding: t.body.clone(),
                thread: Some(t.clone()),
            }),
        );
    }
    let body = msg.question.as_deref().unwrap_or("");
    if let Some(t) = threads.iter().find(|t| quote_is_from(body, &t.body)) {
        return Ok(Some(AnsweredFinding {
            finding: t.body.clone(),
            thread: Some(t.clone()),
        }));
    }
    let reviews = github
        .list_pr_reviews(&msg.repo_owner, &msg.repo_name, msg.pr_number)
        .await?;
    let own_review = reviews
        .as_array()
        .into_iter()
        .flatten()
        .filter(|r| {
            r["user"]["login"]
                .as_str()
                .is_some_and(|l| l.contains("coderhelm"))
        })
        .filter_map(|r| r["body"].as_str())
        .rev()
        .find(|b| quote_is_from(body, b));
    if let Some(b) = own_review {
        return Ok(Some(AnsweredFinding {
            finding: b.to_string(),
            thread: None,
        }));
    }
    let comments = github
        .list_issue_comments(&msg.repo_owner, &msg.repo_name, msg.pr_number)
        .await?;
    Ok(super::review_pr::own_comments(&comments, 20)
        .into_iter()
        .rev()
        .find(|c| quote_is_from(body, c))
        .map(|c| AnsweredFinding {
            finding: c,
            thread: None,
        }))
}

/// Resolves the finding's thread when the answer settled it. `Some(note)`
/// when it couldn't be resolved and the reply should say so.
pub async fn settle(
    github: &GitHubClient,
    msg: &ReviewMessage,
    f: &AnsweredFinding,
) -> Option<&'static str> {
    let t = f.thread.as_ref()?;
    if t.resolved || t.id.is_empty() {
        return None;
    }
    match github.resolve_review_thread(&t.id).await {
        Ok(_) => {
            info!(pr = msg.pr_number, thread = %t.id, "Reviewer: answered finding settled, thread resolved");
            None
        }
        Err(e) => {
            warn!(pr = msg.pr_number, thread = %t.id, error = %e, "Could not resolve a settled thread");
            Some(COULD_NOT_RESOLVE)
        }
    }
}

/// Records the finding as answered (and whether it was settled): the
/// reviewer's outcome signal for this finding, next to the PR's review
/// records. Best-effort.
pub async fn record(
    state: &WorkerState,
    msg: &ReviewMessage,
    f: &AnsweredFinding,
    settled: bool,
    resolved: bool,
    reply: &str,
) {
    let now = chrono::Utc::now();
    let sk = format!(
        "REVIEWANSWER#{}/{}#{:06}#{}",
        msg.repo_owner,
        msg.repo_name,
        msg.pr_number,
        f.key(msg)
    );
    let s = |v: &str| AttributeValue::S(v.to_string());
    let r = state
        .dynamo
        .put_item()
        .table_name(&state.config.settings_table_name)
        .item("pk", s(&msg.team_id))
        .item("sk", s(&sk))
        .item("status", s(if settled { "settled" } else { "answered" }))
        .item("resolved", AttributeValue::Bool(resolved))
        .item("answered_by", s(&msg.requested_by))
        .item("trigger", s(&msg.trigger))
        .item("finding", s(common::truncate_str(f.finding.trim(), 1500)))
        .item("reply", s(common::truncate_str(reply.trim(), 1500)))
        .item("at", s(&now.to_rfc3339()))
        .item(
            "ttl",
            AttributeValue::N((now.timestamp() + 180 * 86_400).to_string()),
        )
        .send()
        .await;
    if let Err(e) = r {
        warn!(pr = msg.pr_number, error = %e, "Could not record an answered finding");
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::clients::github::ThreadReply;

    fn thread(root: u64, body: &str) -> BotReviewThread {
        BotReviewThread {
            id: format!("T_{root}"),
            root_id: root,
            path: "infra/copy.tf".into(),
            line: 12,
            outdated: false,
            body: body.into(),
            replies: vec![ThreadReply {
                author: "author".into(),
                by_bot: false,
                body: "It uses our own KMS key, alias/data-copy.".into(),
            }],
            resolved: false,
            resolved_by_person: false,
        }
    }

    #[test]
    fn the_thread_is_found_by_its_first_comment() {
        let ts = vec![thread(10, "a"), thread(11, "b")];
        assert_eq!(thread_for_root(&ts, 11).unwrap().body, "b");
        assert!(thread_for_root(&ts, 12).is_none());
        // An unknown root never matches a thread whose id is unknown.
        assert!(thread_for_root(&[thread(0, "c")], 0).is_none());
    }

    #[test]
    fn a_quote_reply_is_matched_to_coderhelms_text_whatever_the_markdown() {
        let review = "**Is the source bucket encrypted with a customer-managed KMS key?** The copy job reads it.";
        let body =
            "> Is the source bucket encrypted with a customer-managed KMS key?\n\nYes, it is.";
        assert!(quote_is_from(body, review));
        // A short quote says nothing about where it came from.
        assert!(!quote_is_from("> Yes\n\nok", review));
        assert!(!quote_is_from("no quote here", review));
        assert!(!quote_is_from(
            body,
            "Something else entirely, about tests."
        ));
    }

    #[test]
    fn the_prompt_carries_the_finding_the_thread_and_the_answer() {
        let f = AnsweredFinding {
            finding: "Is the source bucket encrypted with a customer-managed KMS key?".into(),
            thread: Some(thread(10, "x")),
        };
        let p = answer_prompt(&f, "author", "Yes: SSE-KMS with our own key.");
        assert!(p.contains("## Your finding\nIs the source bucket"));
        assert!(p.contains("infra/copy.tf"));
        assert!(p.contains("- author: It uses our own KMS key"));
        assert!(p.contains("## The answer from author\nYes: SSE-KMS"));
        assert!(p.contains("Settled"));
    }

    #[test]
    fn only_the_answer_triggers_count() {
        assert!(is_answer_trigger("thread_reply"));
        assert!(is_answer_trigger("quote_reply"));
        assert!(!is_answer_trigger("reply"));
        assert!(!is_answer_trigger("label"));
    }
}

/// Lines shown on each side of the finding's line in the light answer.
pub const EXCERPT_RADIUS: u64 = 30;

/// The longest a light answer may look around: a reply is one paragraph.
pub const LIGHT_MAX_TURNS: usize = 4;

/// The code around `line` of `content`, numbered: what the light answer
/// reads with the thread. Empty when the file is empty.
pub fn code_excerpt(content: &str, line: u64) -> String {
    let lines: Vec<&str> = content.lines().collect();
    if lines.is_empty() {
        return String::new();
    }
    let line = line.max(1);
    let from = line.saturating_sub(EXCERPT_RADIUS).max(1);
    let to = (line + EXCERPT_RADIUS).min(lines.len() as u64);
    (from..=to)
        .filter_map(|n| lines.get(n as usize - 1).map(|l| format!("{n:>5}  {l}")))
        .collect::<Vec<_>>()
        .join("\n")
}

/// The light answer's prompt: [`answer_prompt`] and the code around the
/// finding at this head.
pub fn light_prompt(asked: &str, path: &str, head: &str, excerpt: &str) -> String {
    if path.is_empty() || excerpt.is_empty() {
        return asked.to_string();
    }
    format!(
        "{asked}\n\n## The code at {} (`{path}`)\n```\n{excerpt}\n```",
        common::review_check::short(head)
    )
}

/// Pure: whether a reply to a finding must be followed by a new formal
/// verdict. Only when it changes a finding: the answer settled it while the
/// standing verdict requests changes. How the reply reads otherwise never
/// starts a review by itself.
pub fn needs_new_verdict(settled: bool, standing_requests_changes: bool) -> bool {
    settled && standing_requests_changes
}

/// Answers a person's reply to one of CoderHelm's findings: the light pass.
/// `asked` is [`answer_prompt`]'s text. Fails only when the model does.
#[allow(clippy::too_many_arguments)]
pub async fn answer_light(
    state: &WorkerState,
    provider: &crate::agent::provider::ModelProvider,
    github: &GitHubClient,
    msg: &ReviewMessage,
    f: &AnsweredFinding,
    asked: &str,
    head: &str,
    usage: &mut crate::models::TokenUsage,
) -> Result<String, String> {
    let (path, line) = f
        .thread
        .as_ref()
        .map(|t| (t.path.clone(), t.line))
        .unwrap_or_default();
    let excerpt = if path.is_empty() || head.is_empty() {
        String::new()
    } else {
        match github
            .read_file(&msg.repo_owner, &msg.repo_name, &path, head)
            .await
        {
            Ok(c) => code_excerpt(&c, line),
            Err(e) => {
                warn!(pr = msg.pr_number, path = %path, error = %e, "Light answer: couldn't read the finding's file");
                String::new()
            }
        }
    };
    let system = super::review_pr::reply_system_prompt(&msg.repo_owner, &msg.repo_name, "", "", "");
    let executor = super::review_agent::PrReviewToolExecutor {
        github,
        owner: &msg.repo_owner,
        repo: &msg.repo_name,
        head_sha: head,
        state,
        graph: None,
        history: None,
        ops: None,
        live: None,
        skills: None,
        web: None,
        mcp: None,
        knowledge: None,
    };
    let mut messages = vec![(
        "user".to_string(),
        vec![
            serde_json::json!({"type": "text", "text": light_prompt(asked, &path, head, &excerpt)}),
        ],
    )];
    info!(pr = msg.pr_number, path = %path, "Reviewer: answering a reply to its finding (light pass)");
    crate::agent::provider::converse(
        state,
        provider,
        common::agent_policy::Agent::Reviewer,
        provider.primary_model_id(),
        &system,
        &mut messages,
        &super::review_agent::review_tools(),
        &executor,
        usage,
        crate::agent::llm::ConverseOptions {
            max_turns: LIGHT_MAX_TURNS,
            max_tokens: 1024,
            deadline: None,
            effort: None,
        },
        None,
        None,
    )
    .await
    .map_err(|e| e.to_string())
}

#[cfg(test)]
mod light_tests {
    use super::*;

    #[test]
    fn the_excerpt_is_the_code_around_the_finding() {
        let file: String = (1..=100).map(|n| format!("line {n}\n")).collect();
        let ex = code_excerpt(&file, 50);
        assert!(ex.starts_with("   20  line 20"));
        assert!(ex.ends_with("   80  line 80"));
        assert_eq!(ex.lines().count(), 61);
        // Near the ends it stops at the file's edges.
        assert!(code_excerpt(&file, 2).starts_with("    1  line 1"));
        assert!(code_excerpt(&file, 99).ends_with("  100  line 100"));
        assert_eq!(code_excerpt("", 3), "");
    }

    #[test]
    fn the_light_prompt_is_the_thread_and_its_code_never_the_diff() {
        let f = AnsweredFinding {
            finding: "**Retry loses the order id** when the queue times out.".into(),
            thread: None,
        };
        let asked = answer_prompt(&f, "dana", "The id is re-read from the outbox on retry.");
        let p = light_prompt(
            &asked,
            "src/orders/retry.ts",
            "4b1c2d3e4f5a6b7c8d9e0f1a2b3c4d5e6f7a8b9c",
            "   12  const id = outbox.read(orderKey);",
        );
        assert!(p.contains("Retry loses the order id"));
        assert!(p.contains("re-read from the outbox"));
        assert!(p.contains("## The code at 4b1c2d3 (`src/orders/retry.ts`)"));
        assert!(p.contains("outbox.read(orderKey)"));
        assert!(!p.contains("Diff (base...head)"));
        // No file to show: the thread alone.
        assert_eq!(light_prompt(&asked, "", "h", ""), asked);
    }

    #[test]
    fn a_reply_gives_a_new_verdict_only_when_it_changes_a_finding() {
        assert!(needs_new_verdict(true, true));
        assert!(!needs_new_verdict(true, false));
        assert!(!needs_new_verdict(false, true));
        assert!(!needs_new_verdict(false, false));
    }
}
