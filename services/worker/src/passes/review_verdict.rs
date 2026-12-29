//! The one place that decides what CoderHelm posts as its formal review on a
//! PR, and the only code that posts or dismisses one.
//!
//! Every path goes through [`decide`]: a review that finished, one that
//! didn't, a reply whose conclusion may disagree with the standing verdict,
//! and the stuck-review sweep (which runs a review). The invariants it keeps:
//!
//! - A review that didn't finish never posts a formal verdict.
//! - A reply's reading of a comment can't clear or add a block: the formal
//!   review re-runs only when something the verdict rests on changed, more than
//!   people's words (`review_fingerprint`). Otherwise the verdict stands and the
//!   reply says so.
//! - Changes are requested only with at least one named thing holding the
//!   merge ([`Verdict`]) that the stop judge held on (`passes::stop_judge`),
//!   or that blocks by rule (a rule the repository requires, a failing
//!   check, a critical path with no proof: `passes::review_rules`), which no
//!   judge can lift: nothing holding means approve, whatever the earlier
//!   verdict was, and [`post`] refuses anything else.
//! - Every verdict says why in one line ([`Verdict::why`]), naming what
//!   decided it; the line is kept on the review record.
//! - A finished review's formal verdict is APPROVE or REQUEST_CHANGES, never
//!   a bare COMMENT ([`binary`]). Only GitHub's rule against verdicts on the
//!   bot's own PR makes it a COMMENT there; answers to a person's question
//!   are comments, not formal reviews.
//! - A finished review that holds nothing never leaves an older "changes
//!   requested" of CoderHelm's standing: its APPROVE replaces it.
//!
//! A test fails if any other module calls the GitHub review endpoints.

use crate::clients::github::{GitHubClient, InlineComment};
use crate::models::ReviewMessage;
use crate::passes::review_agent::VerdictChange;
use common::stop_judge::Judged;
use tracing::{info, warn};

/// CoderHelm's formal review standing on a PR (its newest review that set a
/// GitHub review state).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StandingReview {
    /// "APPROVE" | "REQUEST_CHANGES"
    pub verdict: String,
    /// A review that didn't finish (an old error review).
    pub failed: bool,
    pub head_sha: String,
}

impl StandingReview {
    /// The standing review holds the PR (a real or an error request for
    /// changes).
    pub fn blocks(&self) -> bool {
        self.failed || self.verdict == "REQUEST_CHANGES"
    }
}

/// What kind of thing holds the merge.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HoldKind {
    /// Blocks by rule (`review_rules::mandatory`): a required rule broken, a
    /// failing check, a critical path with no proof. No judge lifts it.
    Required,
    Defect,
    /// On CoderHelm's own PR: a finding it fixes itself before ready.
    OwnFinding,
    Question,
    Fact,
    /// An earlier thread of CoderHelm's still open.
    EarlierThread,
    Verification,
    /// An item of the earlier review, held on an identical fingerprint.
    KeptFromEarlier,
}

/// One named thing holding the merge.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Holding {
    pub kind: HoldKind,
    pub name: String,
}

impl Holding {
    pub fn new(kind: HoldKind, name: impl Into<String>) -> Self {
        Self {
            kind,
            name: name.into(),
        }
    }
}

/// The verdict a review may post. The one way to get one is from what holds
/// the merge, so "changes requested" with nothing named can't be written.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Verdict {
    holding: Vec<Holding>,
}

impl Verdict {
    /// Nothing named holds the merge: approve. Anything named: changes
    /// requested, naming it.
    pub fn from_holding(holding: Vec<Holding>) -> Self {
        let holding = holding
            .into_iter()
            .filter(|h| !h.name.trim().is_empty())
            .collect();
        Self { holding }
    }

    pub fn approve() -> Self {
        Self::from_holding(Vec::new())
    }

    /// The formal event: `REQUEST_CHANGES` exactly when something is named.
    pub fn event(&self) -> &'static str {
        if self.holding.is_empty() {
            "APPROVE"
        } else {
            "REQUEST_CHANGES"
        }
    }

    pub fn holding(&self) -> &[Holding] {
        &self.holding
    }

    /// The names, for the record and the auto-merge panel.
    pub fn names(&self) -> Vec<String> {
        self.holding.iter().map(|h| h.name.clone()).collect()
    }

    /// Something holds the merge by rule, which no judge can lift.
    pub fn holds_by_rule(&self) -> bool {
        self.holding
            .iter()
            .any(|h| matches!(h.kind, HoldKind::Required | HoldKind::Verification))
    }

    /// One line saying why: the deciding items when changes are requested
    /// (by rule first), or what was left as notes when approved.
    /// `should_fix` and `suggestions` count the notes by tier.
    pub fn why(&self, should_fix: usize, suggestions: usize) -> String {
        let n = |k: usize, one: &str, many: &str| {
            if k == 1 {
                format!("1 {one}")
            } else {
                format!("{k} {many}")
            }
        };
        if self.holding.is_empty() {
            let notes = match (should_fix, suggestions) {
                (0, 0) => "no findings".to_string(),
                (0, s) => n(s, "suggestion", "suggestions"),
                (f, 0) => n(f, "should-fix note", "should-fix notes"),
                (f, s) => format!(
                    "{} and {}",
                    n(f, "should-fix note", "should-fix notes"),
                    n(s, "suggestion", "suggestions")
                ),
            };
            return format!(
                "Why approved: nothing blocks (no required rule broken, no failing check, no \
                 shown defect, no unproven critical path); {notes}."
            );
        }
        let mut deciding: Vec<&Holding> = self.holding.iter().collect();
        deciding.sort_by_key(|h| !matches!(h.kind, HoldKind::Required | HoldKind::Verification));
        let names: Vec<String> = deciding
            .iter()
            .take(3)
            .map(|h| h.name.replace('\n', " "))
            .collect();
        let more = self.holding.len().saturating_sub(3);
        format!(
            "Why changes requested: {}{}.",
            names.join("; "),
            if more > 0 {
                format!("; and {more} more")
            } else {
                String::new()
            }
        )
    }
}

/// The chokepoint's rule: request changes only with something named, and
/// only when the stop judge held on it (`passes::stop_judge`).
pub fn may_post(event: &str, verdict: &Verdict, judged: Option<&Judged>) -> bool {
    event != "REQUEST_CHANGES"
        || (verdict.event() == "REQUEST_CHANGES"
            && (verdict.holds_by_rule()
                || judged.is_some_and(|j| {
                    j.kind() == common::stop_judge::Kind::Block && j.hold().is_some()
                })))
}

/// What happened that may change the formal review.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Input {
    /// A review that finished. `verdict` comes from
    /// [`super::review_agent::decide_verdict`].
    Review {
        verdict: &'static str,
        /// Something changed since the last review (verdict, findings, fixed
        /// threads, labels, a person's new commit).
        has_news: bool,
        /// A person asked for it (a reply, a re-request, the sweep, a
        /// reconciliation).
        explicit: bool,
        /// Another review of this same commit was posted while this one ran.
        already_answered: bool,
    },
    /// A review that didn't finish (model API, unreadable answer, GitHub).
    Failed,
    /// A push after CoderHelm's approval that changed none of the PR's own
    /// code (only docs, or only merges of the base branch): the approval is
    /// posted again on the new head, since many repos dismiss approvals
    /// when commits are pushed.
    Carried,
    /// A reply CoderHelm is about to post, and what it concludes.
    /// `more_than_words`: something the verdict rests on changed, more than
    /// what people wrote (`review_fingerprint::more_than_words`).
    Reply {
        change: VerdictChange,
        more_than_words: bool,
    },
}

/// What CoderHelm's PR looks like for the decision.
#[derive(Debug, Clone, Default)]
pub struct Context {
    pub standing: Option<StandingReview>,
    /// GitHub forbids APPROVE / REQUEST_CHANGES on the bot's own PR.
    pub self_authored: bool,
}

/// What to do about the formal review.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Decision {
    /// Post a formal review with `event`; first dismiss CoderHelm's own
    /// standing "changes requested" when `dismiss_stale`.
    Post {
        event: &'static str,
        dismiss_stale: bool,
    },
    /// Run the full formal review of the head now, in this job.
    Review,
    /// Post nothing formal.
    Nothing,
}

/// The formal event for a verdict: `APPROVE`, or `REQUEST_CHANGES` for
/// anything else. A formal review never posts a bare `COMMENT` as its
/// verdict (only answers to a person's question are comments, and those are
/// not formal reviews).
pub fn binary(verdict: &str) -> &'static str {
    if verdict == "APPROVE" {
        "APPROVE"
    } else {
        "REQUEST_CHANGES"
    }
}

/// The decision. Pure: every rule about what CoderHelm posts formally is here.
pub fn decide(input: Input, ctx: &Context) -> Decision {
    let standing_blocks = ctx.standing.as_ref().is_some_and(StandingReview::blocks);
    match input {
        // No verdict from a review that didn't finish; the previous one stays.
        Input::Failed => Decision::Nothing,
        // Always posted: a head without a visible verdict is what a carried
        // approval exists to prevent.
        Input::Carried => Decision::Post {
            event: if ctx.self_authored {
                "COMMENT"
            } else {
                "APPROVE"
            },
            dismiss_stale: false,
        },
        Input::Reply {
            change,
            more_than_words,
        } => {
            if ctx.self_authored {
                return Decision::Nothing;
            }
            let Some(st) = ctx.standing.as_ref() else {
                return Decision::Nothing;
            };
            // An error review stands on the PR: replace it, it isn't a verdict.
            if st.failed && change != VerdictChange::Block {
                return Decision::Review;
            }
            if reply_disagrees(change, st) && more_than_words {
                Decision::Review
            } else {
                Decision::Nothing
            }
        }
        Input::Review {
            verdict,
            has_news,
            explicit,
            already_answered,
        } => {
            // A formal verdict is APPROVE or REQUEST_CHANGES, never a bare
            // comment: anything that isn't an approval holds the merge.
            let verdict = binary(verdict);
            // A verdict that no longer blocks must replace a standing block,
            // news or not.
            let clears_a_block = standing_blocks && verdict == "APPROVE";
            if already_answered || !(explicit || has_news || clears_a_block) {
                return Decision::Nothing;
            }
            if ctx.self_authored {
                // GitHub refuses either verdict on the bot's own PR; the body
                // still carries it.
                return Decision::Post {
                    event: "COMMENT",
                    dismiss_stale: false,
                };
            }
            // APPROVE replaces a standing request for changes on GitHub by
            // itself.
            Decision::Post {
                event: verdict,
                dismiss_stale: false,
            }
        }
    }
}

/// Pure: a reply's conclusion says something other than the standing verdict.
pub fn reply_disagrees(change: VerdictChange, standing: &StandingReview) -> bool {
    match change {
        VerdictChange::Clear => standing.blocks(),
        VerdictChange::Block => standing.verdict == "APPROVE" && !standing.failed,
        VerdictChange::None => false,
    }
}

/// Posts the formal review `decision` asked for: one batched review with
/// inline comments, falling back to body-only when GitHub rejects an anchor.
/// The only caller of the GitHub review endpoints. Returns the posted
/// review's GitHub link (empty when GitHub sent none).
#[allow(clippy::too_many_arguments)]
pub async fn post(
    github: &GitHubClient,
    msg: &ReviewMessage,
    head: &str,
    event: &'static str,
    dismiss_stale: bool,
    body: &str,
    inline: &[InlineComment],
    verdict: &Verdict,
    judged: Option<&Judged>,
) -> Result<String, Box<dyn std::error::Error + Send + Sync>> {
    if !may_post(event, verdict, judged) {
        return Err(
            "refused to request changes without a named problem the stop judge held on".into(),
        );
    }
    // A review is long by nature; it still keeps the thread rules: no link
    // to its own pull request, one @-mention of a person, no request said
    // back (`comment_style::tidy`).
    let here = common::conversation::Place::github(&msg.repo_owner, &msg.repo_name, msg.pr_number);
    let body = common::comment_style::tidy(body, &here);
    let body = body.as_str();
    let posted = github
        .create_pr_review_inline(
            &msg.repo_owner,
            &msg.repo_name,
            msg.pr_number,
            head,
            event,
            body,
            inline,
        )
        .await;
    let review = match posted {
        Ok(r) => r,
        Err(e) => {
            warn!(pr = msg.pr_number, error = %e, "Inline review post failed — retrying body-only");
            let body_only = super::review_agent::fold_inline_into_body(body, inline);
            github
                .create_pr_review(
                    &msg.repo_owner,
                    &msg.repo_name,
                    msg.pr_number,
                    event,
                    &body_only,
                )
                .await?
        }
    };
    // CoderHelm's earlier reviews get out of the way of this one (one path:
    // the conversation layer), including its own superseded request for
    // changes.
    if let Some(id) = review["id"].as_u64() {
        let raised: Vec<String> = inline
            .iter()
            .map(|c| common::review_supersede::finding_key(&c.path, &c.body))
            .collect();
        super::conversation::supersede_reviews(
            github,
            &msg.repo_owner,
            &msg.repo_name,
            msg.pr_number,
            id,
            &raised,
        )
        .await;
    } else if dismiss_stale {
        dismiss_stale_change_requests(github, msg, head).await;
    }
    Ok(review["html_url"].as_str().unwrap_or_default().to_string())
}

/// Dismisses CoderHelm's own "changes requested" reviews on the PR, after a
/// finished review of `head` found nothing that holds the merge. Best-effort:
/// a repo can restrict who dismisses reviews, so a failure is logged.
async fn dismiss_stale_change_requests(github: &GitHubClient, msg: &ReviewMessage, head: &str) {
    let reviews = match github
        .list_pr_reviews(&msg.repo_owner, &msg.repo_name, msg.pr_number)
        .await
    {
        Ok(v) => v,
        Err(e) => {
            warn!(pr = msg.pr_number, error = %e, "Could not list reviews to dismiss a stale request for changes");
            return;
        }
    };
    let short = &head[..head.len().min(7)];
    for id in own_change_requests(&reviews) {
        let note =
            format!("Superseded by CoderHelm's review of `{short}`: nothing left holds the merge.");
        match github
            .dismiss_review(&msg.repo_owner, &msg.repo_name, msg.pr_number, id, &note)
            .await
        {
            Ok(()) => {
                info!(
                    pr = msg.pr_number,
                    review_id = id,
                    "Dismissed a stale request for changes"
                )
            }
            Err(e) => {
                warn!(pr = msg.pr_number, review_id = id, error = %e, "Could not dismiss a stale request for changes")
            }
        }
    }
}

/// Approves a pull request as low risk (`passes::approval_risk`, which
/// decided it), pinned to the commit that was rated: GitHub records it for
/// that commit whatever is pushed meanwhile. Gives the review's id.
pub(crate) async fn approve_by_risk(
    github: &GitHubClient,
    owner: &str,
    repo: &str,
    number: u64,
    head: &str,
    body: &str,
) -> Result<u64, Box<dyn std::error::Error + Send + Sync>> {
    if head.is_empty() {
        return Err("no commit to approve".into());
    }
    let r = github
        .create_pr_review_inline(owner, repo, number, head, "APPROVE", body, &[])
        .await?;
    r["id"]
        .as_u64()
        .ok_or_else(|| "GitHub gave no review id".into())
}

/// Whether a review is CoderHelm's approval by risk. A person's words with
/// the same marker are not.
pub(crate) fn by_risk(r: &serde_json::Value) -> bool {
    r["user"]["type"].as_str() == Some("Bot")
        && super::is_own_login(r["user"]["login"].as_str().unwrap_or(""))
        && common::approval_risk::is_risk_approval(r["body"].as_str().unwrap_or(""))
}

/// Takes every approval by risk that stands on a pull request back.
pub(crate) async fn take_back_risk_approvals(
    github: &GitHubClient,
    owner: &str,
    repo: &str,
    number: u64,
    why: &str,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let reviews = github.list_pr_reviews(owner, repo, number).await?;
    for r in reviews.as_array().into_iter().flatten() {
        if r["state"].as_str() != Some("APPROVED") || !by_risk(r) {
            continue;
        }
        if let Some(id) = r["id"].as_u64() {
            github.dismiss_review(owner, repo, number, id, why).await?;
        }
    }
    Ok(())
}

/// Marks a review body that was brought up to date for a newer commit.
pub const UPDATED_MARK: &str = "<!-- coderhelm:review-updated -->";

/// CoderHelm's newest own review with a body: its id and the commit it was
/// of.
pub(crate) fn own_latest_review(reviews: &serde_json::Value) -> Option<(u64, String)> {
    reviews
        .as_array()?
        .iter()
        .filter(|r| {
            r["user"]["type"].as_str() == Some("Bot")
                && r["user"]["login"]
                    .as_str()
                    .is_some_and(|l| l.contains("coderhelm"))
                && !r["body"].as_str().unwrap_or("").trim().is_empty()
                // An approval by risk isn't a review of the code.
                && !common::approval_risk::is_risk_approval(r["body"].as_str().unwrap_or(""))
        })
        .filter_map(|r| {
            Some((
                r["id"].as_u64()?,
                r["commit_id"].as_str().unwrap_or("").to_string(),
            ))
        })
        .next_back()
}

/// The standing review's body brought up to date: this review of `head`,
/// headed by a line saying it replaces what was written for `old_head`.
pub fn updated_body(body: &str, old_head: &str, head: &str) -> String {
    let short = |s: &str| s[..s.len().min(7)].to_string();
    format!(
        "{UPDATED_MARK}\n_Updated for `{}`: what this review said about `{}` was replaced by \
         the review of the current commit below._\n\n{}",
        short(head),
        short(old_head),
        body.trim()
    )
}

/// When a finished review of a newer commit posts nothing (same verdict,
/// nothing new to say), CoderHelm's own earlier review still stands on the
/// PR with what it said about the older commit. Its body is replaced with
/// this review, so no comment of CoderHelm's keeps claims the new commits
/// made wrong. Best effort.
///
/// `told`: what people wrote to the run, which the body doesn't pass on;
/// `plain` stands for it when nobody can tell.
pub async fn refresh_standing(
    github: &GitHubClient,
    msg: &ReviewMessage,
    head: &str,
    (body, plain): (&str, &str),
    told: &common::steer::Told,
) {
    let body = &told.clean(body, plain);
    let reviews = match github
        .list_pr_reviews(&msg.repo_owner, &msg.repo_name, msg.pr_number)
        .await
    {
        Ok(v) => v,
        Err(e) => {
            warn!(pr = msg.pr_number, error = %e, "Could not list reviews to bring the standing one up to date");
            return;
        }
    };
    let Some((id, old_head)) = own_latest_review(&reviews) else {
        return;
    };
    if old_head == head || body.trim().is_empty() {
        return;
    }
    match github
        .update_pr_review(
            &msg.repo_owner,
            &msg.repo_name,
            msg.pr_number,
            id,
            &updated_body(body, &old_head, head),
        )
        .await
    {
        Ok(()) => info!(
            pr = msg.pr_number,
            review_id = id,
            "Brought CoderHelm's standing review up to date for the new commit"
        ),
        Err(e) => {
            warn!(pr = msg.pr_number, review_id = id, error = %e, "Could not update the standing review")
        }
    }
}

/// Ids of CoderHelm's own reviews still in the "changes requested" state.
pub(crate) fn own_change_requests(reviews: &serde_json::Value) -> Vec<u64> {
    reviews
        .as_array()
        .map(|a| a.as_slice())
        .unwrap_or(&[])
        .iter()
        .filter(|r| r["state"].as_str() == Some("CHANGES_REQUESTED"))
        .filter(|r| {
            r["user"]["type"].as_str() == Some("Bot")
                && r["user"]["login"]
                    .as_str()
                    .is_some_and(|l| l.contains("coderhelm"))
        })
        .filter_map(|r| r["id"].as_u64())
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn standing(verdict: &str, failed: bool) -> Option<StandingReview> {
        Some(StandingReview {
            verdict: verdict.into(),
            failed,
            head_sha: "h1".into(),
        })
    }

    fn review(verdict: &'static str, has_news: bool, explicit: bool) -> Input {
        Input::Review {
            verdict,
            has_news,
            explicit,
            already_answered: false,
        }
    }

    /// Invariant (a): a review that didn't finish never posts a verdict,
    /// whatever stands on the PR.
    #[test]
    fn a_failed_review_never_posts() {
        for st in [
            None,
            standing("APPROVE", false),
            standing("REQUEST_CHANGES", false),
            standing("REQUEST_CHANGES", true),
        ] {
            for self_authored in [false, true] {
                let ctx = Context {
                    standing: st.clone(),
                    self_authored,
                };
                assert_eq!(decide(Input::Failed, &ctx), Decision::Nothing);
            }
        }
    }

    /// Invariant (b): a reply that finds nothing blocking while CoderHelm's
    /// own request for changes (real or an error) stands re-runs the formal
    /// review; a blocker over an approval does too.
    #[test]
    fn a_reply_that_disagrees_with_the_standing_verdict_reruns_the_review() {
        let clear = Input::Reply {
            change: VerdictChange::Clear,
            more_than_words: true,
        };
        let ctx = |s| Context {
            standing: s,
            self_authored: false,
        };
        assert_eq!(
            decide(clear, &ctx(standing("REQUEST_CHANGES", true))),
            Decision::Review
        );
        assert_eq!(
            decide(clear, &ctx(standing("REQUEST_CHANGES", false))),
            Decision::Review
        );
        assert_eq!(
            decide(clear, &ctx(standing("APPROVE", false))),
            Decision::Nothing
        );
        assert_eq!(decide(clear, &ctx(None)), Decision::Nothing);
        let block = Input::Reply {
            change: VerdictChange::Block,
            more_than_words: true,
        };
        assert_eq!(
            decide(block, &ctx(standing("APPROVE", false))),
            Decision::Review
        );
        assert_eq!(
            decide(block, &ctx(standing("REQUEST_CHANGES", false))),
            Decision::Nothing
        );
        let none = Input::Reply {
            change: VerdictChange::None,
            more_than_words: true,
        };
        assert_eq!(
            decide(none, &ctx(standing("REQUEST_CHANGES", true))),
            Decision::Review
        );
        assert_eq!(
            decide(none, &ctx(standing("REQUEST_CHANGES", false))),
            Decision::Nothing
        );
        // Its own PR: GitHub keeps no review state for the bot there.
        let own = Context {
            standing: standing("REQUEST_CHANGES", true),
            self_authored: true,
        };
        assert_eq!(decide(clear, &own), Decision::Nothing);
    }

    #[test]
    fn a_finished_review_that_clears_a_block_always_posts() {
        let blocked = Context {
            standing: standing("REQUEST_CHANGES", true),
            self_authored: false,
        };
        // No news, not asked for: still posted, because a block stands.
        assert_eq!(
            decide(review("APPROVE", false, false), &blocked),
            Decision::Post {
                event: "APPROVE",
                dismiss_stale: false
            }
        );
        // Anything but an approval doesn't clear it.
        assert_eq!(
            decide(review("COMMENT", false, false), &blocked),
            Decision::Nothing
        );
        // Same verdict, nothing new, nothing asked: quiet.
        let approved = Context {
            standing: standing("APPROVE", false),
            self_authored: false,
        };
        assert_eq!(
            decide(review("APPROVE", false, false), &approved),
            Decision::Nothing
        );
        assert_eq!(
            decide(review("REQUEST_CHANGES", true, false), &approved),
            Decision::Post {
                event: "REQUEST_CHANGES",
                dismiss_stale: false
            }
        );
        // The first of two reviews of one commit speaks for both.
        let dup = Input::Review {
            verdict: "APPROVE",
            has_news: true,
            explicit: true,
            already_answered: true,
        };
        assert_eq!(decide(dup, &blocked), Decision::Nothing);
        // Its own PR: always a COMMENT.
        let own = Context {
            standing: None,
            self_authored: true,
        };
        assert_eq!(
            decide(review("REQUEST_CHANGES", true, false), &own),
            Decision::Post {
                event: "COMMENT",
                dismiss_stale: false
            }
        );
    }

    /// A push that changed none of the PR's own code after an approval posts
    /// the approval again on the new head, whatever stands (repos that
    /// dismiss stale approvals would otherwise leave it without one); on
    /// CoderHelm's own PR it is a COMMENT.
    #[test]
    fn a_carried_approval_is_posted_on_the_new_head() {
        for s in [
            None,
            standing("APPROVE", false),
            standing("REQUEST_CHANGES", true),
        ] {
            let ctx = Context {
                standing: s,
                self_authored: false,
            };
            assert_eq!(
                decide(Input::Carried, &ctx),
                Decision::Post {
                    event: "APPROVE",
                    dismiss_stale: false
                }
            );
        }
        let own = Context {
            standing: None,
            self_authored: true,
        };
        assert_eq!(
            decide(Input::Carried, &own),
            Decision::Post {
                event: "COMMENT",
                dismiss_stale: false
            }
        );
    }

    /// A formal review is APPROVE or REQUEST_CHANGES on a person's PR,
    /// never a bare COMMENT, whatever verdict string reaches it.
    #[test]
    fn a_formal_review_is_never_a_bare_comment() {
        for standing_review in [
            None,
            standing("APPROVE", false),
            standing("REQUEST_CHANGES", false),
            standing("REQUEST_CHANGES", true),
        ] {
            let ctx = Context {
                standing: standing_review,
                self_authored: false,
            };
            for verdict in ["APPROVE", "REQUEST_CHANGES", "COMMENT", ""] {
                for (news, asked) in [(true, false), (false, true), (true, true), (false, false)] {
                    if let Decision::Post { event, .. } = decide(review(verdict, news, asked), &ctx)
                    {
                        assert!(
                            event == "APPROVE" || event == "REQUEST_CHANGES",
                            "{verdict} posted as {event}"
                        );
                        assert_eq!(event == "APPROVE", verdict == "APPROVE", "{verdict}");
                    }
                }
            }
        }
        assert_eq!(binary("COMMENT"), "REQUEST_CHANGES");
        assert_eq!(binary("APPROVE"), "APPROVE");
    }

    /// A hold by rule may be posted without the stop judge; a judgment hold
    /// may not.
    #[test]
    fn a_hold_by_rule_needs_no_judge_and_every_verdict_says_why() {
        let by_rule = Verdict::from_holding(vec![Holding::new(
            HoldKind::Required,
            "`a.ts:2` sha256Hex has no test (required: tests with behavior changes)",
        )]);
        assert!(may_post("REQUEST_CHANGES", &by_rule, None));
        let judged = Verdict::from_holding(vec![Holding::new(HoldKind::Defect, "`a.ts:2` bug")]);
        assert!(!may_post("REQUEST_CHANGES", &judged, None));
        assert!(may_post("APPROVE", &Verdict::approve(), None));
        assert_eq!(
            by_rule.why(0, 0),
            "Why changes requested: `a.ts:2` sha256Hex has no test (required: tests with behavior changes)."
        );
        let mixed = Verdict::from_holding(vec![
            Holding::new(HoldKind::Defect, "d1"),
            Holding::new(HoldKind::Defect, "d2"),
            Holding::new(HoldKind::Defect, "d3"),
            Holding::new(HoldKind::Required, "r1"),
        ]);
        assert_eq!(
            mixed.why(0, 0),
            "Why changes requested: r1; d1; d2; and 1 more."
        );
        assert!(Verdict::approve()
            .why(1, 2)
            .starts_with("Why approved: nothing blocks"));
        assert!(Verdict::approve()
            .why(1, 2)
            .ends_with("1 should-fix note and 2 suggestions."));
    }

    #[test]
    fn only_coderhelms_own_change_requests_are_dismissed() {
        let reviews = serde_json::json!([
            {"id": 1, "state": "CHANGES_REQUESTED", "user": {"login": "coderhelm[bot]", "type": "Bot"}},
            {"id": 2, "state": "APPROVED", "user": {"login": "coderhelm[bot]", "type": "Bot"}},
            {"id": 3, "state": "CHANGES_REQUESTED", "user": {"login": "dev", "type": "User"}},
            {"id": 4, "state": "CHANGES_REQUESTED", "user": {"login": "other[bot]", "type": "Bot"}},
            {"id": 5, "state": "DISMISSED", "user": {"login": "coderhelm[bot]", "type": "Bot"}}
        ]);
        assert_eq!(own_change_requests(&reviews), vec![1]);
    }

    /// Nothing but this module posts or dismisses a formal review: every
    /// other source file in the worker is scanned for the GitHub review
    /// calls.
    #[test]
    fn a_silent_review_of_a_new_commit_replaces_the_old_reviews_claims() {
        let reviews = serde_json::json!([
            {"id": 1, "commit_id": "aaaaaaa1", "body": "Schema only, not registered.", "user": {"type": "Bot", "login": "coderhelm[bot]"}},
            {"id": 2, "commit_id": "aaaaaaa1", "body": "Looks good", "user": {"type": "User", "login": "sam"}},
            {"id": 3, "commit_id": "bbbbbbb2", "body": "", "user": {"type": "Bot", "login": "coderhelm[bot]"}}
        ]);
        assert_eq!(
            own_latest_review(&reviews),
            Some((1, "aaaaaaa1".to_string()))
        );
        let b = updated_body("Registers and renders the block.", "aaaaaaa1", "ccccccc3");
        assert!(b.starts_with(UPDATED_MARK));
        assert!(b.contains("Updated for `ccccccc`"));
        assert!(b.contains("about `aaaaaaa`"));
        assert!(b.ends_with("Registers and renders the block."));
        assert!(!b.contains("Schema only"));
    }

    #[test]
    fn no_other_module_posts_a_formal_review() {
        let src = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
        let mut offenders = vec![];
        let mut stack = vec![src.clone()];
        while let Some(dir) = stack.pop() {
            for entry in std::fs::read_dir(&dir).unwrap() {
                let path = entry.unwrap().path();
                if path.is_dir() {
                    stack.push(path);
                    continue;
                }
                if path.extension().and_then(|e| e.to_str()) != Some("rs") {
                    continue;
                }
                let rel = path
                    .strip_prefix(&src)
                    .unwrap()
                    .to_string_lossy()
                    .replace('\\', "/");
                // The client defines the calls; this module is their one user,
                // and the conversation layer, which collapses CoderHelm's own
                // earlier reviews after this module posted a new one
                // (`conversation::supersede_reviews`), never posts one.
                if rel == "clients/github.rs" || rel == "passes/review_verdict.rs" {
                    continue;
                }
                let text = std::fs::read_to_string(&path).unwrap();
                let superseding = rel == "passes/conversation.rs";
                for call in [
                    ".create_pr_review(",
                    ".create_pr_review_inline(",
                    ".dismiss_review(",
                    ".update_pr_review(",
                    ".update_review_body(",
                ] {
                    if superseding && matches!(call, ".dismiss_review(" | ".update_review_body(") {
                        continue;
                    }
                    if text.contains(call) {
                        offenders.push(format!("{rel}: {call}"));
                    }
                }
            }
        }
        assert!(
            offenders.is_empty(),
            "formal reviews posted outside review_verdict: {offenders:?}"
        );
    }
}
