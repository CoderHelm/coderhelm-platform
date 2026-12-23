//! A revert pull request asked for from For you (`POST /api/foryou/act`,
//! op `revert`): CoderHelm opens it, with the evidence, and never merges it.
//!
//! It is the same path a failed deploy of CoderHelm's own change takes
//! (`deploy_revert::propose`), asked for by a person about a merge that
//! turned the default branch red or failed a deploy. The person's claim
//! (`common::foryou_signals::claim_sk`) is finished here with the revert's
//! link, or with why there is none, so For you's row says "someone's on it"
//! with the real answer.

use aws_sdk_dynamodb::types::AttributeValue;
use common::foryou_signals::claim_sk;
use common::messages::ForYouRevertMessage;
use tracing::{info, warn};

use super::deploy_revert::{self, Cause, Outcome, Request};
use crate::clients::github::GitHubClient;
use crate::WorkerState;

/// The claim's words and link for what became of the revert.
pub fn claim_answer(o: &Outcome) -> (String, String) {
    match o {
        Outcome::Opened { url, number } | Outcome::Exists { url, number } => (
            format!("a revert pull request is open: #{number}"),
            url.clone(),
        ),
        other => (deploy_revert::report_line(other), String::new()),
    }
}

/// Whether the person can ask again: GitHub failed, or something couldn't
/// be read or written.
pub fn retryable(o: &Outcome) -> bool {
    matches!(o, Outcome::Retry(_) | Outcome::Failed(_))
}

async fn release(state: &WorkerState, msg: &ForYouRevertMessage) {
    let r = state
        .dynamo
        .delete_item()
        .table_name(&state.config.settings_table_name)
        .key("pk", AttributeValue::S(msg.team_id.clone()))
        .key("sk", AttributeValue::S(claim_sk(&msg.key, "revert")))
        .send()
        .await;
    if let Err(e) = r {
        warn!(team = %msg.team_id, error = %e, "For you revert: claim not released");
    }
}

pub fn cause_of(s: &str) -> Cause {
    match s {
        "main_red" => Cause::MainRed,
        "got_worse" => Cause::GotWorse,
        _ => Cause::DeployFailed,
    }
}

pub async fn run(state: &WorkerState, msg: ForYouRevertMessage) {
    let github = match GitHubClient::new(
        &state.secrets.github_app_id,
        &state.secrets.github_private_key,
        msg.installation_id,
        &state.http,
    ) {
        Ok(g) => g,
        Err(e) => {
            warn!(team = %msg.team_id, error = %e, "For you revert: no GitHub client");
            finish(
                state,
                &msg,
                "CoderHelm could not reach GitHub to build the revert",
                "",
            )
            .await;
            return;
        }
    };
    let outcome = deploy_revert::propose(
        &github,
        &Request {
            owner: &msg.repo_owner,
            repo: &msg.repo_name,
            pr_number: msg.pr_number,
            merge_sha: &msg.merge_sha,
            base_branch: &msg.base_branch,
            cause: cause_of(&msg.cause),
            evidence: &msg.evidence,
        },
    )
    .await;
    info!(team = %msg.team_id, repo = %msg.repo_name, pr = msg.pr_number, "For you revert: {}", deploy_revert::report_line(&outcome));
    let (what, href) = claim_answer(&outcome);
    // A revert that could not be built for now is not final, and nothing
    // here looks again: the claim is let go so the person can ask again.
    if retryable(&outcome) {
        release(state, &msg).await;
    } else {
        finish(state, &msg, &what, &href).await;
    }
}

async fn finish(state: &WorkerState, msg: &ForYouRevertMessage, what: &str, href: &str) {
    let r = state
        .dynamo
        .update_item()
        .table_name(&state.config.settings_table_name)
        .key("pk", AttributeValue::S(msg.team_id.clone()))
        .key("sk", AttributeValue::S(claim_sk(&msg.key, "revert")))
        .update_expression("SET what = :w, href = :h")
        .expression_attribute_values(":w", AttributeValue::S(what.to_string()))
        .expression_attribute_values(":h", AttributeValue::S(href.to_string()))
        .send()
        .await;
    if let Err(e) = r {
        warn!(team = %msg.team_id, error = %e, "For you revert: claim not finished");
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_claim_says_what_became_of_the_revert() {
        let (what, href) = claim_answer(&Outcome::Opened {
            number: 415,
            url: "https://github.com/acme/api/pull/415".into(),
        });
        assert_eq!(what, "a revert pull request is open: #415");
        assert_eq!(href, "https://github.com/acme/api/pull/415");
        let (what, href) = claim_answer(&Outcome::Moved(vec!["api/orders/model.py".into()]));
        assert!(what.contains("later commits changed"), "{what}");
        assert!(href.is_empty());
    }

    #[test]
    fn only_a_revert_that_could_not_be_built_for_now_can_be_asked_again() {
        assert!(retryable(&Outcome::Retry("GitHub 502".into())));
        assert!(retryable(&Outcome::Failed("no token".into())));
        assert!(!retryable(&Outcome::AlreadyReverted));
        assert!(!retryable(&Outcome::Moved(vec!["a.py".into()])));
        assert!(!retryable(&Outcome::Opened {
            number: 1,
            url: String::new()
        }));
    }

    #[test]
    fn the_cause_decides_the_words_of_the_pull_request() {
        assert!(matches!(cause_of("main_red"), Cause::MainRed));
        assert!(matches!(cause_of("deploy_failed"), Cause::DeployFailed));
        assert!(matches!(cause_of("got_worse"), Cause::GotWorse));
        let body = deploy_revert::body(412, "b2b2b2b2c3", &Cause::GotWorse, &[], &[], "");
        assert!(body.contains("timing alone does not show"), "{body}");
        let body = deploy_revert::body(412, "b2b2b2b2c3", &Cause::MainRed, &[], &[], "");
        assert!(body.contains("default branch turned red"), "{body}");
    }
}
