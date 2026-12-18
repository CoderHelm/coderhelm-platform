//! Second readings (`common::rewards::second_reading`): the reviewer's
//! experiments compared on the same pull requests.
//!
//! Only while a team's admin turned it on. Each sweep takes at most
//! [`second_reading::PER_SWEEP`] pull requests whose review already has
//! outcomes (findings people acted on, dismissed, or problems found later),
//! reads the diff that review read twice, the standard way and the
//! experiment's way (its wording, or its model from the team's allowed
//! set), in the same setting, and scores both against what people did. It
//! never posts, never comments and never changes a review anyone sees.
//!
//! Every reading is counted under `usage::feature::SECOND_READING`, so the
//! team's daily limit and a pause of the feature stop it before anything is
//! read; it also stops at its own daily token cap, and a pair only starts
//! when both readings are expected to fit under it.

use std::collections::{BTreeMap, BTreeSet};

use common::rewards::{
    earned_store, event::RewardEvent, event::AGENT_REVIEWER, models, second_reading as sr,
    store::Store, strategies,
};
use tracing::{info, warn};

use super::review_agent;
use crate::clients::github::GitHubClient;
use crate::models::TokenUsage;
use crate::WorkerState;

/// Days the newest outcome of a review must be old before it is read: its
/// outcomes have had time to come in.
const OUTCOMES_SETTLED_DAYS: i64 = 2;

/// A review that can be read again: its pull request and the review record
/// that holds the head it read.
#[derive(Debug, Clone, PartialEq)]
pub struct Candidate {
    pub repo: String,
    pub pr: u64,
    pub review_sk: String,
}

/// The reviews worth reading again, newest first: the standard way's
/// reviews with outcomes to score against, settled for a couple of days.
pub fn candidates(events: &[RewardEvent], now: chrono::DateTime<chrono::Utc>) -> Vec<Candidate> {
    let cutoff = (now - chrono::Duration::days(OUTCOMES_SETTLED_DAYS)).to_rfc3339();
    let mut newest: BTreeMap<(String, u64, String), String> = BTreeMap::new();
    for e in events.iter().filter(|e| {
        e.agent == AGENT_REVIEWER
            && e.variant == strategies::default_key(AGENT_REVIEWER)
            && !e.repo.is_empty()
            && e.pr > 0
            && !e.review_sk.is_empty()
    }) {
        let k = (e.repo.clone(), e.pr, e.review_sk.clone());
        let at = newest.entry(k).or_default();
        if e.at > *at {
            *at = e.at.clone();
        }
    }
    let mut out: Vec<(String, Candidate)> = newest
        .into_iter()
        .filter(|(_, at)| at.as_str() <= cutoff.as_str())
        .filter(|((repo, pr, _), _)| sr::outcomes_of(events, repo, *pr).any())
        .map(|((repo, pr, review_sk), at)| {
            (
                at,
                Candidate {
                    repo,
                    pr,
                    review_sk,
                },
            )
        })
        .collect();
    out.sort_by(|a, b| b.0.cmp(&a.0));
    // One review per pull request: the newest.
    let mut seen = BTreeSet::new();
    out.into_iter()
        .map(|(_, c)| c)
        .filter(|c| seen.insert((c.repo.clone(), c.pr)))
        .collect()
}

/// The files a reading raised something about.
fn files_of(findings: &[review_agent::Finding]) -> BTreeSet<String> {
    findings
        .iter()
        .map(|f| f.file.trim().to_string())
        .filter(|f| !f.is_empty())
        .collect()
}

/// One sweep for one team. Returns how many pull requests were read.
pub async fn tick(
    state: &WorkerState,
    st: &Store,
    team: &str,
    events: &[RewardEvent],
    rows: &[earned_store::StatRow],
) -> usize {
    let settings = sr::load(&state.dynamo, &state.config.settings_table_name, team).await;
    if !settings.enabled {
        return 0;
    }
    // The team's daily limit, or a pause of this feature: nothing is read.
    if common::usage::feature_refusal(team, common::usage::feature::SECOND_READING)
        .await
        .is_some()
    {
        return 0;
    }
    // A pinned reviewer is not experimenting: nothing to compare.
    if st.pin(team, AGENT_REVIEWER).await.is_some() {
        return 0;
    }
    let records: Vec<sr::Record> = st
        .query_prefix(team, sr::PREFIX, None)
        .await
        .unwrap_or_default()
        .iter()
        .map(sr::Record::from_item)
        .collect();
    let now = chrono::Utc::now();
    let today = now.format("%Y-%m-%d").to_string();
    let provider = match crate::agent::provider::ModelProvider::load_for_team(
        &state.dynamo,
        &state.config.settings_table_name,
        team,
    )
    .await
    {
        Ok(p) => p,
        Err(_) => return 0,
    };
    // The experiments running for the reviewer: its ways and the models its
    // settings allow beside its own route, none stopped.
    let allowed = models::allowed_models(AGENT_REVIEWER, &provider.team_models());
    let route = provider.review_model_id().to_string();
    let mut all = strategies::builtin(AGENT_REVIEWER);
    all.extend(st.trial_strategies(team, AGENT_REVIEWER).await);
    all.extend(models::model_variants_beside(
        AGENT_REVIEWER,
        &allowed,
        Some(route.as_str()),
    ));
    let states = st.states(team).await.unwrap_or_default();
    let retired = earned_store::retired_from(&states, AGENT_REVIEWER);
    let default = strategies::default_key(AGENT_REVIEWER);
    let running: Vec<(String, f64)> = all
        .iter()
        .filter(|s| s.key != default && !retired.contains(&s.key))
        .map(|s| {
            let n = rows
                .iter()
                .filter(|r| r.agent == AGENT_REVIEWER && r.strategy == s.key)
                .map(|r| r.stats.n)
                .sum::<f64>();
            (s.key.clone(), n)
        })
        .collect();
    if running.is_empty() {
        return 0;
    }
    let Some(iid) = super::review_reminder::team_installation_id(state, team).await else {
        return 0;
    };
    let github = match GitHubClient::new(
        &state.secrets.github_app_id,
        &state.secrets.github_private_key,
        iid,
        &state.http,
    ) {
        Ok(g) => g,
        Err(_) => return 0,
    };
    let mut paired = sr::tally(&records, AGENT_REVIEWER);
    let mut spent = sr::spent_on(&records, &today);
    let estimate = sr::pair_estimate(&records);
    let mut read = 0;
    for c in candidates(events, now) {
        if read >= sr::PER_SWEEP || !settings.may_spend(spent, estimate) {
            break;
        }
        let done_here: BTreeSet<String> = records
            .iter()
            .filter(|r| r.repo == c.repo && r.pr == c.pr)
            .map(|r| r.strategy.clone())
            .collect();
        let Some(key) = sr::next_strategy(&running, &paired, &done_here) else {
            continue;
        };
        let Some(strategy) = all.iter().find(|s| s.key == key).cloned() else {
            continue;
        };
        match read_pair(
            state, &github, &provider, &allowed, team, &c, &strategy, events,
        )
        .await
        {
            Ok(rec) => {
                spent += rec.tokens;
                let slot = paired.entry(rec.strategy.clone()).or_default();
                match rec.result.as_str() {
                    "better" => slot.0 += 1,
                    "worse" => slot.1 += 1,
                    _ => slot.2 += 1,
                }
                if let Err(e) = st
                    .dynamo
                    .put_item()
                    .table_name(&st.table)
                    .set_item(Some(rec.to_item(team)))
                    .send()
                    .await
                {
                    warn!(team_id = team, error = %e, "Second reading: could not keep the record");
                }
                info!(team_id = team, repo = %rec.repo, pr = rec.pr, strategy = %rec.strategy, result = %rec.result, tokens = rec.tokens, "Second reading done");
                read += 1;
            }
            Err(why) => {
                warn!(team_id = team, repo = %c.repo, pr = c.pr, why = %why, "Second reading skipped");
            }
        }
    }
    read
}

/// Reads one review's diff the standard way and `strategy`'s way, and
/// scores both against what people did.
#[allow(clippy::too_many_arguments)]
async fn read_pair(
    state: &WorkerState,
    github: &GitHubClient,
    provider: &crate::agent::provider::ModelProvider,
    allowed: &[String],
    team: &str,
    c: &Candidate,
    strategy: &strategies::Strategy,
    events: &[RewardEvent],
) -> Result<sr::Record, String> {
    let (owner, name) = c.repo.split_once('/').ok_or("bad repository name")?;
    // The head the review read, from its own record.
    let review = state
        .dynamo
        .get_item()
        .table_name(&state.config.settings_table_name)
        .key(
            "pk",
            aws_sdk_dynamodb::types::AttributeValue::S(team.to_string()),
        )
        .key(
            "sk",
            aws_sdk_dynamodb::types::AttributeValue::S(c.review_sk.clone()),
        )
        .send()
        .await
        .map_err(|e| aws_sdk_dynamodb::error::DisplayErrorContext(&e).to_string())?
        .item
        .ok_or("the review's record is gone")?;
    let head = review
        .get("head_sha")
        .and_then(|v| v.as_s().ok())
        .cloned()
        .filter(|h| !h.is_empty())
        .ok_or("the review's record has no head")?;
    let pull = github
        .get_pull_request(owner, name, c.pr)
        .await
        .map_err(|e| e.to_string())?;
    let base = pull["base"]["sha"]
        .as_str()
        .ok_or("the pull request has no base")?
        .to_string();
    let title = pull["title"].as_str().unwrap_or("").to_string();
    let body = pull["body"].as_str().unwrap_or("").to_string();
    let compare = github
        .get_diff(owner, name, &base, &head)
        .await
        .map_err(|e| e.to_string())?;
    let diff = review_agent::format_diff(&compare, 40_000);
    if diff.trim().is_empty() {
        return Err("the diff is empty".into());
    }
    // The experiment: its wording, or its model (only one the team allows).
    let mut alt_provider = provider.clone();
    let mut alt_addendum = String::new();
    if strategy.dimension == "model" {
        let m = models::resolve(&strategy.key, allowed)
            .filter(|m| models::guard(m, allowed))
            .ok_or("the experiment's model is not allowed")?;
        alt_provider.review_override = Some(m);
    } else {
        alt_addendum = strategy.addendum.clone();
    }
    let mut usage = TokenUsage::default();
    let standard = common::usage::with_feature(
        common::usage::feature::SECOND_READING,
        read_once(
            state, provider, github, owner, name, &head, &title, &body, &diff, "", &mut usage,
        ),
    )
    .await?;
    let alt = common::usage::with_feature(
        common::usage::feature::SECOND_READING,
        read_once(
            state,
            &alt_provider,
            github,
            owner,
            name,
            &head,
            &title,
            &body,
            &diff,
            &alt_addendum,
            &mut usage,
        ),
    )
    .await?;
    let outcomes = sr::outcomes_of(events, &c.repo, c.pr);
    let (standard_files, alt_files) = (files_of(&standard), files_of(&alt));
    Ok(sr::Record {
        agent: AGENT_REVIEWER.into(),
        strategy: strategy.key.clone(),
        repo: c.repo.clone(),
        pr: c.pr,
        head,
        at: chrono::Utc::now().to_rfc3339(),
        result: sr::compare(&alt_files, &standard_files, &outcomes).into(),
        standard_files,
        alt_files,
        tokens: usage.total_tokens(),
    })
}

/// One reading: the reviewer's generation and its critic, with `addendum`
/// added to its instructions. Nothing is posted.
#[allow(clippy::too_many_arguments)]
async fn read_once(
    state: &WorkerState,
    provider: &crate::agent::provider::ModelProvider,
    github: &GitHubClient,
    owner: &str,
    name: &str,
    head: &str,
    title: &str,
    body: &str,
    diff: &str,
    addendum: &str,
    usage: &mut TokenUsage,
) -> Result<Vec<review_agent::Finding>, String> {
    let (out, _) = review_agent::generate_review(
        state,
        provider,
        github,
        owner,
        name,
        head,
        title,
        body,
        diff,
        addendum,
        None,
        "",
        "",
        None,
        None,
        None,
        None,
        None,
        None,
        None,
        None,
        usage,
        &review_agent::PassOpts::default(),
    )
    .await?;
    let changed: Vec<String> = diff
        .lines()
        .filter_map(|l| l.strip_prefix("### "))
        .filter_map(|l| l.split(" (").next())
        .map(str::to_string)
        .collect();
    let evidence =
        super::review_evidence::gather(github, owner, name, head, &out.findings, &changed).await;
    Ok(review_agent::critique_findings(
        state,
        provider,
        diff,
        out.findings,
        review_agent::CriticContext {
            require_tests: false,
            answered: "",
            live_evidence: "",
            team_instructions: "",
            lessons: "",
            evidence: &evidence,
        },
        usage,
    )
    .await)
}

#[cfg(test)]
mod tests {
    use super::*;
    use common::rewards::event::RewardKind;

    fn ev(kind: RewardKind, pr: u64, at: &str, variant: &str) -> RewardEvent {
        let mut e = RewardEvent::new(
            "T",
            kind,
            AGENT_REVIEWER,
            at,
            &format!("{}#{pr}#{at}", kind.key()),
        )
        .with_repo("acme/web", pr)
        .with_detail("A finding (src/a.ts)");
        e.variant = variant.into();
        e.review_sk = format!("REVIEW#acme/web#{pr:0>6}#{at}");
        e
    }

    #[test]
    fn only_settled_standard_reviews_with_outcomes_are_read_newest_first() {
        let now = chrono::DateTime::parse_from_rfc3339("2026-12-10T12:00:00Z")
            .unwrap()
            .with_timezone(&chrono::Utc);
        let events = vec![
            ev(
                RewardKind::FindingAccepted,
                1,
                "2026-12-01T10:00:00Z",
                "standard",
            ),
            ev(
                RewardKind::FindingDismissed,
                2,
                "2026-12-05T10:00:00Z",
                "standard",
            ),
            // Too fresh: its outcomes may still come in.
            ev(
                RewardKind::FindingAccepted,
                3,
                "2026-12-09T10:00:00Z",
                "standard",
            ),
            // Reviewed by an experiment: the standard reading would not
            // match the review people saw.
            ev(
                RewardKind::FindingAccepted,
                4,
                "2026-12-01T10:00:00Z",
                "focused",
            ),
            // No outcome to score against.
            ev(
                RewardKind::RereviewRequested,
                5,
                "2026-12-01T10:00:00Z",
                "standard",
            ),
        ];
        let c = candidates(&events, now);
        let prs: Vec<u64> = c.iter().map(|c| c.pr).collect();
        assert_eq!(prs, vec![2, 1]);
        assert!(c[0].review_sk.starts_with("REVIEW#acme/web#000002#"));
    }
}
