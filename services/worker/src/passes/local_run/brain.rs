//! What a local round's brief carries of CoderHelm's brain
//! (`runner_api::brain::Brain`), built when the round is written.
//!
//! The first round takes the plan's reasons from the planner's own files:
//! the approach (the one a person saw on For you, else the plan's design),
//! the plan rationale (the proposal's approach, alternatives and risks),
//! one plan version id. Later rounds of the same run carry those over from
//! the first round's brief, so the planner, the coder and the reviewer read
//! one plan. Every round reads fresh: the decisions people made on the
//! ticket, the coder's lessons, the likely reviewers' asks, the strategy's
//! words, the team's always-apply skills, the App map's impact of the
//! plan's files (only repositories the person can read on GitHub) and the
//! repository's memories, recalled as the coder would.
//!
//! Nothing here counts a memory's use: the gateway counts it when the
//! machine takes the brief (`common::memory_meta::record_use`), so a brief
//! that is never delivered never counts.

use common::local_runs::api::brain::{self, Brain, Decision, Memory, Skill};
use common::local_runs::api::run::Brief;
use common::local_runs::store::Tables;
use tracing::info;

use crate::clients::github::GitHubClient;
use crate::models::TicketMessage;
use crate::passes::plan::PlanResult;
use crate::WorkerState;

/// The plan's own words, for the first round.
#[derive(Debug, Clone, Default)]
pub(crate) struct PlanWords {
    pub proposal: String,
    pub design: String,
}

impl PlanWords {
    pub fn of(plan: &PlanResult) -> PlanWords {
        PlanWords {
            proposal: plan.proposal.clone(),
            design: plan.design.clone(),
        }
    }
}

/// One id for one plan: the same plan gives the same id.
pub(crate) fn plan_version(summary: &str, tasks: &[String]) -> String {
    let mut parts: Vec<&str> = vec![summary.trim()];
    parts.extend(tasks.iter().map(|t| t.trim()));
    format!("plan-{}", &common::sha256_hex(&parts)[..12])
}

/// Headings in the proposal that carry the planner's reasons.
const REASON_WORDS: &[&str] = &[
    "approach",
    "why",
    "alternative",
    "rejected",
    "trade",
    "risk",
    "decision",
    "rationale",
];

/// The plan rationale: the proposal's sections on its approach,
/// alternatives and risks, in order, at most [`brain::RATIONALE_MAX`]. With
/// no such sections, the proposal's opening up to the cap.
pub(crate) fn rationale_of(proposal: &str) -> String {
    let mut keep = String::new();
    let mut on = false;
    for line in proposal.lines() {
        let t = line.trim_start();
        if t.starts_with('#') {
            let h = t.trim_start_matches('#').trim().to_ascii_lowercase();
            on = REASON_WORDS.iter().any(|w| h.contains(w));
        }
        if on {
            keep.push_str(line);
            keep.push('\n');
        }
    }
    let text = if keep.trim().is_empty() {
        proposal.trim().to_string()
    } else {
        keep.trim().to_string()
    };
    common::truncate_str(&text, brain::RATIONALE_MAX).to_string()
}

/// The approach for the brief: the one a person saw before giving the
/// ticket, else the plan's design.
pub(crate) fn approach_text(
    saved: Option<&common::ticket_approach::Saved>,
    design: &str,
) -> String {
    if let Some(a) = saved
        .and_then(|s| s.approach.as_ref())
        .filter(|a| !a.is_empty())
    {
        return common::ticket_approach::markdown(a, 0);
    }
    design.trim().to_string()
}

/// Lines of a markdown block that are list items (`- ...`).
fn list_lines(block: &str) -> Vec<String> {
    block
        .lines()
        .filter_map(|l| l.trim_start().strip_prefix("- "))
        .map(|l| l.trim().to_string())
        .filter(|l| !l.is_empty())
        .collect()
}

/// The ticket's decisions: every answer people gave, oldest first.
pub(crate) fn decisions_of(msg: &TicketMessage) -> Vec<Decision> {
    msg.answers
        .iter()
        .map(|a| Decision {
            question: a.question.clone(),
            answer: a.answer.clone(),
            by: a.author.clone(),
        })
        .collect()
}

/// The brief's memories from the coder's selection, in the coder's order
/// and budget (`memory::recall::block`).
pub(crate) fn memories_of(picked: &[crate::memory::Picked]) -> Vec<Memory> {
    use crate::memory::recall::{block, Agent};
    use crate::memory::PickKind;
    let b = block(Agent::Coder, picked);
    b.labels
        .iter()
        .filter_map(|(label, id)| {
            let p = picked.iter().find(|p| &p.id == id)?;
            Some(Memory {
                id: id.clone(),
                label: label.clone(),
                kind: match p.kind {
                    PickKind::Pinned => "pinned",
                    PickKind::Lesson => "lesson",
                    PickKind::Learned => "learned",
                }
                .into(),
                text: p.content.clone(),
            })
        })
        .collect()
}

/// Fills `brief.brain` for the round. `plan`: the planner's words, for the
/// first round; later rounds take the plan's parts from the first round's
/// brief. Best effort: a piece that can't be read is left out.
pub(crate) async fn fill(
    state: &WorkerState,
    t: &Tables,
    msg: &TicketMessage,
    run_id: &str,
    brief: &mut Brief,
    github_login: &str,
    plan: Option<&PlanWords>,
) {
    let team = &msg.team_id;
    let (owner, name) = (&msg.repo_owner, &msg.repo_name);
    let repo = format!("{owner}/{name}");
    let mut b = Brain::default();

    // The plan: one version, its approach and its reasons.
    match plan {
        Some(words) => {
            let saved = common::ticket_approach::read(
                &state.dynamo,
                &state.config.settings_table_name,
                team,
                &msg.ticket_id,
            )
            .await;
            b.approach = approach_text(saved.as_ref(), &words.design);
            b.rationale = rationale_of(&words.proposal);
            let titles: Vec<String> = brief.plan.iter().map(|p| p.title.clone()).collect();
            b.plan_version = plan_version(&brief.plan_summary, &titles);
        }
        None => {
            let first: Option<Brief> = t
                .blob(&Tables::blob_key(
                    team,
                    run_id,
                    super::hand_off::FIRST_ROUND,
                    "brief",
                ))
                .await
                .ok()
                .flatten();
            if let Some(f) = first {
                b.plan_version = f.brain.plan_version;
                b.approach = f.brain.approach;
                b.rationale = f.brain.rationale;
            }
            if b.plan_version.is_empty() && !brief.plan.is_empty() {
                let titles: Vec<String> = brief.plan.iter().map(|p| p.title.clone()).collect();
                b.plan_version = plan_version(&brief.plan_summary, &titles);
            }
        }
    }
    b.decisions = decisions_of(msg);

    // What outcomes taught the coder here.
    let store =
        common::rewards::store::Store::new(&state.dynamo, &state.config.settings_table_name);
    let kept = store.lessons(team, Some(&repo)).await.unwrap_or_default();
    let recalled = common::rewards::lessons::recall(
        &kept,
        common::rewards::event::AGENT_CODER,
        chrono::Utc::now(),
    );
    b.lessons = recalled
        .iter()
        .map(|l| {
            if l.check.trim().is_empty() {
                l.text.trim().to_string()
            } else {
                format!("{} Check: {}", l.text.trim(), l.check.trim())
            }
        })
        .collect();
    let asks =
        crate::passes::rewards::reviewer_asks(state, team, &repo, msg.installation_id, &[]).await;
    b.reviewer_asks = list_lines(&asks);

    // The strategy the run already holds (its words, never its numbers).
    let arm = super::land::rec_text(state, team, run_id, "prompt_variant").await;
    if !arm.is_empty() {
        let agent = match super::land::rec_text(state, team, run_id, "earned_agent").await {
            a if !a.is_empty() => a,
            _ => crate::passes::earned::agent_for_ticket(msg).to_string(),
        };
        let pick =
            crate::passes::earned::pick_with(state, team, &agent, &repo, "", Some(&arm)).await;
        b.strategy = pick.addendum.trim().to_string();
    }

    // The team's always-apply skills for the coder, for the plan's files.
    let files: Vec<String> = brief
        .plan
        .iter()
        .flat_map(|p| p.files.iter().cloned())
        .collect();
    if let Some(skills) = crate::passes::skills::TeamSkills::load(
        state,
        team,
        crate::passes::skills::Reader::Coder,
        crate::passes::skills::ticket_origin(owner, name, &msg.ticket_id, msg.issue_number),
        crate::passes::skills::Work::new(repo.clone(), &["coder"], files.clone()),
    )
    .await
    {
        b.skills = skills
            .always_applied()
            .into_iter()
            .map(|(name, text)| Skill { name, text })
            .collect();
    }

    // Where the plan's files reach elsewhere, from the App map: only
    // repositories the person can read on GitHub now.
    if let Some(map) = crate::passes::run_map::RunMap::load(state, team, &repo).await {
        let mut others: Vec<String> = Vec::new();
        for f in files.iter().take(12) {
            for r in map.reach_repos(&repo, f) {
                if !others.contains(&r) {
                    others.push(r);
                }
            }
        }
        let github = GitHubClient::new(
            &state.secrets.github_app_id,
            &state.secrets.github_private_key,
            msg.installation_id,
            &state.http,
        )
        .ok();
        let mut unreadable: Vec<String> = Vec::new();
        for r in others.iter().take(brain::REPOS_MAX) {
            let (o, n) = r.split_once('/').unwrap_or(("", r));
            let ok = match &github {
                Some(g) => g.can_read(o, n, github_login).await,
                None => false,
            };
            if ok {
                b.repos.push(r.clone());
            } else {
                unreadable.push(r.clone());
            }
        }
        unreadable.extend(others.iter().skip(brain::REPOS_MAX).cloned());
        for f in files.iter().take(12) {
            for line in map.reaches(&repo, f) {
                let low = line.to_ascii_lowercase();
                if unreadable.iter().any(|r| low.contains(r.as_str())) {
                    continue;
                }
                b.map_impact.push(format!("{f}: {line}"));
            }
        }
    }

    // The repository's memories, as the coder recalls them.
    let query = format!(
        "{} {} {}",
        msg.title,
        common::truncate_str(&msg.body, 1500),
        files.join(" ")
    );
    let picked = crate::memory::recall::read(state, team, owner, name, &query).await;
    b.memories = memories_of(&picked);

    let b = b.capped();
    info!(
        run_id,
        size = b.size(),
        lessons = b.lessons.len(),
        skills = b.skills.len(),
        memories = b.memories.len(),
        repos = b.repos.len(),
        "Local runs: the brief's brain"
    );
    if !b.plan_version.is_empty() {
        let _ = t
            .set_run(
                team,
                run_id,
                &[("local_plan_version", super::s(&b.plan_version))],
            )
            .await;
    }
    brief.brain = b;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn one_plan_one_version() {
        let a = plan_version("Round the total once", &["Round it".into()]);
        assert_eq!(
            a,
            plan_version("Round the total once ", &["Round it".into()])
        );
        assert_ne!(
            a,
            plan_version("Round the total once", &["Round it twice".into()])
        );
        assert!(a.starts_with("plan-") && a.len() == 17);
    }

    #[test]
    fn the_rationale_is_the_proposal_s_reasons() {
        let p = "## Problem\nThe cart total drifts.\n\n## Proposed approach\nRound once in total.ts, not per line.\n\n## Alternatives considered\nRounding per line: rejected, it drifts by a cent.\n\n## Scope\nOnly the cart.\n\n## Risks\nOld orders keep their totals.\n";
        let r = rationale_of(p);
        assert!(r.contains("Round once in total.ts"));
        assert!(r.contains("rejected, it drifts"));
        assert!(r.contains("Old orders"));
        assert!(!r.contains("The cart total drifts"));
        assert!(!r.contains("Only the cart"));
        assert!(rationale_of(&"x".repeat(9000)).len() <= brain::RATIONALE_MAX);
        assert_eq!(rationale_of("Just one line."), "Just one line.");
    }

    #[test]
    fn a_saved_approach_wins_over_the_design() {
        let saved = common::ticket_approach::Saved {
            approach: Some(common::ticket_approach::Approach {
                summary: "Round once in total.ts".into(),
                steps: vec!["Change the reducer".into()],
                ..Default::default()
            }),
            ..Default::default()
        };
        assert!(approach_text(Some(&saved), "design").contains("Round once in total.ts"));
        assert_eq!(approach_text(None, " design.md text "), "design.md text");
    }

    #[test]
    fn reviewer_asks_are_the_block_s_list_lines() {
        let block = "\n\n## What the likely reviewers ask for\nEach line is...\n- dana-ortiz: name the test after the bug (tests, on 4 pull requests)\n- lee: no default exports (style, on 3 pull requests)";
        assert_eq!(list_lines(block).len(), 2);
    }
}
