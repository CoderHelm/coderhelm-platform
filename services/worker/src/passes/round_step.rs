//! The worker's side of a fix round's steps (`common::round_step`): what a
//! step achieved, read from its own check run and conversation; the compact
//! checkpoint the next step starts from; the round's one status line on the
//! run page, rewritten in place; a step that started under its daily limit
//! finishing under it; and the preview's readiness read once before a step,
//! never probed from inside it.

use common::round_step::{self as rs, Checkpoint, Seen};
use common::run_round::{self, Round};

use super::implement::ImplementResult;
use crate::WorkerState;

/// The failing set a step's last check run left (`None`: it ran none).
pub(crate) fn failing_of(r: &ImplementResult) -> Option<String> {
    let runs: Vec<common::whose_failure::StepRun> = r
        .evidence
        .sandbox
        .steps
        .iter()
        .map(|s| s.run.clone())
        .collect();
    rs::failing_of(&runs)
}

/// This round after a step that left its WIP branch at `head` with `r`: its
/// progress judged by what the round is for (`Round::stepped_on`), and its
/// checkpoint for the next step.
pub(crate) fn after_step(round: &Round, head: &str, r: &ImplementResult) -> Round {
    let failing = failing_of(r);
    let (mut written, _) = run_round::step_trail(&r.conversation_log);
    for f in &r.files_modified {
        if !written.contains(f) {
            written.push(f.clone());
        }
    }
    let mut next = round.stepped_on(&Seen {
        head,
        failing: failing.clone(),
        written: &written,
    });
    let mut left: Vec<String> = r.owed.iter().map(|o| format!("owed: {o}")).collect();
    left.extend(
        next.open
            .iter()
            .map(|f| format!("finding still open at `{f}`")),
    );
    next.checkpoint = Checkpoint::parse(&round.checkpoint)
        .after_step(round.attempt, &r.conversation_log, failing.as_deref(), left)
        .to_json();
    next
}

/// What a round's step is told: its instructions, and from the second step
/// on its checkpoint in place of the logs it already read.
pub(crate) fn brief(round: &Round) -> String {
    rs::step_brief(&round.feedback, &round.checkpoint)
}

/// A round's first facts: the failing assertion CI reported, whether the
/// sandbox can run that check, and the findings it is to close.
pub(crate) fn begin(round: &mut Round, failing: &str, checks: &[String], ci_text: &str) {
    if round.failing.is_empty() {
        round.failing = failing.trim().to_string();
    }
    if round.kind == run_round::Kind::CiFix && round.ci_only.is_empty() {
        round.ci_only = rs::sandbox_reach(checks, ci_text).unwrap_or_default();
    }
    if round.kind == run_round::Kind::ReviewFix && round.open.is_empty() && round.attempt == 1 {
        round.open = rs::findings_of(&round.feedback);
    }
}

/// Adds the preview as read before a step to the round's checkpoint, so
/// every later step has it without asking.
pub(crate) fn with_fact(round: &mut Round, fact: &str) {
    let mut cp = Checkpoint::parse(&round.checkpoint);
    if cp.failing.is_empty() {
        cp.failing = round.failing.clone();
    }
    cp.facts
        .retain(|f| !f.starts_with("Preview (read before this step)"));
    cp.facts.push(fact.to_string());
    round.checkpoint = cp.to_json();
}

/// The note key of a round: one status line per round.
fn note_key(round: &Round) -> String {
    format!("{}:{}", round.kind.as_str(), round.number)
}

/// Writes (or rewrites in place) the round's one status line on the run page.
pub(crate) async fn status(state: &WorkerState, team_id: &str, run_id: &str, round: &Round) {
    super::run_lists::put_round_note(
        &super::run_lists::Target {
            dynamo: &state.dynamo,
            table: &state.config.runs_table_name,
            team_id,
            run_id,
            archive: Some((&state.s3, &state.config.bucket_name)),
        },
        &note_key(round),
        &rs::status(round),
    )
    .await;
}

/// Writes a step's conversation for the run page's agent log: every pass of
/// a round writes its own, whatever came of it.
pub(crate) async fn log_step(
    state: &WorkerState,
    team_id: &str,
    run_id: &str,
    round: &Round,
    log: &[serde_json::Value],
) {
    let pass = format!(
        "{}_{}_step_{}",
        round.kind.as_str(),
        round.number,
        round.attempt
    );
    super::write_conversation_log(state, team_id, run_id, &pass, log).await;
}

/// Runs `fut`, one step of a round. A step its feature's daily limit lets
/// start finishes under it, until `deadline` (`common::usage::
/// with_step_lease`); one the limit already holds isn't leased, so its first
/// call is refused before any work and the round parks cleanly.
pub(crate) async fn leased<F: std::future::Future>(
    team_id: &str,
    deadline: std::time::Instant,
    fut: F,
) -> F::Output {
    let feature = common::usage::current_feature();
    if common::usage::feature_refusal(team_id, feature)
        .await
        .is_none()
    {
        common::usage::with_step_lease(deadline, fut).await
    } else {
        fut.await
    }
}

/// The preview as read before a step: its host and one line about it.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct PreviewRead {
    pub host: String,
    pub line: String,
}

tokio::task_local! {
    static PREVIEW: PreviewRead;
}

/// The line a step reads about the preview.
pub(crate) fn preview_line(stage: common::preview::Stage, url: &str, why: &str) -> String {
    use common::preview::Stage;
    let at = if url.trim().is_empty() {
        String::new()
    } else {
        format!(" at {}", url.trim())
    };
    let why = why.trim().trim_end_matches('.');
    let state = match stage {
        Stage::Ready | Stage::Checked => format!("is up{at} and its end-to-end checks passed"),
        Stage::Deploying | Stage::Triggered => format!("is still deploying{at}"),
        Stage::Failed => format!("failed to deploy or its checks failed{at}"),
        Stage::Approval => format!("waits for a person's approval{at}"),
        Stage::Blocked => format!("can't run{at}"),
        Stage::NotNeeded => "isn't needed for this change".to_string(),
    };
    if why.is_empty() {
        format!("Preview (read before this step): it {state}.")
    } else {
        format!("Preview (read before this step): it {state} ({why}).")
    }
}

/// Reads the pull request's preview once, before a step.
pub(crate) async fn read_preview(
    state: &WorkerState,
    team_id: &str,
    run_id: &str,
) -> Option<PreviewRead> {
    let st = super::preview::load(state, team_id, run_id).await?;
    if st.url.trim().is_empty() && st.stage == common::preview::Stage::NotNeeded {
        return None;
    }
    Some(PreviewRead {
        host: preview_host(&st.url),
        line: preview_line(st.stage, &st.url, &st.why),
    })
}

fn preview_host(url: &str) -> String {
    url::Url::parse(url.trim())
        .ok()
        .and_then(|u| u.host_str().map(|h| h.to_ascii_lowercase()))
        .unwrap_or_default()
}

/// Runs `fut` with the preview as read before it: a page check of the
/// preview from inside the step is answered with that read.
pub(crate) async fn with_preview<F: std::future::Future>(
    read: Option<PreviewRead>,
    fut: F,
) -> F::Output {
    match read {
        Some(r) if !r.host.is_empty() => PREVIEW.scope(r, fut).await,
        _ => fut.await,
    }
}

/// The answer to a page check of the preview from inside a step, when the
/// preview was read before it: its readiness is a gate before the step,
/// never a probe inside it. `None` for any other tool or page.
pub(crate) fn preview_refusal(name: &str, input: &serde_json::Value) -> Option<String> {
    if name != super::web_check::TOOL && name != super::web_check::PROBE_TOOL {
        return None;
    }
    let read = PREVIEW.try_with(|r| r.clone()).ok()?;
    let mut urls: Vec<&str> = input["urls"]
        .as_array()
        .map(|a| a.iter().filter_map(|u| u.as_str()).collect())
        .unwrap_or_default();
    if let Some(u) = input["url"].as_str() {
        urls.push(u);
    }
    urls.iter().any(|u| preview_host(u) == read.host).then(|| {
        format!(
            "{} It was read before this step and isn't probed from inside it: write the fix \
                 from the failing assertion, and CI runs the check on the preview after the push.",
            read.line
        )
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use common::preview::Stage;
    use serde_json::json;

    #[tokio::test]
    async fn a_preview_read_before_the_step_is_never_probed_inside_it() {
        let read = PreviewRead {
            host: "pr-12.preview.example.dev".into(),
            line: preview_line(Stage::Deploying, "https://pr-12.preview.example.dev", ""),
        };
        assert_eq!(
            read.line,
            "Preview (read before this step): it is still deploying at https://pr-12.preview.example.dev."
        );
        let probe = json!({"urls": ["https://pr-12.preview.example.dev/cart"]});
        let other = json!({"urls": ["https://docs.example.dev/"]});
        let said = with_preview(Some(read.clone()), async {
            (
                preview_refusal("check_url", &probe),
                preview_refusal("check_url", &other),
                preview_refusal(
                    "probe_page",
                    &json!({"url": "https://PR-12.preview.example.dev"}),
                ),
                preview_refusal("read_file", &probe),
            )
        })
        .await;
        assert!(said.0.unwrap().contains("isn't probed from inside it"));
        assert!(said.1.is_none());
        assert!(said.2.is_some());
        assert!(said.3.is_none());
        // Outside a gated step nothing is refused.
        assert!(preview_refusal("check_url", &probe).is_none());
    }

    #[test]
    fn the_preview_line_says_its_state() {
        assert_eq!(
            preview_line(Stage::Ready, "https://p.example.dev", ""),
            "Preview (read before this step): it is up at https://p.example.dev and its end-to-end checks passed."
        );
        assert_eq!(
            preview_line(Stage::Failed, "", "the deploy job failed."),
            "Preview (read before this step): it failed to deploy or its checks failed (the deploy job failed)."
        );
    }

    #[test]
    fn a_round_begins_with_what_ci_reported() {
        let now = chrono::Utc::now();
        let mut r = Round::start(run_round::Kind::CiFix, 1, "b", "fix", true, now);
        begin(
            &mut r,
            "home.spec.ts > hero: screenshot differs",
            &["e2e".to_string()],
            "expect(page).toHaveScreenshot() failed",
        );
        assert_eq!(r.failing, "home.spec.ts > hero: screenshot differs");
        assert_eq!(r.ci_only, "against a visual baseline on the preview");
        assert_eq!(r.max_steps(), run_round::CI_FIX_MAX_STEPS);
        // The first step reads CI's logs whole: no checkpoint yet.
        assert!(r.checkpoint.is_empty());
        with_fact(
            &mut r,
            "Preview (read before this step): it is still deploying.",
        );
        with_fact(&mut r, "Preview (read before this step): it is up.");
        let cp = Checkpoint::parse(&r.checkpoint);
        assert!(cp.failing.contains("hero"));
        assert_eq!(cp.facts, vec!["Preview (read before this step): it is up."]);
        let mut rv = Round::start(
            run_round::Kind::ReviewFix,
            1,
            "b",
            "1. Missing check (`src/a.ts:3`)",
            true,
            now,
        );
        begin(&mut rv, "", &[], "");
        assert_eq!(rv.open, vec!["src/a.ts:3"]);
        assert!(rv.ci_only.is_empty());
    }
}
