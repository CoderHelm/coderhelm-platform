//! The run page's UI proof panel (`common::ui_proof`): each criterion's
//! scenario on the head and the base, every frame at desktop and phone
//! width, the video, the GIF of the decisive moment and the trace, and what
//! wasn't verified and why. Media addresses are on CoderHelm's private
//! screenshots ref: they open only for people who can read the repository.

use common::ui_proof::{self as ui, Verdict};
use serde::Serialize;

/// Only an https address is passed to the page.
fn https(u: &str) -> String {
    if u.starts_with("https://") {
        u.to_string()
    } else {
        String::new()
    }
}

/// One assertion of a scenario on one side.
#[derive(Serialize, utoipa::ToSchema)]
pub struct RunUiProofAssertion {
    /// What a person sees, as the scenario says it.
    #[schema(example = "The cart shows one total line")]
    pub says: String,
    /// True passed, false failed, null not run.
    #[schema(example = true)]
    pub passed: Option<bool>,
    /// Why it failed or wasn't run.
    #[schema(example = "")]
    pub error: String,
    /// The frame at 1280 wide; empty when none was kept.
    #[schema(
        example = "https://github.com/acme/shop/blob/c0ffee/pr-7/abc1234def56/ui-proof/s0/head/a2-desktop.png?raw=true"
    )]
    /// The frame at 1280 wide.
    pub desktop: String,
    /// The frame at 390 wide; empty when none was kept.
    #[schema(example = "")]
    pub phone: String,
    /// The whole viewport at 1280 wide, the frame's context.
    #[schema(example = "")]
    pub desktop_full: String,
    /// The whole viewport at 390 wide.
    #[schema(example = "")]
    pub phone_full: String,
    /// Why a frame of it was hidden by the redaction; empty when none was.
    #[schema(example = "")]
    pub dropped: String,
}

/// One scenario on one side.
#[derive(Serialize, utoipa::ToSchema)]
pub struct RunUiProofLeg {
    /// The scenario ran on this side.
    #[schema(example = true)]
    pub ran: bool,
    /// Left out on purpose (the team proves only the pull request): there is
    /// no frame to show and nothing is missing.
    #[schema(example = false)]
    pub skipped: bool,
    /// Why it didn't run, or was cut.
    #[schema(example = "")]
    pub why: String,
    /// Each assertion, in order.
    pub assertions: Vec<RunUiProofAssertion>,
    /// The video (MP4); empty when none was kept.
    #[schema(example = "")]
    pub video: String,
    /// The decisive moment as a GIF (head only).
    #[schema(example = "")]
    pub gif: String,
    /// The Playwright trace (zip) to download.
    #[schema(example = "")]
    pub trace: String,
    /// Errors the page printed to its console.
    #[schema(example = json!(["TypeError: stock is undefined"]))]
    pub console_errors: Vec<String>,
    /// Requests that failed or answered 400 or more, without their query.
    #[schema(example = json!(["GET https://pr-7.preview.shop.example/api/stock: 500"]))]
    pub failed_requests: Vec<String>,
    /// Seconds the scenario took on this side.
    #[schema(example = 12.5)]
    pub secs: f32,
}

/// One criterion's proof.
#[derive(Serialize, utoipa::ToSchema)]
pub struct RunUiProofCriterion {
    /// The acceptance criterion.
    #[schema(example = "The cart shows one total line")]
    pub criterion: String,
    /// The page it starts on.
    #[schema(example = "/cart")]
    pub page: String,
    /// `shown`, `already_true`, `head_only`, `fails` or `unverified`.
    #[schema(example = "shown")]
    pub verdict: String,
    /// The verdict in words.
    #[schema(example = "Works now: broken on `main`, works on this pull request.")]
    pub verdict_text: String,
    /// The scenario's steps in words.
    #[schema(example = json!(["Open `/cart`", "Expect: The cart shows one total line"]))]
    pub steps: Vec<String>,
    /// The pull request's head.
    pub head: RunUiProofLeg,
    /// The base branch.
    pub base: RunUiProofLeg,
}

/// One side and how it was reached.
#[derive(Serialize, utoipa::ToSchema)]
pub struct RunUiProofSide {
    /// `preview`, `staging`, `base_preview`, `local_app`, `ci` or `none`.
    #[schema(example = "preview")]
    pub how: String,
    /// In words: "the preview", "the app started in the sandbox (npm run dev, port 5173)".
    #[schema(example = "the preview")]
    pub label: String,
    /// Why it didn't run or was cut, or why nothing ran; empty otherwise.
    #[schema(example = "")]
    pub why: String,
}

/// Something that wasn't verified, and why.
#[derive(Serialize, utoipa::ToSchema)]
pub struct RunUiProofGap {
    /// What wasn't verified.
    #[schema(example = "Hidden for privacy")]
    pub what: String,
    /// Why it didn't run or was cut, or why nothing ran; empty otherwise.
    #[schema(
        example = "the phone frame of \"The order is placed\": an email address still showed after masking"
    )]
    /// Why, one line.
    pub why: String,
}

/// The UI proof of the run's pull request head.
#[derive(Serialize, utoipa::ToSchema)]
pub struct RunUiProof {
    /// The pull request's head.
    #[schema(example = "abc1234def56")]
    pub head: String,
    /// The base branch.
    #[schema(example = "main")]
    pub base_ref: String,
    /// The change touches a screen; false: nothing ran, `why` says why.
    #[schema(example = true)]
    pub screen: bool,
    /// Why it didn't run or was cut, or why nothing ran; empty otherwise.
    #[schema(example = "")]
    pub why: String,
    /// Where the head ran.
    pub head_side: RunUiProofSide,
    /// Where the base ran.
    pub base_side: RunUiProofSide,
    /// Each criterion's proof.
    pub criteria: Vec<RunUiProofCriterion>,
    /// Everything not verified, always listed.
    pub unverified: Vec<RunUiProofGap>,
    /// The check's title on the pull request.
    #[schema(
        example = "2 of 3 checked: both work on this pull request and were broken on `main`. 1 couldn't be checked."
    )]
    /// The check's title.
    pub title: String,
    /// The check's conclusion: `neutral`, `success` or `failure`.
    #[schema(example = "neutral")]
    pub conclusion: String,
    /// The repository requires the proof ("UI proof required").
    #[schema(example = false)]
    pub required: bool,
}

fn side(s: &ui::Side) -> RunUiProofSide {
    RunUiProofSide {
        how: serde_json::to_value(s.how)
            .ok()
            .and_then(|v| v.as_str().map(str::to_string))
            .unwrap_or_default(),
        label: s.label(),
        why: s.why.clone(),
    }
}

fn leg(l: &ui::Leg) -> RunUiProofLeg {
    RunUiProofLeg {
        ran: l.ran,
        skipped: l.skipped,
        why: l.why.clone(),
        assertions: l
            .assertions
            .iter()
            .map(|a| RunUiProofAssertion {
                says: a.says.clone(),
                passed: a.passed,
                error: a.error.clone(),
                desktop: https(&a.desktop),
                phone: https(&a.phone),
                desktop_full: https(&a.desktop_full),
                phone_full: https(&a.phone_full),
                dropped: a.dropped.clone(),
            })
            .collect(),
        video: https(&l.video),
        gif: https(&l.gif),
        trace: https(&l.trace),
        console_errors: l.console_errors.clone(),
        failed_requests: l.failed_requests.clone(),
        secs: l.secs,
    }
}

/// The panel's view of a kept proof.
pub fn view(st: &ui::State) -> RunUiProof {
    RunUiProof {
        head: st.head.clone(),
        base_ref: st.base_ref.clone(),
        screen: st.screen,
        why: st.why.clone(),
        head_side: side(&st.head_side),
        base_side: side(&st.base_side),
        criteria: st
            .criteria
            .iter()
            .map(|c| {
                let v = c.verdict();
                RunUiProofCriterion {
                    criterion: c.criterion.clone(),
                    page: c.page.clone(),
                    verdict: match &v {
                        Verdict::Shown => "shown",
                        Verdict::AlreadyTrue => "already_true",
                        Verdict::Works | Verdict::HeadOnly(_) => "head_only",
                        Verdict::Fails(_) => "fails",
                        Verdict::Unverified(_) => "unverified",
                    }
                    .into(),
                    verdict_text: ui::present::verdict_words(&v, &st.base_ref),
                    steps: c.steps.clone(),
                    head: leg(&c.head),
                    base: leg(&c.base),
                }
            })
            .collect(),
        unverified: st
            .unverified()
            .into_iter()
            .map(|(what, why)| RunUiProofGap { what, why })
            .collect(),
        title: ui::present::title(st),
        conclusion: ui::present::conclusion(st).into(),
        required: st.required,
    }
}

/// The UI proof recorded on a run, for the run page. None before one ran.
pub fn of_item(item: &super::run_search::Item) -> Option<RunUiProof> {
    item.get(ui::FIELD)
        .and_then(|v| v.as_s().ok())
        .and_then(|s| ui::State::from_json(s))
        .map(|st| view(&st))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_panel_shows_https_media_only_and_every_gap() {
        let st = ui::State {
            head: "abc1234def56".into(),
            base_ref: "main".into(),
            screen: true,
            criteria: vec![ui::CriterionProof {
                criterion: "The cart shows one total line".into(),
                page: "/cart".into(),
                head: ui::Leg {
                    ran: true,
                    assertions: vec![ui::Assertion {
                        says: "One total line".into(),
                        passed: Some(true),
                        desktop: "https://github.com/acme/shop/blob/c/a.png?raw=true".into(),
                        phone: "s0/head/a0-phone.png".into(),
                        ..Default::default()
                    }],
                    video: "javascript:alert(1)".into(),
                    ..Default::default()
                },
                base: ui::Leg {
                    ran: false,
                    why: "no staging address".into(),
                    ..Default::default()
                },
                ..Default::default()
            }],
            dropped: vec![
                "the phone frame of \"One total line\": an email address still showed after masking"
                    .into(),
            ],
            ..Default::default()
        };
        let v = view(&st);
        let a = &v.criteria[0].head.assertions[0];
        assert!(a.desktop.starts_with("https://"));
        assert!(a.phone.is_empty());
        assert!(v.criteria[0].head.video.is_empty());
        assert_eq!(v.criteria[0].verdict, "head_only");
        assert!(v.unverified.iter().any(|g| g.what == "Hidden for privacy"));
        assert_eq!(v.conclusion, "neutral");
    }

    #[test]
    fn a_side_left_out_on_purpose_is_told_from_one_that_could_not_run() {
        let proof = |skipped: bool| {
            view(&ui::State {
                screen: true,
                criteria: vec![ui::CriterionProof {
                    base: ui::Leg {
                        skipped,
                        ..Default::default()
                    },
                    ..Default::default()
                }],
                ..Default::default()
            })
        };
        assert!(proof(true).criteria[0].base.skipped);
        assert!(!proof(false).criteria[0].base.skipped);
    }
}
