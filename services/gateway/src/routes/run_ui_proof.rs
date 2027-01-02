//! The run page's UI proof panel (`common::ui_proof`): each criterion's
//! scenario on the head and the base, every frame at desktop and phone
//! width, the video with where each check is in it, the trace, what wasn't
//! verified and why, and what the proof cost.
//!
//! The run gives the media by name; [`media`] gives each name an address
//! signed for an hour, to someone who may open the run. They are deleted a
//! month after they were made.

use std::collections::BTreeMap;
use std::sync::Arc;

use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::{Extension, Json};
use common::ui_proof as ui;
use serde::Serialize;

/// What of a medium is passed to the page: its name, or a simulator's frame
/// by its address on GitHub, where its team keeps them. An older proof of a
/// browser kept addresses there too, which aren't shown any more.
fn shown(st: &ui::State, n: &str) -> bool {
    ui::media::name_ok(n) || (st.on_simulator() && n.starts_with("https://github.com/"))
}

/// One assertion of a scenario on one side.
#[derive(Serialize, utoipa::ToSchema)]
pub struct RunUiProofAssertion {
    /// What a person sees, as the scenario says it.
    #[schema(example = "The cart shows one total line")]
    pub says: String,
    /// What is done right before it, in words.
    #[schema(example = json!(["Open `/cart`"]))]
    pub does: Vec<String>,
    /// True passed, false failed, null couldn't check.
    #[schema(example = true)]
    pub passed: Option<bool>,
    /// Why it failed or wasn't run.
    #[schema(example = "")]
    pub error: String,
    /// The frame at 1280 wide, by name (see `/ui-proof/media`), or a
    /// simulator's by its address; empty when none was kept.
    #[schema(example = "s0/head/a2-desktop.png")]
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
    /// Where its chapter starts in the video, in seconds.
    #[schema(example = 3.2)]
    pub film_from: f32,
    /// Where its result shows in the video, in seconds.
    #[schema(example = 6.4)]
    pub film_at: f32,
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
    /// The video's length in seconds.
    #[schema(example = 14.0)]
    pub film_secs: f32,
    /// Why there is no video of a run that was to be filmed; empty when there
    /// is one, or none was wanted.
    #[schema(example = "")]
    pub no_video: String,
    /// The GIF of a simulator's deciding moment; empty when there is none.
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

/// A look at the changed page, filmed because a person asked for a video and
/// no criterion could be checked. It is no check: nothing in it passed or
/// failed.
#[derive(Serialize, utoipa::ToSchema)]
pub struct RunUiProofLook {
    /// The page it opened.
    #[schema(example = "/cart")]
    pub page: String,
    /// The pull request's head.
    pub head: RunUiProofLeg,
    /// The base branch.
    pub base: RunUiProofLeg,
}

/// One side and how it was reached.
#[derive(Serialize, utoipa::ToSchema)]
pub struct RunUiProofSide {
    /// `preview`, `staging`, `base_preview`, `local_app`, `ci`, `simulator` or
    /// `none`.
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
    /// A look at the page instead of a check; null unless one was filmed.
    pub look: Option<RunUiProofLook>,
    /// Everything not verified, always listed.
    pub unverified: Vec<RunUiProofGap>,
    /// The check's title on the pull request.
    #[schema(
        example = "2 of 3 checked: both work on this pull request and were broken on `main`. 1 couldn't be checked."
    )]
    pub title: String,
    /// The check's conclusion: `neutral`, `success` or `failure`.
    #[schema(example = "neutral")]
    pub conclusion: String,
    /// The repository requires the proof ("UI proof required").
    #[schema(example = false)]
    pub required: bool,
    /// It is being recorded now; the steps are what will be done.
    #[schema(example = false)]
    pub recording: bool,
    /// Seconds it took in the sandbox.
    #[schema(example = 210)]
    pub build_secs: u64,
    /// Model tokens it used, already counted in the run's own.
    #[schema(example = 9200)]
    pub tokens: u64,
    /// Bytes kept.
    #[schema(example = 640000)]
    pub bytes: u64,
    /// The day the videos and pictures are deleted.
    #[schema(example = "2027-01-21")]
    pub kept_until: String,
    /// A video was made, or is being made; false: pictures only.
    #[schema(example = false)]
    pub video: bool,
    /// Who asked for it on this pull request alone; empty when the
    /// repository's setting did.
    #[schema(example = "")]
    pub asked_by: String,
    /// The repository has UI proof off and this was made for that person
    /// alone: nothing follows from what it found.
    #[schema(example = false)]
    pub alone: bool,
    /// A person asked for a video that isn't made yet.
    #[schema(example = false)]
    pub video_asked: bool,
    /// What the head's other checks still lack before it is made; empty when
    /// it waits for none.
    #[schema(example = "test to pass and deploy to finish")]
    pub waits_for: String,
    /// Why nothing was made yet: a limit was reached. Empty otherwise.
    #[schema(example = "")]
    pub limit: String,
    /// Why the last ask for a video made none; the proof here stands. Empty
    /// otherwise.
    #[schema(example = "this pull request has used its 10 UI proofs")]
    pub not_made: String,
    /// The commit it was made on, when the screens haven't changed since.
    #[schema(example = "abc1234def56")]
    pub made_on: String,
    /// They are deleted already.
    #[schema(example = false)]
    pub media_gone: bool,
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

fn leg(st: &ui::State, l: &ui::Leg) -> RunUiProofLeg {
    let name = |n: &str| {
        if shown(st, n) {
            n.to_string()
        } else {
            String::new()
        }
    };
    RunUiProofLeg {
        ran: l.ran,
        skipped: l.skipped,
        why: l.why.clone(),
        assertions: l
            .assertions
            .iter()
            .map(|a| RunUiProofAssertion {
                says: a.says.clone(),
                does: a.does.clone(),
                passed: a.passed,
                error: a.error.clone(),
                desktop: name(&a.desktop),
                phone: name(&a.phone),
                desktop_full: name(&a.desktop_full),
                phone_full: name(&a.phone_full),
                dropped: a.dropped.clone(),
                film_from: a.film_from,
                film_at: a.film_at,
            })
            .collect(),
        video: name(&l.video),
        film_secs: l.film_secs,
        no_video: l.no_video.clone(),
        gif: name(&l.gif),
        trace: name(&l.trace),
        console_errors: l.console_errors.clone(),
        failed_requests: l.failed_requests.clone(),
        secs: l.secs,
    }
}

/// The plan of a proof being recorded, as criteria nothing is known of yet.
fn planned(st: &ui::State) -> Vec<RunUiProofCriterion> {
    st.scenarios
        .iter()
        .map(|s| RunUiProofCriterion {
            criterion: s.criterion.clone(),
            page: s.page.clone(),
            verdict: "unverified".into(),
            verdict_text: "Being recorded now.".into(),
            steps: s.words(),
            head: leg(st, &ui::Leg::default()),
            base: leg(st, &ui::Leg::default()),
        })
        .collect()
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
        criteria: if st.recording {
            planned(st)
        } else {
            st.rows_to_show()
                .into_iter()
                .map(|r| RunUiProofCriterion {
                    criterion: r.criterion.to_string(),
                    page: r.page.to_string(),
                    verdict: r.verdict.into(),
                    verdict_text: r.words,
                    steps: r.steps.to_vec(),
                    head: leg(st, r.head),
                    base: leg(st, r.base),
                })
                .collect()
        },
        look: st
            .look
            .as_ref()
            .filter(|l| l.filmed())
            .map(|l| RunUiProofLook {
                page: l.page.clone(),
                head: leg(st, &l.head),
                base: leg(st, &l.base),
            }),
        unverified: st
            .unverified()
            .into_iter()
            .map(|(what, why)| RunUiProofGap { what, why })
            .collect(),
        title: if st.recording {
            "Recording it now".into()
        } else {
            ui::present::title(st)
        },
        conclusion: ui::present::conclusion(st).into(),
        required: st.required,
        recording: st.recording,
        build_secs: st.build_secs,
        tokens: st.tokens,
        bytes: st.bytes,
        kept_until: st.kept_until.clone(),
        media_gone: !st.kept_until.is_empty() && !ui::media::kept(&st.kept_until),
        video: st.video,
        asked_by: st.asked_by.clone(),
        alone: st.alone,
        video_asked: false,
        waits_for: String::new(),
        limit: st.limit.clone(),
        not_made: st.not_made.clone(),
        made_on: st.media_head().to_string(),
    }
}

/// The UI proof recorded on a run, for the run page. None before one ran and
/// for a repository that hasn't turned it on, unless a person asked for a
/// video here.
pub fn of_item(item: &super::run_search::Item) -> Option<RunUiProof> {
    let s = |k: &str| item.get(k).and_then(|v| v.as_s().ok()).map(String::as_str);
    // An ask nothing will answer any more isn't shown as coming.
    let asked = item.contains_key(ui::ASK_FIELD) && ended(item).is_none();
    let st = item
        .get(ui::FIELD)
        .and_then(|v| v.as_s().ok())
        .and_then(|s| ui::State::from_json(s))
        .filter(|st| !st.off);
    let wait = s(ui::WAIT_FIELD)
        .and_then(ui::Wait::from_json)
        .filter(|_| ended(item).is_none());
    let st = match (st, &wait) {
        (Some(st), _) => st,
        // Required and not made yet: the page says what it waits for.
        (None, Some(w)) if w.said => ui::State {
            head: w.head.clone(),
            screen: true,
            required: true,
            why: format!("it waits for {}", w.waits.words()),
            ..Default::default()
        },
        (None, _) if asked => ui::State {
            screen: true,
            ..Default::default()
        },
        (None, _) => return None,
    };
    // Of an older head than the proof's, it waits for nothing any more.
    let waits_for = wait
        .filter(|w| asked || w.head != st.head || (w.said && st.criteria.is_empty()))
        .map(|w| w.waits.words())
        .unwrap_or_default();
    Some(RunUiProof {
        video_asked: asked,
        waits_for,
        ..view(&st)
    })
}

/// Why the run's pull request gets no more proofs, `None` while it may.
fn ended(item: &super::run_search::Item) -> Option<&'static str> {
    let s = |k: &str| {
        item.get(k)
            .and_then(|v| v.as_s().ok())
            .map_or("", String::as_str)
    };
    ui::not_followed(
        s("status"),
        s("pr_outcome"),
        s("updated_at"),
        chrono::Utc::now(),
    )
}

type Refusal = (StatusCode, Json<serde_json::Value>);

fn refuse(status: StatusCode, message: &str) -> Refusal {
    (
        status,
        Json(serde_json::json!({ "error": message, "code": crate::openapi::default_code(status) })),
    )
}

/// Why a video can't be asked for on this run, `None` when it can.
fn no_video(item: &super::run_search::Item) -> Option<String> {
    let s = |k: &str| item.get(k).and_then(|v| v.as_s().ok()).map(String::as_str);
    let pr = item
        .get("pr_number")
        .and_then(|v| v.as_n().ok())
        .is_some_and(|n| n != "0");
    let st = s(ui::FIELD).and_then(ui::State::from_json);
    if !pr {
        return Some("This run has no pull request yet.".into());
    }
    if let Some(why) = ended(item) {
        return Some(why.into());
    }
    let st = st?;
    if st.recording {
        return Some("It is being recorded now.".into());
    }
    if st.made >= ui::max_per_pr(st.required) {
        return Some("This pull request has used all its UI proofs.".into());
    }
    // It is made by itself once the limit lets it.
    st.held(chrono::Utc::now().timestamp())
        .then(|| format!("Nothing can be made now: {}.", st.limit))
}

/// The repository of the run's pull request, `owner/name`.
fn repo_of(item: &super::run_search::Item) -> String {
    let s = |k: &str| {
        item.get(k)
            .and_then(|v| v.as_s().ok())
            .cloned()
            .unwrap_or_default()
    };
    common::pr_outcome::parse_pr_url(&s("pr_url"))
        .map(|(o, r, _)| format!("{o}/{r}"))
        .unwrap_or_else(|| s("repo"))
}

/// POST /api/runs/:run_id/ui-proof/video: a video of this pull request
/// alone, whatever its repository's setting. Made once its other checks are
/// done; asking twice is one ask.
pub async fn ask_video(
    State(state): State<Arc<crate::AppState>>,
    Extension(claims): Extension<crate::models::Claims>,
    Path(run_id): Path<String>,
) -> Result<Json<serde_json::Value>, Refusal> {
    use aws_sdk_dynamodb::types::AttributeValue;
    if claims.require_role(1).is_err() {
        return Err(refuse(
            StatusCode::FORBIDDEN,
            "Only members can ask for a video.",
        ));
    }
    let wrong = |e: String| {
        tracing::error!(error = %e, "Failed to ask for a UI proof video");
        refuse(
            StatusCode::INTERNAL_SERVER_ERROR,
            "Something went wrong on our side. Try again.",
        )
    };
    let item = state
        .dynamo
        .get_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", AttributeValue::S(claims.team_id.clone()))
        .key("run_id", AttributeValue::S(run_id.clone()))
        .send()
        .await
        .map_err(|e| wrong(e.to_string()))?
        .item
        .ok_or_else(|| refuse(StatusCode::NOT_FOUND, "That run isn't here."))?;
    if let Some(why) = no_video(&item) {
        return Err(refuse(StatusCode::CONFLICT, &why));
    }
    // Refused here, where it can be said, not left to wait for a browser
    // that never opens an app.
    let repo = repo_of(&item);
    if let Some(label) = super::expo_proof::label_of(&state, &claims.team_id, &repo).await? {
        return Err(refuse(
            StatusCode::CONFLICT,
            &format!(
                "This repository's UI proofs run on a simulator. Add the `{label}` label to the pull request for one."
            ),
        ));
    }
    let ask = ui::Ask {
        by: claims.email.clone(),
        at: chrono::Utc::now().to_rfc3339(),
    };
    let sent = state
        .dynamo
        .update_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", AttributeValue::S(claims.team_id.clone()))
        .key("run_id", AttributeValue::S(run_id.clone()))
        .update_expression("SET #f = :v")
        .condition_expression("attribute_exists(run_id) AND attribute_not_exists(#f)")
        .expression_attribute_names("#f", ui::ASK_FIELD)
        .expression_attribute_values(
            ":v",
            AttributeValue::S(serde_json::to_string(&ask).unwrap_or_default()),
        )
        .send()
        .await;
    if let Err(e) = sent {
        // Asked for already: that ask stands.
        if e.as_service_error()
            .is_some_and(|e| e.is_conditional_check_failed_exception())
        {
            return Ok(Json(serde_json::json!({ "asked": true })));
        }
        return Err(wrong(e.to_string()));
    }
    super::preview_access::audit(
        &state,
        &claims,
        "ui_proof.video_asked",
        format!("A UI proof video for run {run_id}"),
    )
    .await;
    Ok(Json(serde_json::json!({ "asked": true })))
}

/// The names of every medium a proof shows.
fn names(st: &ui::State) -> Vec<String> {
    st.criteria
        .media(st.look.as_ref())
        .into_iter()
        .filter(|n| shown(st, n))
        .collect()
}

/// GET /api/runs/:run_id/ui-proof/media: an address for each of the proof's
/// frames, videos and traces, signed for an hour. Only for the run's own
/// team; 404 for any other.
pub async fn media(
    State(state): State<Arc<crate::AppState>>,
    Extension(claims): Extension<crate::models::Claims>,
    Path(run_id): Path<String>,
) -> Result<Json<serde_json::Value>, StatusCode> {
    use aws_sdk_dynamodb::types::AttributeValue;
    let broken = |what: &'static str| {
        move |e: String| {
            tracing::error!(error = %e, "{what}");
            StatusCode::INTERNAL_SERVER_ERROR
        }
    };
    let item = state
        .dynamo
        .get_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", AttributeValue::S(claims.team_id.clone()))
        .key("run_id", AttributeValue::S(run_id.clone()))
        .projection_expression("run_id, #f")
        .expression_attribute_names("#f", ui::FIELD)
        .send()
        .await
        .map_err(|e| e.to_string())
        .map_err(broken("Failed to read a run for its UI proof"))?
        .item
        .ok_or(StatusCode::NOT_FOUND)?;
    let st = item
        .get(ui::FIELD)
        .and_then(|v| v.as_s().ok())
        .and_then(|s| ui::State::from_json(s))
        .ok_or(StatusCode::NOT_FOUND)?;
    let mut urls = BTreeMap::new();
    for n in names(&st) {
        // A simulator's frame is its own address.
        if !ui::media::name_ok(&n) {
            urls.insert(n.clone(), n);
            continue;
        }
        let Some(key) = ui::media::key(&claims.team_id, &run_id, st.media_head(), &n) else {
            continue;
        };
        let cfg = aws_sdk_s3::presigning::PresigningConfig::expires_in(
            std::time::Duration::from_secs(ui::media::SIGNED_SECS),
        )
        .map_err(|e| e.to_string())
        .map_err(broken("Failed to sign a UI proof address"))?;
        let mut get = state
            .s3
            .get_object()
            .bucket(&state.config.bucket_name)
            .key(key)
            .response_cache_control("private, max-age=3600");
        if n.ends_with(".zip") {
            get = get.response_content_disposition("attachment; filename=\"trace.zip\"");
        }
        let req = get
            .presigned(cfg)
            .await
            .map_err(|e| e.to_string())
            .map_err(broken("Failed to sign a UI proof address"))?;
        urls.insert(n, req.uri().to_string());
    }
    Ok(Json(serde_json::json!({ "head": st.head, "urls": urls })))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_panel_gives_media_by_name_never_an_address_and_every_gap() {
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
                        phone_full: "s0/head/../../x.png".into(),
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
            }]
            .into(),
            dropped: vec![
                "the phone frame of \"One total line\": an email address still showed after masking"
                    .into(),
            ],
            ..Default::default()
        };
        let v = view(&st);
        let a = &v.criteria[0].head.assertions[0];
        // An older proof's file on GitHub isn't shown any more.
        assert!(a.desktop.is_empty());
        assert_eq!(a.phone, "s0/head/a0-phone.png");
        assert!(a.phone_full.is_empty());
        assert_eq!(names(&st), vec!["s0/head/a0-phone.png".to_string()]);
        assert!(v.criteria[0].head.video.is_empty());
        assert_eq!(v.criteria[0].verdict, "head_only");
        assert!(v.unverified.iter().any(|g| g.what == "Hidden for privacy"));
        assert_eq!(v.conclusion, "neutral");
        // A simulator's frames are kept there, and are.
        let app = ui::State {
            head_side: ui::Side {
                how: ui::How::Simulator,
                ..Default::default()
            },
            ..st
        };
        let v = view(&app);
        let a = &v.criteria[0].head.assertions[0];
        assert_eq!(
            a.desktop,
            "https://github.com/acme/shop/blob/c/a.png?raw=true"
        );
        assert!(a.phone_full.is_empty() && v.criteria[0].head.video.is_empty());
        assert!(names(&app).contains(&a.desktop));
    }

    #[test]
    fn a_video_is_asked_for_once_on_an_open_pull_request() {
        use aws_sdk_dynamodb::types::AttributeValue::{N, S};
        let item = |status: &str, st: Option<ui::State>| {
            let mut i = super::super::run_search::Item::new();
            i.insert("status".into(), S(status.into()));
            i.insert("pr_number".into(), N("7".into()));
            if let Some(st) = st {
                i.insert(ui::FIELD.into(), S(st.to_json()));
            }
            i
        };
        let off = ui::State {
            head: "abc".into(),
            off: true,
            ..Default::default()
        };
        assert_eq!(no_video(&item("completed", None)), None);
        assert_eq!(no_video(&item("completed", Some(off.clone()))), None);
        assert!(no_video(&item("merged", None)).is_some());
        assert!(no_video(&Default::default())
            .unwrap()
            .contains("no pull request"));
        let used = ui::State {
            made: ui::MAX_PER_PR,
            ..off.clone()
        };
        assert!(no_video(&item("completed", Some(used.clone())))
            .unwrap()
            .contains("used all"));
        // One a merge waits for has more, and a held limit says itself.
        let required = ui::State {
            required: true,
            off: false,
            ..used
        };
        assert_eq!(no_video(&item("completed", Some(required.clone()))), None);
        let held = ui::State {
            limit: "the team has used its 10 UI proofs for today".into(),
            again_at: chrono::Utc::now().timestamp() + 600,
            ..required
        };
        assert!(no_video(&item("completed", Some(held)))
            .unwrap()
            .contains("10 UI proofs for today"));
        // Closed since, its run over, or too old to be followed: refused.
        let with = |k: &str, v: String| {
            let mut i = item("completed", None);
            i.insert(k.into(), S(v));
            i
        };
        let old = chrono::Utc::now() - chrono::Duration::days(ui::FOLLOW_DAYS + 1);
        for i in [
            with("pr_outcome", "closed".into()),
            with("pr_outcome", "merged".into()),
            with("updated_at", old.to_rfc3339()),
            item("failed", None),
        ] {
            assert!(no_video(&i).is_some());
        }
        // Off shows nothing; asked, the page says one is coming.
        let mut i = item("completed", Some(off));
        assert!(of_item(&i).is_none());
        i.insert(ui::ASK_FIELD.into(), S("{}".into()));
        let v = of_item(&i).unwrap();
        assert!(v.video_asked && v.waits_for.is_empty());
        // It waits for the head's checks, and which.
        let wait = ui::Wait {
            head: "abc".into(),
            waits: ui::Waits {
                red: vec!["test".into()],
                unfinished: vec!["deploy".into()],
            },
            ..Default::default()
        };
        i.insert(ui::WAIT_FIELD.into(), S(wait.to_json()));
        let v = of_item(&i).unwrap();
        assert_eq!(v.waits_for, "test to pass and deploy to finish");
        // Required and nothing made yet: the page says so without an ask.
        let mut first = item("completed", None);
        let said = ui::Wait {
            said: true,
            ..wait.clone()
        };
        first.insert(ui::WAIT_FIELD.into(), S(said.to_json()));
        let v = of_item(&first).unwrap();
        assert!(v.required && !v.video_asked && v.conclusion == "failure");
        assert_eq!(v.waits_for, "test to pass and deploy to finish");
        // Closed: nothing is coming any more.
        i.insert("pr_outcome".into(), S("closed".into()));
        assert!(of_item(&i).is_none());
    }

    #[test]
    fn a_look_at_the_page_is_given_apart_from_the_checks_with_its_media() {
        let film = |side: &str| ui::Leg {
            ran: true,
            video: format!("s0/{side}/video.mp4"),
            film_secs: 6.0,
            ..Default::default()
        };
        let mut st = ui::State {
            screen: true,
            alone: true,
            look: Some(ui::CriterionProof {
                page: "/cart".into(),
                head: film("head"),
                base: film("base"),
                ..Default::default()
            }),
            ..Default::default()
        };
        let v = view(&st);
        let look = v.look.unwrap();
        assert!(v.alone && v.criteria.is_empty() && look.page == "/cart");
        assert_eq!(look.head.video, "s0/head/video.mp4");
        assert_eq!(names(&st).len(), 2);
        // No video of it was kept: no look, and why is listed.
        ui::Proofs::default().only_kept(st.look.as_mut(), &|_| false);
        let v = view(&st);
        assert!(v.look.is_none() && v.unverified.iter().any(|g| g.what.contains("/cart")));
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
                }]
                .into(),
                ..Default::default()
            })
        };
        assert!(proof(true).criteria[0].base.skipped);
        assert!(!proof(false).criteria[0].base.skipped);
    }
}
