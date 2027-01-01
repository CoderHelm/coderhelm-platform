//! The local runs API's OpenAPI document: the dashboard's contract for the
//! local runs screens and the runner's routes. It is its own document,
//! `docs/api/local-runs.openapi.json`, not part of the public API
//! (`docs/api/openapi.json` lists only what API keys may call). Examples
//! are invented.
//!
//! To write it again after changing a local runs handler or type:
//!
//! ```sh
//! UPDATE_OPENAPI=1 cargo test -p gateway local_runs_openapi
//! ```

use utoipa::OpenApi;

#[derive(OpenApi)]
#[openapi(
    info(
        title = "CoderHelm local runs API",
        version = "1.0.0",
        description = "Tickets that run on their assignee's own machine. The dashboard's routes \
(`/api/local-runs/*`, `/api/runs/{run_id}/local*`) take a signed-in session; the runner's \
(`/api/runner/*`) take the machine's own token (enrolment and refresh take the device code or \
refresh token). Saves that carry a `version` take it back in `If-Match`. Errors are `{code, message}`."
    ),
    paths(
        super::runner::enrol_start,
        super::runner::enrol_token,
        super::runner::refresh,
        super::runner::poll,
        super::runner::claim,
        super::runner::events,
        super::runner::upload,
        super::evidence::evidence,
        super::runner::finish,
        super::goes_on::sent,
        super::plan_on::plan,
        super::handed::runner_takeover,
        super::handed::runner_whose,
        super::move_run::runner_move,
        super::handed::handed,
        super::steer::team_runs,
        super::steer::now,
        super::steer::say,
        super::steer::cancel,
        super::steer::retry,
        super::steer::answer,
        super::steer::start,
        super::tickets::list,
        super::tickets::start,
        super::steer::conversation,
        super::steer::taken,
        super::runner::signout,
        super::runner::report,
        super::asks::ask,
        super::asks::ask_status,
        super::asks::machine_asks,
        super::asks::machine_answer,
        super::asks::run_asks,
        super::asks::my_asks,
        super::asks::run_answer,
        super::runner::save_project,
        super::runner::settings,
        super::dash::me,
        super::dash::save_settings,
        super::dash::consent,
        super::dash::answer_consent,
        super::dash::machines,
        super::dash::pause_machine,
        super::dash::look_at_machine,
        super::dash::remove_machine,
        super::dash::policy,
        super::dash::save_policy,
        super::dash::work_routes_get,
        super::dash::work_routes_save,
        super::dash::run_on,
        super::dash::kill,
        super::dash::run_local,
        super::dash::run_where,
        super::plan_on::run_plan_on,
        super::follow::run_follow_up,
        super::dash::run_held,
        super::dash::run_start,
        super::dash::run_rating,
        super::dash::foryou,
        super::dash::learning,
        super::dash::notifications,
        super::dash::save_notifications,
        super::dash::notify_health,
        super::dash::notify_test,
        super::dash::notify_test_status,
        super::dash::notify_open_settings,
        super::dash::inbox,
        super::dash::inbox_read,
        super::dash::push_key,
        super::dash::push_subscribe,
        super::dash::push_forget,
        super::dash::send_link,
        super::dash::ask_admin,
        super::session::review_brief,
        super::session::ci_repro,
        super::session::send_evidence,
        super::session::review_note,
        super::session::takeover,
        super::handed::give_back,
        super::open_here::open,
    ),
    components(schemas(
        runner_api::ErrorBody,
        runner_api::ErrorCode,
        runner_api::Report,
        runner_api::project::ProjectSave,
        runner_api::choices::ChoicesPatch,
        runner_api::choices::Choices,
        runner_api::choices::RunnerSettings,
        runner_api::team_work::WorkRoutes,
        runner_api::machines::TeamRun,
        runner_api::team_work::WorkRoutesSave,
        runner_api::team_work::RowView,
        runner_api::team_work::MachineChoice,
        runner_api::team_work::RunOn,
        runner_api::team_work::RunOnOption,
        runner_api::team_work::KindRoute,
        runner_api::team_work::WorkKind,
        runner_api::team_work::Place,
        runner_api::project::RepoProject,
        runner_api::project::ProjectInventory,
        runner_api::project::ProjectFound,
        runner_api::project::ProjectUsed,
        super::dash::PauseBody,
        super::dash::HeldBody,
        super::dash::RatingBody,
        super::dash::Sent,
        super::session::SessionEvidencePost,
        super::session::SessionEvidence,
        super::session::RunResult,
        super::session::ReviewNoteBody,
    )),
    tags(
        (name = "Local runs", description = "The dashboard's local runs screens: a person's machines and settings, the team's policy, a run's local side."),
        (name = "Runner", description = "What the CoderHelm runner on a person's machine calls, with its own token."),
    ),
)]
pub struct LocalRunsApiDoc;

/// The document as committed: pretty JSON with a final newline.
pub fn document_json() -> String {
    let mut s = serde_json::to_string_pretty(&LocalRunsApiDoc::openapi())
        .expect("the local runs OpenAPI document serializes");
    s.push('\n');
    s
}

#[cfg(test)]
mod tests {
    use super::*;

    fn committed_path() -> std::path::PathBuf {
        std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../docs/api/local-runs.openapi.json")
    }

    /// Fails when the committed document is not what the code generates.
    #[test]
    fn local_runs_openapi_committed_document_matches_the_code() {
        let generated = document_json();
        let path = committed_path();
        if std::env::var("UPDATE_OPENAPI").is_ok_and(|v| v == "1") {
            std::fs::write(&path, &generated).unwrap();
            return;
        }
        let committed = std::fs::read_to_string(&path).unwrap_or_default();
        assert!(
            committed == generated,
            "docs/api/local-runs.openapi.json is out of date. Run \
             `UPDATE_OPENAPI=1 cargo test -p gateway local_runs_openapi` in services/ and commit it."
        );
    }

    /// Every local runs route is documented, and nothing else; the public
    /// document never lists them.
    #[test]
    fn local_runs_openapi_documents_exactly_the_routes() {
        let doc: serde_json::Value = serde_json::from_str(&document_json()).unwrap();
        let mut documented = std::collections::BTreeSet::new();
        for (path, item) in doc["paths"].as_object().unwrap() {
            for m in ["get", "post", "put", "delete"] {
                if item.get(m).is_some() {
                    documented.insert((m.to_ascii_uppercase(), path.clone()));
                }
            }
        }
        let routes: std::collections::BTreeSet<(String, String)> = super::super::ROUTES
            .iter()
            .map(|(m, p, _)| {
                let p = p
                    .split('/')
                    .map(|seg| match seg.strip_prefix(':') {
                        Some(n) => format!("{{{n}}}"),
                        None => seg.to_string(),
                    })
                    .collect::<Vec<_>>()
                    .join("/");
                (m.to_string(), format!("/api{p}"))
            })
            .collect();
        assert_eq!(documented, routes);
        let public = crate::openapi::document_json();
        assert!(!public.contains("/api/local-runs/"));
        assert!(!public.contains("/api/runner/"));
        assert!(!public.contains("/local/where"));
    }
}
