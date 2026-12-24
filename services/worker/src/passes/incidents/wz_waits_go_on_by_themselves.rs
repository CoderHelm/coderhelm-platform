//! wz. The second pass of the same sweep (`wx`) found texts that still
//! handed people work CoderHelm does, or promised what didn't happen. A run
//! stopped for a person said "Look at what stopped the run, put it right,
//! then press Retry", and a comment on its ticket was only kept as context:
//! the person answered and the run went on waiting. A merged-ticket stop
//! said "reply on the ticket" as if a reply started a run. A wrong-repo
//! note said "set the repo and re-run" without saying where, after a reason
//! cut mid-word. A tests-and-scope note quoted the coding model's own
//! instruction ("Put it back with `restore_file` (omit `from_ref`)"). A fix
//! round wrote that it had "no tool that edits the PR description, so
//! someone needs to paste in the replacement sections". An outside-change
//! report asked a person to add pull request labels CoderHelm adds itself,
//! and to "run the command yourself". The updater said "press Update
//! again" when AWS was busy, and the access check said to delete a failed
//! stack and press Update again.
//!
//! Guarantees: a run that waits on a person goes on by itself when what it
//! waits for arrives: a comment or reply on its ticket, access granted on
//! GitHub or a repository turned on, the usage limit raised
//! (`common::run_wake`). Its action names the one thing to do and where,
//! and says so. Notes a person reads never carry the model's instructions.
//! Every fix round can ask for the description to be rebuilt. Labels are
//! CoderHelm's. The updater waits out a busy stack or AWS throttling and
//! starts the update again itself; a failed stack in another account gets
//! one action for an AWS admin. `rendered::person_text` holds each text.

use common::handback::HumanOnly;
use common::rendered::person_text;
use common::run_recovery::{own_problem_line, person_action, Classified, Kind};

const RUN_RECOVERY: &str = include_str!("../../../../common/src/run_recovery.rs");
const RUN_FAIL: &str = include_str!("../../../../common/src/run_fail.rs");
const JIRA_WEBHOOK: &str = include_str!("../../../../gateway/src/routes/jira_webhook.rs");
const TICKET_COMMENTS: &str = include_str!("../../../../gateway/src/routes/ticket_comments.rs");
const GITHUB_WEBHOOK: &str = include_str!("../../../../gateway/src/routes/github_webhook.rs");
const API: &str = include_str!("../../../../gateway/src/routes/api.rs");
const IMPLEMENT: &str = include_str!("../implement.rs");
const RESUME: &str = include_str!("../resume.rs");
const PERMISSIONS: &str = include_str!("../../../../common/src/live/permissions.rs");
const UPDATER: &str = include_str!("../../../../../lambda/updater/handler.py");
const RECOVER: &str = include_str!("../recover.rs");
const PASSES_MOD: &str = include_str!("../mod.rs");
const CHANGE_WAIT: &str = include_str!("../change_wait.rs");
const POLICY: &str = include_str!("../../agent/policy.rs");
const MAIN: &str = include_str!("../../main.rs");
const AGENT_POLICY_ROUTES: &str = include_str!("../../../../gateway/src/routes/agent_policy.rs");
const ALERTS: &str = include_str!("../../../../gateway/src/routes/alerts.rs");

#[test]
fn a_wait_says_the_run_goes_on_by_itself() {
    for why in common::handback::HUMAN_ONLY {
        let a = person_action(*why);
        assert_eq!(person_text(&a), None, "{why:?}: {a}");
        assert!(!a.contains("then press Retry"), "{why:?}: {a}");
        match why {
            // A decision about the run itself, made where it is made.
            HumanOnly::Approval | HumanOnly::PersonAction => {}
            _ => assert!(a.contains("continues by itself"), "{why:?}: {a}"),
        }
    }
    let odd = Classified {
        kind: Kind::Unknown,
        repair: None,
        person: None,
        plain: "The frobnicator answered something nobody expected.".into(),
        signature: "s".into(),
    };
    // An error nobody classified is CoderHelm's own: never a person's step.
    let line = own_problem_line(&odd);
    assert!(!line.contains("put it right"), "{line}");
    assert!(
        line.contains("tries the run again after its next update"),
        "{line}"
    );
    for src in [RUN_RECOVERY, RUN_FAIL] {
        assert!(!src.contains("then press Retry\""));
        assert!(!src.contains("put it right, then"));
    }
}

#[test]
fn a_comment_on_a_waiting_run_resumes_it() {
    use crate::passes::jira_comment::{decide_waiting, Act, ActionKind};
    use common::ticket_state::Intent;
    // "Done, I granted the access", "use the second reading", a question
    // back: each resumes the run that waits for it.
    for intent in [
        None,
        Some(Intent::NewRequirement),
        Some(Intent::Other),
        Some(Intent::Question),
    ] {
        assert_eq!(decide_waiting(intent, true, ActionKind::Run), Act::Dispatch);
    }
    // Which runs a comment wakes: the gateway reads the run's wait.
    assert!(common::run_wake::wakes_run(
        "needs_input",
        HumanOnly::ProductDecision.code(),
        common::run_wake::Wake::Comment
    ));
    assert!(!common::run_wake::wakes_run(
        "needs_input",
        HumanOnly::UsageLimit.code(),
        common::run_wake::Wake::Comment
    ));
    // Jira: the comment is sent with the wait, and the run it starts takes
    // up the waiting run as Retry does.
    assert!(JIRA_WEBHOOK.contains("super::run_wake::comment_wakes(run_item)"));
    assert!(JIRA_WEBHOOK.contains("super::run_wake::resumed_from(run_item)"));
    assert!(JIRA_WEBHOOK.contains("resumes: Some(resumes),"));
    // GitHub: a plain comment on the issue of a waiting run, mention or not.
    assert!(TICKET_COMMENTS.contains(
        "return answer_waiting_run(state, payload, installation_id, team_id, &ticket_id).await;"
    ));
    // Access granted and the limit raised wake the runs that waited.
    assert!(GITHUB_WEBHOOK.contains("super::run_wake::access_granted(event_type, payload)"));
    assert!(API.contains("common::run_wake::Wake::Access,"));
    assert!(API.contains("wake_after_limit(&state, &claims.team_id).await;"));
}

#[test]
fn a_merged_ticket_promises_only_what_a_reply_does() {
    use common::messages::TicketSource;
    for s in [TicketSource::Jira, TicketSource::Github] {
        let a = common::merged_ticket::wait_action(&s);
        assert!(a.contains("the run continues by itself"), "{a}");
        assert_eq!(person_text(a), None, "{a}");
    }
}

#[test]
fn the_wrong_repo_note_names_the_place_and_cuts_at_a_word() {
    let why = "it holds the storefront's Next.js components for the bookstore's search page and \
               the shared product card with its price, cover image and stock badge, which the \
               ticket names, while the api repository only serves the search results as JSON \
               through the catalog endpoint and its pagination helpers, and the docs repository \
               only describes the search page for the bookstore's editors";
    let n = crate::passes::repo_pick::no_changes_repo_note("acme/bookstore-web", why);
    assert_eq!(person_text(&n), None, "{n}");
    assert!(n.contains("`Repo: owner/name`"), "{n}");
    assert!(n.contains("by itself"), "{n}");
    assert!(!n.contains("set the repo and re-run"), "{n}");
    let quoted = n.split("Why that repo: ").nth(1).unwrap();
    let quoted = quoted.split(" If the work").next().unwrap();
    assert!(quoted.ends_with('…'), "{quoted}");
    let kept = quoted.trim_end_matches('…');
    assert!(
        why[kept.len()..].starts_with(' '),
        "cut inside a word: {quoted}"
    );
}

#[test]
fn a_fix_note_says_what_is_wrong_never_the_models_instruction() {
    let blocking = vec![
        "`package.json` was changed and is no task of the plan. Put it back with `restore_file` \
         (omit `from_ref`), or, when the change truly needs it, say why in your Evidence on a \
         line `Outside the plan: package.json: <why>`."
            .to_string(),
        "`src/search/card.tsx` is only reformatted: the fix changes nothing in it. Put it back \
         with `restore_file` (omit `from_ref`)."
            .to_string(),
    ];
    let note = crate::passes::habits_check::fixing_note(&blocking);
    assert_eq!(
        note,
        "Tests and scope check found 2 items; CoderHelm is fixing them now. `package.json` was \
         changed and is no task of the plan. `src/search/card.tsx` is only reformatted: the fix \
         changes nothing in it."
    );
    assert_eq!(person_text(&note), None, "{note}");
    // The model still gets its instructions.
    let fb = crate::passes::habits_check::fix_feedback(&blocking);
    assert!(fb.contains("restore_file"));
    // The old note is caught.
    assert!(person_text(&format!("fixing: {}", blocking[0])).is_some());
}

#[test]
fn every_fix_round_can_have_the_description_rebuilt() {
    // The fix round has the description tool, with the writer's guard.
    assert!(IMPLEMENT.contains("tools.push(super::feedback::update_description_tool());"));
    assert!(IMPLEMENT.contains("super::feedback::DescriptionRequests::for_round(false, false)"));
    assert!(RESUME.contains("let rebuild_description = handed_off || r.description_rebuild;"));
    assert!(common::description_handoff::ROUND_NOTE.contains("update_pr_description"));
    assert!(!common::description_handoff::ROUND_NOTE.contains("You have no tool"));
    // The live sentence is caught and the description rebuilt.
    let live = "I've corrected the docs. I have no tool that edits the PR description, so \
                someone needs to paste in the replacement sections below.";
    let (round_summary, handed_off) = crate::passes::description::round_account(live);
    assert!(handed_off);
    assert!(!round_summary.contains("paste"));
    assert!(person_text(live).is_some());
}

#[test]
fn labels_are_coderhelms_and_one_way_is_named() {
    use common::pr_steps::{State, Step};
    let labels = Step {
        what: "Add PR labels e2e:checkout and CI:E2E, sending the existing labels too, so the \
               preview deploy runs the checkout spec"
            .into(),
        how: String::new(),
        when: Default::default(),
        owner: "a repository admin".into(),
        state: State::Person {
            why: "labels".into(),
            unblock: String::new(),
        },
    };
    assert!(!labels.needs_person(), "{}", labels.line());
    let start = Step {
        what: "Start the staging deploy workflow".into(),
        how: "gh workflow run deploy-staging.yml".into(),
        when: Default::default(),
        owner: "a repository admin".into(),
        state: State::Person {
            why: "the GitHub app may not start workflows".into(),
            unblock: "give the app \"Actions: write\" (GitHub, Settings, Installed GitHub Apps, \
                      CoderHelm, Permissions), or run the command yourself"
                .into(),
        },
    };
    let line = start.line();
    assert!(!line.contains("yourself"), "{line}");
    assert!(line.contains("Actions: write"), "{line}");
}

#[test]
fn the_updater_waits_out_aws_and_names_one_admin_action() {
    assert!(!UPDATER.contains("press Update again once it has finished"));
    assert!(UPDATER.contains("raise AwsBusy(stack_busy_why(st))"));
    assert!(!PERMISSIONS.contains("delete the failed stack, then press Update again"));
    let fix = common::live::permissions::stack_failed_fix(
        "ROLLBACK_COMPLETE",
        "CoderHelmLogReaderUpdate",
        "111122223333",
        "us-east-1",
    );
    assert!(fix.starts_with("An AWS admin in account 111122223333"));
    assert_eq!(person_text(&fix), None);
    // The API's own example no longer hands the ready mark to a person.
    assert!(!API.contains("Mark it ready once"));
}

/// The month resets the usage limit: the 15-minute sweep reads each waiting
/// team's limit and starts its waiting runs once it allows runs.
#[test]
fn a_limit_wait_wakes_when_the_limit_allows_runs_again() {
    assert!(RECOVER.contains("report.woken = super::run_wake::wake_limit_waits(state).await;"));
    let src = include_str!("../run_wake.rs");
    assert!(src.contains("super::check_budget_exceeded(state, &team).await.is_some()"));
}

/// A change that closed: reopened, the run waits for it again; merged, it
/// goes on; a changed ticket starts a new run. Never "press Retry".
#[test]
fn a_reopened_change_takes_its_run_back() {
    assert!(!CHANGE_WAIT.contains("then press Retry"));
    assert!(CHANGE_WAIT.contains("action: cw::closed_action(&dep),"));
    assert!(CHANGE_WAIT.contains("out.resumed += check_closed(state, team, repo, pr).await;"));
    assert_eq!(
        common::change_wait::after_close(Some(("open", false))),
        Some(common::change_wait::AfterClose::Reopened)
    );
}

/// An answer to the approval resumes the same run with the work it kept.
#[test]
fn an_answered_approval_resumes_the_run_that_waited() {
    assert!(!POLICY.contains("then press Retry"));
    assert!(POLICY.contains("common::run_wake::APPROVAL_ACTION"));
    assert!(MAIN.contains("agent::policy::keep_for_answer(&state, team, run_id, &raw).await;"));
    assert_eq!(
        AGENT_POLICY_ROUTES
            .matches("super::run_wake::approval_answered(")
            .count(),
        2,
        "both ways of answering (the dashboard and the signed link)"
    );
    let again = crate::agent::policy::resume_as_same_run(
        &serde_json::json!({"type": "ticket", "ticket_id": "WEB-7"}),
        "01RUN",
    );
    assert_eq!(again["continuation_run_id"], "01RUN");
    assert_eq!(person_text(common::run_wake::APPROVAL_ACTION), None);
}

/// An alert run has no thread: firing again resumes it, clearing closes
/// it, and its wait says what to do first.
#[test]
fn an_alert_run_resumes_or_closes_with_its_alert() {
    assert!(ALERTS.contains("super::run_wake::alert_delivery(state, &route.team_id, &tid, false)"));
    assert!(ALERTS
        .contains("super::run_wake::alert_delivery(state, &route.team_id, &ticket_id(fp), true)"));
    assert!(PASSES_MOD.contains("common::run_wake::without_ticket(&msg.source, &wait.action)"));
    assert!(PASSES_MOD.contains("alert: matches!(msg.source, TicketSource::Alert),"));
    assert!(RECOVER.contains("alert: matches!(msg.source, crate::models::TicketSource::Alert),"));
    let a = common::run_wake::for_alert(&person_action(HumanOnly::Unrepaired));
    assert!(
        a.contains("Once that is done, press Retry on the run page"),
        "{a}"
    );
    assert!(!a.contains("comment"), "{a}");
    assert_eq!(person_text(&a), None, "{a}");
}
