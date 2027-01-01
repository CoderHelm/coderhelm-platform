//! A person's message to a run, through the real handler against the AWS
//! stand-in (`crate::fake_aws`): a working run's cloud worker reads it at
//! its next turn and its reply is kept; a finished run with an open pull
//! request starts a feedback round on it; a run that ended with nothing
//! open starts its ticket again with the message as direction; a viewer is
//! refused; every message is a line in the audit log (never its words).
//! Invented data only.

use std::sync::Arc;
use std::time::Duration;

use aws_sdk_dynamodb::types::AttributeValue;
use axum::http::StatusCode;
use common::steer::{self, Source};
use serde_json::{json, Value};

use crate::auth::jwt::{self, SignInProof};
use crate::fake_aws::{self, Fake};
use crate::middleware::auth::SESSION_TTL_SECS;
use crate::models::Claims;
use crate::AppState;

const TEAM: &str = "TEAM#larkspur";
const RUN: &str = "01JSTEERRUN0000000000000AA";
const SAID: &str = "Don't touch the migration; use the existing parse_postcode helper.";

struct World {
    f: Fake,
    state: Arc<AppState>,
}

impl World {
    async fn with_run(fields: &[(&str, Value)]) -> World {
        let f = fake_aws::start().await;
        let state = fake_aws::state_all_tables(&f.url);
        let mut row: Vec<(&str, Value)> = vec![
            ("team_id", json!(TEAM)),
            ("run_id", json!(RUN)),
            ("ticket_id", json!("GH-77")),
            ("ticket_source", json!("github")),
            ("title", json!("Keep the postcode on the address form")),
            ("repo", json!("larkspur/checkout")),
            ("installation_id", json!(4242)),
            ("issue_number", json!(77)),
            ("current_pass", json!("implement")),
        ];
        row.extend(fields.iter().cloned());
        f.store.put("runs", &row);
        World { f, state }
    }

    fn claims_as(&self, role: &str) -> Claims {
        let t = jwt::create_session_token(
            "USER#priya",
            TEAM,
            "priya-raman@larkspur.example",
            role,
            Some("priya-raman"),
            &SignInProof::new(false, "password"),
            &self.state.secrets.jwt_secret,
            SESSION_TTL_SECS,
        )
        .unwrap();
        jwt::validate_token(&t, &self.state.secrets.jwt_secret).unwrap()
    }

    async fn say(&self, role: &str, text: &str) -> Result<super::run_messages::Said, StatusCode> {
        super::run_messages::say_once(
            &self.state,
            &self.claims_as(role),
            RUN,
            text,
            Source::Page,
            "",
        )
        .await
        .map_err(|(c, _)| c)
    }

    async fn messages(&self, run: &str) -> Vec<steer::Message> {
        steer::read(
            &self.state.dynamo,
            &self.state.config.runs_table_name,
            TEAM,
            run,
        )
        .await
        .unwrap()
        .unwrap_or_default()
    }

    async fn field(&self, run: &str, k: &str) -> String {
        self.state
            .dynamo
            .get_item()
            .table_name(&self.state.config.runs_table_name)
            .key("team_id", AttributeValue::S(TEAM.to_string()))
            .key("run_id", AttributeValue::S(run.to_string()))
            .send()
            .await
            .unwrap()
            .item()
            .and_then(|i| i.get(k))
            .and_then(|v| v.as_s().ok())
            .cloned()
            .unwrap_or_default()
    }

    fn audit(&self) -> Vec<Value> {
        self.f
            .store
            .items("settings", TEAM)
            .into_iter()
            .filter(|i| i["action"] == super::run_messages::AUDIT_ACTION)
            .collect()
    }

    fn sent(&self) -> Vec<common::messages::WorkerMessage> {
        self.f
            .store
            .sent()
            .iter()
            .map(|s| serde_json::from_str(s).unwrap())
            .collect()
    }
}

#[tokio::test]
async fn a_working_runs_cloud_worker_reads_the_message_at_its_next_turn_and_its_reply_is_kept() {
    let w = World::with_run(&[("status", json!("running"))]).await;
    let said = w.say("member", SAID).await.unwrap();
    assert_eq!(said.route, "live");
    assert!(said.said.contains("next step"));
    assert!(w.sent().is_empty(), "a working run starts nothing new");
    let msgs = w.messages(RUN).await;
    assert_eq!(msgs.len(), 1);
    assert!(msgs[0].waiting());
    assert_eq!(msgs[0].by_name, "priya-raman");

    // The worker's tool loop, as `run_ceiling::worked` scopes it.
    let watch = Arc::new(steer::Watch::every(
        Arc::new(steer::RunInbox {
            dynamo: w.state.dynamo.clone(),
            table: w.state.config.runs_table_name.clone(),
            team: TEAM.to_string(),
        }),
        Duration::ZERO,
    ));
    let allowance = Arc::new(common::usage::RunAllowance::new(10.0).for_run(RUN));
    let said_of = || async {
        let c = super::run_messages::conversation(&w.state, TEAM, RUN, None);
        c.await.unwrap().messages.remove(0)
    };
    let note = common::usage::with_run_allowance(allowance, async {
        steer::with_watch(watch, async {
            let mut given = steer::Given::default();
            let note = given.check().await;
            // In front of its agent, which hasn't answered yet.
            assert!(!said_of().await.was_read());
            assert!(given.check().await.is_none(), "read once");
            let words = "I'll leave the migration alone and use parse_postcode. Next, the form.";
            given.replied(words, true).await;
            note
        })
        .await
    })
    .await
    .expect("the message reaches the loop");
    assert!(note.contains(SAID));
    assert!(note.contains("do not lift"));

    let m = &w.messages(RUN).await[0];
    assert_eq!(m.picked_by, "cloud");
    assert!(!m.picked_at.is_empty() && !m.read_at.is_empty());
    assert_eq!(
        m.reply,
        "I'll leave the migration alone and use parse_postcode."
    );

    // The conversation is on the run's Activity, in order.
    let item = w
        .state
        .dynamo
        .get_item()
        .table_name(&w.state.config.runs_table_name)
        .key("team_id", AttributeValue::S(TEAM.into()))
        .key("run_id", AttributeValue::S(RUN.into()))
        .send()
        .await
        .unwrap()
        .item
        .unwrap();
    let trigger = super::run_trigger::trigger(&item, &Default::default());
    let kinds: Vec<&str> = super::run_activity::from_run(&item, &trigger, RUN)
        .iter()
        .map(|e| e.kind)
        .filter(|k| matches!(*k, "said" | "heard" | "replied"))
        .collect();
    assert_eq!(kinds, vec!["said", "heard", "replied"]);

    // And in the conversation the CLI and the MCP read.
    let c = super::run_messages::conversation(&w.state, TEAM, RUN, None)
        .await
        .unwrap();
    assert!(c.working);
    assert_eq!(c.messages[0].reply, m.reply);
}

/// The run's last loop took the message and its call failed: the message
/// waits on the run again, and what an agent read stays read.
#[tokio::test]
async fn a_message_the_last_loop_took_and_never_read_waits_again() {
    let w = World::with_run(&[("status", json!("running"))]).await;
    let looks = |words: &'static str| {
        let watch = Arc::new(steer::Watch::every(
            Arc::new(steer::RunInbox {
                dynamo: w.state.dynamo.clone(),
                table: w.state.config.runs_table_name.clone(),
                team: TEAM.to_string(),
            }),
            Duration::ZERO,
        ));
        let allowance = Arc::new(common::usage::RunAllowance::new(10.0).for_run(RUN));
        common::usage::with_run_allowance(
            allowance,
            steer::with_watch(watch, async move {
                let mut given = steer::Given::default();
                let note = given.check().await;
                given.replied(words, false).await;
                note.is_some()
            }),
        )
    };
    w.say("member", SAID).await.unwrap();
    // No turn came after it.
    assert!(looks("").await);
    let m = &w.messages(RUN).await[0];
    assert!(m.waiting() && m.picked_by.is_empty(), "{m:?}");
    // The next work of the run gets it, and reads it.
    assert!(looks("I'll use the helper.").await);
    let m = &w.messages(RUN).await[0];
    assert_eq!(m.picked_by, "cloud");
    assert!(m.was_read() && !m.picked_at.is_empty(), "{m:?}");
    // One that was read isn't given back.
    let table = &w.state.config.runs_table_name;
    let ids = [m.id.clone()];
    steer::give_back(&w.state.dynamo, table, TEAM, RUN, &ids).await;
    assert!(!w.messages(RUN).await[0].waiting());
}

/// The message is on the run, its round isn't known to have begun, and the
/// run works: the sender hears that, keeps its key, and nothing starts.
#[tokio::test]
async fn a_message_that_never_began_isnt_called_had_while_the_run_works() {
    for route in [steer::Route::FixRound, steer::Route::Retry] {
        let w = World::with_run(&[
            ("status", json!("running")),
            ("pr_number", json!(318)),
            ("updated_at", json!(chrono::Utc::now().to_rfc3339())),
        ])
        .await;
        let c = w.claims_as("member");
        let mut m = steer::Message::new(&c.sub, "", Source::Cli, SAID, route);
        m.key = "k1".into();
        let table = &w.state.config.runs_table_name;
        let kept = steer::append(&w.state.dynamo, table, TEAM, RUN, &m).await;
        kept.unwrap_or_else(|_| panic!("not kept"));
        let again = super::run_messages::say_once(&w.state, &c, RUN, SAID, Source::Cli, "k1");
        let refused = again.await.err().map(|(s, _)| s);
        assert_eq!(refused, Some(StatusCode::SERVICE_UNAVAILABLE));
        let all = w.messages(RUN).await;
        assert_eq!((all.len(), all[0].route.as_str()), (1, route.as_str()));
        assert!(all[0].unstarted() && w.sent().is_empty());
    }
}

/// Nobody's run is put back while a person has it.
#[tokio::test]
async fn a_run_a_person_took_meanwhile_isnt_put_back() {
    let at = "2026-12-27T15:00:00Z";
    for (local, status) in [("taken_over", "running"), ("", "failed")] {
        let w = World::with_run(&[
            ("status", json!("running")),
            ("updated_at", json!(at)),
            ("local_state", json!(local)),
        ])
        .await;
        let was = [("status", "failed"), ("current_pass", "implement")];
        let was = was.map(|(k, v)| (k.to_string(), AttributeValue::S(v.into())));
        super::run_messages::put_back(&w.state, TEAM, RUN, &was.into(), at).await;
        assert_eq!(w.field(RUN, "status").await, status, "{local}");
    }
}

/// A program that heard nothing sends it again with the same key.
#[tokio::test]
async fn a_message_sent_again_is_kept_once_and_starts_one_round() {
    use super::run_messages::say_once;
    let w = World::with_run(&[
        ("status", json!("completed")),
        ("pr_number", json!(318)),
        ("repo", json!("larkspur/checkout")),
        ("installation_id", json!(7)),
    ])
    .await;
    let c = w.claims_as("member");
    let say = |text: &'static str, key: &'static str| {
        let (w, c) = (&w, &c);
        async move {
            say_once(&w.state, c, RUN, text, Source::Cli, key)
                .await
                .unwrap_or_else(|(s, v)| panic!("{s} {}", v.0))
        }
    };
    let first = say(SAID, "k1").await;
    let again = say(SAID, "k1").await;
    assert_eq!(first.message.id, again.message.id);
    assert!(again.said.contains("already"), "{}", again.said);
    assert!(first.message.key.is_empty() && again.message.key.is_empty());
    assert_eq!((w.messages(RUN).await.len(), w.sent().len()), (1, 1));
    // The same words with another key, or without one, are a new message.
    say(SAID, "k2").await;
    say(SAID, "").await;
    say(SAID, "").await;
    say("Something else", "k1").await;
    assert_eq!(w.messages(RUN).await.len(), 5);
}

/// The run has it, but its round never started: sent again, it starts, with
/// the message that is there.
#[tokio::test]
async fn a_message_kept_without_its_round_starts_it_when_sent_again() {
    let w = World::with_run(&[
        ("status", json!("completed")),
        ("pr_number", json!(318)),
        ("repo", json!("larkspur/checkout")),
        ("installation_id", json!(7)),
    ])
    .await;
    let c = w.claims_as("member");
    let mut m = steer::Message::new(&c.sub, "", Source::Cli, SAID, steer::Route::FixRound);
    m.key = "k1".into();
    let table = &w.state.config.runs_table_name;
    let kept = steer::append(&w.state.dynamo, table, TEAM, RUN, &m).await;
    kept.unwrap_or_else(|_| panic!("not kept"));
    let said = super::run_messages::say_once(&w.state, &c, RUN, SAID, Source::Cli, "k1").await;
    let said = said.unwrap_or_else(|(s, v)| panic!("{s} {}", v.0));
    assert_eq!(said.message.id, m.id);
    assert!(said.said.contains("starts a round"), "{}", said.said);
    assert_eq!((w.messages(RUN).await.len(), w.sent().len()), (1, 1));
}

/// The run ended before its agent took the message: sent again, it starts
/// one round, and once more nothing.
#[tokio::test]
async fn a_message_nobody_took_before_the_run_ended_starts_one_round_when_sent_again() {
    for (pr, route) in [(318, "fix_round"), (0, "retry")] {
        let w = World::with_run(&[
            ("status", json!("failed")),
            ("pr_number", json!(pr)),
            ("installation_id", json!(7)),
        ])
        .await;
        let c = w.claims_as("member");
        let mut m = steer::Message::new(&c.sub, "", Source::Cli, SAID, steer::Route::Live);
        m.key = "k1".into();
        let table = &w.state.config.runs_table_name;
        let kept = steer::append(&w.state.dynamo, table, TEAM, RUN, &m).await;
        kept.unwrap_or_else(|_| panic!("not kept"));
        for n in 0..3 {
            let said =
                super::run_messages::say_once(&w.state, &c, RUN, SAID, Source::Cli, "k1").await;
            let said = said.unwrap_or_else(|(s, v)| panic!("{s} {}", v.0));
            assert_eq!((&said.message.id, said.route.as_str()), (&m.id, route));
            assert_eq!(said.said.contains("already"), n > 0, "{}", said.said);
            assert_eq!((w.messages(RUN).await.len(), w.sent().len()), (1, 1));
        }
        assert_eq!(w.messages(RUN).await[0].route, route);
    }
}

/// A round the queue refused leaves the run as it was, so that the next try
/// starts it.
#[tokio::test]
async fn a_round_that_was_not_queued_leaves_the_run_as_it_was() {
    let w = World::with_run(&[
        ("status", json!("failed")),
        ("pr_number", json!(318)),
        ("installation_id", json!(7)),
        ("error_message", json!("The build broke.")),
    ])
    .await;
    let c = w.claims_as("member");
    let say = || super::run_messages::say_once(&w.state, &c, RUN, SAID, Source::Cli, "k1");
    w.f.store.fail_sends();
    let refused = say().await.err().map(|(s, _)| s);
    assert_eq!(refused, Some(StatusCode::INTERNAL_SERVER_ERROR));
    assert_eq!(w.field(RUN, "status").await, "failed");
    assert_eq!(w.field(RUN, "current_pass").await, "implement");
    assert_eq!(w.field(RUN, "error_message").await, "The build broke.");
    let listed = w.field(RUN, "status_run_id").await;
    let as_it_was = common::run_ending::restored_sri("failed", RUN);
    assert_eq!(Ok(&listed), as_it_was.as_s());
    w.f.store.works_again();
    let said = say().await.unwrap_or_else(|(s, v)| panic!("{s} {}", v.0));
    assert!(said.said.contains("starts a round"), "{}", said.said);
    assert_eq!((w.messages(RUN).await.len(), w.sent().len()), (1, 1));
}

#[tokio::test]
async fn a_finished_run_with_its_pull_request_open_starts_a_round_on_it() {
    let w = World::with_run(&[
        ("status", json!("completed")),
        ("pr_number", json!(318)),
        (
            "pr_url",
            json!("https://github.com/larkspur/checkout/pull/318"),
        ),
    ])
    .await;
    let said = w.say("member", SAID).await.unwrap();
    assert_eq!(said.route, "fix_round");
    assert_eq!(said.run_id, RUN, "the same run");
    let sent = w.sent();
    assert_eq!(sent.len(), 1, "{sent:?}");
    match &sent[0] {
        common::messages::WorkerMessage::Feedback(m) => {
            assert_eq!(m.run_id, RUN);
            assert_eq!(m.pr_number, 318);
            assert_eq!(
                (m.repo_owner.as_str(), m.repo_name.as_str()),
                ("larkspur", "checkout")
            );
            assert!(m.review_body.contains(SAID), "{}", m.review_body);
            let kept = &w.messages(RUN).await[0];
            assert_eq!(
                m.asked,
                std::slice::from_ref(&kept.id),
                "the round says when it is done"
            );
        }
        other => panic!("not a feedback round: {other:?}"),
    }
    assert_eq!(w.field(RUN, "status").await, "running");
    let m = &w.messages(RUN).await[0];
    assert_eq!(
        m.picked_by, "fix_round",
        "the round carries it, so no loop reads it again"
    );
}

#[tokio::test]
async fn a_run_that_ended_with_nothing_open_goes_on_in_a_new_run_with_the_message() {
    let w = World::with_run(&[
        ("status", json!("failed")),
        ("current_pass", json!("implement")),
        ("error_message", json!("The build broke on a type error.")),
    ])
    .await;
    let said = w.say("member", SAID).await.unwrap();
    assert_eq!(said.route, "retry");
    assert!(!said.followup_run_id.is_empty());
    let sent = w.sent();
    assert_eq!(sent.len(), 1);
    let ticket = match &sent[0] {
        common::messages::WorkerMessage::Ticket(t) => t.clone(),
        other => panic!("not a ticket: {other:?}"),
    };
    assert_eq!(
        ticket.new_run_id.as_deref(),
        Some(said.followup_run_id.as_str())
    );
    assert!(ticket
        .person_direction
        .as_deref()
        .unwrap_or("")
        .ends_with(SAID));
    assert_eq!(w.field(RUN, "status").await, "retried");
    assert_eq!(w.field(RUN, "continued_run_id").await, said.followup_run_id);
    let m = &w.messages(RUN).await[0];
    assert_eq!(
        (m.picked_by.as_str(), m.followup_run.as_str()),
        ("retry", said.followup_run_id.as_str())
    );

    assert_eq!(ticket.resume_from.as_deref(), Some(RUN), "its plan goes on");

    // A second message to the old run goes on to the run that continued it.
    // Straight into the stand-in: the run the worker would start.
    w.f.store.put(
        "runs",
        &[
            ("team_id", json!(TEAM)),
            ("run_id", json!(said.followup_run_id)),
            ("status", json!("running")),
            ("ticket_id", json!("GH-77")),
        ],
    );
    let was = (
        w.field(RUN, "status").await,
        w.field(RUN, "continued_run_id").await,
    );
    let again = w.say("member", "Also keep the old label").await.unwrap();
    assert_eq!(
        again.run_id, said.followup_run_id,
        "old run {was:?}, route {}",
        again.route
    );
    assert_eq!(again.route, "live");
    assert_eq!(w.messages(&said.followup_run_id).await.len(), 1);
    assert_eq!(w.sent().len(), 1, "nothing more queued");
}

/// The plan it wrote is final: a message about it is for a new plan, whose
/// planner reads the message.
#[tokio::test]
async fn a_message_to_a_run_whose_plan_waits_for_a_yes_makes_a_new_plan() {
    let asked = json!({"questions": [{"id": "plan",
        "question": common::foryou::PLAN_QUESTION}]});
    let w = World::with_run(&[
        ("status", json!("needs_input")),
        ("questions", json!(asked.to_string())),
    ])
    .await;
    let said = w.say("member", SAID).await.unwrap();
    assert_eq!(said.route, "retry");
    assert!(said.said.contains("plans again"), "{}", said.said);
    let sent = w.sent();
    let [common::messages::WorkerMessage::Ticket(ticket)] = &sent[..] else {
        panic!("not a ticket: {sent:?}")
    };
    assert_eq!(ticket.resume_from, None, "the same plan again");
    let read = common::run_questions::answers_note(&ticket.answers);
    assert!(read.contains(SAID), "{read}");
    assert!(!common::foryou::plan_approved(&ticket.answers));
    assert_eq!(w.field(RUN, "status").await, "retried");
}

/// So does one to a run that stopped before it had a plan.
#[tokio::test]
async fn a_message_to_a_run_that_stopped_while_planning_reaches_the_planner() {
    let w = World::with_run(&[("status", json!("failed")), ("current_pass", json!("plan"))]).await;
    w.say("member", SAID).await.unwrap();
    let sent = w.sent();
    let [common::messages::WorkerMessage::Ticket(ticket)] = &sent[..] else {
        panic!("not a ticket: {sent:?}")
    };
    assert_eq!(ticket.resume_from, None);
    let read = common::run_questions::answers_note(&ticket.answers);
    assert!(read.contains(SAID), "{read}");
}

#[tokio::test]
async fn a_viewer_is_refused_and_nothing_is_kept_or_logged() {
    let w = World::with_run(&[("status", json!("running"))]).await;
    assert_eq!(
        w.say("viewer", SAID).await.err(),
        Some(StatusCode::FORBIDDEN)
    );
    assert!(w.messages(RUN).await.is_empty());
    assert!(w.audit().is_empty());
    assert_eq!(
        w.say("member", "   ").await.err(),
        Some(StatusCode::BAD_REQUEST)
    );
    let long = "x".repeat(steer::MAX_CHARS + 1);
    assert_eq!(
        w.say("member", &long).await.err(),
        Some(StatusCode::BAD_REQUEST)
    );
    assert!(w.messages(RUN).await.is_empty());
}

#[tokio::test]
async fn every_message_is_one_audit_line_without_its_words() {
    let w = World::with_run(&[("status", json!("running"))]).await;
    w.say("member", SAID).await.unwrap();
    let a = w.audit();
    assert_eq!(a.len(), 1, "{a:?}");
    let detail = a[0]["detail"].as_str().unwrap();
    assert!(detail.contains(RUN), "{detail}");
    assert!(detail.contains("on the run page"), "{detail}");
    assert!(
        !detail.contains("migration"),
        "the words stay on the run: {detail}"
    );
    assert_eq!(a[0]["actor_id"], "USER#priya");
}

#[tokio::test]
async fn an_archived_run_says_why_it_takes_no_message() {
    let w = World::with_run(&[("status", json!("archived"))]).await;
    assert_eq!(
        w.say("member", SAID).await.err(),
        Some(StatusCode::CONFLICT)
    );
}

/// The MCP tools reach only the conversation routes: `run_progress` reads
/// with a read grant (viewers too), `message_run` needs the write grant and
/// a member, and neither reaches any other route.
#[test]
fn the_mcp_tools_read_and_steer_a_run_with_the_right_scope_and_role() {
    use crate::mcp_oauth::{READ_SCOPE, WRITE_SCOPE};
    use crate::mcp_server::{decide, find_tool, Refusal};
    use crate::permissions::Holder;
    use std::collections::BTreeSet;
    let read_only = BTreeSet::from([READ_SCOPE]);
    let both = BTreeSet::from([READ_SCOPE, WRITE_SCOPE]);
    let member = Holder::builtin("member");
    let viewer = Holder::builtin("viewer");

    let read = find_tool("run_progress").unwrap();
    assert!(!read.write);
    let route = "run_messages::get_messages";
    assert!(decide(&read_only, read.handlers, &viewer, Some(route)).is_ok());

    let say = find_tool("message_run").unwrap();
    assert!(say.write);
    let route = "run_messages::post_message";
    assert!(decide(&both, say.handlers, &member, Some(route)).is_ok());
    assert_eq!(
        decide(&read_only, say.handlers, &member, Some(route)),
        Err(Refusal::Scope(WRITE_SCOPE))
    );
    assert!(matches!(
        decide(&both, say.handlers, &viewer, Some(route)),
        Err(Refusal::Role(_))
    ));
    assert_eq!(
        decide(&both, say.handlers, &member, Some("api::retry_run")),
        Err(Refusal::NotForApps)
    );
    let answer = find_tool("answer_run").unwrap();
    assert!(answer.write);
    assert!(decide(
        &both,
        answer.handlers,
        &member,
        Some("run_answer::answer_run")
    )
    .is_ok());
    assert!(matches!(
        decide(
            &both,
            answer.handlers,
            &viewer,
            Some("run_answer::answer_run")
        ),
        Err(Refusal::Role(_))
    ));
    // What each tool takes.
    let schema = (say.schema)();
    assert_eq!(schema["required"], json!(["run_id", "text"]));
    assert!(say
        .description
        .contains("never changes the run's permissions"));
}

/// A person took the run over while a message was on its way to its pull
/// request: no round starts beside them, and the message is kept.
#[tokio::test]
async fn no_round_starts_on_a_run_a_person_has() {
    let open = [
        ("status", json!("completed")),
        ("pr_number", json!(18)),
        (
            "pr_url",
            json!("https://github.com/larkspur/checkout/pull/18"),
        ),
    ];
    let w = World::with_run(&open).await;
    let held = w.f.store.stop_update("feedback");
    let theirs = async {
        held.came.notified().await;
        let mut run = w.f.store.rows("runs")[0].clone();
        run["local_state"] = json!("taken_over");
        let fields = run.as_object().unwrap().iter();
        let fields: Vec<(&str, Value)> = fields.map(|(k, v)| (k.as_str(), v.clone())).collect();
        w.f.store.put("runs", &fields);
        held.go.notify_one();
    };
    let (said, ()) = tokio::join!(w.say("member", SAID), theirs);
    assert_eq!(said.err(), Some(StatusCode::CONFLICT));
    assert_eq!(
        w.say("member", SAID).await.err(),
        Some(StatusCode::CONFLICT)
    );
    assert!(w.sent().is_empty(), "no round");
    assert_eq!(w.field(RUN, "status").await, "completed");
    assert_eq!(w.messages(RUN).await.len(), 2, "both are kept");
}

/// The answer says what becomes of the message, and it goes along as itself:
/// the new run keeps it, and a Retry of that run takes it on.
#[tokio::test]
async fn a_message_goes_along_until_a_pull_request_has_it() {
    let failed = ("status", json!("failed"));
    for (yes, says) in [
        ("", "codes the plan"),
        ("given", "asks you about a new plan"),
    ] {
        let w = World::with_run(&[
            failed.clone(),
            ("current_pass", json!("implement")),
            ("plan_yes", json!(yes)),
        ])
        .await;
        let said = w.say("member", SAID).await.unwrap();
        assert!(said.said.contains(says), "{yes}: {}", said.said);
        let sent = w.sent();
        let [common::messages::WorkerMessage::Ticket(ticket)] = &sent[..] else {
            panic!("not a ticket: {sent:?}")
        };
        let [word] = &ticket.words[..] else {
            panic!("{:?}", ticket.words)
        };
        assert_eq!((word.text.as_str(), word.is_carried()), (SAID, true));
        assert_eq!(word.by_name, "priya-raman");

        // The new run stopped before a pull request had it.
        let kept = serde_json::to_string(&ticket.words).unwrap();
        let mut item: std::collections::HashMap<String, AttributeValue> = [
            ("run_id", "01NEXT"),
            ("status", "failed"),
            ("updated_at", "2026-12-27T15:00:00Z"),
            ("repo", "larkspur/checkout"),
            (steer::FIELD, kept.as_str()),
        ]
        .into_iter()
        .map(|(k, v)| (k.to_string(), AttributeValue::S(v.into())))
        .collect();
        item.insert("installation_id".into(), AttributeValue::N("4242".into()));
        let next = super::api::retry_message_as(&w.state, TEAM, "priya".into(), None, &item);
        assert_eq!(next.await.unwrap().words.len(), 1);
        let lines = |item: &std::collections::HashMap<String, AttributeValue>| -> Vec<String> {
            let trigger = super::run_trigger::trigger(item, &Default::default());
            super::run_activity::from_run(item, &trigger, "01NEXT")
                .iter()
                .filter(|e| matches!(e.kind, "said" | "heard" | "replied"))
                .map(|e| e.text.clone())
                .collect()
        };
        let shown = lines(&item);
        assert!(shown[0].contains("before this run started"), "{shown:?}");
        assert!(shown[1].contains("Retry takes it along"), "{shown:?}");

        // Once one has, it is nobody's to do again.
        let mut done = ticket.words.clone();
        done[0].picked_at = "2026-12-27T14:00:00Z".into();
        done[0].picked_by = "cloud".into();
        done[0].done_at = "2026-12-27T14:30:00Z".into();
        done[0].reply = "Pull request #12 was written with it.".into();
        let kept = serde_json::to_string(&done).unwrap();
        item.insert(steer::FIELD.into(), AttributeValue::S(kept));
        let next = super::api::retry_message_as(&w.state, TEAM, "priya".into(), None, &item);
        assert!(next.await.unwrap().words.is_empty());
        let shown = lines(&item);
        assert_eq!(shown.len(), 3, "{shown:?}");
        assert_eq!(shown[2], "Pull request #12 was written with it.");
    }
}

/// The answer said that the message is kept: once the person gave the run
/// back, a Retry takes it along.
#[tokio::test]
async fn a_message_kept_while_a_person_had_the_run_goes_along() {
    let w = World::with_run(&[
        ("status", json!("failed")),
        ("local_state", json!("taken_over")),
        ("local_taken_over_by", json!("USER#sam")),
    ])
    .await;
    let refused = w.say("member", SAID).await.err();
    assert_eq!(refused, Some(StatusCode::CONFLICT));
    let all = w.messages(RUN).await;
    assert!(all.len() == 1 && all[0].unstarted(), "{all:?}");

    let kept = serde_json::to_string(&all).unwrap();
    let mut item: std::collections::HashMap<String, AttributeValue> = [
        ("run_id", RUN),
        ("status", "failed"),
        ("repo", "larkspur/checkout"),
        (steer::FIELD, kept.as_str()),
    ]
    .into_iter()
    .map(|(k, v)| (k.to_string(), AttributeValue::S(v.into())))
    .collect();
    item.insert("installation_id".into(), AttributeValue::N("4242".into()));
    let next = super::api::retry_message_as(&w.state, TEAM, "priya".into(), None, &item);
    let words = next.await.unwrap().words;
    assert_eq!(words.len(), 1, "{words:?}");
    assert_eq!(
        (words[0].text.as_str(), words[0].is_carried()),
        (SAID, true)
    );
}

/// An app's review or comment is its own round's alone: it never counts over
/// what a person asked for. An account without a known type counts as one.
#[tokio::test]
async fn what_an_app_writes_is_no_persons_request() {
    let w = World::with_run(&[("status", json!("completed")), ("pr_number", json!(18))]).await;
    let run = (TEAM, RUN);
    let person = json!({"login": "sam-okafor", "type": "User"});
    let red = "Make it red";
    let at = "2026-12-27T15:00:00Z";
    let kept = super::run_messages::keep_pr_request(&w.state, run, &person, red, "review-9", at);
    assert!(kept.await.is_some());
    for (id, app) in [
        ("review-10", json!({"login": "lint[bot]", "type": "Bot"})),
        ("review-11", json!({"login": "lint"})),
    ] {
        let later = "2026-12-27T16:00:00Z";
        let kept =
            super::run_messages::keep_pr_request(&w.state, run, &app, "Make it blue", id, later);
        assert_eq!(kept.await, None);
        let said = "@coderhelm make it blue";
        super::run_messages::keep_pr_comment(&w.state, TEAM, RUN, &app, said).await;
    }
    let all = w.messages(RUN).await;
    assert_eq!(all.len(), 3, "the conversation shows them: {all:?}");
    let asked = steer::asked_since(&all);
    let asked: Vec<&str> = asked.iter().map(|a| a.answer.as_str()).collect();
    assert_eq!(asked, [red]);
}

/// What a reviewer asks for is kept for the rounds after it, once, and the
/// run's conversation doesn't show it.
#[tokio::test]
async fn a_request_in_a_review_is_kept_for_the_rounds() {
    let w = World::with_run(&[("status", json!("completed")), ("pr_number", json!(18))]).await;
    let person = json!({"login": "sam-okafor", "type": "User"});
    for _ in 0..2 {
        let kept = super::run_messages::keep_pr_request(
            &w.state,
            (TEAM, RUN),
            &person,
            "> Make it green\n\nMake it red after all",
            "review-9",
            "2026-12-27T15:00:00Z",
        );
        assert_eq!(kept.await.as_deref(), Some("review-9"));
    }
    let all = w.messages(RUN).await;
    assert_eq!(all.len(), 1, "{all:?}");
    assert_eq!(all[0].text, "Make it red after all");
    assert!(all[0].beside_the_plan() && all[0].is_quiet());
    assert_eq!(all[0].at, "2026-12-27T15:00:00Z");
    let kept = serde_json::to_string(&all).unwrap();
    let item = [
        ("run_id", RUN),
        ("status", "completed"),
        (steer::FIELD, &kept),
    ];
    let item = item.map(|(k, v)| (k.to_string(), AttributeValue::S(v.into())));
    let item = std::collections::HashMap::from(item);
    let trigger = super::run_trigger::trigger(&item, &Default::default());
    let shown = super::run_activity::from_run(&item, &trigger, RUN);
    assert!(shown.iter().all(|e| !e.text.contains("red after all")));
}
