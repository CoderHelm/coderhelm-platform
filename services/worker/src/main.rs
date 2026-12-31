use aws_lambda_events::event::sqs::SqsEvent;
use lambda_runtime::{service_fn, Error, LambdaEvent};
use std::sync::Arc;
use tracing::{error, info, warn};
use tracing_subscriber::{layer::SubscriberExt, util::SubscriberInitExt, EnvFilter};

mod agent;
mod clients;
pub mod memory;
mod models;
mod passes;
mod team_installation;

#[cfg(test)]
#[allow(dead_code)]
#[path = "../../gateway/src/fake_aws.rs"]
mod fake_aws;
#[cfg(test)]
mod fake_aws_state;
#[cfg(test)]
#[allow(dead_code)]
mod replay_git;
#[cfg(test)]
mod replay_local;

pub struct WorkerState {
    pub dynamo: aws_sdk_dynamodb::Client,
    pub s3: aws_sdk_s3::Client,
    pub ses: aws_sdk_sesv2::Client,
    pub bedrock: aws_sdk_bedrockruntime::Client, // Used for Titan embeddings only (not LLM)
    pub lambda: aws_sdk_lambda::Client,
    pub kms: aws_sdk_kms::Client,
    /// Takes on the read-only roles teams create for their logs and databases.
    pub sts: aws_sdk_sts::Client,
    pub sqs: aws_sdk_sqs::Client,
    pub codebuild: aws_sdk_codebuild::Client,
    pub logs: aws_sdk_cloudwatchlogs::Client,
    /// Plugin schedules (publish at a time, recurring triggers).
    pub scheduler: common::plugins::schedule::aws_sdk_scheduler::Client,
    /// Hosted side of hybrid: the `{name}.coderhelm.com` zone (the name check).
    pub route53: aws_sdk_route53::Client,
    pub http: reqwest::Client,
    pub config: models::Config,
    pub secrets: models::Secrets,
}

#[tokio::main]
async fn main() -> Result<(), Error> {
    tracing_subscriber::registry()
        .with(EnvFilter::from_default_env())
        .with(tracing_subscriber::fmt::layer().json().flatten_event(true))
        .init();

    let aws_config = aws_config::load_defaults(aws_config::BehaviorVersion::latest()).await;
    let dynamo = aws_sdk_dynamodb::Client::new(&aws_config);
    let s3 = aws_sdk_s3::Client::new(&aws_config);
    let ses = aws_sdk_sesv2::Client::new(&aws_config);
    let bedrock = aws_sdk_bedrockruntime::Client::new(&aws_config);
    // Claude through Bedrock: set on every install, so a switch to Bedrock
    // in Settings needs no restart.
    common::model_provider::set_bedrock_client(bedrock.clone());
    let lambda_client = aws_sdk_lambda::Client::new(&aws_config);
    let sqs = aws_sdk_sqs::Client::new(&aws_config);
    let codebuild = aws_sdk_codebuild::Client::new(&aws_config);
    let logs = aws_sdk_cloudwatchlogs::Client::new(&aws_config);
    let kms = aws_sdk_kms::Client::new(&aws_config);
    // Relay retries carry CoderHelm's signature too (common::hybrid::hosted_sig).
    common::hybrid::hosted_sig::init_signer(&kms);
    let sts = aws_sdk_sts::Client::new(&aws_config);
    let scheduler = common::plugins::schedule::aws_sdk_scheduler::Client::new(&aws_config);
    let route53 = aws_sdk_route53::Client::new(&aws_config);
    let sm = aws_sdk_secretsmanager::Client::new(&aws_config);
    // Where this deployment's dashboard and API are (config, or SSM).
    common::public_urls::init(common::public_urls::ssm::Client::new(&aws_config)).await;

    let config = models::Config::from_env();
    let secrets = models::Secrets::load(&sm, &config.secrets_name).await?;
    // A hybrid install's registration: GitHub tokens come from CoderHelm's broker.
    common::hybrid::client::set_credentials(common::hybrid::client::Credentials::from_parts(
        secrets.hybrid_install_id.as_deref(),
        secrets.hybrid_install_secret.as_deref(),
        secrets.hybrid_relay_key.as_deref(),
    ));
    // Billing on the hosted deployment (nothing on a self-hosted install).
    common::billing::init(
        dynamo.clone(),
        sqs.clone(),
        &sm,
        &config.secrets_name,
        &config.analytics_table_name,
        &config.ticket_queue_url,
        reqwest::Client::new(),
    )
    .await;
    // The Free plan's counters and the plan's side of billing transitions
    // (hosted only; a self-hosted install installs neither).
    common::billing::counter::install(dynamo.clone(), &config.analytics_table_name);
    if !common::billing::self_hosted() {
        common::billing::set_effects(Arc::new(common::billing::compose::ComposedEffects::new(
            Arc::new(common::billing::plan_effects::DynamoPlanSide {
                dynamo: dynamo.clone(),
                sqs: sqs.clone(),
                queue_url: config.ticket_queue_url.clone(),
                repos_table: config.repos_table_name.clone(),
                settings_table: config.settings_table_name.clone(),
            }),
        )));
        // The billing emails (rendered on the hosted deployment only).
        common::billing::compose::set_mail(Arc::new(common::billing::mail::BillingMail {
            dynamo: dynamo.clone(),
            ses: ses.clone(),
            main_table: config.table_name.clone(),
            users_table: config.users_table_name.clone(),
            settings_table: config.settings_table_name.clone(),
            from: config.ses_from_address.clone(),
            install_admins: None,
        }));
        // The relay's side: a team's installs move with it (task 3).
        if let Some(rt) = common::billing::runtime() {
            common::billing::compose::set_relay(Arc::new(common::billing::relay::RelayBilling {
                table: rt.table.clone(),
            }));
            // Held relay events go on once an install's relay is back.
            common::billing::relay::set_replay(Arc::new(common::billing::relay::QueueReplay {
                sqs: sqs.clone(),
                queue_url: config.ticket_queue_url.clone(),
            }));
        }
    }
    // A hosted team's model key is sealed with the secrets key.
    common::model_key_seal::set_kms(kms.clone(), &config.secrets_key_id);
    // A model call whose usage can't be written waits on the tickets queue.
    common::usage::set_fallback(Arc::new(common::usage::SqsFallback {
        sqs: sqs.clone(),
        queue_url: config.ticket_queue_url.clone(),
    }));
    // A model call made for a run is added to the run's record as it is
    // counted for the team.
    common::usage::set_runs_table(&config.runs_table_name);
    // Every model call asks the team's monthly token limits first.
    common::usage::set_limit_check(Arc::new(common::token_limits::DynamoLimitCheck::new(
        dynamo.clone(),
        &config.settings_table_name,
        &config.analytics_table_name,
    )));

    // GitHub reads nobody waits on are kept for every worker process, so a
    // sweep asks GitHub only whether they changed (`github_shared`).
    // What work posting to a public repository read in private ones is kept
    // for every worker process, so a later write is held to it
    // (`common::repo_reach`).
    common::repo_reach::set_store(Arc::new(common::repo_reach::DynamoLedger {
        dynamo: dynamo.clone(),
        table: config.settings_table_name.clone(),
    }));
    clients::github_shared::set_store(Arc::new(clients::github_shared::DynamoReads {
        dynamo: dynamo.clone(),
        table: config.analytics_table_name.clone(),
    }));

    let state = Arc::new(WorkerState {
        dynamo,
        s3,
        ses,
        bedrock,
        lambda: lambda_client,
        kms,
        sts,
        sqs,
        codebuild,
        logs,
        scheduler,
        route53,
        http: reqwest::Client::builder()
            .user_agent("coderhelm-worker/0.1")
            .build()?,
        config,
        secrets,
    });

    // The first start of a new release runs the self-heal sweep once:
    // failed runs this release now gets past resume right after the deploy.
    passes::recover::on_new_release(&state).await;

    lambda_runtime::run(service_fn(move |event: LambdaEvent<serde_json::Value>| {
        // Boxed: the event's future lives on the heap, never on the main
        // thread's stack (see `future_sizes` below).
        Box::pin(handle_event(Arc::clone(&state), event))
    }))
    .await
}

/// An SQS batch (the queues), or a direct call from the gateway: the plan
/// chat's (and brain chat's) skills, agents and data source tools, answered
/// right away, or a knowledge base file to read.
async fn handle_event(
    state: Arc<WorkerState>,
    event: LambdaEvent<serde_json::Value>,
) -> Result<serde_json::Value, Error> {
    let (payload, context) = event.into_parts();
    // Sandbox builds earlier events left running are theirs, never this
    // event's to stop at its time limit.
    clients::sandbox::new_invocation();
    common::public_urls::ensure().await;
    // The install's model provider (Settings, System, Models), read again
    // at most every 30 seconds.
    common::model_provider::refresh(&state.dynamo, &state.config.settings_table_name).await;
    // In-flight model calls are cancelled (and their usage recorded) this
    // long before the Lambda's own deadline, leaving time for the writes.
    common::model_stream::set_deadline_epoch_ms(Some(
        context.deadline as i64 - MODEL_DEADLINE_MARGIN_MS,
    ));
    let out = if payload.get("health").is_some() {
        // The updater's probe after it installs a release (and before a
        // person's Roll back): the real entry path, nothing outside the install.
        Box::pin(health(Arc::clone(&state), context)).await
    } else if let Some(req) = payload.get("plan_chat") {
        let req: passes::plan_chat::Request = serde_json::from_value(req.clone())?;
        // The brain chat and AI tools on `/mcp` use the same tools; their
        // calls count as the brain's, and GitHub reads for `/mcp` are
        // counted under its own caller.
        let feature = if req.feature == "brain" || req.feature == "mcp" {
            common::usage::feature::BRAIN
        } else {
            common::usage::feature::CHAT
        };
        let caller = if req.feature == "mcp" {
            common::github_budget::caller::MCP
        } else {
            common::github_budget::caller::CHAT
        };
        let call = clients::github_budget::scoped(
            caller,
            Box::pin(passes::plan_chat::handle(&state, req)),
        );
        Ok(common::usage::with_feature(feature, call).await)
    } else if let Some(req) = payload.get(common::local_runs::given::PUT_KEPT) {
        // The gateway, while a person takes their run over or gives it back.
        let req: common::local_runs::given::PutKept = serde_json::from_value(req.clone())?;
        let on = Box::pin(passes::local_run::tick::put_kept(&state, &req)).await;
        if let Err(e) = &on {
            tracing::warn!(run_id = %req.run_id, error = %e, "Kept work wasn't put on a branch");
        }
        Ok(serde_json::json!({ "on": on.unwrap_or(false) }))
    } else if let Some(req) = payload.get("model_check") {
        // The updater's check before it applies a release: one test call
        // per model, through the install's provider.
        let req: passes::model_check::Request = serde_json::from_value(req.clone())?;
        let call = Box::pin(passes::model_check::run(&state, req));
        Ok(common::usage::with_feature(common::usage::feature::UPKEEP, call).await)
    } else if let Some(req) = payload.get("render_email") {
        // The updater's "What's new" email, written here so it looks like
        // every other email (common::mail::whats_new): {template, params,
        // notes}. `{"skip": true}` when nothing in it is new.
        // No model call; it runs under the updater's feature like
        // `model_check`.
        let req = req.clone();
        let call = async move {
            let params = req["params"].as_object().cloned().unwrap_or_default();
            let notes = serde_json::to_vec(&req["notes"])
                .ok()
                .and_then(|b| common::mail::whats_new::parse(&b));
            match notes.and_then(|n| common::mail::whats_new::own_email(&params, &n)) {
                Some(r) => {
                    serde_json::json!({"subject": r.subject, "text": r.text, "html": r.html})
                }
                None => serde_json::json!({"skip": true}),
            }
        };
        Ok(common::usage::with_feature(common::usage::feature::UPKEEP, call).await)
    } else if let Some(req) = payload.get("knowledge_ingest") {
        // A knowledge base file the browser finished uploading (called
        // asynchronously by the gateway).
        let req: passes::knowledge::IngestRequest = serde_json::from_value(req.clone())?;
        let call = Box::pin(passes::knowledge::ingest(&state, req));
        Ok(common::usage::with_feature(common::usage::feature::EMBEDDING, call).await)
    } else if let Some(req) = payload.get("knowledge_sync") {
        // One knowledge source to sync now ("Sync now", a new source, a
        // provider's webhook; called asynchronously by the gateway).
        let req: common::knowledge::sources::SyncMessage = serde_json::from_value(req.clone())?;
        let call = Box::pin(passes::knowledge_sync::sync(&state, &req));
        Ok(common::usage::with_feature(common::usage::feature::EMBEDDING, call).await)
    } else if let Some(req) = payload.get("bedrock_sync") {
        // Copy a team's chosen knowledge bases into Bedrock now (saving the
        // settings, "Sync now"; called asynchronously by the gateway).
        let req: common::knowledge::bedrock_sync::SyncMessage =
            serde_json::from_value(req.clone())?;
        let call = Box::pin(passes::bedrock_sync::sync(&state, &req.team_id));
        Ok(common::usage::with_feature(common::usage::feature::EMBEDDING, call).await)
    } else {
        let sqs: SqsEvent = serde_json::from_value(payload)?;
        Box::pin(handle_sqs(
            Arc::clone(&state),
            LambdaEvent::new(sqs, context),
        ))
        .await
        .map(|_| serde_json::Value::Null)
    };
    // What this event spent of each installation's GitHub budget, by caller.
    clients::github_budget::flush(&state).await;
    // A call dropped mid-reply (an outer timeout) records itself in the
    // background: finish those writes before the Lambda is frozen.
    common::model_stream::settle_dropped_calls().await;
    out
}

/// `{"health": {}}`: answers `{"ok": true, "version": ...}` once the event has
/// gone the way a queued job goes (this event's future, the state built at
/// start, the provider and URL reads above) and one empty batch has gone
/// through `handle_sqs`. No model, GitHub or queue is called. A release that
/// crashes on every event (v0.8.108's stack overflow) crashes on this one too,
/// and the updater rolls it back (lambda/updater, post-update watch).
async fn health(
    state: Arc<WorkerState>,
    context: lambda_runtime::Context,
) -> Result<serde_json::Value, Error> {
    handle_sqs(state, LambdaEvent::new(SqsEvent::default(), context)).await?;
    Ok(serde_json::json!({
        "ok": true,
        "version": std::env::var("CODERHELM_VERSION").ok(),
        // What a gateway of another version asks before it relies on it.
        "takes": [
            common::local_runs::given::TAKES,
            common::one_run::LEAVES_TO_PERSON,
        ],
    }))
}

/// How long before the Lambda deadline in-flight model calls are cancelled.
/// Ticket runs stop at 870s (30s before the 900s limit); a call still in
/// flight then is dropped and records itself, and this catches every other
/// path before the hard stop.
const MODEL_DEADLINE_MARGIN_MS: i64 = 20_000;

async fn handle_sqs(state: Arc<WorkerState>, event: LambdaEvent<SqsEvent>) -> Result<(), Error> {
    for record in event.payload.records {
        let body = record.body.unwrap_or_default();
        info!("Processing SQS message");

        // Parsed once: the installation check, the pause hold and the parse
        // into a message all read the same value.
        let raw: serde_json::Value = serde_json::from_str(&body)?;
        // A bounce or complaint for CoderHelm's mail relay (hosted side),
        // delivered raw by the relay's SNS topic.
        if common::mail::relay::is_ses_event(&raw) {
            passes::email_events::handle(&state, &raw).await;
            continue;
        }
        if !installation_is_teams_own(&state, &raw).await? {
            continue;
        }
        let message: models::WorkerMessage = serde_json::from_value(raw.clone())?;
        // A held usage record: added once by its call id. A failure fails
        // the message, so SQS delivers it again (and the DLQ keeps it).
        if let models::WorkerMessage::UsageRecord(rec) = &message {
            let store = common::usage::DynamoStore {
                dynamo: state.dynamo.clone(),
                table: state.config.analytics_table_name.clone(),
            };
            let added = common::usage::replay(&store, rec).await?;
            info!(call_id = %rec.call_id, team_id = %rec.team_id, ?added, "Recovered model usage");
            continue;
        }
        // The one entry point: a run over its absolute ceiling doesn't run,
        // whatever sent this. Before the pause hold and any dispatch.
        if !passes::run_ceiling::admit(&passes::run_ceiling::DynamoGate { state: &state }, &message)
            .await
        {
            continue;
        }
        // "Pause all agents": agent work for a paused team is kept exactly as
        // it came and sent again when the pause ends. Nothing is dropped.
        let work = message
            .agent_work()
            .map(|(t, label, run)| (t.to_string(), label, run));
        if let Some((team, label, run_id)) = &work {
            let store = agent::policy::store(&state);
            if let Some(reason) =
                common::agent_policy::pause::hold_if_paused(&*store, team, label, run_id, &raw)
                    .await
            {
                info!(team_id = %team, %reason, "Agents paused: work kept for later");
                continue;
            }
        }
        // A run's GitHub-heavy step starts when what it is expected to spend
        // fits the installation's live budget, in arrival order; otherwise it
        // is sent to wait its turn (`github_admission`). Before the step's
        // time counts as work.
        let admitted = passes::github_admission::admit(&state, &message, &body).await;
        if !admitted.go {
            continue;
        }
        // Every model call made while handling this message is counted under
        // the message's feature. A spawned task is outside it: one that
        // calls a model needs its own `with_feature` (`model_call_sites`).
        let feature = message.usage_feature();
        let ceiling_ref = serde_json::from_value::<models::WorkerMessage>(raw.clone())?;
        let subject = message.usage_subject();
        let handled = Box::pin(agent::policy::watch_stops(common::usage::with_feature(
            feature,
            common::usage::with_subject(
                subject,
                passes::run_ceiling::worked(
                    &state,
                    &ceiling_ref,
                    Box::pin(handle_message(Arc::clone(&state), message)),
                ),
            ),
        )));
        let ((_, stopped), again) = passes::comes_back::watched(handled).await;
        if let Some(step) = &admitted.step {
            passes::github_admission::release(&state, step).await;
        }
        // A loop stopped for an approval nobody answered yet: keep the work
        // on the run (as the same run, so the one-time grant applies) for
        // the answer to send again (`gateway::routes::run_wake`).
        if let (Some((common::agent_policy::Stop::TimedOut { .. }, run_id)), Some((team, _, _))) =
            (&stopped, &work)
        {
            agent::policy::keep_for_answer(&state, team, run_id, &raw).await;
        }
        // A loop stopped because agents were paused mid-run: keep the work
        // (as the same run) to pick up again when the pause ends.
        if let (Some((common::agent_policy::Stop::Paused { .. }, run_id)), Some((team, label, _))) =
            (stopped, work)
        {
            let store = agent::policy::store(&state);
            let mut again = raw.clone();
            if !run_id.is_empty() && again.get("type").and_then(|t| t.as_str()) == Some("ticket") {
                again["continuation_run_id"] = serde_json::json!(run_id);
            }
            common::agent_policy::pause::keep(&*store, &team, &label, &run_id, &again).await;
        }
        // Not handled, and nothing else holds it: a failed event is what
        // makes SQS deliver it again (`passes::comes_back`).
        if again {
            return Err("a message wasn't handled and comes again".into());
        }
    }

    Ok(())
}

/// Sends kept work back to the tickets queue.
struct SqsResender<'a>(&'a WorkerState);

#[async_trait::async_trait]
impl common::agent_policy::pause::Resender for SqsResender<'_> {
    async fn send(&self, message: &serde_json::Value) -> Result<(), String> {
        self.0
            .sqs
            .send_message()
            .queue_url(&self.0.config.ticket_queue_url)
            .message_body(message.to_string())
            .send()
            .await
            .map(|_| ())
            .map_err(|e| e.to_string())
    }
}

/// A message that names a GitHub installation must name one stored for its
/// team; anything else is dropped with a warning (see team_installation). A
/// failed read of the team is returned as an error so SQS retries it.
async fn installation_is_teams_own(
    state: &WorkerState,
    raw: &serde_json::Value,
) -> Result<bool, Error> {
    use team_installation::{claims, decide, single_team, stored_installations, Verdict};
    let kind = raw.get("type").and_then(|t| t.as_str()).unwrap_or("");
    let (claimed, teams) = claims(raw);
    if claimed.is_empty() {
        return Ok(true);
    }
    let team = match single_team(&teams) {
        Ok(t) => t,
        Err(reason) => {
            warn!(kind, reason, "Refusing queued message");
            return Ok(false);
        }
    };
    let stored = match team {
        Some(t) => {
            stored_installations(&state.dynamo, &state.config.teams_table_name, t, &claimed).await?
        }
        None => Vec::new(),
    };
    match decide(&claimed, team, &stored) {
        Verdict::Allow => Ok(true),
        Verdict::Refuse(reason) => {
            warn!(
                kind,
                team_id = team.unwrap_or(""),
                claimed = ?claimed,
                stored = ?stored,
                reason,
                "Refusing queued message: installation does not belong to the team"
            );
            Ok(false)
        }
    }
}

/// Handles one message, then rebuilds the description of every pull
/// request whose branch CoderHelm moved while handling it: the one place a
/// push is followed up, whichever code made it.
async fn handle_message(state: Arc<WorkerState>, message: models::WorkerMessage) {
    let team = serde_json::to_value(&message).ok().and_then(|raw| {
        let (_, teams) = team_installation::claims(&raw);
        team_installation::single_team(&teams)
            .ok()
            .flatten()
            .map(str::to_string)
    });
    use clients::github_budget;
    // What the other workers spent of the installation's GitHub budget this
    // hour, and a limit one of them met, are known before the first request.
    if let Ok(raw) = serde_json::to_value(&message) {
        for id in team_installation::claims(&raw).0 {
            github_budget::refresh(&state, id).await;
        }
    }
    let label = github_caller(&message);
    // The run this work is for: a cancel stops it at once (`run_stop`).
    // (A fresh ticket's run is named once its work mints the id.)
    let run = message.agent_work().map(|(t, _, r)| (t.to_string(), r));
    let (of, began) = (run.clone(), chrono::Utc::now().timestamp());
    // Sandbox builds are metered for the team whose work runs them (the
    // Free plan's build minutes; hosted only).
    let work = github_budget::scoped(label, Box::pin(handle_kept(Arc::clone(&state), message)));
    let work = common::billing::counter::metered(team.clone(), work);
    passes::run_stop::watched(&state, run, work).await;
    if let Some((team, run_id)) = &of {
        passes::local_run::rounds_over::after_step(&state, team, run_id, began).await;
    }
    github_budget::scoped(
        common::github_budget::caller::DESCRIPTION,
        passes::description::reconcile_moved(&state, team.as_deref()),
    )
    .await;
    github_budget::flush(&state).await;
}

/// Handles a message as a round on a person's pull request when its run
/// keeps one ready (`passes::pr_care`): everything the round does then runs
/// under what CoderHelm may do there, and its end asks for the next look.
async fn handle_kept(state: Arc<WorkerState>, message: models::WorkerMessage) {
    use passes::pr_care::{self, Scope};
    match pr_care::scope_of(&state, &message).await {
        Scope::None => handle_message_inner(state, message).await,
        Scope::Over => {}
        // Never run as if the pull request were CoderHelm's own.
        Scope::Unread => {
            if !pr_care::queue(&state, &message, 60).await {
                let e = passes::comes_back::NotKept::new("a round couldn't be kept for later");
                warn!(error = %e, "The message comes again");
            }
        }
        Scope::On(kept) => {
            clients::kept::scoped(
                Arc::clone(&kept),
                Box::pin(handle_message_inner(Arc::clone(&state), message)),
            )
            .await;
            pr_care::after(&state, &kept).await;
        }
    }
}

/// Who a message's GitHub requests are counted under, and with it whether
/// they come before or after other work (`common::github_budget`): a run's
/// steps, its rounds and reviews first, anything on a timer last. A sweep
/// message's parts each carry their own label (below).
fn github_caller(message: &models::WorkerMessage) -> &'static str {
    use common::github_budget::caller as who;
    use models::WorkerMessage as M;
    match message {
        M::Ticket(_) | M::PlanExecute(_) | M::PlanTaskContinue(_) | M::JiraComment(_) => who::RUN,
        M::Feedback(_) => who::FIX_ROUND,
        // The CI wait and the CI fix rounds it leads to: a run's own steps,
        // which leave the last of the hour to reviews and people's answers.
        M::Resume(_) | M::PrCare(_) => who::CI,
        M::ApprovalRisk(_) => who::REVIEW,
        M::Review(_) | M::CustomerGuard(_) => who::REVIEW,
        M::MarkReady(_) => who::READY,
        M::AwaitMerge(_)
        | M::ReleaseSteps(_)
        | M::HealthCheck(_)
        | M::AfterDeploy(_)
        | M::Restack(_)
        | M::TagSweep(_)
        | M::ReleaseNotes(_) => who::MERGE,
        M::TestIngest(_) | M::TestAction(_) => who::TESTS,
        M::SecurityEvent(_) => who::SECURITY_EVENT,
        M::Onboard(_)
        | M::SetupAnalyze(_)
        | M::StalePrsPreview(_)
        | M::ForYouRevert(_)
        | M::PluginRun(_)
        | M::PluginPublish(_)
        | M::PluginSync(_)
        | M::PluginTrigger(_)
        | M::PluginResults(_)
        | M::SkillRun(_)
        | M::AutoTask(_)
        | M::SkillSync(_)
        | M::SkillAsk(_)
        | M::ToolProposals(_)
        | M::HiddenSuggest(_) => who::SETUP,
        M::ReviewSweep => who::SWEEP_REVIEW,
        M::ReviewReminder => who::SWEEP_REVIEW_REMINDER,
        M::PluginSweep => who::SWEEP_PLUGINS,
        M::KnowledgeSyncSweep | M::KnowledgeSync(_) | M::BedrockSync(_) => who::SWEEP_KNOWLEDGE,
        M::LogAutofix => who::SWEEP_LOG_AUTOFIX,
        M::GraphIndex(_) | M::AppMap(_) => who::SWEEP_GRAPH,
        M::Lesson(_) | M::RewardOutcome(_) | M::ReviewLesson(_) | M::MemoryMove(_) => {
            who::SWEEP_LEARNING
        }
        M::WeeklySummary | M::WeeklySummaryTest(_) => who::SWEEP_WEEKLY,
        M::DeployStatsBackfill(_) | M::DeployRun(_) => who::SWEEP_DEPLOYS,
        _ => who::OTHER,
    }
}

async fn handle_message_inner(state: Arc<WorkerState>, message: models::WorkerMessage) {
    use clients::github_budget::scoped as as_sweep;
    use common::github_budget::caller as who;
    match message {
        models::WorkerMessage::Ticket(msg) => {
            info!(team_id = %msg.team_id, ticket_id = %msg.ticket_id, "Starting ticket run");
            let started = passes::plan_continue::step_began();
            let team_id = msg.team_id.clone();
            if let Err(e) = passes::orchestrate_ticket(&state, msg).await {
                // Already handled there: the run is failed with this reason
                // and the ticket told (a test holds orchestrate_ticket to it).
                error!(error = %common::run_fail::error_text(&*e), "Ticket run failed");
            }
            // An ending the end gate refused while the plan owes a
            // repository leaves the run running with no step: the owed
            // step is queued now (`plan_continue::after_step`).
            passes::plan_continue::after_step(&state, &team_id, &started).await;
        }
        models::WorkerMessage::Feedback(msg) => {
            info!(team_id = %msg.team_id, run_id = %msg.run_id, "Processing feedback");
            let team_id = msg.team_id.clone();
            let run_id = msg.run_id.clone();
            let retry_msg = msg.clone();
            let started = passes::plan_continue::step_began();
            let round = passes::feedback::run(&state, msg).await;
            passes::plan_continue::after_step(&state, &team_id, &started).await;
            // What people wrote on the ticket while the round worked is
            // read now, never left for the next event.
            passes::ticket_comments::after_round(&state, &team_id, &run_id).await;
            if let Err(e) = round {
                if passes::comes_back::asked() {
                    warn!(run_id, error = %e, "The message comes again");
                    return;
                }
                // The run guard fired: it waits on a person, one way.
                if passes::run_guard::settle_open_pr(&state, &team_id, &run_id).await {
                    return;
                }
                // A transient model failure is sent again later by the one
                // requeue policy; only a real failure marks the run failed.
                let err: &(dyn std::error::Error + 'static) = &*e;
                // GitHub refusing for a while: wait for its reset.
                if passes::feedback::wait_for_github(&state, &retry_msg, &*e).await {
                    return;
                }
                // The team's token limit refused it: the run waits for the
                // limit, and what was asked for is worked on after it.
                if passes::feedback::wait_for_limit(&state, &retry_msg, err, &started).await {
                    return;
                }
                if common::model_retry::is_transient_model_error(err)
                    && passes::feedback::requeue_after_model_error(&state, &retry_msg).await
                {
                    return;
                }
                // The error with its causes: the SDK's own text is just
                // "service error".
                // A loop stopped (agents paused, an approval nobody
                // answered): end with its note, not as a failure.
                if let Some(stop) = agent::policy::claim_stop(&run_id) {
                    agent::policy::end_run_for_stop(&state, &team_id, &run_id, &stop).await;
                    return;
                }
                let reason = common::run_fail::error_text(err);
                error!(run_id, error = %reason, "Feedback run failed");
                // The push gate stopped a write that holds a secret: the run
                // waits on a person, never a round left unfinished.
                if passes::push_stop::wait_on_person(&state, &team_id, &run_id, &reason, "feedback")
                    .await
                {
                    return;
                }
                // The run's pull request is open: a feedback round that
                // failed leaves it so, said plainly, with Resume. Not failed.
                if passes::round::end_unfinished(
                    &state,
                    &team_id,
                    &run_id,
                    common::run_round::Kind::Feedback,
                    &reason,
                    false,
                )
                .await
                {
                    let installation = retry_msg.installation_id;
                    passes::resume::goes_on_to_planned_work(
                        &state,
                        &team_id,
                        &run_id,
                        installation,
                    )
                    .await;
                    return;
                }
                // The one failed-status write. It never overwrites a run that
                // was cancelled (a closed PR) or merged meanwhile.
                if let Err(werr) = common::run_fail::fail_run(
                    &state.dynamo,
                    &state.config.runs_table_name,
                    &team_id,
                    &run_id,
                    &common::run_fail::RunFailure {
                        cause: common::run_fail::Cause::Error(&format!(
                            "Feedback pass failed: {reason}"
                        )),
                        pass: Some("feedback"),
                        ..Default::default()
                    },
                )
                .await
                {
                    error!(run_id, error = %werr, "Could not mark the run failed");
                }
            }
        }
        models::WorkerMessage::JiraComment(msg) => {
            info!(team_id = %msg.team_id, ticket_id = %msg.ticket_id, "Reading a ticket comment");
            if let Err(e) = passes::jira_comment::run(&state, msg).await {
                error!("Ticket comment failed: {e:?}");
            }
        }
        models::WorkerMessage::Lesson(msg) => {
            info!(team_id = %msg.team_id, run_id = %msg.run_id, trigger = %msg.trigger, "Lesson on where the fix belongs");
            // GitHub holding the lesson's requests is a wait: the job goes
            // on after the reset (`learning_wait`).
            passes::learning_wait::on_lesson(&state, msg).await;
        }
        models::WorkerMessage::MemoryMove(msg) => {
            memory::moving::run(&state, &msg).await;
        }
        models::WorkerMessage::RewardOutcome(msg) => {
            info!(team_id = %msg.team_id, run_id = %msg.run_id, pr = msg.pr_number, "Scoring a closed pull request");
            let (team_id, run_id) = (msg.team_id.clone(), msg.run_id.clone());
            let follow = !run_id.is_empty() && !msg.review_only && !msg.rescore;
            // A scoring GitHub held waits and goes on; one that failed is
            // noted for the sweep. Never consumed silently.
            passes::learning_wait::on_outcome(&state, msg).await;
            // The same pull request's merge is followed now, whoever merged
            // it: its deploys and its release (`pr_watch`).
            if follow {
                passes::pr_watch::after_pr_closed(&state, &team_id, &run_id).await;
            }
        }
        models::WorkerMessage::ReviewLesson(msg) => {
            info!(team_id = %msg.team_id, pr = msg.pr_number, trigger = %msg.trigger, "Judging pushback on a review");
            if let Err(e) = passes::review_lessons::run(&state, msg).await {
                error!("Review lesson failed: {e:?}");
            }
        }
        models::WorkerMessage::Onboard(msg) => {
            info!(team_id = %msg.team_id, repos = msg.repos.len(), "Processing onboard");
            let team_id = msg.team_id.clone();
            let repos: Vec<String> = msg
                .repos
                .iter()
                .map(|r| format!("{}/{}", r.owner, r.name))
                .collect();
            let mut usage = models::TokenUsage::default();
            if let Err(e) = passes::onboard::run(&state, msg, &mut usage).await {
                error!("Onboard failed: {e}");
            }
            // Newly connected repos get the team's reviewed Setup choices
            // when it asked for that (`auto_setup_new_repos`).
            passes::setup::after_onboard(&state, &team_id, &repos).await;
        }
        models::WorkerMessage::SetupAnalyze(msg) => {
            info!(team_id = %msg.team_id, run = %msg.run_id, repo = %msg.repo, "Setup: analyzing a repo");
            passes::setup::analyze(&state, &msg).await;
        }
        models::WorkerMessage::MarkReady(msg) => {
            info!(team_id = %msg.team_id, pr_number = msg.pr_number, attempt = msg.attempt, "Deciding whether the PR leaves draft");
            // One decision for every mark-ready path; a refusal from GitHub
            // is sent again, and every hold is recorded (`passes::ready`).
            passes::ready::on_message(&state, msg).await;
        }
        models::WorkerMessage::PlanExecute(msg) => {
            info!(team_id = %msg.team_id, plan_id = %msg.plan_id, "Executing plan");
            if let Err(e) = passes::plan_execute::run(&state, msg).await {
                error!("Plan execute failed: {e}");
            }
        }
        models::WorkerMessage::PlanTaskContinue(msg) => {
            info!(team_id = %msg.team_id, plan_id = %msg.plan_id, tasks = msg.tasks.len(), "Continuing plan tasks");
            if let Err(e) = passes::plan_execute::continue_tasks(&state, msg).await {
                error!("Plan task continue failed: {e}");
            }
        }
        models::WorkerMessage::VoyageAdvance(msg) => {
            passes::voyage_run::on_message(&state, msg).await;
        }
        models::WorkerMessage::VoyageAbandon(msg) => {
            passes::voyage_run::on_abandon(&state, msg).await;
        }
        models::WorkerMessage::InfraAnalyze(msg) => {
            info!(team_id = %msg.team_id, "Analyzing infrastructure");
            let team_id = msg.team_id.clone();
            let mut usage = models::TokenUsage::default();
            if let Err(e) = passes::infra_analyze::run(&state, msg, &mut usage).await {
                error!("Infra analyze failed: {e}");
                // Store failed status so the dashboard can show the error
                let now = chrono::Utc::now().to_rfc3339();
                let _ = state
                    .dynamo
                    .put_item()
                    .table_name(&state.config.infra_table_name)
                    .item("pk", aws_sdk_dynamodb::types::AttributeValue::S(team_id))
                    .item(
                        "sk",
                        aws_sdk_dynamodb::types::AttributeValue::S("INFRA#analysis".to_string()),
                    )
                    .item(
                        "status",
                        aws_sdk_dynamodb::types::AttributeValue::S("failed".to_string()),
                    )
                    .item(
                        "has_infra",
                        aws_sdk_dynamodb::types::AttributeValue::Bool(false),
                    )
                    .item(
                        "error",
                        aws_sdk_dynamodb::types::AttributeValue::S(e.to_string()),
                    )
                    .item(
                        "updated_at",
                        aws_sdk_dynamodb::types::AttributeValue::S(now),
                    )
                    .send()
                    .await;
            }
        }
        models::WorkerMessage::LocalLand(msg) => {
            info!(team_id = %msg.team_id, run_id = %msg.run_id, round = msg.round, "Landing a round written on a machine");
            if let Err(e) = passes::local_run::land::run(&state, msg).await {
                error!("Local landing failed: {e:?}");
            }
        }
        models::WorkerMessage::LocalTick(msg) => {
            info!(team_id = %msg.team_id, run_id = %msg.run_id, round = msg.round, "Local run check");
            if let Err(e) = passes::local_run::tick::run(&state, msg).await {
                error!("Local run check failed: {e:?}");
            }
        }
        models::WorkerMessage::LocalNotice(msg) => {
            // A notice's offer is over, or quiet hours may have ended.
            common::local_runs::send::check(&passes::local_run::send_ctx(&state), &msg).await;
        }
        models::WorkerMessage::Resume(msg) => {
            info!(team_id = %msg.team_id, run_id = %msg.run_id, "Resuming run from webhook event");
            let (team_id, run_id) = (msg.team_id.clone(), msg.run_id.clone());
            let waiting = msg.clone();
            let started = passes::plan_continue::step_began();
            let resumed = passes::resume::run(&state, msg).await;
            passes::plan_continue::after_step(&state, &team_id, &started).await;
            passes::ticket_comments::after_round(&state, &team_id, &run_id).await;
            if let Err(e) = resumed {
                if passes::comes_back::asked() {
                    warn!(run_id, error = %e, "The message comes again");
                    return;
                }
                // GitHub refusing for a while (its hourly limit, a 5xx, no
                // answer) is never how a resume ends: the run waits for the
                // reset as it stands and goes on by itself.
                if passes::resume::wait_out_github(&state, &waiting, &*e).await {
                    return;
                }
                error!("Resume failed: {e:?}");
                // The run guard fired: it waits on a person, one way.
                if passes::run_guard::settle_open_pr(&state, &team_id, &run_id).await {
                    return;
                }
                // A round this resume claimed (the run is "running") ends
                // here: with its pull request open, the run says the round
                // didn't finish instead of waiting for the sweep to fail it.
                let reason = common::run_fail::error_text(&*e);
                if passes::push_stop::wait_on_person(&state, &team_id, &run_id, &reason, "resume")
                    .await
                {
                    return;
                }
                passes::round::end_unfinished(
                    &state,
                    &team_id,
                    &run_id,
                    common::run_round::Kind::ReviewFix,
                    &reason,
                    true,
                )
                .await;
            }
        }
        models::WorkerMessage::Review(msg) => {
            info!(team_id = %msg.team_id, repo = %format!("{}/{}", msg.repo_owner, msg.repo_name), pr = msg.pr_number, "Reviewing PR from label");
            // The job's model spend, for its session page.
            let tally = std::sync::Arc::new(common::usage::SpendTally::default());
            if let Err(e) =
                common::usage::with_spend_tally(tally, passes::review_pr::run(&state, msg)).await
            {
                error!("Review failed: {e:?}");
            }
        }
        models::WorkerMessage::ReviewSweep => {
            info!("Running stuck-review sweep");
            match passes::review_sweep::run(&state).await {
                Ok(report) => info!(
                    repos = report.repos,
                    open_prs = report.open_prs,
                    requeued = report.requeued.len(),
                    prs = ?report.requeued,
                    "Stuck-review sweep done"
                ),
                Err(e) => error!("Stuck-review sweep failed: {e:?}"),
            }
            // A cancel whose worker died says it stopped, bounded.
            let settled = passes::run_stop::sweep(&state).await;
            info!(settled, "Cancel sweep done");
            // Finished runs whose pull request is still a draft with no
            // recorded reason: decided again, so none stays silently held.
            let drafts = as_sweep(who::SWEEP_DRAFTS, passes::ready::sweep(&state)).await;
            info!(
                looked_at = drafts.looked_at,
                decided = drafts.decided,
                prs = ?drafts.settled,
                "Draft sweep done"
            );
            // Waits a run no longer has (checks named as running on a run
            // that ended, a hold left on a run or pull request that is
            // gone): released here, every sweep, no GitHub reads.
            let settled = passes::wait_settle::sweep(&state).await;
            info!(
                ci_waits = settled.ci_waits,
                holds = settled.holds,
                "Stale waits released"
            );
            // People's pull requests CoderHelm keeps ready whose events never
            // came (`common::pr_care`).
            let looks = passes::pr_care::sweep(&state).await;
            info!(looks, "Kept pull requests asked to be looked at again");
            // Approvals by risk whose pull request may have moved unheard.
            let looks = passes::approval_risk::sweep(&state).await;
            info!(looks, "Approvals by risk asked to be looked at again");
            // Waits past their deadline move to their next step (a conflict
            // tried again, a review asked for again, a person reminded,
            // the team told); before the watch, which does what the
            // cleared marks ask.
            let moved = passes::wait_deadline::sweep(&state).await;
            info!(
                retried = moved.retried,
                messages = moved.messages,
                "Waits past their deadline moved on"
            );
            // Once a night, this install's own runs that waited past their
            // deadline are replayed through the wait rules as they are
            // now; the result stays in the install for admins.
            passes::wait_replay::nightly(&state).await;
            // Finished runs' pull requests: a conflict with a moved base,
            // checks that went red later, a reviewer verdict missing on the
            // head, a merge whose deploy nobody watches. Each is picked
            // back up by the mechanism it already has. Then a few open pull
            // requests per team whose description an earlier writer built
            // are rebuilt by this one.
            let watch = as_sweep(who::SWEEP_PR_WATCH, passes::pr_watch::sweep(&state)).await;
            info!(
                candidates = watch.candidates,
                looked_at = watch.looked_at,
                acted = ?watch.acted,
                descriptions_rebuilt = ?watch.caught_up,
                merges_woken = ?watch.merges_woken,
                "Pull request watch sweep done"
            );
            // A sweep GitHub's budget skipped looks again once the budget
            // refills, not at the next scheduled sweep.
            passes::ready::sweep_follow_up(&state, &[drafts.retry_in, watch.retry_in]).await;
            // Pairs of two attempts at a ticket whose checks have settled:
            // one is kept and goes on, the other is closed.
            let pairs = as_sweep(who::SWEEP_DRAFTS, passes::two_attempts::sweep(&state)).await;
            info!(
                open = pairs.open,
                settled = pairs.settled,
                "Two attempts selection done"
            );
            // Deploy counts that stopped between passes carry on without
            // waiting for someone to open Analytics.
            let resumed = as_sweep(who::SWEEP_DEPLOYS, passes::deploy_stats::sweep(&state)).await;
            info!(resumed, "Deploys backfill sweep done");
            // Merged changes being watched after their deploy: each look
            // that is due goes out as its own message.
            let looks = as_sweep(who::SWEEP_DEPLOYS, passes::after_deploy::sweep(&state)).await;
            info!(looks, "After a deploy sweep done");
            // Merged changes no release tag holds (merged while nothing was
            // listening, or before this CoderHelm release): a release window
            // opens, hourly at most and once after each release.
            let opened = as_sweep(
                who::SWEEP_PR_WATCH,
                passes::review_actions::release_catch_up(&state),
            )
            .await;
            info!(opened = ?opened, "Release catch-up done");
            // Release steps whose tick chain stopped with work left (a lost
            // message, a failed send, a crash) are resumed with one normal
            // tick each, claimed so two sweeps never both resume one.
            let stalled = as_sweep(
                who::SWEEP_PR_WATCH,
                passes::release_run::resume_stalled(&state),
            )
            .await;
            info!(
                resumed = ?stalled.resumed,
                gave_up = stalled.gave_up,
                left = stalled.left,
                "Stalled releases done"
            );
        }
        models::WorkerMessage::ExpoProof(msg) => {
            passes::ui_proof_expo::run(&state, &msg).await;
        }
        models::WorkerMessage::CustomerGuard(msg) => {
            // A check the guard could not set is tried again later; until it
            // is set the pull request is not merged.
            passes::customer_guard::run_or_retry(&state, &msg).await;
        }
        models::WorkerMessage::ReviewTidy(msg) => {
            if let Err(e) = passes::review_tidy::run(&state, &msg).await {
                warn!(pr = msg.pr_number, reason = %msg.reason, error = %e, "Could not tidy CoderHelm's reviews on the pull request");
            }
        }
        models::WorkerMessage::ReviewReminder => {
            info!("Running review-reminder sweep");
            if let Err(e) = passes::review_reminder::run(&state).await {
                error!("Review reminder sweep failed: {e:?}");
            }
            if let Err(e) = as_sweep(
                who::SWEEP_PR_OUTCOMES,
                passes::pr_outcomes::backfill(&state),
            )
            .await
            {
                error!("Merged PR backfill failed: {e:?}");
            }
            // Each person's daily digest of their local runs, when due.
            passes::local_run::digest::sweep(&state).await;
            // Each running voyage's daily digest and its moments.
            passes::voyage_digest::sweep(&state).await;
            // Closed pull requests with no score yet, by the learning
            // page's own rule: their scoring is sent again, a few a tick.
            as_sweep(who::SWEEP_LEARNING, passes::learning_wait::sweep(&state)).await;
            // Earned budget: merges that stayed settle, history is re-scored
            // once, strategies are rebuilt from the clean events and retired
            // when they lose, and the independent check runs.
            let earned = passes::earned::sweep(&state).await;
            info!(
                teams = earned.teams,
                rescored = earned.rescored,
                settled = earned.settled,
                retired = earned.retired,
                audited = earned.audited,
                "Earned budget sweep done"
            );
            // Lessons kept from before placeholders were refused when
            // learned: removed once per install.
            passes::lesson_cleanup::run_once(&state).await;
            // Team memory still in an older release's file: one small job
            // for each repository, a few a tick.
            memory::moving::sweep(&state).await;
            if let Err(e) = as_sweep(who::SWEEP_SKILLS, passes::skills::sweep(&state)).await {
                error!("Skill repository sweep failed: {e:?}");
            }
            // Every open pull request's record (the pull requests view):
            // each team at most once an hour, one search per organization.
            let prs = as_sweep(who::SWEEP_DASHBOARD_PRS, passes::pr_records::sweep(&state)).await;
            info!(
                teams = prs.teams,
                written = prs.written,
                removed = prs.removed,
                pages = prs.pages,
                "Pull request records sync done"
            );
            // The overview's nightly snapshot and percentiles, per org and
            // repository: once a day per team, no GitHub requests.
            let snaps = passes::pr_records::nightly(&state).await;
            info!(snapshots = snaps, "Pull request snapshots done");
            // The overview's weekly digest and per-pull-request nudges:
            // only for teams that turned them on.
            let digests = passes::pr_notify::digest_sweep(&state).await;
            let nudges = passes::pr_notify::nudge_sweep(&state).await;
            info!(digests, nudges, "Pull request digest and nudges done");
            // Stale pull requests: each repository at most once an hour.
            let stale = as_sweep(who::SWEEP_STALE_PRS, passes::stale_prs::sweep(&state)).await;
            info!(
                repos = stale.repos,
                marked = stale.marked,
                closed = stale.closed,
                unstaled = stale.unstaled,
                "Stale PR sweep done"
            );
            // Where the tokens go: each feature's last hour and day against
            // its own usual, each team once an hour (`passes::token_watch`).
            passes::token_watch::sweep(&state).await;
            // Duplicate follow-ups: each team at most once an hour, the
            // first tick after a deploy included.
            let dupes = as_sweep(
                who::SWEEP_FOLLOWUP_DEDUPE,
                passes::followup_dedupe::sweep(&state),
            )
            .await;
            info!(
                teams = dupes.teams,
                families = dupes.families,
                closed = dupes.closed,
                flagged = dupes.flagged,
                "Follow-up duplicate sweep done"
            );
            // Agent files gone stale (pushes that changed what they are
            // written from, or older than 30 days with new commits): each
            // repository at most once a day, a few per team per tick.
            let agent_files =
                as_sweep(who::SWEEP_AGENT_FILES, passes::agent_file::sweep(&state)).await;
            info!(
                teams = agent_files.teams,
                queued = agent_files.queued,
                out_of_date = agent_files.marked_out_of_date,
                over_budget = agent_files.skipped_budget,
                held = agent_files.held,
                "Agent file sweep done"
            );
            // Security fixes: daily sources per repository, triage, fix
            // runs and cards (off unless a team turned them on).
            let sec = as_sweep(who::SWEEP_SECURITY, passes::security_fixes::sweep(&state)).await;
            info!(
                teams = sec.teams,
                released = sec.released,
                repos = sec.repos_synced,
                new_findings = sec.new_findings,
                triaged = sec.triaged,
                runs = sec.runs,
                cards = sec.cards,
                "Security sweep done"
            );
            // Infrastructure vulnerabilities: the public AWS feeds, read
            // once a day for every team, while any team has security fixes
            // on (a self-hosted install makes no such calls otherwise).
            if sec.teams > 0 {
                passes::infra_feeds::sweep(&state).await;
            }
            // What each account an admin switched infrastructure
            // vulnerabilities on for runs, read once a day.
            passes::infra_inventory::sweep(&state).await;
            // ...and matched against the feeds, once a day per team.
            passes::infra_findings::sweep(&state).await;
            // Quarantined tests: each team's at most once an hour. Tests
            // that proved healthy leave, fixes and removals are followed on
            // GitHub, and the longest quarantined get the week's fixes.
            let q = as_sweep(
                who::SWEEP_QUARANTINE,
                passes::quarantine_work::sweep(&state),
            )
            .await;
            info!(
                teams = q.teams,
                looked_at = q.looked_at,
                released = q.released,
                changed = q.changed,
                fixes_started = q.fixes_started,
                removals_proposed = q.removals_proposed,
                "Quarantine sweep done"
            );
        }
        models::WorkerMessage::SecurityEvent(msg) => {
            info!(team_id = %msg.team_id, kind = %msg.kind, repo = %msg.repo, "Security event");
            if passes::infra_findings::handles(&msg.kind) {
                passes::infra_findings::on_event(&state, &msg).await;
            } else {
                passes::security_fixes::on_event(&state, &msg).await;
            }
        }
        models::WorkerMessage::ForYouRevert(msg) => {
            info!(team_id = %msg.team_id, repo = %msg.repo_name, pr = msg.pr_number, "For you revert");
            passes::foryou_revert::run(&state, msg).await;
        }
        models::WorkerMessage::PrCare(msg) => {
            info!(team_id = %msg.team_id, repo = %msg.repo, pr = msg.number, "Looking at a kept pull request");
            passes::pr_care::look(&state, &msg).await;
        }
        models::WorkerMessage::ApprovalRisk(msg) => {
            info!(team_id = %msg.team_id, repo = %msg.repo, pr = msg.number, "Rating a pull request's risk");
            passes::approval_risk::look(&state, &msg).await;
        }
        models::WorkerMessage::StalePrsPreview(msg) if msg.pr != 0 => {
            info!(team_id = %msg.team_id, repo = %msg.repo, pr = msg.pr, "Stale PR activity");
            passes::stale_prs::activity(&state, &msg).await;
        }
        models::WorkerMessage::StalePrsPreview(msg) => {
            info!(team_id = %msg.team_id, repo = %msg.repo, "Stale PR preview");
            passes::stale_prs::preview(&state, &msg).await;
        }
        models::WorkerMessage::PluginRun(msg) => {
            info!(team_id = %msg.team_id, plugin = %msg.plugin_id, run_id = %msg.run_id, trigger = %msg.trigger, "Plugin run");
            if let Err(e) = passes::plugins::run_plugin(&state, msg).await {
                error!("Plugin run failed: {e:?}");
            }
        }
        models::WorkerMessage::PluginPublish(msg) => {
            info!(team_id = %msg.team_id, artifact = %msg.artifact_id, version = msg.version, "Plugin publish");
            if let Err(e) = passes::plugins::publish(&state, msg).await {
                error!("Plugin publish failed: {e:?}");
            }
        }
        models::WorkerMessage::PluginSync(msg) => {
            info!(team_id = %msg.team_id, source = %msg.source_id, plugin = %msg.plugin_id, reason = %msg.reason, "Plugin sync");
            if let Err(e) = passes::plugins::sync(&state, msg).await {
                error!("Plugin sync failed: {e:?}");
            }
        }
        models::WorkerMessage::SupportSync => {
            let result = passes::support_sync::run(&state).await;
            match (&result, passes::support_sync::failure_is_news(&result)) {
                (Err(e), true) => error!("Support sync failed: {e}"),
                (Err(e), false) => info!("Support sync still failing: {e}"),
                _ => {}
            }
        }
        models::WorkerMessage::HybridNameCheck => {
            info!("Hybrid name check");
            if let Err(e) = passes::hybrid_name_check::run(&state).await {
                error!("Hybrid name check failed: {e:?}");
            }
        }
        models::WorkerMessage::AlertEpisodeCheck(msg) => {
            passes::alert_episodes::run(&state, msg).await;
        }
        models::WorkerMessage::CourseFacts(msg) => {
            info!(team_id = %msg.team_id, items = msg.items.len(), "Navigator facts");
            passes::course_facts::run(&state, msg).await;
        }
        models::WorkerMessage::TicketApproach(msg) => {
            info!(team_id = %msg.team_id, "Ticket approach asked for");
            passes::ticket_approach::run(&state, msg).await;
        }
        models::WorkerMessage::PluginSweep => {
            info!("Plugin source poll");
            if let Err(e) = passes::plugins::sweep(&state).await {
                error!("Plugin source poll failed: {e:?}");
            }
        }
        models::WorkerMessage::PluginTrigger(msg) => {
            info!(team_id = %msg.team_id, plugin = %msg.plugin_id, trigger = msg.trigger, "Plugin schedule fired");
            if let Err(e) = passes::plugins::trigger(&state, msg).await {
                error!("Plugin trigger failed: {e:?}");
            }
        }
        models::WorkerMessage::PluginResults(msg) => {
            info!(team_id = %msg.team_id, artifact = %msg.artifact_id, "Plugin results");
            if let Err(e) = passes::plugins::results(&state, msg).await {
                error!("Plugin results failed: {e:?}");
            }
        }
        models::WorkerMessage::SkillRun(msg) => {
            info!(team_id = %msg.team_id, schedule = %msg.schedule_id, trigger = %msg.trigger, "Skill run");
            if let Err(e) = passes::skill_schedule::run(&state, msg).await {
                error!("Skill run failed: {e:?}");
            }
        }
        models::WorkerMessage::AutoTask(msg) => {
            info!(team_id = %msg.team_id, task = %msg.task_id, "Automatic task fired");
            if let Err(e) = passes::auto_task::run(&state, msg).await {
                error!("Automatic task failed: {e}");
            }
        }
        models::WorkerMessage::SkillSync(msg) => {
            info!(team_id = %msg.team_id, repo = %msg.repo, force = msg.force, "Skill repository sync");
            if let Err(e) = passes::skills::sync(&state, msg).await {
                error!("Skill sync failed: {e:?}");
            }
        }
        models::WorkerMessage::SkillAsk(msg) => {
            info!(team_id = %msg.team_id, repo = %msg.repo, agent = %msg.path, "Admin trying a team agent");
            if let Err(e) = passes::skills::try_ask(&state, msg).await {
                error!("Team agent try failed: {e:?}");
            }
        }
        models::WorkerMessage::Restack(msg) => {
            info!(team_id = %msg.team_id, repo = %format!("{}/{}", msg.repo_owner, msg.repo_name), branch = %msg.branch, "Force push: rebuilding the pull requests stacked on it");
            if let Err(e) = passes::restack::after_forced_push(&state, msg).await {
                error!("Rebuilding stacked pull requests failed: {e:?}");
            }
        }
        models::WorkerMessage::StackMerged(msg) => {
            if let Err(e) = passes::dead_base::after_merge(&state, &msg).await {
                error!(
                    pr = msg.pr_number,
                    "Moving the pull requests stacked on a merged one failed: {e:?}"
                );
            }
        }
        models::WorkerMessage::HealthCheck(msg) => {
            info!(team_id = %msg.team_id, pr = msg.pr_number, attempt = msg.attempts, "Post-merge health check");
            if let Err(e) = passes::health_check::run(&state, msg).await {
                error!("Health check failed: {e:?}");
            }
        }
        models::WorkerMessage::AfterDeploy(msg) => {
            let (repo, pr, step) = (msg.repo.clone(), msg.pr_number, msg.step);
            if let Err(e) = passes::after_deploy::run(&state, msg).await {
                warn!(repo, pr, ?step, "After a deploy: this step failed: {e:?}");
            }
        }
        models::WorkerMessage::WebhookEmit(msg) => {
            info!(team_id = %msg.event.team_id, event = %msg.event.event_type, id = %msg.event.id, "Webhook event");
            if let Err(e) = passes::webhooks::dispatch(&state, msg).await {
                error!("Webhook dispatch failed: {e:?}");
            }
        }
        models::WorkerMessage::WebhookSend(msg) => {
            info!(team_id = %msg.team_id, endpoint = %msg.endpoint_id, delivery = %msg.delivery_id, "Webhook retry");
            if let Err(e) = passes::webhooks::send(&state, msg).await {
                error!("Webhook send failed: {e:?}");
            }
        }
        models::WorkerMessage::RelayReplay(msg) => {
            info!(install = %msg.install_id, "Relay replay of held events");
            if let Err(e) = passes::relay_retry::replay(&state, &msg.install_id).await {
                error!("Relay replay failed: {e:?}");
            }
        }
        models::WorkerMessage::RelayRetry(msg) => {
            info!(install = %msg.install_id, delivery = %msg.delivery_id, "Relay retry");
            if let Err(e) = passes::relay_retry::run(&state, msg).await {
                error!("Relay retry failed: {e:?}");
            }
        }
        models::WorkerMessage::AwaitMerge(msg) => {
            info!(team_id = %msg.team_id, pr = msg.pr_number, attempt = msg.attempts, "Armed auto-merge check");
            if let Err(e) = passes::await_merge::run(&state, msg).await {
                error!("Await-merge failed: {e:?}");
            }
        }
        models::WorkerMessage::ReleaseSteps(msg) => {
            info!(team_id = %msg.team_id, pr = msg.pr_number, attempt = msg.attempts, "Release steps tick");
            if let Err(e) = passes::release_run::run(&state, msg).await {
                error!("Release steps failed: {e:?}");
            }
        }
        models::WorkerMessage::ToolProposals(msg) => {
            info!(team_id = %msg.team_id, repo = %format!("{}/{}", msg.repo_owner, msg.repo_name), files = msg.paths.len(), "Tool proposals from repo");
            if let Err(e) = passes::tool_proposals::run(&state, msg).await {
                error!("Tool proposals failed: {e:?}");
            }
        }
        models::WorkerMessage::HiddenSuggest(msg) => {
            info!(team_id = %msg.team_id, source = %msg.source_id, "Hidden-field suggestions");
            if let Err(e) = passes::hidden_suggest::run(&state, msg).await {
                error!("Hidden-field suggestions failed: {e:?}");
            }
        }
        models::WorkerMessage::TagSweep(msg) => {
            info!(team_id = %msg.team_id, repo = %format!("{}/{}", msg.repo_owner, msg.repo_name), remaining_secs = msg.delay_remaining_secs, "Batched release-tag sweep");
            if let Err(e) = passes::review_actions::run_tag_sweep(&state, msg).await {
                error!("Tag sweep failed: {e:?}");
            }
        }
        models::WorkerMessage::ReleaseNotes(msg) => {
            info!(team_id = %msg.team_id, repo = %format!("{}/{}", msg.repo_owner, msg.repo_name), tag = %msg.tag, resend = %msg.resend, "Release notes");
            if let Err(e) = passes::release_notes::run(&state, msg).await {
                error!("Release notes failed: {e:?}");
            }
        }
        models::WorkerMessage::TestIngest(msg) => {
            info!(team_id = %msg.team_id, repo = %format!("{}/{}", msg.repo_owner, msg.repo_name), run_id = msg.run_id, "Reading E2E results");
            if let Err(e) = passes::e2e::ingest(&state, msg).await {
                error!("E2E ingest failed: {e:?}");
            }
        }
        models::WorkerMessage::TestAction(msg) => {
            info!(team_id = %msg.team_id, repo = %msg.repo, action = %msg.action, "E2E action");
            if let Err(e) = passes::e2e::act(&state, msg).await {
                error!("E2E action failed: {e:?}");
            }
        }
        models::WorkerMessage::WeeklySummary => {
            info!("Weekly summary emails");
            if let Err(e) = passes::weekly_summary::run(&state).await {
                error!("Weekly summary failed: {e:?}");
            }
        }
        models::WorkerMessage::DeployStatsBackfill(msg) => {
            info!(team_id = %msg.team_id, "Deploy stats backfill");
            if let Err(e) = passes::deploy_stats::backfill(&state, &msg).await {
                error!("Deploy stats backfill failed: {e:?}");
            }
        }
        models::WorkerMessage::DeployRun(msg) => {
            if let Err(e) = passes::deploy_stats::record_run(&state, &msg).await {
                warn!("Deploy run not recorded: {e}");
            }
        }
        models::WorkerMessage::WeeklySummaryTest(msg) => {
            info!(team_id = %msg.team_id, "Weekly summary test email");
            if let Err(e) = passes::weekly_summary::run_test(&state, msg).await {
                error!("Weekly summary test failed: {e:?}");
            }
        }
        models::WorkerMessage::GraphIndex(msg) => {
            info!(team_id = %msg.team_id, repo = %format!("{}/{}", msg.repo_owner, msg.repo_name), incremental = msg.changed_files.is_some(), "Code-graph index pass");
            if let Err(e) = passes::code_graph::run(&state, msg).await {
                error!("Code-graph index failed: {e:?}");
            }
        }
        models::WorkerMessage::AppMap(msg) => {
            info!(team_id = %msg.team_id, "App map build");
            passes::app_map::run(&state, msg).await;
        }
        models::WorkerMessage::KnowledgeSyncSweep => {
            let queued = passes::knowledge_sync::sweep(&state).await;
            let bedrock = passes::bedrock_sync::sweep(&state).await;
            info!(queued, bedrock, "Knowledge sync sweep");
        }
        models::WorkerMessage::BedrockSync(msg) => {
            let out = passes::bedrock_sync::sync(&state, &msg.team_id).await;
            info!(team_id = %msg.team_id, result = %out, "Bedrock sync");
        }
        models::WorkerMessage::KnowledgeSync(msg) => {
            let out = passes::knowledge_sync::sync(&state, &msg).await;
            info!(team_id = %msg.team_id, source = %msg.source_id, result = %out, "Knowledge source synced");
        }
        models::WorkerMessage::BillingEvent(msg) => {
            info!(team_id = %msg.team_id, event = %msg.event_id, kind = %msg.event_type, attempt = msg.attempt, "Billing event");
            if let Err(e) = passes::billing_events::run(&state, msg).await {
                error!("Billing event failed: {e}");
            }
        }
        models::WorkerMessage::VoyageRead(msg) => {
            info!(team_id = %msg.team_id, voyage = %msg.voyage_id, "Voyage read");
            passes::voyage_read::run(&state, msg).await;
        }
        models::WorkerMessage::PlanWake(msg) => {
            let started = passes::plan_wake::wake_team(&state, &msg.team_id, None).await;
            info!(team_id = %msg.team_id, started, "Plan wake");
        }
        models::WorkerMessage::BillingSweep => match passes::billing_sweep::run().await {
            Some(r) => info!(
                rows = r.rows,
                reconciled = r.reconciled,
                canceled_unpaid = r.canceled_unpaid,
                refunds = r.refunds,
                errors = r.errors,
                "Billing sweep done"
            ),
            None => info!("Billing sweep: billing doesn't apply here"),
        },
        models::WorkerMessage::DlqCleanup => {
            // The daily tick also deletes ended voyages' sources past retention.
            let deleted = passes::voyage_read::sweep(&state).await;
            // And Setup reads the connected repos it hasn't read yet.
            passes::setup::read_sweep(&state).await;
            info!(deleted, "Voyage sources past retention deleted");
            info!("DLQ cleanup");
            match passes::dlq_cleanup::run(&state).await {
                Ok(report) => info!(
                    read = report.read,
                    archived = report.archived,
                    kept = report.kept,
                    complete = report.complete,
                    "DLQ cleanup done"
                ),
                Err(e) => error!("DLQ cleanup failed: {e}"),
            }
        }
        models::WorkerMessage::AwsPermissionsSweep => {
            if let Err(e) = passes::aws_permissions::run(&state).await {
                error!("AWS permissions sweep failed: {e}");
            }
        }
        models::WorkerMessage::LogAutofix => match passes::log_autofix::run(&state).await {
            Ok(r) => info!(
                teams = r.teams,
                started = r.started,
                skipped = r.skipped,
                "Automatic log-finding fixes swept"
            ),
            Err(e) => error!("Automatic log-finding sweep failed: {e}"),
        },
        models::WorkerMessage::UsageReconcile(msg) => {
            info!(day = %msg.day, "Usage reconciliation");
            if let Err(e) = passes::usage_reconcile::run(&state, msg).await {
                error!("Usage reconciliation failed: {e}");
            }
        }
        models::WorkerMessage::SelfHealSweep => {
            passes::recover::self_heal_sweep(&state).await;
        }
        models::WorkerMessage::AgentResumeSweep => {
            let store = agent::policy::store(&state);
            let sent = common::agent_policy::pause::sweep(&*store, &SqsResender(&state)).await;
            info!(sent, "Paused agent work sweep done");
        }
        models::WorkerMessage::RunWaiting(msg) => {
            passes::webhooks::run_waiting(&state, &msg).await;
        }
        models::WorkerMessage::ChangeWaitCheck(msg) => {
            passes::change_wait::check_change(&state, &msg).await;
        }
        models::WorkerMessage::PrRecordsSync(msg) => {
            passes::pr_records::sync_message(&state, &msg).await;
        }
        models::WorkerMessage::RoleReadsWait(msg) => {
            passes::role_wait::check(&state, &msg).await;
        }
        // Handled in `handle_sqs`, where a failure fails the message.
        models::WorkerMessage::UsageRecord(_) => {}
    }
}

/// Lambda runs the worker on the main thread's 8 MB stack, and an event's
/// future is built on that stack before it is boxed by anything. Unboxed,
/// every wrapper around a pass (a task-local scope, the run ceiling, the
/// stop watch) holds its argument and its awaited copy of the pass, so each
/// layer doubles the size: v0.8.108 crashed every invocation with a stack
/// overflow (SIGSEGV) this way. Each entry point stays small by boxing what
/// it awaits.
#[cfg(test)]
mod future_sizes {
    use super::*;

    /// The most an entry point's future may take on the stack.
    const BUDGET: usize = 64 * 1024;

    fn size_of_future<A, B, F>(_: &impl Fn(A, B) -> F) -> usize {
        std::mem::size_of::<F>()
    }

    #[test]
    fn entry_points_stay_small() {
        for (name, size) in [
            ("handle_event", size_of_future(&handle_event)),
            ("handle_sqs", size_of_future(&handle_sqs)),
            ("health", size_of_future(&health)),
            ("handle_message", size_of_future(&handle_message)),
        ] {
            assert!(
                size <= BUDGET,
                "{name}'s future is {size} bytes, over {BUDGET}: box what it awaits"
            );
        }
    }
}
