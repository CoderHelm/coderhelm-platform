//! The messages the worker reads from its queues, in one place.
//!
//! The gateway sends them, EventBridge schedules send them, and the worker
//! sends some to itself (retries, chained waits). Both services use these
//! types (`gateway::models` and `worker::models` re-export them), so the wire
//! contract cannot drift between two copies.

use serde::{Deserialize, Serialize};

/// Send one test weekly summary email for a team to one address.
#[derive(Serialize, Deserialize, Debug, Clone, Default)]
pub struct WeeklySummaryTestMessage {
    pub team_id: String,
    pub to: String,
}

/// Move one repository's team memory (`memory_store::Place::settle`).
#[derive(Serialize, Deserialize, Debug, Clone, Default)]
pub struct MemoryMoveMessage {
    pub team_id: String,
    pub repo_owner: String,
    pub repo_name: String,
}

/// Every message on the worker queues. The gateway, the schedules and the
/// worker all read and write this one enum, so a tag one side sends is always
/// one the other reads.
///
/// A message is built once and handed over by value (never kept in bulk),
/// so the ticket variant's size costs nothing; boxing it would only change
/// every match on it.
#[allow(clippy::large_enum_variant)]
#[derive(Serialize, Deserialize, Debug)]
#[serde(tag = "type")]
pub enum WorkerMessage {
    #[serde(rename = "ticket")]
    Ticket(TicketMessage),
    /// A local run's round was uploaded and taken by the gate: rebuild,
    /// check and push it (`crate::local_runs::LandMessage`).
    LocalLand(crate::local_runs::LandMessage),
    /// A local run's wait, lease or move to the cloud
    /// (`crate::local_runs::TickMessage`), self-scheduled.
    LocalTick(crate::local_runs::TickMessage),
    /// A local-run notice's delivery check, or the end of quiet hours
    /// (`crate::local_runs::send::NoticeMessage`), self-scheduled.
    LocalNotice(crate::local_runs::send::NoticeMessage),
    #[serde(rename = "tool_proposals")]
    ToolProposals(ToolProposalsMessage),
    #[serde(rename = "hidden_suggest")]
    HiddenSuggest(HiddenSuggestMessage),
    #[serde(rename = "feedback")]
    Feedback(FeedbackMessage),
    #[serde(rename = "onboard")]
    Onboard(OnboardMessage),
    #[serde(rename = "mark_ready")]
    MarkReady(MarkReadyMessage),
    #[serde(rename = "plan_execute")]
    PlanExecute(PlanExecuteMessage),
    #[serde(rename = "plan_task_continue")]
    PlanTaskContinue(PlanTaskContinueMessage),
    /// A voyage's auto-advance (`worker::passes::voyage_run`): sent after a
    /// merge, a deploy or an order rule change, a person's press, and from
    /// the recovery sweep.
    #[serde(rename = "voyage_advance")]
    VoyageAdvance(VoyageAdvanceMessage),
    /// A voyage was abandoned: stop its running items at their next
    /// checkpoint, close their open pull requests with a comment and delete
    /// their branches, tell local runners to drop their worktrees, comment on
    /// tickets (closing them only when asked). The gateway has already done
    /// the bookkeeping (states, order rules, the decision).
    #[serde(rename = "voyage_abandon")]
    VoyageAbandon(VoyageAbandonMessage),
    #[serde(rename = "infra_analyze")]
    InfraAnalyze(InfraAnalyzeMessage),
    #[serde(rename = "resume")]
    Resume(ResumeMessage),
    #[serde(rename = "review")]
    Review(ReviewMessage),
    /// Periodic sweep (EventBridge → SQS) that nudges Teams about PRs awaiting
    /// review. Carries no fields — the sweep scans per-repo reviewer config.
    #[serde(rename = "review_reminder")]
    ReviewReminder,
    /// Periodic sweep (EventBridge → SQS) that re-runs reviews stuck on a
    /// review that didn't finish (a service error) for the PR's current head.
    #[serde(rename = "review_sweep")]
    ReviewSweep,
    /// CoderHelm's own reviews and threads on one pull request tidied now
    /// (`worker::passes::review_tidy`): sent on a push, on checks finishing
    /// and on a merge or a close; the review sweep covers the rest.
    #[serde(rename = "review_tidy")]
    ReviewTidy(ReviewTidyMessage),
    /// A public repository's pull request opened, edited or pushed to: the
    /// customer details guard reads its text again and sets its check run
    /// (`worker::passes::customer_guard`).
    #[serde(rename = "customer_guard")]
    CustomerGuard(CustomerGuardMessage),
    /// Work out one repository's stale pull request plan now, without
    /// changing anything (the dashboard's "Preview"). The scheduled cleanup
    /// rides on the review-reminder tick.
    #[serde(rename = "stale_prs_preview")]
    StalePrsPreview(StalePrsPreviewMessage),
    /// Look at a pull request CoderHelm keeps ready and start what it needs
    /// next (`crate::pr_care`).
    PrCare(PrCareMessage),
    /// Rate a pull request at its commit, and approve it where the team's
    /// policy and setting say so (`crate::approval_risk`).
    ApprovalRisk(PrCareMessage),
    /// A person asked, from For you, for CoderHelm's revert pull request of
    /// a merge that turned the default branch red or failed a deploy
    /// (`worker::passes::foryou_revert`). Never merged by CoderHelm.
    #[serde(rename = "foryou_revert")]
    ForYouRevert(ForYouRevertMessage),
    /// Setup: read one repo of a run and plan its settings (`crate::setup`);
    /// a run in auto mode applies the plan when it is made.
    #[serde(rename = "setup_analyze")]
    SetupAnalyze(SetupAnalyzeMessage),
    /// Security fixes (`common::security_fixes`): a Dependabot alert or a
    /// GitHub advisory arrived, a default branch's dependencies changed, or
    /// a person asked for a check now. The scheduled work rides on the
    /// review-reminder tick.
    #[serde(rename = "security_event")]
    SecurityEvent(SecurityEventMessage),
    /// Async post-merge health check (self-scheduled with SQS delay). Waits for
    /// the base-branch deploy checks to complete, then alerts only on failures
    /// that are NEW vs. the pre-merge baseline.
    #[serde(rename = "health_check")]
    HealthCheck(HealthCheckMessage),
    /// Watching a merged change after it deploys (`crate::after_deploy`):
    /// what should change is written down when the pull request opens, the
    /// watch starts at its merge, and the sweep sends each look.
    #[serde(rename = "after_deploy")]
    AfterDeploy(AfterDeployMessage),
    /// Armed auto-merge (self-scheduled). Merges the PR only once BOTH keys are
    /// present (bot APPROVE + human approval) AND every CI check is green — waits
    /// for pending checks (e.g. a staging deploy); never merges on failing CI.
    #[serde(rename = "await_merge")]
    AwaitMerge(AwaitMergeMessage),
    /// A pull request's release steps (self-scheduled): the dry runs, the
    /// expand migration per environment, the deploys, the production tag,
    /// the contract migration after the production deploy, the cache purge.
    /// Each is gated by the team's agent permissions, waited for and
    /// verified (`worker::passes::release_run`).
    #[serde(rename = "release_steps")]
    ReleaseSteps(ReleaseStepsMessage),
    /// Hosted side of hybrid: forward a held event to a self-hosted install
    /// again (self-scheduled with SQS delay, about 24 hours of backoff).
    #[serde(rename = "relay_retry")]
    RelayRetry(RelayRetryMessage),
    /// Hosted side of hybrid: an install's relay is paid again, so the
    /// events held for it (up to 24 hours) are forwarded, in order.
    #[serde(rename = "relay_replay")]
    RelayReplay(RelayReplayMessage),
    /// A verified Stripe event for one team (`common::billing::webhook`):
    /// the worker reconciles the team from Stripe and runs the outbox
    /// (`common::billing::events`).
    #[serde(rename = "billing_event")]
    BillingEvent(crate::billing::webhook::BillingEventMessage),
    /// The daily billing sweep (EventBridge, 06:00 UTC;
    /// `common::billing::sweep`).
    #[serde(rename = "billing_sweep")]
    BillingSweep,
    /// The team's work waiting on the Free plan may start: it moved to Team,
    /// a model key was saved, or the month turned
    /// (`common::billing::plan_effects`, `worker::passes::plan_wake`).
    #[serde(rename = "plan_wake")]
    PlanWake(PlanWakeMessage),
    /// Read a voyage's sources with the code and App map and draft its
    /// breakdown (`worker::passes::voyage_read`).
    #[serde(rename = "voyage_read")]
    VoyageRead(VoyageReadMessage),
    /// An event for the team's webhook endpoints (`crate::webhooks`), put on
    /// the webhooks queue by `emit_event` wherever the work happened.
    #[serde(rename = "webhook_emit")]
    WebhookEmit(WebhookEmitMessage),
    /// One more try at a webhook delivery (self-scheduled with SQS delay;
    /// a wait longer than SQS allows is carried by `due_at`).
    #[serde(rename = "webhook_send")]
    WebhookSend(WebhookSendMessage),
    /// Something happened in a chat, or to a run asked for in one
    /// (`crate::chat_apps`), put on the webhooks queue. The worker hands it
    /// back to the gateway, signed.
    #[serde(rename = "chat_turn")]
    ChatTurn(crate::chat_apps::turn::Turn),
    /// Coalesced release-tag sweep (self-scheduled with SQS delay). One is armed
    /// per repo by the first merge in a batch window; later merges in the window
    /// fold into it. When it fires it cuts ONE release tag at the default
    /// branch's current HEAD — skipping if that commit is already tagged.
    #[serde(rename = "tag_sweep")]
    TagSweep(TagSweepMessage),
    /// A branch was force-pushed (rebased): CoderHelm's open pull requests
    /// stacked on it get their own change rebuilt on its new head, one at
    /// a time (`worker::passes::restack`).
    #[serde(rename = "restack")]
    Restack(RestackMessage),
    /// A pull request merged: the open pull requests based on its branch
    /// move to its base, and the branch goes when it is CoderHelm's
    /// (`worker::passes::dead_base`).
    #[serde(rename = "stack_merged")]
    StackMerged(StackMergedMessage),
    /// Release notes for a release tag CoderHelm just cut (or a re-send from the
    /// dashboard): GitHub Release + Confluence changelog entry + IT email.
    #[serde(rename = "release_notes")]
    ReleaseNotes(ReleaseNotesMessage),
    /// Code-graph index pass: full (on enable / repair) or incremental (a push
    /// to the default branch re-indexes only the changed files).
    #[serde(rename = "graph_index")]
    GraphIndex(GraphIndexMessage),
    /// One step of a team's app map: Floorplan run in the sandbox, its model
    /// jobs on the team's model (`worker::passes::app_map`).
    #[serde(rename = "app_map")]
    AppMap(AppMapMessage),
    /// Read the test reports of a finished workflow run or an upload.
    #[serde(rename = "test_ingest")]
    TestIngest(crate::e2e::messages::TestIngest),
    /// Fix a flaky test, generate a recommended test, or file a ticket.
    #[serde(rename = "test_action")]
    TestAction(crate::e2e::messages::TestAction),
    /// Read a connected skill repository's default branch again (a push to
    /// it, a new connection, or an admin's "Sync now").
    #[serde(rename = "skill_sync")]
    SkillSync(crate::skills::SkillSyncMessage),
    /// The one PascalCase tag on the wire. It was left without a rename when
    /// it was added; gateway and worker agree on it, so it is pinned as is.
    #[serde(rename = "SkillAsk")]
    SkillAsk(crate::skills::SkillAskMessage),
    /// Daily (EventBridge → SQS): archive to S3, then delete, DLQ messages the
    /// worker can't read once they are `crate::dlq::CLEANUP_AFTER_DAYS` old.
    #[serde(rename = "dlq_cleanup")]
    DlqCleanup,
    /// Every 15 minutes (EventBridge → SQS): queue a sync for each knowledge
    /// source whose next scheduled sync is due.
    #[serde(rename = "knowledge_sync_sweep")]
    KnowledgeSyncSweep,
    /// Sync one knowledge source (queued by the sweep).
    #[serde(rename = "knowledge_sync")]
    KnowledgeSync(crate::knowledge::sources::SyncMessage),
    /// Copy a team's chosen knowledge bases into its Bedrock knowledge base
    /// (`crate::knowledge::bedrock_sync`): queued by "Sync now", by saving
    /// the settings and by the knowledge sweep.
    #[serde(rename = "bedrock_sync")]
    BedrockSync(crate::knowledge::bedrock_sync::SyncMessage),
    /// The Monday weekly summary emails (EventBridge → SQS). Sends nothing
    /// unless WEEKLY_SUMMARY_ENABLED is true.
    #[serde(rename = "weekly_summary")]
    WeeklySummary,
    /// Read a team's earlier deploys CoderHelm started from GitHub's run
    /// history (asked for by the analytics page, continued until done).
    #[serde(rename = "deploy_stats_backfill")]
    DeployStatsBackfill(DeployStatsBackfillMessage),
    /// Record one completed workflow run CoderHelm may have started, when it
    /// deployed (`common::deploy_stats`).
    #[serde(rename = "deploy_run")]
    DeployRun(DeployRunMessage),
    /// One test weekly summary for a team, to one address only.
    #[serde(rename = "weekly_summary_test")]
    WeeklySummaryTest(WeeklySummaryTestMessage),
    /// Daily (EventBridge → SQS): compare our recorded usage with Anthropic's
    /// usage and cost report. Off unless the admin-key secret exists.
    #[serde(rename = "usage_reconcile")]
    UsageReconcile(UsageReconcileMessage),
    /// A model call whose usage couldn't be written when it was made (the
    /// worker or gateway queued it, `crate::usage::SqsFallback`). Added to
    /// the team's counters once, ever, by its call id.
    #[serde(rename = "usage_record")]
    UsageRecord(crate::usage::CallRecord),
    /// A lesson on where a fix belonged: CoderHelm's PR was closed without
    /// merging, or a person said the fix was outside the code.
    #[serde(rename = "lesson")]
    Lesson(LessonMessage),
    /// Hourly (EventBridge → SQS): start fix runs for new log findings of
    /// teams that turned automatic fixes on. Does nothing for anyone else.
    #[serde(rename = "log_autofix")]
    LogAutofix,
    /// Daily (EventBridge, then SQS): check every connected AWS account's role
    /// against this release's permissions and tell each team once when an
    /// update is needed.
    #[serde(rename = "aws_permissions_sweep")]
    AwsPermissionsSweep,
    /// People pushed back on a CoderHelm review (a reply, a dismissal, a close
    /// over its change request): judge whether the reviewer was wrong.
    #[serde(rename = "review_lesson")]
    ReviewLesson(ReviewLessonMessage),
    /// CoderHelm's PR closed: score what happened to it (`crate::rewards`).
    #[serde(rename = "reward_outcome")]
    RewardOutcome(crate::rewards::RewardOutcomeMessage),
    /// Prove a run's pull request on a simulator (`crate::ui_proof::expo`):
    /// its label was added, or the watch found the head without a proof.
    #[serde(rename = "expo_proof")]
    ExpoProof(ExpoProofMessage),
    /// A repository's team memory is still in the file an older release
    /// wrote, or that release changed it since: move it over.
    #[serde(rename = "memory_move")]
    MemoryMove(MemoryMoveMessage),
    /// A person commented on a ticket CoderHelm worked on: read what the
    /// comment is before anything runs.
    #[serde(rename = "jira_comment")]
    JiraComment(JiraCommentMessage),
    /// Every few minutes (EventBridge → SQS): send again the work kept while
    /// a team's agents were paused, once the pause has ended (an until-time
    /// passing needs nobody to click anything).
    #[serde(rename = "agent_resume_sweep")]
    AgentResumeSweep,
    /// On deploy and every 15 minutes (EventBridge, then SQS): runs left
    /// failed on an error CoderHelm now gets past by itself (transient, or a
    /// state it repairs) are resumed from their checkpoint, at most once per
    /// run per deploy (the worker's `passes::recover`).
    #[serde(rename = "self_heal_sweep")]
    SelfHealSweep,
    /// A run waiting on a person, from the stuck-run sweep: its one
    /// reminder, or the notice for a wait the sweep just named (a run left
    /// `needs_input` with nothing asked). Sent as the usual
    /// `run.needs_input` event (`common::run_wait`).
    #[serde(rename = "run_waiting")]
    RunWaiting(RunWaitingMessage),
    /// A run waiting for the install's setup item "AWS role reads"
    /// (`awaiting_setup`, `crate::role_wait`): re-check the role, and go on
    /// once it reads (self-scheduled with SQS delay; the daily role check
    /// sends one too).
    #[serde(rename = "role_reads_wait")]
    RoleReadsWait(RoleReadsWaitMessage),
    /// A pull request of the team merged, closed or reopened: its runs
    /// waiting for another change (`awaiting_change`, `crate::change_wait`)
    /// read their dependency again, and a run stopped because that change
    /// closed waits for it again (the self-heal sweep checks every 15
    /// minutes too).
    #[serde(rename = "change_wait_check")]
    ChangeWaitCheck(ChangeWaitCheckMessage),
    /// Read a team's open pull requests into their records
    /// (`pr_record`): at install, and when repositories are added.
    #[serde(rename = "pr_records_sync")]
    PrRecordsSync(PrRecordsSyncMessage),
    /// One plugin run: a brief, a schedule or a release (see
    /// `plugins::run`).
    #[serde(rename = "plugin_run")]
    PluginRun(PluginRunMessage),
    /// Run an approved draft's consequential tool (now, or when its one-off
    /// schedule fires).
    #[serde(rename = "plugin_publish")]
    PluginPublish(PluginPublishMessage),
    /// Read a plugin source again, and offer its plugins' new versions (a
    /// push webhook, or an admin's "Sync now").
    #[serde(rename = "plugin_sync")]
    PluginSync(PluginSyncMessage),
    /// Every 15 minutes (EventBridge → SQS): poll the plugin sources that
    /// no webhook covers.
    #[serde(rename = "plugin_sweep")]
    PluginSweep,
    /// Every 15 minutes (EventBridge → SQS), hosted side of hybrid only:
    /// check every `{name}.coderhelm.com` still points only where CoderHelm
    /// put it, and park the ones that don't (common::hybrid::name_check).
    #[serde(rename = "hybrid_name_check")]
    HybridNameCheck,
    /// Every few minutes on a self-hosted install (EventBridge, through SQS): send
    /// support tickets that didn't reach CoderHelm yet, and bring support's
    /// answers back (common::support_relay).
    #[serde(rename = "support_sync")]
    SupportSync,
    /// A plugin's recurring `schedule` trigger fired.
    #[serde(rename = "plugin_trigger")]
    PluginTrigger(PluginTriggerMessage),
    /// Read a published draft's numbers back, as a lesson for later runs.
    #[serde(rename = "plugin_results")]
    PluginResults(PluginResultsMessage),
    /// An alert episode's later check (self-scheduled with SQS delay): did
    /// the alarm stay clear through its quiet window, or is a daily reminder
    /// due (`crate::alert_episodes`).
    #[serde(rename = "alert_episode_check")]
    AlertEpisodeCheck(AlertEpisodeCheckMessage),
    /// One run of a scheduled skill: its EventBridge schedule fired, or an
    /// admin pressed Run now (`crate::skill_runs`).
    #[serde(rename = "skill_run")]
    SkillRun(crate::skill_runs::SkillRunMessage),
    /// A task that starts by itself: its schedule, its event or its webhook
    /// fired (`crate::auto_tasks`).
    #[serde(rename = "auto_task")]
    AutoTask(crate::auto_tasks::Fire),
    /// Read the plans and pull requests of a sprint's items for what they add
    /// and use, and keep the facts by head (`crate::course_facts`).
    #[serde(rename = "course_facts")]
    CourseFacts(CourseFactsMessage),
    /// Make how CoderHelm would do one ticket, because a person asked
    /// (`crate::ticket_approach`). Never sent by anything automatic.
    #[serde(rename = "ticket_approach")]
    TicketApproach(crate::ticket_approach::ApproachMessage),
}

/// One batch of items whose plan or pull request Navigator reads for facts.
#[derive(Serialize, Deserialize, Debug, Clone, Default)]
pub struct CourseFactsMessage {
    pub team_id: String,
    pub installation_id: u64,
    pub items: Vec<CourseFactsItem>,
}

/// One item to read: the ticket, and where its plan and pull request are.
#[derive(Serialize, Deserialize, Debug, Clone, Default)]
pub struct CourseFactsItem {
    /// The Jira key (`ACME-247`).
    pub key: String,
    /// The repository the item mainly changes (`owner/name`).
    #[serde(default)]
    pub repo: String,
    /// Read the plan of the item's run (its `tasks.md` and `design.md`).
    #[serde(default)]
    pub plan: bool,
    /// The item's pull request, with its head commit as the engine knows it:
    /// an unchanged head is never read again.
    #[serde(default)]
    pub pr_repo: String,
    #[serde(default)]
    pub pr_number: u64,
    #[serde(default)]
    pub pr_head_sha: String,
}

/// One later check of an alert episode. A wait longer than SQS allows chains:
/// each hop waits up to 900s and lowers `delay_remaining_secs`.
#[derive(Serialize, Deserialize, Debug, Clone, Default)]
pub struct AlertEpisodeCheckMessage {
    pub team_id: String,
    pub topic_arn: String,
    /// The alert's identity on the topic (a CloudWatch alarm's ARN).
    pub fingerprint: String,
    /// `clear` or `remind`.
    pub check: String,
    /// What the check is about: the OK's alert id (`clear`), or when the
    /// episode last posted, in epoch seconds (`remind`). A check whose
    /// episode moved on does nothing.
    pub token: String,
    #[serde(default)]
    pub delay_remaining_secs: u64,
}

/// One plugin run. `hash` is the plugin version it was asked against; the
/// run refuses when the plugin moved to another version meanwhile.
#[derive(Serialize, Deserialize, Debug, Clone, Default)]
pub struct PluginRunMessage {
    pub team_id: String,
    pub run_id: String,
    pub plugin_id: String,
    #[serde(default)]
    pub hash: String,
    /// `manual`, `schedule` or `release`.
    pub trigger: String,
    /// The brief form's values, or the release's notes.
    #[serde(default)]
    pub inputs: std::collections::BTreeMap<String, serde_json::Value>,
    /// The repository the run is about, when there is one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub repo: Option<String>,
    /// An email, `slack:<user>`, `teams:<user>`, `schedule` or `release`.
    pub requested_by: String,
    /// The agent the trigger names.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent: Option<String>,
}

/// Publish one approved draft version.
#[derive(Serialize, Deserialize, Debug, Clone, Default)]
pub struct PluginPublishMessage {
    pub team_id: String,
    pub artifact_id: String,
    pub version: u32,
    pub approval_id: String,
}

/// Sync a plugin source (and offer its plugins' new versions), or one
/// installed plugin. `reason`: `webhook`, `admin` or `poll`.
#[derive(Serialize, Deserialize, Debug, Clone, Default)]
pub struct PluginSyncMessage {
    pub team_id: String,
    #[serde(default)]
    pub source_id: String,
    #[serde(default)]
    pub plugin_id: String,
    #[serde(default)]
    pub force: bool,
    #[serde(default)]
    pub reason: String,
}

/// A plugin's recurring schedule fired: trigger `trigger` of its manifest.
#[derive(Serialize, Deserialize, Debug, Clone, Default)]
pub struct PluginTriggerMessage {
    pub team_id: String,
    pub plugin_id: String,
    pub trigger: usize,
}

/// Read a published draft's results.
#[derive(Serialize, Deserialize, Debug, Clone, Default)]
pub struct PluginResultsMessage {
    pub team_id: String,
    pub artifact_id: String,
}

/// A ticket comment to read (gateway → worker). `action` is what it would
/// start if it asks for work: a ticket run, or feedback on the open PR.
#[derive(Serialize, Deserialize, Debug, Default)]
pub struct JiraCommentMessage {
    pub team_id: String,
    pub installation_id: u64,
    pub ticket_id: String,
    #[serde(default)]
    pub title: String,
    /// The ticket's latest run.
    pub run_id: String,
    pub run_status: String,
    #[serde(default)]
    pub pr_number: u64,
    #[serde(default)]
    pub repo_owner: String,
    #[serde(default)]
    pub repo_name: String,
    pub author: String,
    pub comment: String,
    /// The tracker's id for the comment.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub comment_id: String,
    /// The ticket's content hash now.
    #[serde(default)]
    pub context_hash: String,
    #[serde(default)]
    pub action: Option<Box<WorkerMessage>>,
    /// The ticket's run waits on a person and a comment answers its wait
    /// (`run_wake::wakes`): the comment resumes it, whatever its words,
    /// unless it only reports status or says the work is done elsewhere.
    /// `None` from a gateway that didn't say: a `needs_input` or `failed`
    /// run is then taken as waiting for the answer.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resumes: Option<bool>,
    /// What the waiting run asked for (its wait's action), so the comment
    /// is read as the answer to it.
    #[serde(default)]
    pub waiting_for: String,
    /// How often it was sent again because the model couldn't read it.
    #[serde(default, skip_serializing_if = "is_zero_u32")]
    pub model_retries: u32,
}

/// A lesson job (gateway on a closed PR, or the feedback pass on a comment).
#[derive(Serialize, Deserialize, Debug, Clone, Default)]
pub struct LessonMessage {
    pub team_id: String,
    pub installation_id: u64,
    pub run_id: String,
    pub repo_owner: String,
    pub repo_name: String,
    #[serde(default)]
    pub pr_number: u64,
    /// `pr_closed` or `comment`.
    pub trigger: String,
    /// The lesson, when it was already judged (a comment, or a retry).
    #[serde(default)]
    pub lesson: Option<String>,
    /// The system the fix belonged in, when it was already judged.
    #[serde(default)]
    pub lesson_where: Option<String>,
    /// Retries while another run held the repository's memory.
    #[serde(default)]
    pub attempts: u32,
    /// GitHub held or refused the lesson's requests: when it goes on, and
    /// how often it waited (`crate::github_wait`).
    #[serde(
        default,
        skip_serializing_if = "crate::github_wait::GitHubWait::is_idle"
    )]
    pub github_wait: crate::github_wait::GitHubWait,
}

/// A judgment of people's pushback on a CoderHelm review (gateway → worker,
/// after a quiet period). Only the job for the PR's latest event judges.
#[derive(Serialize, Deserialize, Debug, Clone, Default)]
pub struct ReviewLessonMessage {
    pub team_id: String,
    pub installation_id: u64,
    pub repo_owner: String,
    pub repo_name: String,
    pub pr_number: u64,
    /// What started it (`crate::review_lessons::TRIGGER_*`).
    #[serde(default)]
    pub trigger: String,
    /// The event's time (ms) on the PR's pending record.
    #[serde(default)]
    pub event_at: i64,
}

#[derive(Serialize, Deserialize, Debug, Default)]
pub struct UsageReconcileMessage {
    /// `YYYY-MM-DD` (UTC) to compare; empty = yesterday.
    #[serde(default)]
    pub day: String,
}

impl WorkerMessage {
    /// What every model call made while handling this message is also named
    /// for on the hourly usage rows (`crate::usage::with_subject`): the pull
    /// request of a review, the ticket of a run. A call made for a run is
    /// named by the run when the message has no subject; "" names nothing.
    pub fn usage_subject(&self) -> String {
        match self {
            WorkerMessage::Review(m) => {
                format!("pr_{}/{}#{}", m.repo_owner, m.repo_name, m.pr_number)
            }
            WorkerMessage::Ticket(t) => format!("ticket_{}", t.ticket_id),
            _ => String::new(),
        }
    }

    /// The usage feature every model call made while handling this message
    /// is counted under (`crate::usage::feature`). Every message names one:
    /// none is [`crate::usage::feature::OTHER`], which a test holds.
    pub fn usage_feature(&self) -> &'static str {
        use crate::usage::feature as f;
        match self {
            WorkerMessage::Ticket(t) if crate::security_fixes::is_ticket(&t.ticket_id) => {
                f::SECURITY_FIX
            }
            WorkerMessage::Ticket(t)
                if matches!(t.source, TicketSource::Alert)
                    && !crate::voyage_run::is_voyage_run(t) =>
            {
                f::ALERT
            }
            WorkerMessage::Feedback(m) if crate::security_fixes::is_ticket(&m.security_ticket) => {
                f::SECURITY_FIX
            }
            WorkerMessage::Ticket(_)
            | WorkerMessage::Resume(_)
            | WorkerMessage::MarkReady(_)
            | WorkerMessage::ExpoProof(_)
            | WorkerMessage::Restack(_) => f::RUN,
            WorkerMessage::Feedback(_) | WorkerMessage::JiraComment(_) => f::FEEDBACK,
            WorkerMessage::Lesson(_)
            | WorkerMessage::RewardOutcome(_)
            | WorkerMessage::MemoryMove(_) => f::MEMORY,
            WorkerMessage::Onboard(_) | WorkerMessage::SetupAnalyze(_) => f::ONBOARD,
            WorkerMessage::PlanExecute(_)
            | WorkerMessage::PlanTaskContinue(_)
            | WorkerMessage::VoyageRead(_)
            | WorkerMessage::VoyageAbandon(_)
            | WorkerMessage::VoyageAdvance(_) => f::PLAN,
            WorkerMessage::InfraAnalyze(_) => f::INFRA,
            WorkerMessage::Review(_)
            | WorkerMessage::ReviewLesson(_)
            | WorkerMessage::ReviewReminder
            | WorkerMessage::ReviewSweep
            | WorkerMessage::ReviewTidy(_)
            | WorkerMessage::CustomerGuard(_)
            | WorkerMessage::StalePrsPreview(_)
            | WorkerMessage::PrCare(_)
            | WorkerMessage::ApprovalRisk(_) => f::REVIEW,
            WorkerMessage::ForYouRevert(_) => f::RUN,
            WorkerMessage::SecurityEvent(_) => f::SECURITY,
            WorkerMessage::SkillSync(_) => f::SKILL_SYNC,
            WorkerMessage::SkillAsk(_) => f::AGENT_ASK,
            WorkerMessage::ReleaseNotes(_) | WorkerMessage::TagSweep(_) => f::RELEASE_NOTES,
            WorkerMessage::TestIngest(_) | WorkerMessage::TestAction(_) => f::TESTS,
            WorkerMessage::ToolProposals(_) => f::LIVE_SOURCES,
            WorkerMessage::AppMap(_) => f::APP_MAP,
            WorkerMessage::KnowledgeSync(_) => f::EMBEDDING,
            WorkerMessage::BedrockSync(_) | WorkerMessage::KnowledgeSyncSweep => f::EMBEDDING,
            WorkerMessage::HiddenSuggest(_) => f::DATA_SOURCE,
            WorkerMessage::CourseFacts(_) => f::NAVIGATOR,
            WorkerMessage::TicketApproach(_) => f::APPROACH,
            WorkerMessage::AlertEpisodeCheck(_) => f::ALERT,
            WorkerMessage::LogAutofix => f::LOG_ANALYSIS,
            // Runs that go on by themselves.
            WorkerMessage::RunWaiting(_)
            | WorkerMessage::RoleReadsWait(_)
            | WorkerMessage::AgentResumeSweep
            | WorkerMessage::SelfHealSweep
            | WorkerMessage::LocalLand(_)
            | WorkerMessage::LocalTick(_)
            | WorkerMessage::LocalNotice(_) => f::RUN,
            // A pull request after it opened: bringing its base in, writing
            // its description again, its merge, its release and the check
            // after it.
            WorkerMessage::AwaitMerge(_)
            | WorkerMessage::ReleaseSteps(_)
            | WorkerMessage::HealthCheck(_)
            | WorkerMessage::AfterDeploy(_)
            | WorkerMessage::StackMerged(_)
            | WorkerMessage::ChangeWaitCheck(_) => f::FEEDBACK,
            // Records, deliveries and sweeps. They call no model today; one
            // that starts to is counted here by name, never as unnamed.
            WorkerMessage::RelayRetry(_)
            | WorkerMessage::RelayReplay(_)
            | WorkerMessage::BillingEvent(_)
            | WorkerMessage::BillingSweep
            | WorkerMessage::PlanWake(_)
            | WorkerMessage::WebhookEmit(_)
            | WorkerMessage::WebhookSend(_)
            | WorkerMessage::ChatTurn(_)
            | WorkerMessage::GraphIndex(_)
            | WorkerMessage::WeeklySummary
            | WorkerMessage::DeployStatsBackfill(_)
            | WorkerMessage::DeployRun(_)
            | WorkerMessage::WeeklySummaryTest(_)
            | WorkerMessage::UsageReconcile(_)
            | WorkerMessage::UsageRecord(_)
            | WorkerMessage::DlqCleanup
            | WorkerMessage::PrRecordsSync(_)
            | WorkerMessage::AwsPermissionsSweep
            | WorkerMessage::HybridNameCheck
            | WorkerMessage::SupportSync => f::UPKEEP,
            WorkerMessage::PluginRun(_)
            | WorkerMessage::PluginPublish(_)
            | WorkerMessage::PluginSync(_)
            | WorkerMessage::PluginSweep
            | WorkerMessage::PluginTrigger(_)
            | WorkerMessage::PluginResults(_) => f::PLUGIN,
            WorkerMessage::SkillRun(_) => f::SKILL_RUN,
            // The start itself calls no model: its run is counted as one.
            WorkerMessage::AutoTask(_) => f::RUN,
        }
    }

    /// The run whose record this message's model calls are added to: the
    /// run it belongs to (`run_ref`), and the messages that go on with a run
    /// the ceiling doesn't count (marking its pull request ready, waiting on
    /// it). A ticket's first message has no run yet: it binds its own once
    /// the record is written (`common::usage::bind_run`).
    pub fn usage_run_ref(&self) -> Option<(&str, &str)> {
        match self {
            WorkerMessage::MarkReady(m) => Some((m.team_id.as_str(), m.run_id.as_str())),
            WorkerMessage::RunWaiting(m) => Some((m.team_id.as_str(), m.run_id.as_str())),
            WorkerMessage::RoleReadsWait(m) => Some((m.team_id.as_str(), m.run_id.as_str())),
            WorkerMessage::ReleaseSteps(m) => Some((m.team_id.as_str(), m.run_id.as_str())),
            other => other.run_ref(),
        }
        .filter(|(_, r)| !r.is_empty())
    }

    /// Work that runs an agent for one team, as (team, what it is, run id):
    /// what "Pause all agents" holds back. Sweeps and bookkeeping aren't.
    /// The run a message belongs to, for the entry guard (`run_ceiling`): a
    /// continuation or retry of a ticket run, a resume, a feedback round. A
    /// ticket's first message has no run yet, and a person's Retry starts a new
    /// one. No catch-all on purpose: a new message kind doesn't compile until it
    /// says which it is.
    pub fn run_ref(&self) -> Option<(&str, &str)> {
        match self {
            WorkerMessage::Ticket(t) => t
                .continuation_run_id
                .as_deref()
                .filter(|r| !r.is_empty() && t.same_run())
                .map(|r| (t.team_id.as_str(), r)),
            WorkerMessage::Feedback(m) => Some((m.team_id.as_str(), m.run_id.as_str())),
            WorkerMessage::Resume(m) => Some((m.team_id.as_str(), m.run_id.as_str())),
            WorkerMessage::LocalLand(m) => Some((m.team_id.as_str(), m.run_id.as_str())),
            WorkerMessage::LocalTick(m) => Some((m.team_id.as_str(), m.run_id.as_str())),
            WorkerMessage::ExpoProof(m) => {
                (!m.run_id.is_empty()).then_some((m.team_id.as_str(), m.run_id.as_str()))
            }
            WorkerMessage::LocalNotice(_) => None,
            WorkerMessage::ToolProposals(_)
            | WorkerMessage::HiddenSuggest(_)
            | WorkerMessage::Onboard(_)
            | WorkerMessage::MarkReady(_)
            | WorkerMessage::PlanExecute(_)
            | WorkerMessage::PlanTaskContinue(_)
            | WorkerMessage::VoyageAdvance(_)
            | WorkerMessage::VoyageAbandon(_)
            | WorkerMessage::InfraAnalyze(_)
            | WorkerMessage::Review(_)
            | WorkerMessage::ReviewReminder
            | WorkerMessage::ReviewSweep
            | WorkerMessage::ReviewTidy(_)
            | WorkerMessage::CustomerGuard(_)
            | WorkerMessage::StalePrsPreview(_)
            | WorkerMessage::PrCare(_)
            | WorkerMessage::ApprovalRisk(_)
            | WorkerMessage::ForYouRevert(_)
            | WorkerMessage::SetupAnalyze(_)
            | WorkerMessage::SecurityEvent(_)
            | WorkerMessage::HealthCheck(_)
            | WorkerMessage::AfterDeploy(_)
            | WorkerMessage::AwaitMerge(_)
            | WorkerMessage::ReleaseSteps(_)
            | WorkerMessage::RelayRetry(_)
            | WorkerMessage::RelayReplay(_)
            | WorkerMessage::BillingEvent(_)
            | WorkerMessage::BillingSweep
            | WorkerMessage::PlanWake(_)
            | WorkerMessage::VoyageRead(_)
            | WorkerMessage::WebhookEmit(_)
            | WorkerMessage::WebhookSend(_)
            | WorkerMessage::ChatTurn(_)
            | WorkerMessage::TagSweep(_)
            | WorkerMessage::Restack(_)
            | WorkerMessage::ReleaseNotes(_)
            | WorkerMessage::GraphIndex(_)
            | WorkerMessage::AppMap(_)
            | WorkerMessage::TestIngest(_)
            | WorkerMessage::TestAction(_)
            | WorkerMessage::SkillSync(_)
            | WorkerMessage::SkillAsk(_)
            | WorkerMessage::DlqCleanup
            | WorkerMessage::KnowledgeSyncSweep
            | WorkerMessage::KnowledgeSync(_)
            | WorkerMessage::BedrockSync(_)
            | WorkerMessage::WeeklySummary
            | WorkerMessage::DeployStatsBackfill(_)
            | WorkerMessage::DeployRun(_)
            | WorkerMessage::WeeklySummaryTest(_)
            | WorkerMessage::UsageReconcile(_)
            | WorkerMessage::UsageRecord(_)
            | WorkerMessage::Lesson(_)
            | WorkerMessage::LogAutofix
            | WorkerMessage::AwsPermissionsSweep
            | WorkerMessage::ReviewLesson(_)
            | WorkerMessage::RewardOutcome(_)
            | WorkerMessage::MemoryMove(_)
            | WorkerMessage::JiraComment(_)
            | WorkerMessage::AgentResumeSweep
            | WorkerMessage::SelfHealSweep
            | WorkerMessage::RunWaiting(_)
            | WorkerMessage::RoleReadsWait(_)
            | WorkerMessage::ChangeWaitCheck(_)
            | WorkerMessage::PrRecordsSync(_)
            | WorkerMessage::StackMerged(_)
            | WorkerMessage::PluginRun(_)
            | WorkerMessage::PluginPublish(_)
            | WorkerMessage::PluginSync(_)
            | WorkerMessage::PluginSweep
            | WorkerMessage::HybridNameCheck
            | WorkerMessage::SupportSync
            | WorkerMessage::AlertEpisodeCheck(_)
            | WorkerMessage::CourseFacts(_)
            | WorkerMessage::TicketApproach(_)
            | WorkerMessage::PluginTrigger(_)
            | WorkerMessage::PluginResults(_)
            | WorkerMessage::SkillRun(_)
            | WorkerMessage::AutoTask(_) => None,
        }
    }

    pub fn agent_work(&self) -> Option<(&str, String, String)> {
        match self {
            WorkerMessage::Ticket(t) => Some((
                &t.team_id,
                format!(
                    "Run for {}: {}",
                    t.ticket_id,
                    crate::truncate_str(&t.title, 120)
                ),
                t.continuation_run_id.clone().unwrap_or_default(),
            )),
            WorkerMessage::Feedback(m) => Some((
                &m.team_id,
                format!("Feedback on pull request #{}", m.pr_number),
                m.run_id.clone(),
            )),
            WorkerMessage::Resume(m) => Some((&m.team_id, "Resume a run".into(), m.run_id.clone())),
            WorkerMessage::Review(m) => Some((
                &m.team_id,
                format!(
                    "Review of {}/{} #{}",
                    m.repo_owner, m.repo_name, m.pr_number
                ),
                String::new(),
            )),
            WorkerMessage::PlanExecute(m) => {
                Some((&m.team_id, format!("Plan {}", m.plan_id), String::new()))
            }
            WorkerMessage::PlanTaskContinue(m) => Some((
                &m.team_id,
                format!("Plan {} tasks", m.plan_id),
                String::new(),
            )),
            WorkerMessage::JiraComment(m) => {
                Some((&m.team_id, "A ticket comment".into(), String::new()))
            }
            WorkerMessage::SkillAsk(m) => {
                Some((&m.team_id, "Try a team agent".into(), String::new()))
            }
            WorkerMessage::TestAction(m) => Some((&m.team_id, "A test fix".into(), String::new())),
            WorkerMessage::PluginRun(m) => Some((
                &m.team_id,
                format!("Plugin {} run", m.plugin_id),
                m.run_id.clone(),
            )),
            WorkerMessage::SkillRun(m) => Some((
                &m.team_id,
                format!("Skill run of schedule {}", m.schedule_id),
                m.run_id.clone(),
            )),
            _ => None,
        }
    }
}

/// One security event (`common::security_fixes`). Small on purpose: the
/// worker reads the alert or advisory itself.
#[derive(Serialize, Deserialize, Debug, Clone, Default)]
pub struct SecurityEventMessage {
    /// Empty for a global advisory delivered without an installation: every
    /// team with security fixes on.
    pub team_id: String,
    #[serde(default)]
    pub installation_id: u64,
    /// `dependabot_alert`, `security_advisory`, `push`, `scan`, `fix`, or
    /// one of the release kinds (`common::security_release`): `pr` (a
    /// pull request closed or reopened), `run` (a fix run a person
    /// cancelled or closed) and `retry` (a person's Retry of a fix run
    /// whose pull request is gone).
    pub kind: String,
    /// `owner/name`; empty for a scan of every repository.
    #[serde(default)]
    pub repo: String,
    /// The webhook's action (`created`, `fixed`, `withdrawn`, ...).
    #[serde(default)]
    pub action: String,
    #[serde(default)]
    pub alert_number: u64,
    #[serde(default)]
    pub ghsa_id: String,
    /// `fix`: the findings a person asked fix pull requests for, whose run
    /// slots the gateway already took.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub finding_ids: Vec<String>,
    /// `fix`: who asked (their email).
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub requested_by: String,
    /// `fix`: how the picked findings combine into pull requests.
    #[serde(default)]
    pub combine: crate::security_fixes::Combine,
    /// `pr`: the pull request's number (in `repo`).
    #[serde(default, skip_serializing_if = "is_zero_u64")]
    pub pr_number: u64,
    /// `run` and `retry`: the fix run's ticket (`SEC-...`).
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub ticket: String,
    /// `fix` and `infrastructure_fix`: where the person chose to run it
    /// ("Run on"), as the run message's `route_override` (`cloud` or a
    /// one-off machine route the gateway checked); `None`: the team's
    /// "Where work runs".
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub route_override: Option<String>,
}

/// One pull request whose CoderHelm reviews and threads are tidied
/// (`crate::review_supersede::tidy`).
#[derive(Serialize, Deserialize, Debug, Clone, Default, PartialEq, Eq)]
pub struct ReviewTidyMessage {
    pub team_id: String,
    pub installation_id: u64,
    pub repo_owner: String,
    pub repo_name: String,
    pub pr_number: u64,
    /// What sent it: `push`, `checks`, `merged`, `closed`.
    pub reason: String,
}

/// One pull request proved on a simulator: a run's (`run_id`), or one a
/// person opened (`run_id` empty, `person` set).
#[derive(Serialize, Deserialize, Debug, Clone, Default, PartialEq, Eq)]
pub struct ExpoProofMessage {
    pub team_id: String,
    pub run_id: String,
    /// The label was just added: a head already proved is proved again.
    #[serde(default)]
    pub asked: bool,
    /// How many times it already waited for the head's checks.
    #[serde(default)]
    pub waited: u32,
    /// How many times its update wasn't published yet.
    #[serde(default)]
    pub missed: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub person: Option<PersonPr>,
}

/// A pull request a person opened, at the head its event was about.
#[derive(Serialize, Deserialize, Debug, Clone, Default, PartialEq, Eq)]
pub struct PersonPr {
    pub installation_id: u64,
    /// `owner/name`.
    pub repo: String,
    pub pr: u64,
    pub head: String,
}

/// One pull request the customer details guard reads (`crate::customer_guard`).
/// It carries no text: the worker reads the pull request fresh from GitHub.
#[derive(Serialize, Deserialize, Debug, Clone, Default, PartialEq, Eq)]
pub struct CustomerGuardMessage {
    pub team_id: String,
    pub installation_id: u64,
    pub repo_owner: String,
    pub repo_name: String,
    pub pr_number: u64,
    /// Tries so far that failed (GitHub or the records unreadable); each is
    /// sent again after a delay, up to a limit.
    #[serde(default, skip_serializing_if = "is_zero_u32")]
    pub attempt: u32,
}

/// One repository's stale pull request preview (`common::stale_prs`), or,
/// with `pr`, activity on one of its pull requests that takes CoderHelm's
/// stale label off at once (`worker::passes::stale_prs::on_activity`).
#[derive(Serialize, Deserialize, Debug, Clone, Default)]
pub struct StalePrsPreviewMessage {
    pub team_id: String,
    /// `owner/name`.
    pub repo: String,
    /// The pull request that saw activity (0: the repository's preview).
    #[serde(default, skip_serializing_if = "is_zero_u64")]
    pub pr: u64,
    /// What the activity was, in plain words ("a review").
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub activity: String,
}

/// One look at a pull request (`crate::pr_care`, `crate::approval_risk`).
#[derive(Serialize, Deserialize, Debug, Clone, Default)]
pub struct PrCareMessage {
    pub team_id: String,
    pub installation_id: u64,
    /// `owner/name`.
    pub repo: String,
    pub number: u64,
}

/// A revert pull request asked for from For you.
#[derive(Serialize, Deserialize, Debug, Clone, Default)]
pub struct ForYouRevertMessage {
    pub team_id: String,
    pub installation_id: u64,
    pub repo_owner: String,
    pub repo_name: String,
    /// The merged pull request to revert, and its merge commit.
    pub pr_number: u64,
    pub merge_sha: String,
    pub base_branch: String,
    /// `main_red`, `deploy_failed` or `got_worse`.
    pub cause: String,
    /// One line each: the failing checks or jobs the revert answers.
    #[serde(default)]
    pub evidence: Vec<String>,
    /// The For you item the person acted on (`main_red:acme/api`), whose
    /// claim the worker finishes with the revert's link.
    pub key: String,
}

/// One repo of a Setup run to analyze.
#[derive(Serialize, Deserialize, Debug, Clone, Default)]
pub struct SetupAnalyzeMessage {
    pub team_id: String,
    pub run_id: String,
    /// `owner/name`.
    pub repo: String,
}

/// A code-graph index job. `changed_files: None` ⇒ full index of the branch
/// head; `Some(paths)` ⇒ incremental (delete + re-extract just those files).
#[derive(Serialize, Deserialize, Debug, Clone, Default)]
pub struct GraphIndexMessage {
    pub team_id: String,
    pub installation_id: u64,
    pub repo_owner: String,
    pub repo_name: String,
    /// Branch the graph tracks (the repo's default branch).
    pub branch: String,
    #[serde(default)]
    pub changed_files: Option<Vec<String>>,
    /// Read only the repository's contracts (`common::contracts`), in full,
    /// leaving its graph and its build status as they are: the first read
    /// of a repository that has no record yet, or a dependent of a package
    /// another repository newly exposes.
    #[serde(default)]
    pub contracts_only: bool,
}

/// One step of a team's app map (`worker::passes::app_map`): `step` empty
/// starts a build (or an update), `build` builds with the model jobs'
/// answers.
#[derive(Serialize, Deserialize, Debug, Clone, Default)]
pub struct AppMapMessage {
    pub team_id: String,
    /// Unused: the map covers every repository of the team.
    #[serde(default)]
    pub repo: String,
    #[serde(default)]
    pub step: String,
    /// The build this message belongs to (`common::app_map::Status::build`);
    /// empty on a message from before builds had ids.
    #[serde(default)]
    pub build: String,
    /// Which turn of the build this message is: the worker takes it once
    /// (`common::app_map::take_turn`), so a duplicate does nothing.
    #[serde(default)]
    pub turn: u32,
}

/// A coalesced release-tag sweep. Carries only routing + the batch clock; the
/// per-repo tag config is re-read at fire time so late config edits win.
/// Write + publish release notes for one release tag. Idempotent per tag: each
/// step's result is recorded, so a retry or re-send only redoes what's missing
/// (or what `resend` asks for).
#[derive(Serialize, Deserialize, Debug, Clone, Default)]
pub struct ReleaseNotesMessage {
    pub team_id: String,
    pub installation_id: u64,
    pub repo_owner: String,
    pub repo_name: String,
    pub tag: String,
    /// Commit the tag points at.
    pub sha: String,
    /// Dashboard re-send: "" (normal run), "email" (send the email again),
    /// "all" (regenerate the notes and re-publish every step).
    #[serde(default)]
    pub resend: String,
    /// Set for tags CoderHelm didn't cut (pushed by a person or CI): only write
    /// notes when the tag's commit is on the repo's release branch.
    #[serde(default)]
    pub check_branch: bool,
    /// Failed runs so far; a failure retries with a backoff before it alerts.
    #[serde(default)]
    pub attempt: u32,
}

#[derive(Serialize, Deserialize, Debug, Clone, Default)]
pub struct TagSweepMessage {
    pub team_id: String,
    pub installation_id: u64,
    pub repo_owner: String,
    pub repo_name: String,
    /// Default/base branch whose HEAD receives the release tag.
    pub base_branch: String,
    /// PR that opened this batch window — where any health alert lands.
    pub pr_number: u64,
    /// Seconds still to wait before the sweep fires. A single SQS message delay
    /// caps at 900s (15 min), so longer windows chain, decrementing this each
    /// hop; the sweep runs when it reaches 0.
    #[serde(default)]
    pub delay_remaining_secs: u64,
    /// The window this sweep belongs to (stored on the repo's marker). The
    /// sweep that removes the marker with its own id is the one that cuts the
    /// tag, so a "Release now" and the delayed sweep never both release.
    /// Empty on sweeps armed before ids existed.
    #[serde(default)]
    pub sweep_id: String,
    /// Asked for from the dashboard: cut even when auto-tagging is off.
    #[serde(default)]
    pub manual: bool,
    /// A retry after a failed cut: the marker was already handled.
    #[serde(default)]
    pub claimed: bool,
    /// Failed cuts so far (retries back off, then the failure is recorded).
    #[serde(default)]
    pub attempt: u32,
    /// A commit that landed on the default branch (a push, whoever merged):
    /// the message opens the repository's release window, or joins the one
    /// waiting, instead of releasing.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub merged_sha: String,
    /// Looks at the branch head's CI that found it still running.
    #[serde(default)]
    pub ci_waits: u32,
}

/// An armed auto-merge job. Bound to the reviewed head; a later commit aborts it
/// (the fresh review re-arms).
#[derive(Serialize, Deserialize, Debug, Clone, Default)]
pub struct AwaitMergeMessage {
    pub team_id: String,
    pub installation_id: u64,
    pub repo_owner: String,
    pub repo_name: String,
    pub pr_number: u64,
    pub head_sha: String,
    pub base_branch: String,
    /// The PR is CoderHelm's own — forces the human-approval key on.
    #[serde(default)]
    pub self_authored: bool,
    #[serde(default)]
    pub attempts: u32,
    /// Which arming this tick belongs to. Every arming starts a new chain; a
    /// tick whose chain is no longer the record's current one stops, so one
    /// PR never runs two polling loops. Empty on a fresh arming.
    #[serde(default)]
    pub chain_id: String,
    /// Evaluations in a row that failed on an error (GitHub or DynamoDB).
    /// They are retried on their own schedule and never end the gate.
    #[serde(default)]
    pub error_retries: u32,
    /// Non-empty on a wake (`common::merge_gate::WAKE_*`): CI finished on
    /// the head, the sweep found it approved and green, or a repeat review
    /// delivery. A wake starts a chain only on the PR's current head and
    /// never while a chain is polling that head.
    #[serde(default)]
    pub wake: String,
}

/// One tick of a pull request's release steps. The steps themselves live in
/// one record per pull request; a tick whose chain is not the record's
/// current one stops, so a PR never runs two loops.
#[derive(Serialize, Deserialize, Debug, Clone, Default)]
pub struct ReleaseStepsMessage {
    pub team_id: String,
    pub installation_id: u64,
    pub repo_owner: String,
    pub repo_name: String,
    pub pr_number: u64,
    #[serde(default)]
    pub run_id: String,
    #[serde(default)]
    pub chain_id: String,
    #[serde(default)]
    pub attempts: u32,
}

/// An event for the team's webhook endpoints.
#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct WebhookEmitMessage {
    /// The event's team, at the top so a dead-lettered message is the team's.
    #[serde(default)]
    pub team_id: String,
    pub event: crate::webhooks::Event,
}

/// A run waiting on a person that the stuck-run sweep found: tell the team
/// again what it waits for.
#[derive(Serialize, Deserialize, Debug, Clone, Default, PartialEq, Eq)]
pub struct RunWaitingMessage {
    pub team_id: String,
    pub run_id: String,
    /// `reminder`: still waiting after `run_wait::REMIND_AFTER_HOURS`.
    /// `named`: it waited for nothing, and the sweep just named what for.
    /// `deadline`: a judged question went unanswered past its deadline; the
    /// worker goes ahead with its recommended default.
    #[serde(default)]
    pub why: String,
}

/// Read a team's open pull requests into their records.
#[derive(Serialize, Deserialize, Debug, Clone, Default, PartialEq, Eq)]
pub struct PrRecordsSyncMessage {
    pub team_id: String,
    pub installation_id: u64,
}

/// Read again the dependency of a team's runs waiting for another change.
#[derive(Serialize, Deserialize, Debug, Clone, Default, PartialEq, Eq)]
pub struct ChangeWaitCheckMessage {
    pub team_id: String,
    /// `owner/repo` of the pull request that moved (empty: any).
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub repo: String,
    /// The pull request that moved (0: any).
    #[serde(default)]
    pub pr: u64,
}

/// Re-check the role of a run waiting for the install's "AWS role reads"
/// item (`crate::role_wait`).
#[derive(Serialize, Deserialize, Debug, Clone, Default, PartialEq, Eq)]
pub struct RoleReadsWaitMessage {
    pub team_id: String,
    pub run_id: String,
    /// Re-checks sent so far on the fast schedule.
    #[serde(default)]
    pub polls: u32,
    /// Sent by the daily role check or by a read that worked again: it
    /// checks once and sends no next check.
    #[serde(default)]
    pub once: bool,
}

/// One webhook delivery to try (again).
#[derive(Serialize, Deserialize, Debug, Clone, Default, PartialEq, Eq)]
pub struct WebhookSendMessage {
    pub team_id: String,
    pub endpoint_id: String,
    pub event_id: String,
    /// The delivery record the attempt goes on.
    pub delivery_id: String,
    /// Unix seconds: not before this.
    #[serde(default)]
    pub due_at: i64,
}

/// The held events of an install to forward, oldest first (hosted side).
#[derive(Serialize, Deserialize, Debug, Clone, Default)]
pub struct RelayReplayMessage {
    pub install_id: String,
}

/// A relay forward to try again (hosted side of hybrid).
#[derive(Serialize, Deserialize, Debug, Clone, Default)]
pub struct RelayRetryMessage {
    pub install_id: String,
    /// The relay's delivery record (`HYBRID#<install>`, `DELIVERY#<id>`).
    pub delivery_id: String,
    /// The id the install refuses replays by (GitHub's delivery id).
    pub relay_delivery_id: String,
    pub event: String,
    #[serde(default = "github_source")]
    pub source: String,
}

fn github_source() -> String {
    "github".into()
}

/// Post-merge health check job. Baseline = checks failing on the commit the
/// merge sits on (its first parent), so failures older than the merge are
/// never blamed on it.
#[derive(Serialize, Deserialize, Debug, Clone, Default)]
pub struct HealthCheckMessage {
    pub team_id: String,
    pub installation_id: u64,
    pub repo_owner: String,
    pub repo_name: String,
    pub pr_number: u64,
    pub base_branch: String,
    pub merge_sha: String,
    /// Check-run names failing on the commit the merge sits on (its first
    /// parent): never blamed on the merge.
    #[serde(default)]
    pub baseline_failed: Vec<String>,
    /// The commit `baseline_failed` was read from (the merge's first
    /// parent), named when a failure is said to be older than the merge.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub baseline_sha: String,
    /// How many ticks this check has sent so far. Sets the back-off between
    /// ticks only; it never ends the check (the deploy's own runs do).
    #[serde(default)]
    pub attempts: u32,
    /// Epoch seconds when the merge commit's deploy completed (all its runs
    /// done, none newly failing). The 15-minute watch window starts here; 💚
    /// posts only after the window ends with no new failures.
    #[serde(default)]
    pub green_since: Option<i64>,
    /// Epoch seconds of the merge (set when the check is scheduled). The
    /// no-deploy grace period and the safety ceiling count from here.
    #[serde(default)]
    pub merged_at: Option<i64>,
    /// Deploys of the merge commit that a later commit's run superseded
    /// (cancelled or skipped), each with the run that deployed this commit.
    #[serde(default)]
    pub followed: Vec<FollowedDeploy>,
    /// Epoch seconds of the last look that saw a job waiting for an
    /// environment approval. The safety ceiling counts from here (or the
    /// merge), so an approval wait never runs into it.
    #[serde(default)]
    pub approval_seen_at: Option<i64>,
    /// The watch of a merge nobody asked a report for (CoderHelm's own pull
    /// request merged by anyone, see `worker::passes::pr_watch`): it speaks
    /// only when the deploy fails. A team's own health check setting is
    /// never quiet.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub quiet: bool,
    /// The failure whose jobs CoderHelm ran again on this merge, in the
    /// comment's words: said on the verdict that follows.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ran_again: Option<RanAgain>,
    /// Set once the failure was reported: only whether a later deploy that
    /// holds the merge passes is still looked at.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub later: Option<LaterDeploy>,
}

/// A failed deploy whose jobs were run again (`worker::passes::deploy_failure`).
#[derive(Serialize, Deserialize, Debug, Clone, Default, PartialEq, Eq)]
pub struct RanAgain {
    /// The failure, in one line.
    pub failure: String,
    /// Its workflows, for the repository's record of flaky checks.
    #[serde(default)]
    pub workflows: Vec<String>,
    /// The jobs that had failed.
    #[serde(default)]
    pub jobs: Vec<String>,
    /// GitHub took the request to run them again.
    #[serde(default)]
    pub taken: bool,
}

/// A job a later deploy must pass before it says anything about a failure.
#[derive(Serialize, Deserialize, Debug, Clone, Default, PartialEq, Eq)]
pub struct LaterJob {
    pub name: String,
    /// The step it failed at, which a later deploy must have run: a job can
    /// pass with it skipped.
    #[serde(default)]
    pub step: String,
    /// The path of the workflow it failed in: a job of the same name in
    /// another workflow is another job.
    pub workflow: String,
    /// The tag it failed on, with its numbers left out ("v#.#.#"); empty
    /// for a deploy of the base branch.
    #[serde(default)]
    pub tag: String,
    /// When it failed, epoch seconds.
    pub failed_at: i64,
}

/// The look for a later deploy that makes a revert unneeded.
#[derive(Serialize, Deserialize, Debug, Clone, Default, PartialEq, Eq)]
pub struct LaterDeploy {
    /// The open revert pull request, 0 when none was opened.
    #[serde(default)]
    pub revert: u64,
    /// The jobs that failed.
    pub jobs: Vec<LaterJob>,
    /// When the failure was reported and when GitHub is asked next, epoch
    /// seconds.
    pub since: i64,
    pub next: i64,
    /// The comment on the merged pull request as it stands.
    pub comment: String,
}

/// One step of watching a merged change (`worker::passes::after_deploy`).
#[derive(Serialize, Deserialize, Debug, Clone, Default, PartialEq)]
pub struct AfterDeployMessage {
    pub team_id: String,
    pub installation_id: u64,
    /// `owner/name`.
    pub repo: String,
    pub pr_number: u64,
    pub step: AfterDeployStep,
}

#[derive(Serialize, Deserialize, Debug, Clone, Copy, Default, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum AfterDeployStep {
    /// The pull request is open: write down what should change.
    Open,
    /// It merged: start watching.
    Merged,
    /// A look that is due.
    #[default]
    Look,
}

/// A deploy run of the merge commit that was superseded, and the later run on
/// the same workflow whose commit contains the merge commit.
#[derive(Serialize, Deserialize, Debug, Clone, Default, PartialEq)]
pub struct FollowedDeploy {
    pub superseded_run_id: u64,
    pub run_id: u64,
    pub head_sha: String,
}

/// Wakes one team's work waiting on the Free plan.
#[derive(Serialize, Deserialize, Debug, Clone, Default, PartialEq, Eq)]
pub struct PlanWakeMessage {
    pub team_id: String,
}

/// A voyage to read ([`WorkerMessage::VoyageRead`]).
#[derive(Serialize, Deserialize, Debug, Default, Clone, PartialEq, Eq)]
pub struct VoyageReadMessage {
    pub team_id: String,
    pub voyage_id: String,
    /// Who asked (a user id).
    #[serde(default)]
    pub by: String,
}

/// A label-triggered code-review job for an existing PR. Keyed by (pr_number,
/// head_sha) so re-labels and new commits are idempotent per commit.
#[derive(Serialize, Deserialize, Debug, Clone, Default)]
pub struct ReviewMessage {
    pub team_id: String,
    pub installation_id: u64,
    pub repo_owner: String,
    pub repo_name: String,
    pub pr_number: u64,
    pub head_sha: String,
    pub label: String,
    /// Present when a human replied asking a question — the pass answers instead
    /// of posting a verdict. Empty/None → normal verdict review.
    #[serde(default)]
    pub question: Option<String>,
    /// What triggered the review: "label" | "synchronize" | "reply" |
    /// "description" (an edited description) and others. Audit only.
    #[serde(default)]
    pub trigger: String,
    /// Stable idempotency key for the TRIGGER (comment id for a reply, head sha
    /// for a label event, etc.). Claimed once at review entry so a duplicate
    /// webhook / SQS delivery of the same trigger produces exactly one review.
    /// Empty ⇒ no dedup (old in-flight messages / paths that don't set it).
    #[serde(default)]
    pub dedup_key: String,
    /// Set when the ask came from a reply inside an inline review thread: the
    /// answer is posted back into that thread instead of the conversation.
    #[serde(default)]
    pub reply_to_comment_id: Option<u64>,
    /// Set for a reply inside an inline review thread (trigger
    /// `thread_reply`): the id of the thread's first comment. When CoderHelm
    /// wrote that comment, the reply is an answer to its finding and is
    /// handled with or without a mention.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub thread_root_id: Option<u64>,
    /// The reply addressed CoderHelm (`@coderhelm …`). A thread reply that
    /// doesn't is handled only in CoderHelm's own threads.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub mentioned: bool,
    /// Login of the person whose comment asked for this job (empty for
    /// label, push and sweep triggers). On CoderHelm's own PRs a fix request
    /// goes on to the fix loop, which answers this person on the PR.
    #[serde(default)]
    pub requested_by: String,
    /// GitHub says `requested_by` is a person's account, not an app's.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub by_person: bool,
    /// The commit whose "CoderHelm review" check shows this job, when the job
    /// itself resolves the head when it starts (`head_sha` empty): the gateway
    /// queued the check there. A head that moves before the job starts gets
    /// its own check.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub check_head: String,
    /// How many times this review already failed for a service error and
    /// was sent again (0 on the first run).
    #[serde(default)]
    pub attempt: u32,
    /// Seconds still to wait before this job runs: a retry waits longer than
    /// one SQS delay allows, so it is sent on in hops until this reaches 0.
    #[serde(default)]
    pub wait_secs: u64,
    /// How many times this review waited for GitHub's rate limit to reset.
    /// Those waits don't spend `attempt`: the limit is GitHub's, not a
    /// failure of the review.
    #[serde(default, skip_serializing_if = "is_zero_u32")]
    pub limit_waits: u32,
    /// Set when CoderHelm's own reply on the PR concluded something the
    /// standing formal verdict doesn't match; the review checks it.
    #[serde(default)]
    pub reconcile_note: Option<String>,
    /// On CoderHelm's own PR: work a fix round left held or unfinished
    /// (`common::held_work::Outstanding::note`). The model that reads the
    /// person's comment is told, so an ask to continue resumes that work
    /// instead of starting a review.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub outstanding_work: Option<String>,
    /// For a review started by a description edit
    /// (`review_description::TRIGGER`): the hash of the description that
    /// edit left. The review reads the description fresh; when that text
    /// differs and was already reviewed at this commit, it doesn't run.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description_hash: Option<String>,
    /// Review the whole PR even after an earlier review of it: set on the
    /// review a hunks-only re-review sends before it would approve, so an
    /// approval always rests on a full review.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub full_review: bool,
    /// The person's comment that asked for this job, with the reaction
    /// CoderHelm put on it when the gateway accepted it
    /// (`review_ack`): whatever this job posts answers it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ack: Option<crate::review_ack::Ack>,
    /// A review read in parts (`review_parts`): the parts and the keys of
    /// the answers the ones already read left in the store (never the
    /// answers themselves), carried from one invocation to the next on the
    /// same head commit.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub review_checkpoint: Option<crate::review_parts::Checkpoint>,
}

#[derive(Serialize, Deserialize, Debug, Default)]
pub struct MarkReadyMessage {
    pub team_id: String,
    pub installation_id: u64,
    pub repo_owner: String,
    pub repo_name: String,
    pub pr_number: u64,
    /// The run whose pull request this is, when the sender knows it (else
    /// the worker looks it up by the pull request).
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub run_id: String,
    /// Tries so far that GitHub refused for a while (its rate limit, a 5xx,
    /// an unreadable timeline). A refused try is sent again after a delay,
    /// up to `common::github_wait::MAX_WAITS`; the last refusal is recorded
    /// on the run.
    #[serde(default, skip_serializing_if = "is_zero_u32")]
    pub attempt: u32,
    /// Not before this time (epoch seconds): a wait longer than one SQS
    /// delay is sent on in hops until then.
    #[serde(default, skip_serializing_if = "is_zero_u64")]
    pub not_before: u64,
    /// Squash the branch before marking it ready, under the first commit's
    /// message when true (the in-run path). Unset: no squash.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub squash_keep_first: Option<bool>,
}

fn is_zero_u64(n: &u64) -> bool {
    *n == 0
}

/// A pull request that merged, read again by the worker.
#[derive(Serialize, Deserialize, Debug, Default, Clone, PartialEq, Eq)]
pub struct StackMergedMessage {
    pub team_id: String,
    pub installation_id: u64,
    pub repo_owner: String,
    pub repo_name: String,
    pub pr_number: u64,
}

/// A force push to `branch` (from `before` to `after`).
#[derive(Serialize, Deserialize, Debug, Default, Clone)]
pub struct RestackMessage {
    pub team_id: String,
    pub installation_id: u64,
    pub repo_owner: String,
    pub repo_name: String,
    pub branch: String,
    /// The branch's head before the push: where the stacked branches'
    /// own work starts.
    pub before: String,
    pub after: String,
}

#[derive(Serialize, Deserialize, Debug, Default)]
pub struct PlanExecuteMessage {
    pub team_id: String,
    pub plan_id: String,
    pub triggered_by: String,
    pub tasks: Vec<String>,
}

/// `WorkerMessage::VoyageAdvance`: one team's voyages move on.
#[derive(Serialize, Deserialize, Debug, Default, Clone, PartialEq, Eq)]
pub struct VoyageAdvanceMessage {
    pub team_id: String,
    /// `auto` (default), `start_next` or `start`.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub trigger: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub voyage_id: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub item_id: String,
    /// What a person's press left for the worker (a move to the cloud, a
    /// fix round), carried out before the advance.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub effects: Vec<crate::voyage_run::replan::Effect>,
}

#[derive(Serialize, Deserialize, Debug, Default)]
pub struct PlanTaskContinueMessage {
    pub team_id: String,
    pub plan_id: String,
    pub tasks: Vec<String>,
}

/// What abandoning a voyage leaves for the worker ([`WorkerMessage::VoyageAbandon`]).
#[derive(Serialize, Deserialize, Debug, Default, Clone, PartialEq, Eq)]
pub struct VoyageAbandonMessage {
    pub team_id: String,
    pub voyage_id: String,
    /// Who abandoned it (a user id) and their words.
    pub by: String,
    #[serde(default)]
    pub note: String,
    /// Items that were started and not merged: their runs to stop, pull
    /// requests to close and branches to delete.
    #[serde(default)]
    pub items: Vec<VoyageAbandonItem>,
    /// Every ticket the voyage made or linked, to comment on.
    #[serde(default)]
    pub tickets: Vec<String>,
    /// Close the tickets too (default: comment and leave them open).
    #[serde(default)]
    pub close_tickets: bool,
}

/// One started item of an abandoned voyage.
#[derive(Serialize, Deserialize, Debug, Default, Clone, PartialEq, Eq)]
pub struct VoyageAbandonItem {
    pub item_id: String,
    pub key: String,
    pub repo: String,
    #[serde(default)]
    pub run_id: String,
    #[serde(default)]
    pub pr_number: u64,
}

#[derive(Serialize, Deserialize, Debug, Default)]
pub struct InfraAnalyzeMessage {
    pub team_id: String,
    pub triggered_by: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub repo: Option<String>,
}

#[derive(Serialize, Deserialize, Debug, Clone, Default)]
pub struct ResumeMessage {
    pub team_id: String,
    pub run_id: String,
    pub installation_id: u64,
    /// Times this resume was sent again after a transient model error.
    #[serde(default)]
    pub model_retries: u32,
    /// Set while this message waits for GitHub (its rate limit, or a moment
    /// it failed to answer): sent on in hops until `until`, without spending
    /// `model_retries` (see `github_wait`).
    #[serde(
        default,
        skip_serializing_if = "crate::github_wait::GitHubWait::is_idle"
    )]
    pub github_wait: crate::github_wait::GitHubWait,
}

impl ResumeMessage {
    /// What a person's Retry sends for a run that goes on.
    pub fn of_retry(team_id: &str, run_id: &str, installation_id: u64) -> WorkerMessage {
        WorkerMessage::Resume(ResumeMessage {
            team_id: team_id.to_string(),
            run_id: run_id.to_string(),
            installation_id,
            ..Default::default()
        })
    }
}

#[derive(Serialize, Deserialize, Debug, Clone, Default)]
pub struct ImageAttachment {
    pub s3_key: String,
    pub media_type: String,
    pub filename: String,
}

#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct TicketMessage {
    pub team_id: String,
    pub installation_id: u64,
    pub source: TicketSource,
    pub ticket_id: String,
    pub title: String,
    pub body: String,
    pub repo_owner: String,
    pub repo_name: String,
    pub issue_number: u64,
    pub sender: String,
    /// Who asked for the work, as one identity per person (analytics).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub requester: Option<crate::requester::Requester>,
    #[serde(default = "default_branch")]
    pub base_branch: String,
    #[serde(default)]
    pub image_attachments: Vec<ImageAttachment>,
    // --- Auto-continuation (bounded resume of a timed-out run) ---
    /// How many times this ticket has already been auto-continued. Hard cap.
    #[serde(default)]
    pub continuation: u32,
    /// Seconds the next step waits before it starts: a recovery's backoff
    /// (the worker's `passes::recover`). Read once when the next step is
    /// sent, never carried past it.
    #[serde(default, skip_serializing_if = "is_zero_u32")]
    pub retry_after_secs: u32,
    /// Reuse this run_id across continuations so it's ONE run, not duplicates.
    #[serde(default)]
    pub continuation_run_id: Option<String>,
    /// Epoch ms of the first attempt — the wall-clock runaway backstop.
    #[serde(default)]
    pub first_attempt_ms: u64,
    /// A person retried this earlier run (`run_status::retry_resumes`): the
    /// new run takes up its plan and the commits on its branch instead of
    /// planning and implementing from scratch. Absent when the plan was what
    /// failed, and on Start over.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resume_from: Option<String>,
    /// Set in-process when the run took up `resume_from`'s plan and branch:
    /// the coder is told the branch already holds that run's work and
    /// finishes what is left. Never serialized.
    #[serde(skip)]
    pub retry_of_run: bool,
    /// Whether the message that started the run carried a yes to its plan.
    /// Kept across the run's steps, whose `answers` also hold what people
    /// answered in the ticket's earlier runs.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub plan_yes: Option<bool>,
    /// Times this run was sent again after a transient model error (a 5xx,
    /// 429, 529 or network failure that outlasted the client's own retries).
    /// The run keeps its run_id across these, like a continuation.
    #[serde(default)]
    pub model_retries: u32,
    /// Set while the run waits for GitHub (its rate limit, or a moment it
    /// failed to answer): sent on in hops until `until`, then the run goes on
    /// as itself (see `github_wait`). The run keeps its run_id, like a
    /// continuation, and the wait adds no step. Boxed: most tickets never
    /// wait, and every queued message carries the field.
    #[serde(default, skip_serializing_if = "crate::github_wait::is_idle_boxed")]
    pub github_wait: Box<crate::github_wait::GitHubWait>,
    /// What the tracker calls the ticket (a Jira issue type such as `Story`
    /// or `Bug`, a GitHub issue type or its `bug`/`enhancement` label), when
    /// it says. Triage weighs it with the ticket's text (see
    /// [`ticket_type_of_jira`], [`ticket_type_of_github`]).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ticket_type: Option<String>,
    /// Set in-process when the ticket changed under an open PR: the implement
    /// agent gets this note (old→new ticket diff + PR diff) and updates the
    /// existing PR instead of starting over. Never serialized.
    #[serde(skip)]
    pub ticket_update_note: Option<String>,
    /// Set in-process: the ticket's history with CoderHelm (earlier PRs and
    /// how they ended, lessons, what people wrote), for the planner. Never
    /// serialized.
    #[serde(skip)]
    pub ticket_history_note: Option<String>,
    /// Set in-process: the key a plan written for this run is cached under
    /// (see `plan::plan_cache_key`). Never serialized.
    #[serde(skip)]
    pub plan_cache_key: Option<String>,
    /// Set in-process, once per run: the team's own instructions for this
    /// repository (see `passes::load_team_instructions`). Every agent that
    /// plans, writes, proves or describes the change gets them. Never
    /// serialized.
    #[serde(skip)]
    pub team_instructions: String,
    /// Set in-process, once per run: what outcomes taught the coder in this
    /// repository (its lessons and the prompt variant the coder's bandit
    /// picked), for the coder's system prompt. Capped; never serialized.
    #[serde(skip)]
    pub coder_learning: String,
    /// A person's direction that started this run (a reply on the ticket
    /// telling CoderHelm where the fix is and to go ahead), as
    /// "author: words". The planner's trace checks then inform, not block.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub person_direction: Option<String>,
    /// What people wrote before this run started that no pull request has yet
    /// ([`crate::steer::Message::carried`]). The run's first step keeps them
    /// on its record, and its planner or coder gets them.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub words: Vec<crate::steer::Message>,
    /// Answers people gave in CoderHelm to an earlier run's questions on
    /// this ticket. Triage and the planner read them word for word, and the
    /// planner doesn't ask them again (see `run_questions`).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub answers: Vec<crate::run_questions::Answer>,
    /// The tickets linked to this one (Jira issue links, tickets its text
    /// names), as the Jira app sends them: their acceptance criteria are
    /// part of the change (`related_tickets`).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub related: Vec<crate::related_tickets::Related>,
    /// The id the new run takes, when whoever sent the ticket named it
    /// first (answering on the dashboard links the asking run to the run
    /// that picks the answers up). A continuation keeps its own id.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub new_run_id: Option<String>,
    /// The ticket's assignee as a member's user id, when the tracker's
    /// account is linked to one (local runs route to their machine).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub assignee_id: Option<String>,
    /// Why the ticket's Jira assignee isn't a member though somebody's link
    /// names their account (`foryou::ASSIGNEE_CONTESTED` or
    /// `foryou::ASSIGNEE_NAME_MISMATCH`): the run's route reason says it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub assignee_link: Option<String>,
    /// The tracker's account the ticket is assigned to (a Jira account id),
    /// linked to a member or not: the run page says when it isn't linked.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub assignee_account: Option<String>,
    /// A one-off choice of where this ticket runs ("local" | "cloud" |
    /// "wait_for_machine"), made on Give to CoderHelm.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub route_override: Option<String>,
    /// Where this run's plan is written, when it is already settled: a
    /// one-off choice on Give ("mac" | "cloud"), or the step that goes on
    /// after the plan round ("draft": the machine's plan is waiting,
    /// "cloud:<reason>": the cloud plans it, for that reason). `None`: the
    /// person's "Plan on this Mac too" decides
    /// (`runner_api::plan_here`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub plan_on: Option<String>,
    /// The source ticket, when this ticket is a follow-up CoderHelm filed
    /// (`followup_tickets`): a run on it files no follow-ups of its own.
    /// Empty when it is known to be one but not from where.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub followup_of: Option<String>,
    /// A person asked for this run after the ticket's pull request merged
    /// (Retry on a run that ended on the merge, or a command or dashboard
    /// start on the GitHub issue whose run did), so the run skips the
    /// merged-ticket check (`merged_ticket`).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub after_merge: bool,
    /// What already merged for the ticket and what is still to do, when the
    /// merged-ticket check found its merged pull requests did part of it
    /// (`merged_ticket::partial_note`): kept for the run's later steps and
    /// added to the team's instructions each time they are loaded
    /// (`merged_ticket::with_note`).
    #[serde(default, skip_serializing_if = "is_blank")]
    pub merged_note: Option<String>,
    /// This run is one of two attempts at the ticket
    /// (`two_attempts::Link`): the sibling is never a duplicate, and its
    /// branch, budget and strategy are its own.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub attempt: Option<crate::two_attempts::Link>,
    /// The voyage item this run works (`<voyage>/<item>`), for an item with
    /// no ticket: its run reads as the item, never as an alert fix
    /// (`voyage_run::is_voyage_run`). Kept on the run record
    /// (`voyage_item`) and carried by every rebuild of the message.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub voyage_item: Option<String>,
    /// How this run's assignee was settled
    /// (`local_runs::assignee::settle`, the one step every new run of a
    /// ticket passes). Kept on every re-send of the message, so a
    /// continuation or a re-queue keeps its placement; `None` only on a
    /// message no step settled yet.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub route_from: Option<crate::local_runs::assignee::Settled>,
    /// The member who started this run by hand (their user id), when a
    /// person did: their own ticket is their choice of their Mac.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub started_by: Option<String>,
    /// Its sender writes the run's queued record itself, right after this
    /// message: one that arrives first finds none yet.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub recorded: bool,
    /// Where a task's words came from (`start_work`): the dashboard, the
    /// API, a chat message, or a task that started by itself. Kept on the
    /// run record (`start_origin`) for its page.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub origin: Option<crate::start_work::Origin>,
}

fn is_blank(s: &Option<String>) -> bool {
    s.as_deref().is_none_or(|s| s.trim().is_empty())
}

fn is_zero_u32(n: &u32) -> bool {
    *n == 0
}

fn default_branch() -> String {
    "main".to_string()
}

impl TicketMessage {
    /// This message goes on with an existing run (`continuation_run_id`): a
    /// continuation, a send after a transient model error, after a wait for
    /// GitHub, or a look of a run parked while GitHub couldn't be reached
    /// (`github_wait.looks`; a look keeps the step it was parked in, which
    /// is the run's first step as often as not).
    pub fn same_run(&self) -> bool {
        self.continuation > 0
            || self.model_retries > 0
            || self.github_wait.waits > 0
            || self.github_wait.looks > 0
    }
}

/// The issue type a Jira issue carries (`fields.issuetype.name`), when the
/// event has it.
pub fn ticket_type_of_jira(issue: &serde_json::Value) -> Option<String> {
    issue
        .pointer("/fields/issuetype/name")
        .and_then(|v| v.as_str())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
}

/// Labels that say what kind of work a GitHub issue is.
const KIND_LABELS: &[&str] = &[
    "bug",
    "defect",
    "regression",
    "enhancement",
    "feature",
    "feature request",
    "new feature",
    "improvement",
    "chore",
    "question",
];

/// What a GitHub issue says it is: its issue type (`type.name`), else the
/// first label that names a kind of work.
pub fn ticket_type_of_github(issue: &serde_json::Value) -> Option<String> {
    if let Some(t) = issue
        .pointer("/type/name")
        .and_then(|v| v.as_str())
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        return Some(t.to_string());
    }
    issue["labels"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|l| l["name"].as_str().or_else(|| l.as_str()))
        .map(str::trim)
        .find(|l| {
            let low = l.to_ascii_lowercase();
            let low = low.trim_start_matches("type:").trim_start_matches("kind/");
            KIND_LABELS.contains(&low.trim())
        })
        .map(str::to_string)
}

impl Default for TicketMessage {
    /// An empty ticket on `main`, as a message without `base_branch` reads.
    fn default() -> Self {
        Self {
            team_id: String::new(),
            installation_id: 0,
            source: TicketSource::Github,
            ticket_id: String::new(),
            title: String::new(),
            body: String::new(),
            repo_owner: String::new(),
            repo_name: String::new(),
            issue_number: 0,
            sender: String::new(),
            requester: None,
            base_branch: default_branch(),
            image_attachments: Vec::new(),
            continuation: 0,
            retry_after_secs: 0,
            continuation_run_id: None,
            first_attempt_ms: 0,
            resume_from: None,
            retry_of_run: false,
            plan_yes: None,
            model_retries: 0,
            github_wait: Default::default(),
            ticket_type: None,
            ticket_update_note: None,
            ticket_history_note: None,
            plan_cache_key: None,
            team_instructions: String::new(),
            coder_learning: String::new(),
            person_direction: None,
            words: Vec::new(),
            answers: Vec::new(),
            related: Vec::new(),
            new_run_id: None,
            assignee_id: None,
            assignee_link: None,
            assignee_account: None,
            route_override: None,
            plan_on: None,
            followup_of: None,
            after_merge: false,
            merged_note: None,
            attempt: None,
            voyage_item: None,
            route_from: None,
            started_by: None,
            recorded: false,
            origin: None,
        }
    }
}

#[derive(Serialize, Deserialize, Debug, Clone, Default)]
#[serde(rename_all = "lowercase")]
pub enum TicketSource {
    #[default]
    Github,
    Jira,
    /// A monitoring alert (e.g. a CloudWatch alarm) routed to a repo.
    Alert,
    /// A task in a member's own words, with no ticket anywhere
    /// (`crate::start_work`). There is nothing to comment on: the run page
    /// is where it is followed and answered.
    Task,
}

impl TicketSource {
    /// The run record's `ticket_source`.
    pub fn as_str(&self) -> &'static str {
        match self {
            TicketSource::Github => "github",
            TicketSource::Jira => "jira",
            TicketSource::Alert => "alert",
            TicketSource::Task => "task",
        }
    }

    /// From a run record's `ticket_source`; a record that names none, or a
    /// word this version doesn't know, is a GitHub issue's.
    pub fn parse(s: &str) -> TicketSource {
        match s {
            "jira" => TicketSource::Jira,
            "alert" => TicketSource::Alert,
            "task" => TicketSource::Task,
            _ => TicketSource::Github,
        }
    }

    /// Whether the ticket's text lives only on the run's record: a GitHub
    /// issue's is read again from GitHub.
    pub fn keeps_body(&self) -> bool {
        !matches!(self, TicketSource::Github)
    }

    /// Whether people follow and answer the run only on its own page: there
    /// is no ticket to comment on.
    pub fn no_thread(&self) -> bool {
        matches!(self, TicketSource::Alert | TicketSource::Task)
    }
}

/// What a round's coder recorded for the description, which is written when the
/// round ends.
#[derive(Serialize, Deserialize, Debug, Clone, Default, PartialEq, Eq)]
#[serde(default)]
pub struct DescriptionAsks {
    /// Changes a person with write access asked for.
    pub changes: Vec<String>,
    /// It is to be rebuilt from the branch.
    pub rebuild: bool,
}

impl DescriptionAsks {
    pub fn is_empty(&self) -> bool {
        *self == DescriptionAsks::default()
    }
}

/// What a check of a round's work found that only a later check can close,
/// from one step to the next.
#[derive(Serialize, Deserialize, Debug, Clone, Default, PartialEq, Eq)]
#[serde(default)]
pub struct ChecksOpen {
    /// The line of a test suite that failed and hasn't run since.
    pub red: String,
    /// A file that isn't text changed, no comment asked for it, and it
    /// wasn't judged again since.
    pub beyond: bool,
    /// Files that no longer parse since the checks took hunks out of them,
    /// each with a mark of its text then.
    pub cut: Vec<(String, String)>,
    /// Files the coder was told look off, each with a mark of its text then.
    pub asked: Vec<(String, String)>,
}

impl ChecksOpen {
    pub fn is_empty(&self) -> bool {
        *self == ChecksOpen::default()
    }
}

#[derive(Serialize, Deserialize, Debug, Clone, Default)]
pub struct FeedbackMessage {
    pub team_id: String,
    pub installation_id: u64,
    pub run_id: String,
    pub repo_owner: String,
    pub repo_name: String,
    pub pr_number: u64,
    pub review_id: u64,
    pub review_body: String,
    pub comments: Vec<ReviewComment>,
    /// Login of the person whose comment or review body addressed CoderHelm.
    /// Empty for automated feedback (CI results, CoderHelm's own review). When
    /// set and there is no inline thread to answer in, the fix loop replies on
    /// the PR addressed to them.
    #[serde(default)]
    pub trigger_author: String,
    /// How many times this feedback has been re-enqueued because the per-run
    /// writer slot was busy. Absent on messages from the gateway (defaults to 0);
    /// bounds the defer loop so a wedged slot can't churn indefinitely.
    #[serde(default)]
    pub defer_count: u32,
    /// Times this feedback was sent again after a transient model error.
    #[serde(default)]
    pub model_retries: u32,
    /// Set while this message waits for GitHub (its rate limit, or a moment
    /// it failed to answer): sent on in hops until `until`, without spending
    /// `model_retries` (see `github_wait`).
    #[serde(
        default,
        skip_serializing_if = "crate::github_wait::GitHubWait::is_idle"
    )]
    pub github_wait: crate::github_wait::GitHubWait,
    /// Steps this feedback round already used: each step has its own time
    /// budget, and a round that runs out of it with work left continues in
    /// the next step (see `run_round`).
    #[serde(default)]
    pub round_attempt: u32,
    /// The account of a feedback round's last step, which ended at its time
    /// with no step left and its work on the WIP branch: this step checks
    /// that work and lands it with these words, with no model call. Empty
    /// for any other step.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub checks_only: String,
    /// What the checks found in this round's work before it was pushed: this
    /// step's coder mends it. Empty for any other step.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub checks_found: String,
    /// What the checks of an earlier step left open in this round's work.
    #[serde(default, skip_serializing_if = "ChecksOpen::is_empty")]
    pub checks_open: ChecksOpen,
    /// What an earlier step of this round was asked to change in the pull
    /// request's description: the step that ends the round does it.
    #[serde(default, skip_serializing_if = "DescriptionAsks::is_empty")]
    pub description_asks: DescriptionAsks,
    /// Set when the round adds fixes to (or takes major bumps out of) a
    /// security bundle's pull request: its tokens count as that security
    /// ticket's fix run (`crate::security_fixes`).
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub security_ticket: String,
    /// The messages on the run this round was started with or found
    /// (`crate::steer::Message::id`): noted as answered when it is done.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub asked: Vec<String>,
    /// What people wrote, when the round is for that and it isn't kept on the
    /// run yet.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub said: Vec<Said>,
    /// A person asked for this round with no words of their own (they pressed
    /// a button): it is worked on also when the same event would not be.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub by_person: bool,
}

/// One comment a round on an open pull request is for.
#[derive(Serialize, Deserialize, Debug, Clone, Default)]
pub struct Said {
    pub by: String,
    pub text: String,
    /// When CoderHelm received it (RFC 3339).
    pub at: String,
    /// Written on the pull request, not on the ticket.
    #[serde(default)]
    pub on_pull: bool,
}

impl Said {
    /// Written on the ticket just now.
    pub fn now(by: &str, text: &str) -> Said {
        Said {
            on_pull: false,
            by: by.trim().to_string(),
            text: text.trim().to_string(),
            at: chrono::Utc::now().to_rfc3339(),
        }
    }

    /// A comment on the ticket just now, without the words it quotes.
    pub fn comment(by: &str, text: &str) -> Said {
        Said::now(by, &crate::address::without_quotes(text))
    }
}

#[derive(Serialize, Deserialize, Debug, Clone, Default)]
pub struct ReviewComment {
    pub path: String,
    pub line: Option<u64>,
    pub body: String,
    #[serde(default)]
    pub comment_id: Option<u64>,
    /// GraphQL node ID for resolving the review thread.
    #[serde(default)]
    pub node_id: Option<String>,
    /// When true, this comment is prior thread context — not a comment to reply to.
    #[serde(default)]
    pub is_context: bool,
    /// When it was written (RFC 3339); empty when that isn't known.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub at: String,
    /// GitHub's type of who wrote it (`User`, `Bot`); empty when that isn't
    /// known, which counts as a bot (`common::standing`).
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub author_type: String,
}

// --- Onboard types ---

#[derive(Serialize, Deserialize, Debug, Default)]
pub struct OnboardMessage {
    pub team_id: String,
    pub installation_id: u64,
    pub repos: Vec<OnboardRepo>,
    /// Why the files are written (`common::agent_file::Reason`): empty for
    /// an install or a repository turned on, `manual` for the regenerate
    /// button, `push` or `age` for the sweep's automatic regeneration (the
    /// agent file only, never the voice a person may have edited).
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub reason: String,
    /// For an automatic regeneration: what changed on the default branch.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub changed: Vec<String>,
    /// When the sweep queued it (RFC 3339); a file written after this needs
    /// nothing more.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub queued_at: String,
}

#[derive(Serialize, Deserialize, Debug, Clone, Default)]
pub struct OnboardRepo {
    pub owner: String,
    pub name: String,
    pub default_branch: String,
}

/// Read one team's earlier deploys from GitHub (`common::deploy_stats`).
#[derive(Serialize, Deserialize, Debug, Clone, Default)]
pub struct DeployStatsBackfillMessage {
    pub team_id: String,
    /// Set on a pass the backfill queued for itself: the lease that pass
    /// holds, so it continues while any other ask waits its turn.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lease: Option<String>,
}

/// One completed workflow run, from its webhook: the run's own fields
/// (`id`, `name`, `path`, `event`, `head_branch`, `head_sha`, `status`,
/// `conclusion`, `created_at`, `actor`, `triggering_actor`).
#[derive(Serialize, Deserialize, Debug, Clone, Default)]
pub struct DeployRunMessage {
    pub team_id: String,
    pub repo_owner: String,
    pub repo_name: String,
    pub run: serde_json::Value,
    /// How many times GitHub's rate limit sent this run back.
    #[serde(default)]
    pub attempts: u32,
}

/// Work out suggested hidden fields for one database source from its table
/// and column names. `force` asks again even when the names haven't changed.
#[derive(Serialize, Deserialize, Debug, Clone, Default)]
pub struct HiddenSuggestMessage {
    pub team_id: String,
    pub source_id: String,
    #[serde(default)]
    pub force: bool,
}

/// Tool definitions changed in a repo's default branch: each becomes a
/// proposed version waiting for an admin's approval. Never approved here.
#[derive(Serialize, Deserialize, Debug, Clone, Default)]
pub struct ToolProposalsMessage {
    pub team_id: String,
    pub installation_id: u64,
    pub repo_owner: String,
    pub repo_name: String,
    pub sha: String,
    pub paths: Vec<String>,
}

/// The gateway → worker contract (see `crate::dlq::CONTRACT_JSON`): every
/// message the gateway or a schedule sends is a type this enum reads.
#[cfg(test)]
mod worker_contract_tests {
    use super::WorkerMessage;
    use serde_json::Value;
    use std::collections::BTreeSet;

    fn contract() -> Value {
        serde_json::from_str(crate::dlq::CONTRACT_JSON).unwrap()
    }

    /// Every tag this enum accepts, read from serde itself.
    fn worker_tags() -> BTreeSet<String> {
        let err = serde_json::from_str::<WorkerMessage>(r#"{"type":"__no_such_type__"}"#)
            .unwrap_err()
            .to_string();
        crate::dlq::accepted_tags(&err).into_iter().collect()
    }

    #[test]
    fn the_shared_type_list_is_exactly_this_enums_tags() {
        let listed: BTreeSet<String> = crate::dlq::WORKER_MESSAGE_TYPES
            .iter()
            .map(|t| t.to_string())
            .collect();
        assert_eq!(
            worker_tags(),
            listed,
            "crate::dlq::WORKER_MESSAGE_TYPES must list exactly the tags WorkerMessage reads"
        );
    }

    /// Each sample (the gateway's exact output, and each scheduled job) parses
    /// here and serializes back to the same tag.
    #[test]
    fn the_worker_reads_every_gateway_and_scheduled_message() {
        let c = contract();
        let mut n = 0;
        for section in ["gateway", "scheduled"] {
            for (tag, body) in c[section].as_object().unwrap() {
                let msg: WorkerMessage = serde_json::from_value(body.clone()).unwrap_or_else(|e| {
                    panic!("the worker can't read the {section} message `{tag}`: {e}")
                });
                let again = serde_json::to_value(&msg).unwrap();
                assert_eq!(again["type"], tag.as_str(), "{section}.{tag}");
                n += 1;
            }
        }
        assert!(n >= 25, "only {n} samples");
    }

    /// Every message an EventBridge schedule in infra sends is in the
    /// contract's scheduled section (so the test above parses it).
    #[test]
    fn every_scheduled_message_in_infra_is_in_the_contract() {
        let c = contract();
        let infra = [
            include_str!("../../../infra/lib/api-stack.ts"),
            include_str!("../../../infra/lib/worker-stack.ts"),
        ];
        let mut found = 0;
        for src in infra {
            for chunk in src.split("RuleTargetInput.fromObject(").skip(1) {
                let Some(t) = chunk
                    .split("type:")
                    .nth(1)
                    .and_then(|r| r.split('"').nth(1))
                else {
                    continue;
                };
                assert!(
                    c["scheduled"].get(t).is_some(),
                    "infra schedules `{t}`, which is missing from the contract's scheduled section"
                );
                found += 1;
            }
        }
        assert!(found >= 5, "found only {found} schedules");
    }

    #[test]
    fn a_pascal_case_skill_sync_is_refused() {
        let e = serde_json::from_str::<WorkerMessage>(
            r#"{"type":"SkillSync","team_id":"TEAM#team-a","repo":"acme/skills","recheck":true}"#,
        )
        .unwrap_err()
        .to_string();
        assert!(e.contains("unknown variant `SkillSync`"), "{e}");
    }
}

#[cfg(test)]
mod ticket_type_tests {
    use super::{ticket_type_of_github, ticket_type_of_jira};
    use serde_json::json;

    #[test]
    fn a_jira_issue_type_is_read() {
        let issue = json!({"fields": {"issuetype": {"name": "Story"}, "summary": "s"}});
        assert_eq!(ticket_type_of_jira(&issue).as_deref(), Some("Story"));
        assert_eq!(ticket_type_of_jira(&json!({"fields": {}})), None);
        assert_eq!(
            ticket_type_of_jira(&json!({"fields": {"issuetype": {"name": " "}}})),
            None
        );
    }

    #[test]
    fn a_github_issue_type_or_kind_label_is_read() {
        assert_eq!(
            ticket_type_of_github(&json!({"type": {"name": "Feature"}, "labels": []})).as_deref(),
            Some("Feature")
        );
        assert_eq!(
            ticket_type_of_github(
                &json!({"labels": [{"name": "coderhelm"}, {"name": "enhancement"}]})
            )
            .as_deref(),
            Some("enhancement")
        );
        assert_eq!(
            ticket_type_of_github(&json!({"labels": [{"name": "type: bug"}]})).as_deref(),
            Some("type: bug")
        );
        assert_eq!(
            ticket_type_of_github(&json!({"labels": [{"name": "coderhelm"}]})),
            None
        );
    }
}
