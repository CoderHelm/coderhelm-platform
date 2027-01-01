//! What each team role can do — the single source of truth the dashboard's
//! team page shows (served by `GET /api/users/permissions`).
//!
//! Every capability names the route handlers it covers and the lowest role
//! that may call them. The test at the bottom reads every routed handler's
//! role check out of the source and fails when one is missing here or when its
//! required role differs, so this table cannot drift from what the gateway
//! actually enforces.

use serde::Serialize;
use std::collections::{BTreeSet, HashMap};
use std::sync::OnceLock;

/// Numeric role level: owner=4, admin=3, billing=2, member=1, viewer=0,
/// reader=0. Unknown roles get the lowest level.
pub fn role_level(role: &str) -> u8 {
    match role {
        "owner" => 4,
        "admin" => 3,
        "billing" => 2,
        "member" => 1,
        _ => 0,
    }
}

/// Roles the gateway accepts on a record. `billing` is a member who also
/// manages billing (`billing.manage`).
/// `reader` is a person who connected an AI tool without an account
/// (`bases::READER_ROLE`): a viewer's reads, never a seat.
/// See the plan (everyone on the team).
pub const BILLING_VIEW: &str = "billing.view";
/// Pay, change the card, cancel, invoices, details (owners, admins, the
/// Billing role, and custom roles that hold it). Never an API key or an app.
pub const BILLING_MANAGE: &str = "billing.manage";

/// Capabilities no API key and no connected app ever holds, whatever its
/// scopes: billing is managed by people in the dashboard.
pub const NEVER_FOR_KEYS_OR_APPS: &[&str] = &[BILLING_MANAGE];

/// Turn on a voyage's auto-run and reorder the team's voyages (admins and
/// owners, and custom roles that hold it).
pub const VOYAGES_AUTORUN: &str = "voyages_autorun";

pub const VALID_ROLES: &[&str] = &["owner", "admin", "billing", "member", "viewer", "reader"];

#[derive(Serialize, Clone, Copy)]
pub struct RoleInfo {
    pub key: &'static str,
    pub label: &'static str,
    pub level: u8,
    pub summary: &'static str,
    /// Offered in the invite form and role selectors.
    pub assignable: bool,
}

pub const ROLES: &[RoleInfo] = &[
    RoleInfo {
        key: "reader",
        label: "Reader",
        level: 0,
        summary: "Reads the team's bases from Chat and their own AI tools. Not a seat.",
        assignable: true,
    },
    RoleInfo {
        key: "viewer",
        label: "Viewer",
        level: 0,
        summary: "Read-only: sees runs, plans, reviews and settings, changes nothing.",
        assignable: true,
    },
    RoleInfo {
        key: "member",
        label: "Member",
        level: 1,
        summary: "Works with CoderHelm: plans, runs, reviews and recommendations.",
        assignable: true,
    },
    RoleInfo {
        key: "billing",
        label: "Billing",
        level: 2,
        summary: "Works with CoderHelm like a Member, and manages billing: plan, card, invoices.",
        assignable: true,
    },
    RoleInfo {
        key: "admin",
        label: "Admin",
        level: 3,
        summary:
            "Runs the workspace: repos, integrations, agent settings, the token limit and people.",
        assignable: true,
    },
    RoleInfo {
        key: "owner",
        label: "Owner",
        level: 4,
        summary: "Everything, plus account-level changes and managing admins.",
        assignable: true,
    },
];

#[derive(Serialize, Clone, Copy, Debug, PartialEq, Eq)]
pub struct Capability {
    pub key: &'static str,
    pub label: &'static str,
    /// Two to five words for a list or a checkbox (the role editor); `label`
    /// is the full sentence shown under it.
    pub short_label: &'static str,
    /// Lowest role allowed (a key of `ROLES`).
    pub min_role: &'static str,
    /// Route handlers (`file::function`) whose role check this row describes.
    #[serde(skip)]
    pub handlers: &'static [&'static str],
}

/// In ascending order of the role they need.
pub const CAPABILITIES: &[Capability] = &[
    // ── Everyone on the team (viewer and up) ────────────────────────
    Capability {
        key: "view",
        label: "See and search runs, plans, reviews, analytics, repos, tests and settings",

        short_label: "See runs, plans and settings",
        min_role: "viewer",
        handlers: &[
            "api::list_runs",
            "auto_tasks::list",
            "auto_tasks::history",
            "run_waits::list_open_waits",
            "search::search",
            "api::get_run",
            "run_messages::get_messages",
            "api::get_run_traces",
            "run_activity::activity",
            "run_terminal::terminal",
            "run_terminal::stream_token",
            "api::get_agent_log",
            "api::list_repos",
            "api::get_stats",
            "analytics::get_analytics",
            "analytics::merged_prs",
            "analytics::merged_prs_csv",
            "decisions::get_decisions",
            "plans::list_plans",
            "plans::get_plan",
            "voyages::list_voyages",
            "voyages::capacity",
            "voyages::list_items",
            "voyages::list_templates",
            "voyages::list_people",
            "voyages::get_voyage",
            "voyages::list_sources",
            "voyages::get_approval",
            "voyages::list_decisions",
            "voyages::get_item",
            "voyages::get_replan",
            "reviewer::list_reviews",
            "reviewer::get_review",
            "reviewer::get_session",
            "reviewer::open_prs",
            "prs::list_prs",
            "prs::get_pr",
            "after_deploy::get",
            "foryou::get_for_you",
            "foryou_give::preview",
            "foryou_plan::plan",
            "course::overview",
            "course::item",
            "course::boards",
            "ticket_details::details",
            "ticket_details::approach",
            "prs_overview::get_overview",
            "pr_care::get_care",
            "approval_risk::get_risk",
            "approval_risk::list",
            "pr_care::get_settings",
            "prs_overview::get_settings",
            "give_queue::status",
            "give_queue::preview",
            "readiness::sprint",
            "readiness::ticket",
            "readiness::rules",
            "readiness::plan",
            "review_lessons::list_lessons",
            "learning::get_learning",
            "learning::get_health",
            "learning::get_scorecard",
            "learning::get_outcome_lessons",
            "learning::get_reviewer_asks",
            "learning::get_guide_setting",
            "learning::get_judge_setting",
            "learning::get_attempts_setting",
            "tests::summary",
            "tests::list_tests",
            "api::get_usage",
            "tests_setup::status",
            "repo_setup::home",
            "repo_setup::get_registry",
            "repo_setup::list_runs",
            "repo_setup::get_run",
            "repo_setup::estimate",
            "repo_setup::repo_view",
            "sprint_plan_live::plan",
            "sprint_plan_live::latest",
        ],
    },
    Capability {
        key: "brain_read",
        label: "Read knowledge open to their role and chats shared with the team",

        short_label: "Read knowledge and chats",
        min_role: "viewer",
        handlers: &[
            "knowledge::list_bases",
            "knowledge::get_base",
            "knowledge::poll_sources",
            "knowledge::list_items",
            "knowledge::list_runs",
            "knowledge_ask::search_base",
            "knowledge_ask::suggestions",
            "knowledge_ask::usage",
            "knowledge_builtin::list",
            "knowledge_builtin::search",
            "knowledge_builtin::create_share",
            "knowledge_builtin::get_share",
            "knowledge_builtin::delete_share",
            "brain::list_threads",
            "chat_web::get_hosts",
            "brain::get_thread",
            "brain::sources",
            "brain::starters",
        ],
    },
    Capability {
        key: "view_team",
        label: "See who is on the team",

        short_label: "See the team",
        min_role: "viewer",
        handlers: &["users::list_users", "roles::list_roles"],
    },
    Capability {
        key: BILLING_VIEW,
        label: "See the team's plan, its status and what it includes",

        short_label: "See the plan",
        min_role: "viewer",
        handlers: &[
            "billing::get_config",
            "billing::get_summary",
            "billing::get_usage",
            "billing::get_status",
            "hybrid_billing::link_view",
        ],
    },
    Capability {
        key: "own_account",
        label: "Manage your own password, two-factor and notifications",

        short_label: "Manage your own account",
        min_role: "viewer",
        handlers: &[
            "users::change_password",
            "users::mfa_setup",
            "users::mfa_verify_setup",
            "users::mfa_disable",
            "sign_in::my_status",
            "sign_in::app_setup",
            "sign_in::app_verify",
            "sign_in::app_disable",
            "api::update_notification_prefs",
            "foryou::put_prefs",
            "foryou::mark_item",
            "foryou::suggestion_act",
            "foryou_link::make_code",
            "foryou_link::unlink",
            "foryou_link::not_me",
        ],
    },
    Capability {
        key: "plugins.view",
        label: "See installed plugins, their runs, drafts and approvals",

        short_label: "See plugins",
        min_role: "viewer",
        handlers: &[
            "plugin_pkgs::get_flag",
            "plugin_pkgs::get_settings",
            "plugin_pkgs::list_sources",
            "plugin_pkgs::available",
            "plugin_pkgs::list_installed",
            "plugin_pkgs::get_installed",
            "plugin_pkgs::list_runs",
            "plugin_pkgs::get_run",
            "plugin_pkgs::list_drafts",
            "plugin_pkgs::get_draft",
            "plugin_pkgs::brain_sources",
        ],
    },
    Capability {
        key: "local_runs.view",
        label: "See their own machines, the team's local runs policy and where each run ran",

        short_label: "See local runs",
        min_role: "viewer",
        handlers: &[
            "local_runs::dash::me",
            "local_runs::dash::consent",
            "local_runs::dash::machines",
            "local_runs::dash::run_on",
            "local_runs::dash::policy",
            "local_runs::dash::run_local",
            "local_runs::asks::run_asks",
            "local_runs::asks::my_asks",
            "local_runs::dash::foryou",
            "local_runs::dash::learning",
            "local_runs::dash::notifications",
            "local_runs::dash::notify_health",
            "local_runs::dash::notify_test_status",
            "local_runs::dash::inbox",
            "local_runs::dash::inbox_read",
            "local_runs::dash::push_key",
            "local_runs::session::review_brief",
            "local_runs::session::ci_repro",
        ],
    },
    // ── Members ─────────────────────────────────────────────────────
    Capability {
        key: "local_runs",
        label: "Run their own tickets on their own machine: connect, pause or remove it, and choose where a run goes",

        short_label: "Run tickets on their machine",
        min_role: "member",
        handlers: &[
            "local_runs::dash::save_settings",
            "local_runs::dash::answer_consent",
            "local_runs::dash::pause_machine",
            "local_runs::dash::look_at_machine",
            "local_runs::dash::remove_machine",
            "local_runs::dash::save_notifications",
            "local_runs::dash::notify_test",
            "local_runs::dash::notify_open_settings",
            "local_runs::dash::push_subscribe",
            "local_runs::dash::push_forget",
            "local_runs::dash::send_link",
            "local_runs::dash::ask_admin",
            "local_runs::dash::run_where",
            "local_runs::plan_on::run_plan_on",
            "memory_proposals::propose",
            "local_runs::follow::run_follow_up",
            "local_runs::dash::run_held",
            "local_runs::asks::run_answer",
            "local_runs::dash::run_start",
            "local_runs::dash::run_rating",
            "local_runs::session::send_evidence",
            "local_runs::session::review_note",
            "local_runs::session::takeover",
            "local_runs::handed::give_back",
            "local_runs::open_here::open",
        ],
    },
    Capability {
        key: "brain_ask",
        label: "Ask questions in Chat, attach files, rate answers, and rename, share or delete their own chats",

        short_label: "Ask questions in Chat",
        min_role: "member",
        handlers: &[
            "brain::stream_token",
            "brain::create_attachment",
            "brain::update_thread",
            "brain::delete_thread",
            "brain::delete_threads",
            "brain::rate_message",
        ],
    },
    Capability {
        key: "plans",
        label: "Create, edit, approve and run plans and templates",

        short_label: "Create and run plans",
        min_role: "member",
        handlers: &[
            "plans::create_plan",
            "plans::update_plan",
            "plans::add_task",
            "plans::update_task",
            "plans::delete_task",
            "plans::approve_task",
            "plans::reject_task",
            "plans::approve_all_and_execute",
            "plans::force_run_task",
            "plans::execute_plan",
            "plans::generate_plan_openspec",
            "plans::plan_chat",
            "plans::rate_chat_answer",
            "plans::stream_token",
            "plans::create_template",
            "plans::create_template_from_plan",
            "plans::delete_template",
            "plans::use_template",
            "voyages::set_priority",
            "voyages::create_voyage",
            "voyages::turn_plan_into_voyage",
            "voyages::say",
            "voyages::answer",
            "voyages::add_source",
            "voyages::upload_source",
            "voyages::remove_source",
            "voyages::source_uploaded",
            "voyages::read",
            "voyages::resolve_problem",
            "voyages::edit_breakdown",
            "voyages::create_tickets",
            "voyages::update_settings",
            "voyages::change_owner",
            "voyages::set_run_on",
            "voyages::preview_handover",
            "voyages::switch_tracker",
            "voyages::epic_sync",
            "voyages::approve",
            "voyages::pause",
            "voyages::resume",
            "voyages::start",
            "voyages::start_next",
            "voyages::archive",
            "voyages::abandon",
            "voyages::set_health",
            "voyages::replan",
            "voyages::act",
            "voyages::answer_assignment",
        ],
    },
    Capability {
        key: "mcp_connect",
        label: "Connect your own account to MCP servers that use personal sign-in",

        short_label: "Sign in to MCP servers",
        min_role: "member",
        handlers: &[
            "mcp_servers::connect",
            "mcp_servers::oauth_callback",
            "mcp_servers::cancel_sign_in",
            "mcp_servers::disconnect",
            "agent_policy::decline_sign_in",
        ],
    },
    Capability {
        key: "start_runs",
        label: "Start runs from a task in words or a ticket",
        short_label: "Start runs",
        min_role: "member",
        handlers: &[
            "run_start::start_run",
            "start_work::options",
            "start_work::run_where",
            "auto_tasks::create",
            "auto_tasks::update",
            "auto_tasks::set_on",
            "auto_tasks::remove",
            "auto_tasks::test",
            "auto_tasks::new_secret",
        ],
    },
    Capability {
        key: "runs",
        label: "Start, retry, re-run, re-review, cancel, close or reopen runs",

        short_label: "Start, retry and cancel runs",
        min_role: "member",
        handlers: &[
            "foryou_give::give",
            "ticket_details::make_approach",
            "readiness::attach_plan",
            "readiness::detach_plan",
            "readiness::keep_plan",
            "give_start::change_start",
            "give_start::give_back",
            "give_queue::start",
            "give_queue::pause",
            "give_queue::resume",
            "give_queue::stop",
            "foryou_signals::act",
            "after_deploy::post",
            "course::add_rule",
            "course::remove_rule",
            "course::accept",
            "course::dismiss",
            "api::retry_run",
            "decisions::export_decisions",
            "chat_apps::caller::start",
            "run_answer::answer_run",
            "run_messages::post_message",
            "api::reset_and_rerun",
            "api::re_review_run",
            "api::cancel_run",
            "pr_care::set_care",
            "pr_care::put_mine",
            "run_close::close_run",
            "run_close::close_runs",
            "run_close::reopen_run",
            "run_close::close_superseded",
            "followup_dedupe::dedupe",
            // A UI proof video of one pull request (see routes::run_ui_proof).
            "run_ui_proof::ask_video",
        ],
    },
    Capability {
        key: "sprint_plan",
        label: "Plan the sprint from Claude or Navigator: assign, estimate, set priority and plan sprint moves, send them to Jira, and undo a plan",
        short_label: "Plan the sprint",
        min_role: "member",
        handlers: &[
            "sprint_plan_live::propose",
            "sprint_plan_live::apply",
            "sprint_plan_live::undo",
            "sprint_plan_live::send",
            "sprint_plan_live::dismiss",
        ],
    },
    Capability {
        key: "reviews",
        label: "Ask for a re-review, nudge whoever your pull request waits on, rate reviews, send release notes and release now",

        short_label: "Act on reviews and releases",
        min_role: "member",
        handlers: &[
            "reviewer::re_review",
            "reviewer::rate_review",
            "reviewer::send_release",
            "reviewer::release_now",
            "reviewer::control_gate",
            "foryou_nudge::nudge",
            "foryou_nudge::undo",
        ],
    },
    Capability {
        key: "recommendations",
        label: "Act on log findings: create fix PRs or plans, read sample lines, acknowledge or ignore them",

        short_label: "Act on log findings",
        min_role: "member",
        handlers: &[
            "log_analyzer::create_plan_from_recommendation",
            "log_analyzer::dismiss_recommendation",
            "log_findings::get_samples",
            "log_findings::get_repo",
            "log_findings::create_fix",
            "log_findings::ignore_finding",
            "log_findings::acknowledge_finding",
            "log_findings::reopen_finding",
        ],
    },
    Capability {
        key: "agents.approve",
        label: "Approve or deny what agents ask to do (once)",

        short_label: "Approve agent requests",
        min_role: "member",
        handlers: &["agent_policy::decide"],
    },
    Capability {
        key: "view_alerts",
        label: "See alerts and where they are routed",

        short_label: "See alerts",
        min_role: "member",
        handlers: &[
            "alerts::list_routes",
            "alerts::list_topic_alarms",
            "alerts::list_events",
            "alerts::get_event",
        ],
    },
    Capability {
        key: "view_integrations",
        label: "See integrations, what each can do and whether it works",

        short_label: "See integrations",
        min_role: "member",
        handlers: &[
            "integrations::list",
            "chat_apps::status",
            "chat_apps::unlink_me",
            "jira_app_status::get_status",
            "aws_access::get_access",
            "aws_access::validate",
            "aws_access::catalog",
        ],
    },
    Capability {
        key: "plugins.run",
        label: "Start plugin runs from a brief, edit drafts and send them for review",

        short_label: "Run plugins",
        min_role: "member",
        handlers: &[
            "plugin_pkgs::start_run",
            "plugin_pkgs::edit_draft",
            "plugin_pkgs::submit_draft",
        ],
    },
    Capability {
        key: "plugins.approve",
        label: "Approve, reject, stop or cancel plugin drafts (only for plugins that name you as an approver, or as an admin when a plugin names none)",

        short_label: "Approve plugin drafts",
        min_role: "member",
        handlers: &[
            "plugin_pkgs::approve_draft",
            "plugin_pkgs::reject_draft",
            "plugin_pkgs::stop_draft",
            "plugin_pkgs::cancel_draft",
        ],
    },
    // ── Billing role (and admins, owners) ───────────────────────────
    Capability {
        key: BILLING_MANAGE,
        label: "Manage billing: choose the plan, pay, change the card, cancel or restart the plan, see and download invoices, and set the billing email and tax details",

        short_label: "Manage billing",
        min_role: "billing",
        handlers: &[
            "billing::preview",
            "billing::subscribe",
            "billing::subscribe_confirm",
            "billing::subscribe_abandon",
            "billing::card_setup",
            "billing::card_default",
            "billing::card_remove",
            "billing::list_invoices",
            "billing::invoices_archive",
            "billing::get_invoice",
            "billing::invoice_pay",
            "billing::invoice_pay_intent",
            "billing::invoice_send",
            "billing::restore_preview",
            "billing::put_details",
            "billing::add_tax_id",
            "billing::remove_tax_id",
            "billing::cancel",
            "billing::resume",
            "billing::change_interval",
            "billing::interval_preview",
            "billing::unschedule_interval",
            "billing::stop",
            "billing::refund_request",
            "hybrid_billing::link_confirm",
            "hybrid_billing::relay_preview",
            "hybrid_billing::relay_subscribe",
            "hybrid_billing::relay_confirm",
            "hybrid_billing::relay_remove",
        ],
    },
    // ── Admins ──────────────────────────────────────────────────────
    Capability {
        key: "ready_rules",
        label: "Set the team's ready rules for Navigator: what a ticket needs before it counts as ready, and whether a note goes to Jira when a plan is attached",
        short_label: "Set the ready rules",
        min_role: "admin",
        handlers: &["readiness::put_rules"],
    },
    Capability {
        key: "knowledge_manage",
        label: "Create, change and delete knowledge bases, upload and remove their files, connect apps whose pages stay in sync, and attach them to agents",

        short_label: "Manage knowledge bases",
        min_role: "admin",
        handlers: &[
            "knowledge::create_base",
            "knowledge_builtin::update",
            "knowledge::bedrock_bases",
            "knowledge_bedrock::list_keys",
            "knowledge_bedrock::create_key",
            "knowledge_bedrock::revoke_key",
            "knowledge_bedrock::get_sync",
            "knowledge_bedrock::save_sync",
            "knowledge_bedrock::run_sync",
            "knowledge_bedrock::export_template",
            "knowledge_bedrock::start_setup",
            "knowledge_bedrock::cancel_setup",
            "knowledge::bedrock_import",
            "knowledge::search_tools",
            "knowledge::start_archive",
            "knowledge::finish_archive",
            "knowledge::check_connection",
            "knowledge::update_base",
            "knowledge::delete_base",
            "knowledge::start_upload",
            "knowledge::finish_upload",
            "knowledge::delete_file",
            "knowledge_sources::connectors",
            "knowledge_sources::connect",
            "knowledge_sources::signin",
            "knowledge_sources::disconnect",
            "knowledge_sources::browse",
            "knowledge_sources::create_source",
            "knowledge_sources::update_source",
            "knowledge_sources::sync_source",
            "knowledge_sources::source_signin",
            "knowledge_sources::source_connection",
            "knowledge_sources::retry_items",
            "knowledge_sources::approve_source",
            "knowledge_sources::put_settings",
            "chat_web::put_hosts",
            "knowledge_sources::delete_source",
        ],
    },
    Capability {
        key: "people",
        label: "Invite people, resend or revoke any pending invite, send set-up emails, link GitHub accounts, and change or remove members and viewers",

        short_label: "Invite and manage people",
        min_role: "admin",
        handlers: &[
            "users::invite_user",
            "users::resend_invite",
            "users::send_setup_email",
            "users::send_setup_emails_all",
            "users::update_role",
            "users::remove_user",
            "users::link_github",
            "knowledge_builtin::set_readers",
        ],
    },
    Capability {
        key: "sign_in",
        label: "Require two-factor sign-in for the team, see who has it, reset a person's two-factor sign-in, set up Okta or the team's Microsoft Entra app and tenant, require single sign-on, give an unlinked member a one-time claim link, and on a self-hosted install change who may join (allowed email domains)",

        short_label: "Set sign-in rules",
        min_role: "admin",
        // Sign-in rules stay with built-in admins and owners
        // (`NEVER_IN_CUSTOM_ROLES`).
        handlers: &[
            "sign_in::get_settings",
            "sign_in::update_settings",
            "sign_in::reset_two_factor",
            "oidc_signin::okta_get",
            "oidc_signin::okta_test",
            "oidc_signin::okta_save",
            "oidc_signin::okta_toggle",
            "oidc_signin::okta_delete",
            "oidc_signin::okta_discard_draft",
            "oidc_signin::okta_verify_domains",
            "oidc_signin::okta_release_domain",
            "entra_sso::get_setup",
            "entra_sso::save_setup",
            "entra_sso::test_link",
            "entra_sso::set_enabled",
            "entra_sso::delete_setup",
            "entra_app::app_get",
            "entra_app::app_test",
            "entra_app::app_save",
            "entra_app::app_delete",
            "entra_app::app_discard_draft",
            "sso_claim::issue",
            "sso_claim::revoke",
        ],
    },
    Capability {
        key: "roles",
        label: "Create, edit and delete custom roles, give people a custom role, and see the log of role changes",

        short_label: "Manage custom roles",
        min_role: "admin",
        // Each of these also checks for a built-in admin or owner itself
        // (`roles::role_manager`): a custom role never manages roles.
        handlers: &[
            "roles::create_role",
            "roles::update_role",
            "roles::delete_role",
            "roles::list_audit",
        ],
    },
    Capability {
        key: "api_keys",
        label: "Create and revoke the team's API keys, each with scopes no wider than your own",

        short_label: "Manage API keys",
        min_role: "admin",
        handlers: &["api_keys::list", "api_keys::create", "api_keys::revoke"],
    },
    Capability {
        key: "delete_plans",
        label: "Delete plans",

        short_label: "Delete plans",
        min_role: "admin",
        handlers: &["plans::delete_plan"],
    },
    Capability {
        key: "repos",
        label: "Manage repositories: sync, turn on, roles, codegen environment, code graph (turn off, rebuild) and infrastructure scans",

        short_label: "Manage repositories",
        min_role: "admin",
        handlers: &[
            "api::sync_repos",
            "api::set_repo_role",
            "api::get_codegen_env",
            "api::put_codegen_env",
            "api::update_repo",
            "api::delete_repo",
            "api::regenerate_repo",
            "graph::update_config",
            "graph::rebuild",
            "app_map::rebuild",
            "app_map::get_settings",
            "app_map::put_settings",
            "infrastructure::refresh_infrastructure",
            "infrastructure::refresh_repo_infrastructure",
            // A repository's preview access (see routes::preview_access).
            "preview_access::get",
            "preview_access::put",
            "preview_access::delete",
            // Its UI proof on a simulator (see routes::expo_proof).
            "expo_proof::get",
            "expo_proof::put",
            "expo_proof::delete",
            // The staging-only CMS write connection (see routes::staging_cms).
            "staging_cms::get",
            "staging_cms::put",
            "staging_cms::delete",
        ],
    },
    Capability {
        key: "agent_settings",
        label: "Edit instructions, rules (and the rules people state in Chat, apps and reviews), voice, agent context, workflow, git conventions and reviewer settings, and remove what the reviewer learned",

        short_label: "Edit agent settings",
        min_role: "admin",
        handlers: &[
            "api::update_global_instructions",
            "api::update_repo_instructions",
            "api::update_global_rules",
            "api::update_repo_rules",
            "api::update_global_voice",
            "api::update_repo_voice",
            "api::update_global_agents",
            "api::update_repo_agents",
            "api::update_workflow_settings",
            "api::update_git_conventions",
            "reviewer::update_org_config",
            "reviewer::update_config",
            "stale_prs::put_config",
            "pr_care::put_repo",
            "approval_risk::put_mode",
            "prs_overview::put_settings",
            "stale_prs::put_keep_open",
            "review_lessons::delete_lesson",
            "team_rules::add",
            "team_rules::update",
            "team_rules::remove",
        ],
    },
    Capability {
        key: "setup",
        label: "Run Setup: analyze repos, review and apply recommended settings, undo a Setup run, and set up new repos automatically. Each change also needs the permission of its setting",

        short_label: "Run Setup",
        min_role: "admin",
        handlers: &[
            "repo_setup::create_run",
            "repo_setup::put_decisions",
            "repo_setup::apply_run",
            "repo_setup::undo_run",
            "repo_setup::put_settings",
            "repo_setup::mark_seen",
            "repo_setup::switch_on",
            "repo_setup::use_recommended",
        ],
    },
    Capability {
        key: "agents.permissions",
        label: "Edit agent permissions: rules, presets, the autonomy limit, agent switches, pause all agents, sandbox allowlists, and approve \"always\"",

        short_label: "Edit agent permissions",
        min_role: "admin",
        handlers: &[
            "agent_policy::save_settings",
            "agent_policy::add_rule",
            "agent_policy::remove_rule",
            "agent_policy::apply_preset",
            "agent_policy::set_switch",
            "agent_policy::set_commands",
            "agent_policy::decide_suggestion",
            "agent_policy::pause_all",
            "agent_policy::resume_all",
        ],
    },
    Capability {
        key: "local_runs.manage",
        label: "Set the team's local runs policy, see and remove anyone's machine, and pause every machine at once",

        short_label: "Manage local runs",
        min_role: "admin",
        handlers: &[
            "local_runs::dash::save_policy",
            "local_runs::dash::kill",
            "local_runs::dash::work_routes_get",
            "local_runs::dash::work_routes_save",
        ],
    },
    Capability {
        key: "learning",
        label: "Pin a prompt variant, revert or restore what CoderHelm learned, and tune the reward weights",

        short_label: "Manage what agents learned",
        min_role: "admin",
        handlers: &[
            "learning::pin_variant",
            "learning::retire_strategy",
            "learning::restore_strategy",
            "learning::unfreeze",
            "learning::revert_change",
            "learning::restore_change",
            "learning::put_weights",
            "learning::forget_reviewer",
            "learning::put_guide_setting",
            "learning::put_judge_setting",
            "learning::put_attempts_setting",
            "learning::put_second_reading",
        ],
    },
    Capability {
        key: "memory",
        label: "Add, edit and delete team memory",

        short_label: "Edit team memory",
        min_role: "admin",
        handlers: &[
            "memory::create_memory",
            "memory::update_memory",
            "memory::delete_memory",
            "memory_proposals::keep_proposal",
            "memory_proposals::dismiss_proposal",
        ],
    },
    Capability {
        key: "integrations",
        label: "Connect GitHub, Jira, AWS accounts, monitoring and docs tools, Teams and MCP servers (and the tools agents get from each), and choose what each may do",

        short_label: "Connect integrations",
        min_role: "admin",
        handlers: &[
            "github::link_installation",
            "chat_apps::save_app",
            "chat_apps::package",
            "chat_apps::channels",
            "chat_apps::set_channel",
            "chat_apps::disconnect",
            "api::get_jira_integration_check",
            "api::generate_jira_secret",
            "api::delete_jira_secret",
            "api::update_jira_config",
            "hybrid_jira::link_view",
            "hybrid_jira::link_confirm",
            "hybrid_jira::team_link",
            "hybrid_jira::team_unlink",
            "api::update_jira_projects",
            "log_analyzer::create_connection",
            "log_analyzer::update_connection",
            "log_analyzer::delete_connection",
            "log_analyzer::test_connection",
            "log_analyzer::get_cfn_url",
            "log_analyzer::download_template",
            "log_analyzer::get_rec_notify",
            "log_analyzer::put_rec_notify",
            "plugins::enable_plugin",
            "plugins::disable_plugin",
            "plugins::update_credentials",
            "plugins::update_prompt",
            "plugins::test_connection",
            "knowledge_tokens::save_token",
            "mcp_servers::detect_auth",
            "mcp_servers::create",
            "mcp_servers::remove",
            "mcp_servers::set_client",
            "mcp_servers::save_own_app",
            "mcp_servers::connect_coderhelm_app",
            "mcp_servers::set_key",
            "mcp_servers::set_tools",
            "mcp_servers::approve",
            "mcp_servers::check",
            "mcp_servers::set_prompt",
            "mcp_servers::activity",
            "integrations::check_aws",
            "integrations::check_aws_permissions",
            "integrations::set_aws_abilities",
            "aws_access::put_access",
            "aws_access::check_access",
        ],
    },
    Capability {
        key: "data_sources",
        label: "Manage data sources, team tools and skills",

        short_label: "Manage data sources and tools",
        min_role: "admin",
        handlers: &[
            "data_sources::list",
            "data_sources::activity",
            "data_sources::probe",
            "data_sources::check",
            "data_sources::create",
            "data_sources::create_rest",
            "data_sources::create_search",
            "data_sources::update",
            "data_sources::private_networks",
            "data_sources::private_network_plan",
            "data_sources::remove",
            "data_sources::replace_key",
            "data_sources::test",
            "data_sources::samples",
            "data_sources::try_lookup",
            "data_sources::hidden_suggestions",
            "data_sources::decide_hidden_suggestions",
            "data_sources::aws_setup",
            "data_sources::aws_connect",
            "data_sources::create_logs",
            "data_sources::create_database",
            "connectors::list",
            "connectors::save",
            "connectors::test",
            "connectors::remove",
            "connectors::aws_check",
            "tools::list",
            "tools::check",
            "tools::create",
            "tools::get",
            "tools::approve",
            "tools::update",
            "tools::remove",
            "tools::preview",
            "tools::asks",
            "tools::decide",
            "skills::connect",
            "skills::disconnect",
            "skills::sync",
            "skills::set_enabled",
            "skills::try_agent",
            "skills::recheck",
            "skills::set_use_translated",
            "skills::set_always_apply",
            "skills::set_reviews",
            "skill_runs::create",
            "skill_runs::update",
            "skill_runs::remove",
            "skill_runs::run_now",
            "skill_runs::resolve",
        ],
    },
    Capability {
        key: "auto_tasks",
        label: "Let the team's automatic tasks start runs, or stop them all",
        short_label: "Switch automatic tasks",
        min_role: "admin",
        handlers: &["auto_tasks::set_switch"],
    },
    Capability {
        key: "tests",
        label: "Change test settings; quarantine, pin, fix and remove tests; open setup pull requests",

        short_label: "Manage tests",
        min_role: "admin",
        handlers: &[
            "tests::put_settings",
            "tests_setup::preview",
            "tests_setup::open_pr",
            "tests::quarantine",
            "tests::pin",
            "tests::fix",
            "tests::remove",
            "tests::accept_recommendation",
            "tests::dismiss_recommendation",
            "tests::dismiss_recommendations",
        ],
    },
    Capability {
        key: "alerts",
        label: "Configure alert routes, the alert budget, alert notifications and automatic fixes for log findings",

        short_label: "Configure alerts",
        min_role: "admin",
        handlers: &[
            "log_findings::put_autofix",
            "alerts::put_route",
            "alerts::resolve_repo",
            "alerts::delete_route",
            "alerts::get_notify",
            "alerts::put_notify",
            "alerts::get_updates_notify",
            "alerts::put_updates_notify",
            "alerts::get_budget",
            "alerts::put_budget",
            "alerts::test_notify",
        ],
    },
    Capability {
        key: "security",
        label: "Change security fix settings, dismiss or reopen findings, open fix PRs, approve infrastructure updates CoderHelm applies in AWS, check repositories now and preview what would open",

        short_label: "Manage security fixes",
        min_role: "admin",
        handlers: &[
            "security::put_config",
            "infra_security::check",
            "infra_security::put_config",
            "infra_security::fix",
            "infra_security::apply",
            "security::dismiss",
            "security::reopen",
            "security::scan",
            "security::preview",
            "security::fix",
        ],
    },
    Capability {
        key: "model_provider",
        label: "See and change the model provider key",

        short_label: "Change the model provider key",
        min_role: "admin",
        handlers: &["api::get_model_provider", "api::update_model_provider"],
    },
    Capability {
        key: "system",
        label: "See system health and retry or clear failed events",

        short_label: "System health and updates",
        min_role: "admin",
        handlers: &[
            "api::health",
            "dlq::list_dlq_messages",
            "dlq::redrive_dlq_message",
            "dlq::delete_dlq_message",
            "dlq::purge_dlq",
        ],
    },
    Capability {
        key: "webhooks",
        label: "Add, change and delete webhook endpoints, reveal and rotate their signing secrets, and send, resend and replay their events",

        short_label: "Manage webhooks",
        min_role: "admin",
        handlers: &[
            "webhooks::event_types",
            "webhooks::list_endpoints",
            "webhooks::create_endpoint",
            "webhooks::get_endpoint",
            "webhooks::update_endpoint",
            "webhooks::delete_endpoint",
            "webhooks::reveal_secret",
            "webhooks::rotate_secret",
            "webhooks::send_test",
            "webhooks::list_endpoint_deliveries",
            "webhooks::resend_delivery",
            "webhooks::replay",
        ],
    },
    Capability {
        key: "deliveries",
        label: "See every event in and out (webhooks, relay forwards, notifications, email), how they went over time, and send failed ones again",

        short_label: "Resend event deliveries",
        min_role: "admin",
        handlers: &[
            "deliveries::list",
            "deliveries_analytics::analytics",
            "deliveries::get",
            "deliveries::redeliver",
        ],
    },
    Capability {
        key: "budget",
        label: "Set the monthly token limit and the daily limits on automatic work",

        short_label: "Set the token limits",
        min_role: "admin",
        handlers: &[
            "api::update_budget",
            "usage_where::get_spend",
            "usage_where::put_watch",
            "usage_where::get_daily_limits",
            "usage_where::put_daily_limits",
        ],
    },
    Capability {
        key: "support",
        label: "Let CoderHelm support into the workspace, and manage every support ticket the team files",

        short_label: "Manage support access",
        min_role: "admin",
        // Enforced inside the support handlers by the built-in role, so it
        // stays with built-in admins and owners (`NEVER_IN_CUSTOM_ROLES`).
        handlers: &[],
    },
    Capability {
        key: "system",
        label: "See this install's version, setup checks and update readiness, update it or roll it back, change its domain, use CoderHelm's address, apps and event relay (hybrid), and send a test email (self-hosted installs; install admins only)",

        short_label: "System health and updates",
        min_role: "admin",
        // Also checked inside each handler: the person must be an install
        // admin (PLATFORM_ADMIN_EMAILS).
        handlers: &[
            "system::version",
            "system::set_auto_update",
            "system::set_uninstall_mode",
            "system::update_now",
            "system::cancel_update",
            "system::apply_update",
            "system::set_options",
            "system::check_update",
            "system::check_releases",
            "system::rollback",
            "system::test_email",
            "system::domain",
            "system::set_domain",
            "system::remove_domain",
            "setup_checks::checks",
            "setup_checks::preflight_route",
            "hybrid_install::get_status",
            "hybrid_install::register",
            "hybrid_install::unregister",
            "hybrid_install::name_available",
            "hybrid_install::claim_name",
            "hybrid_install::release_name",
            "hybrid_install::github_link",
            "hybrid_install::github_repositories",
            "hybrid_install::github_unlink",
            "hybrid_install::jira_link",
            "hybrid_install::jira_unlink",
            "hybrid_install::put_settings",
            "hybrid_install::relay_billing",
            "hybrid_install::relay_billing_link",
        ],
    },
    Capability {
        key: "system.models",
        label: "Change how this install calls Claude (Amazon Bedrock or Anthropic API keys), after every model it uses answers a test call (self-hosted installs; install admins only)",

        short_label: "Set how models are called",
        min_role: "admin",
        // Also checked inside each handler: the person must be an install
        // admin (PLATFORM_ADMIN_EMAILS).
        handlers: &[
            "system_models::get_models",
            "system_models::check_models",
            "system_models::set_models",
        ],
    },
    Capability {
        key: "emails",
        label: "Choose which optional emails this install sends, the name they come from, and whether it sends through its own Amazon SES or CoderHelm (self-hosted installs; install admins only)",

        short_label: "Choose install emails",
        min_role: "admin",
        // Also checked inside each handler: the person must be an install
        // admin (PLATFORM_ADMIN_EMAILS).
        handlers: &[
            "email_settings::get",
            "email_settings::put",
            "email_settings::get_sender",
            "email_settings::put_sender",
        ],
    },
    Capability {
        key: "platform_admin",
        label: "See self-hosted installs that use CoderHelm's hosted parts, and pause their email (CoderHelm's own platform admins only)",

        short_label: "Manage hosted installs",
        min_role: "admin",
        // Also checked inside each handler: the person must be a platform
        // admin on the hosted deployment.
        handlers: &[
            "hybrid_admin::summary",
            "hybrid_admin::detail",
            "hybrid_email::admin_pause",
        ],
    },
    Capability {
        key: "plugins.install",
        label: "Add plugin sources, install, update, pin or roll back plugins, and set their settings, approvers and limits",

        short_label: "Install and configure plugins",
        min_role: "admin",
        handlers: &[
            "plugin_pkgs::put_settings",
            "plugin_pkgs::add_source",
            "plugin_pkgs::sync_source",
            "plugin_pkgs::remove_source",
            "plugin_pkgs::install_plugin",
            "plugin_pkgs::approve_pending",
            "plugin_pkgs::decline_pending",
            "plugin_pkgs::set_options",
            "plugin_pkgs::rollback",
            "plugin_pkgs::sync_plugin",
            "plugin_pkgs::set_plugin_settings",
            "plugin_pkgs::set_limit",
            "plugin_pkgs::set_approvers",
            "plugin_pkgs::set_enabled",
            "plugin_pkgs::uninstall",
            // Also checked inside: a platform admin, or a self-hosted
            // install's owner.
            "plugin_pkgs::put_flag",
        ],
    },
    Capability {
        key: "plugins.audit",
        label: "Read the audit log",

        short_label: "Read the audit log",
        min_role: "admin",
        handlers: &[
            "plugin_pkgs::audit_log",
        ],
    },
    Capability {
        key: VOYAGES_AUTORUN,
        label: "Turn on auto-run for a voyage, so items start on their own when their order is met, and set the order of the team's voyages",

        short_label: "Auto-run voyages",
        min_role: "admin",
        // Enforced inside the voyage handlers (settings and priority), so a
        // custom role (a maintainer) can hold it without being an admin.
        handlers: &[],
    },
    Capability {
        key: "manage_admins",
        label: "Make someone an admin, and change or remove other admins",

        short_label: "Manage admins",
        min_role: "admin",
        // Enforced inside the people handlers by `can_manage` / `can_grant`.
        handlers: &[],
    },
    // ── Owners ──────────────────────────────────────────────────────
    Capability {
        key: "manage_owners",
        label: "Make someone an owner, and change or remove owners",

        short_label: "Manage owners",
        min_role: "owner",
        // Enforced inside the people handlers by `can_manage` / `can_grant`.
        handlers: &[],
    },
    Capability {
        key: "team_name",
        label: "Rename the team",

        short_label: "Rename the team",
        min_role: "owner",
        handlers: &["api::rename_team"],
    },
    Capability {
        key: "disconnect",
        label: "Remove the Jira integration or the model provider key",

        short_label: "Remove Jira or model key",
        min_role: "owner",
        handlers: &["api::delete_jira_integration", "api::delete_model_provider"],
    },
    Capability {
        key: "reset",
        label: "Reset account data",

        short_label: "Reset account data",
        min_role: "owner",
        handlers: &["api::reset_account"],
    },
];

/// May `actor_role` change the role of, or remove, someone whose role is
/// `target_role`? Admins manage everyone but owners, other admins included;
/// only owners manage owners. Nobody manages their own record (checked by
/// the people routes).
pub fn can_manage(actor_role: &str, target_role: &str) -> bool {
    let actor = role_level(actor_role);
    actor >= 4 || (actor >= 3 && role_level(target_role) <= 3)
}

/// The stricter rule for acting on someone's sign-in (resetting their
/// two-factor sign-in): admins act on viewers, members and billing; only
/// owners on admins and owners.
pub fn outranks(actor_role: &str, target_role: &str) -> bool {
    let actor = role_level(actor_role);
    actor >= 4 || (actor >= 3 && role_level(target_role) <= 2)
}

/// May `actor_role` give someone `new_role`? Same split as `can_manage`:
/// admins give Admin; only owners give Owner.
pub fn can_grant(actor_role: &str, new_role: &str) -> bool {
    VALID_ROLES.contains(&new_role) && can_manage(actor_role, new_role)
}

/// Roles `actor_role` may hand out from the selectors (assignable ones only).
pub fn grantable_roles(actor_role: &str) -> Vec<&'static str> {
    ROLES
        .iter()
        .filter(|r| r.assignable && can_grant(actor_role, r.key))
        .map(|r| r.key)
        .collect()
}

/// Why `actor_role` may not give `new_role`, in the words the role menu
/// shows beside a choice it can't take. `None` when they may.
pub fn grant_refusal(actor_role: &str, new_role: &str) -> Option<&'static str> {
    if can_grant(actor_role, new_role) {
        return None;
    }
    if !VALID_ROLES.contains(&new_role) {
        return Some("That isn't a role.");
    }
    if role_level(actor_role) < role_level("admin") {
        return Some("Only admins and owners change roles.");
    }
    Some(match new_role {
        "owner" => "Only an owner can make someone an owner.",
        _ => "Your role can't give this one.",
    })
}

/// Admins and owners: the people who manage the team. A team always keeps
/// at least one.
pub fn is_manager_role(role: &str) -> bool {
    matches!(role, "owner" | "admin")
}

// ── Custom roles ────────────────────────────────────────────────────
//
// A team's admins can make their own roles: a name, a description and a set
// of capabilities picked from `CAPABILITIES`. A member's record then holds
// `custom:<id>` as its role. Every request to the protected API goes through
// `resolve_access` (called once, from the auth middleware), which decides from
// the capability the routed handler belongs to. Built-in roles get the same
// decision their handler's own check makes; a custom role is let through only
// to handlers whose capability it holds, and the handler then sees the lowest
// built-in role that capability needs.

/// The role a member record holds when it has a custom role.
pub const CUSTOM_PREFIX: &str = "custom:";

/// Capabilities a custom role can never hold, whatever the table says about
/// them: managing roles, and support (checked by built-in role inside the
/// support handlers), stay with built-in admins and owners.
pub const NEVER_IN_CUSTOM_ROLES: &[&str] = &[
    "roles",
    // Giving and taking admin is for built-in admins and owners only.
    "manage_admins",
    "sign_in",
    "support",
    "system",
    "system.models",
    "emails",
    "platform_admin",
];

/// The id in a `custom:<id>` role, or `None` for a built-in role.
pub fn custom_role_id(role: &str) -> Option<&str> {
    role.strip_prefix(CUSTOM_PREFIX).filter(|id| !id.is_empty())
}

pub fn capability(key: &str) -> Option<&'static Capability> {
    CAPABILITIES.iter().find(|c| c.key == key)
}

/// Everyone on the team has these (seeing the workspace and the team, and
/// managing their own account); a custom role always includes them.
pub fn is_baseline(cap: &Capability) -> bool {
    role_level(cap.min_role) == 0
}

/// May this capability be picked for a custom role? Not the owner-only ones
/// (account-level changes, managing admins and owners) and not role
/// management. A capability added to the table later is customizable by
/// default, so it shows up in the role editor without other changes.
pub fn customizable(cap: &Capability) -> bool {
    role_level(cap.min_role) < role_level("owner") && !NEVER_IN_CUSTOM_ROLES.contains(&cap.key)
}

/// What a built-in role holds: every capability at or below its level.
pub fn builtin_capabilities(role: &str) -> BTreeSet<&'static str> {
    let level = role_level(role);
    CAPABILITIES
        .iter()
        .filter(|c| role_level(c.min_role) <= level)
        .map(|c| c.key)
        .collect()
}

/// What a stored custom role holds: the keys it lists that are still in the
/// table and still customizable, plus the baseline. A key that was dropped
/// from the table or made owner-only since is ignored, never trusted.
pub fn custom_capabilities<'a>(
    stored: impl IntoIterator<Item = &'a str>,
) -> BTreeSet<&'static str> {
    let mut out: BTreeSet<&'static str> = CAPABILITIES
        .iter()
        .filter(|c| is_baseline(c))
        .map(|c| c.key)
        .collect();
    for key in stored {
        if let Some(cap) = capability(key).filter(|c| customizable(c)) {
            out.insert(cap.key);
            // Working with runs has always included starting them; the
            // capability on its own is for a role, or an API key, that
            // only starts.
            if cap.key == "runs" {
                out.insert("start_runs");
            }
        }
    }
    out
}

/// The highest built-in role whose capabilities are all in `caps`. A handler
/// outside the table (or in a baseline capability) runs as this role, so
/// whatever it does by role never goes past what the holder has.
pub fn floor_role(caps: &BTreeSet<&'static str>) -> &'static str {
    ["owner", "admin", "member"]
        .into_iter()
        .find(|r| builtin_capabilities(r).is_subset(caps))
        .unwrap_or("viewer")
}

/// The capability a routed handler (`file::function`) belongs to.
pub fn handler_capability(handler: &str) -> Option<&'static Capability> {
    CAPABILITIES.iter().find(|c| c.handlers.contains(&handler))
}

/// What someone holds: their stored role and the capabilities it gives.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Holder {
    /// The role on their record: a built-in key or `custom:<id>`.
    pub role: String,
    pub caps: BTreeSet<&'static str>,
    /// Set for a custom role: its id and name.
    pub custom: Option<CustomRoleRef>,
}

/// A custom role, by id and name.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, utoipa::ToSchema)]
pub struct CustomRoleRef {
    /// The role's id.
    #[schema(example = "01JB7Z2R4T6V8X0Z2B4D6F8H0K")]
    pub id: String,
    /// The role's name, as the team page shows it.
    #[schema(example = "Release manager")]
    pub name: String,
}

impl Holder {
    pub fn builtin(role: &str) -> Self {
        Self {
            role: role.to_string(),
            caps: builtin_capabilities(role),
            custom: None,
        }
    }

    /// A custom role. `stored` is `None` when the role no longer exists:
    /// then only the baseline is held.
    pub fn custom(id: &str, stored: Option<(&str, &[String])>) -> Self {
        let (name, caps) = match stored {
            Some((name, caps)) => (name, custom_capabilities(caps.iter().map(String::as_str))),
            None => ("Removed role", custom_capabilities([])),
        };
        Self {
            role: format!("{CUSTOM_PREFIX}{id}"),
            caps,
            custom: Some(CustomRoleRef {
                id: id.to_string(),
                name: name.to_string(),
            }),
        }
    }

    pub fn floor(&self) -> &'static str {
        match &self.custom {
            None if VALID_ROLES.contains(&self.role.as_str()) => ROLES
                .iter()
                .find(|r| r.key == self.role)
                .map_or("viewer", |r| r.key),
            None => "viewer",
            Some(_) => floor_role(&self.caps),
        }
    }

    pub fn holds(&self, cap: &str) -> bool {
        self.caps.contains(cap)
    }

    /// Built-in admins and owners only. Custom roles never manage roles.
    pub fn manages_roles(&self) -> bool {
        self.custom.is_none() && role_level(&self.role) >= role_level("admin")
    }
}

/// The decision for one request.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Access {
    /// Go on. For a custom role the handler runs as `effective_role`.
    Allow { effective_role: &'static str },
    /// The holder lacks the capability this handler belongs to.
    Deny { capability: &'static Capability },
}

/// The one place a request is decided. `handler` is the routed handler
/// (`file::function`), `None` when the route is not known.
///
/// A handler in no capability, or in a baseline one, is allowed and runs as
/// the holder's floor role (its own checks apply on top). A handler in a
/// capability the holder has is allowed and runs as the higher of the floor
/// and the capability's role; anything else is refused.
pub fn resolve_access(holder: &Holder, handler: Option<&str>) -> Access {
    let floor = holder.floor();
    let Some(cap) = handler.and_then(handler_capability) else {
        return Access::Allow {
            effective_role: floor,
        };
    };
    if !holder.holds(cap.key) {
        return Access::Deny { capability: cap };
    }
    let need = ROLES
        .iter()
        .find(|r| r.key == cap.min_role)
        .map_or("viewer", |r| r.key);
    Access::Allow {
        effective_role: if role_level(need) > role_level(floor) {
            need
        } else {
            floor
        },
    }
}

/// Why a set of capabilities can't be a custom role.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RoleCapError {
    Unknown(String),
    /// Owner-only or role management.
    NotAllowed(&'static Capability),
    /// The person making the role doesn't hold it.
    MoreThanYouHave(&'static Capability),
}

impl RoleCapError {
    pub fn message(&self) -> String {
        match self {
            Self::Unknown(k) => format!("\"{k}\" isn't something a role can do."),
            Self::NotAllowed(c) if role_level(c.min_role) >= role_level("owner") => format!(
                "\"{}\" stays with owners and can't go into a custom role.",
                c.label
            ),
            Self::NotAllowed(c) => format!(
                "\"{}\" stays with admins and owners and can't go into a custom role.",
                c.label
            ),
            Self::MoreThanYouHave(c) => format!(
                "You can't give a role \"{}\", because your own role doesn't include it.",
                c.label
            ),
        }
    }
}

/// The capabilities a new or edited custom role will hold, checked: every key
/// is in the table, customizable, and held by `actor`. The baseline is added.
pub fn checked_role_capabilities(
    actor: &Holder,
    requested: &[String],
) -> Result<BTreeSet<&'static str>, RoleCapError> {
    for key in requested {
        let cap = capability(key).ok_or_else(|| RoleCapError::Unknown(key.clone()))?;
        if !customizable(cap) {
            return Err(RoleCapError::NotAllowed(cap));
        }
        if !actor.holds(cap.key) {
            return Err(RoleCapError::MoreThanYouHave(cap));
        }
    }
    Ok(custom_capabilities(requested.iter().map(String::as_str)))
}

/// May `actor` give someone a role holding `target_caps`? Only when the actor
/// holds all of it: nobody hands out more than they have.
pub fn within(actor: &Holder, target_caps: &BTreeSet<&'static str>) -> bool {
    target_caps.is_subset(&actor.caps)
}

/// A built-in role a custom role can start from: the role's capabilities
/// that a custom role may hold.
pub fn template_capabilities(role: &str) -> Option<Vec<&'static str>> {
    ROLES.iter().find(|r| r.key == role && r.assignable)?;
    Some(
        CAPABILITIES
            .iter()
            .filter(|c| role_level(c.min_role) <= role_level(role) && customizable(c))
            .map(|c| c.key)
            .collect(),
    )
}

// ── Routed handlers ─────────────────────────────────────────────────

/// `(METHOD, path)` → `file::function` for every route of the protected API
/// router, read from `main.rs` once. Paths are as written there (without the
/// `/api` prefix the router is nested under).
pub fn api_route_handlers() -> &'static HashMap<(String, String), String> {
    static ROUTES: OnceLock<HashMap<(String, String), String>> = OnceLock::new();
    ROUTES.get_or_init(|| parse_api_routes(include_str!("main.rs")))
}

/// The handler a request was routed to, from its method and matched path.
pub fn routed_handler(method: &str, matched_path: &str) -> Option<&'static str> {
    let routes = api_route_handlers();
    let find = |p: &str| {
        routes
            .get(&(method.to_ascii_uppercase(), p.to_string()))
            .map(String::as_str)
    };
    find(matched_path).or_else(|| matched_path.strip_prefix("/api").and_then(find))
}

fn parse_api_routes(src: &str) -> HashMap<(String, String), String> {
    let mut out = HashMap::new();
    let Some(start) = src.find("let api_routes") else {
        return out;
    };
    let end = src[start..]
        .find("middleware::auth::require_auth")
        .map_or(src.len(), |e| start + e);
    let mut rest = &src[start..end];
    while let Some(i) = rest.find(".route(") {
        rest = &rest[i + ".route(".len()..];
        let mut depth = 1;
        let mut close = rest.len();
        for (k, ch) in rest.char_indices() {
            match ch {
                '(' => depth += 1,
                ')' => {
                    depth -= 1;
                    if depth == 0 {
                        close = k;
                        break;
                    }
                }
                _ => {}
            }
        }
        let call = &rest[..close];
        rest = &rest[close..];
        let Some(q1) = call.find('"') else { continue };
        let Some(len) = call[q1 + 1..].find('"') else {
            continue;
        };
        let path = &call[q1 + 1..q1 + 1 + len];
        let handlers = &call[q1 + 2 + len..];
        for method in ["get", "post", "put", "delete", "patch"] {
            let word = format!("{method}(routes::");
            for (at, _) in handlers.match_indices(&word) {
                if at > 0 && handlers[..at].ends_with(|c: char| c.is_alphanumeric() || c == '_') {
                    continue;
                }
                let name: String = handlers[at + word.len()..]
                    .chars()
                    .take_while(|c| c.is_alphanumeric() || *c == '_' || *c == ':')
                    .collect();
                if name.contains("::") {
                    out.insert(
                        (method.to_ascii_uppercase(), path.to_string()),
                        name.trim_end_matches(':').to_string(),
                    );
                }
            }
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;

    /// The role check a handler body starts with, as a level. `None` = no check.
    fn guard_level(body: &str) -> Option<u8> {
        let mut found: Vec<(usize, u8)> = Vec::new();
        let mut push = |pat: &str, level: u8| {
            if let Some(i) = body.find(pat) {
                found.push((i, level));
            }
        };
        for n in 0..=4u8 {
            push(&format!("claims.require_role({n})"), n);
        }
        push("if !is_admin_or_owner(&claims.role) {", 3);
        push("admin(&claims)?", 3);
        push("role_manager(&claims)?", 3);
        push("authorize_gate_control(claims.role_level()", 1);
        push(
            "if claims.role != \"owner\" && claims.role != \"admin\" {",
            3,
        );
        push("if claims.role != \"owner\" {", 4);
        push("if role_level < 3 {", 3);
        found.sort();
        found.first().map(|&(_, l)| l)
    }

    /// `file::function` → its role check, for every handler main.rs routes.
    fn routed_guards() -> BTreeMap<String, Option<u8>> {
        let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
        let main = std::fs::read_to_string(dir.join("main.rs")).unwrap();
        let mut routed = BTreeSet::new();
        for chunk in main.split("routes::").skip(1) {
            let mut parts = chunk.splitn(3, "::");
            let mut file = parts.next().unwrap_or("").to_string();
            let mut rest = parts.next().unwrap_or("");
            // A submodule of a module kept in its own folder
            // (`routes::local_runs::dash::me`).
            let sub: String = rest
                .chars()
                .take_while(|c| c.is_alphanumeric() || *c == '_')
                .collect();
            let third = parts.next().unwrap_or("");
            if rest.len() == sub.len()
                && dir
                    .join("routes")
                    .join(&file)
                    .join(format!("{sub}.rs"))
                    .exists()
            {
                file = format!("{file}/{sub}");
                rest = third;
            }
            let func: String = rest
                .chars()
                .take_while(|c| c.is_alphanumeric() || *c == '_')
                .collect();
            let is_ident = file
                .chars()
                .all(|c| c.is_alphanumeric() || c == '_' || c == '/');
            if !file.is_empty() && is_ident && !func.is_empty() {
                routed.insert((file, func));
            }
        }
        let mut out = BTreeMap::new();
        for (file, func) in routed {
            let flat = dir.join("routes").join(format!("{file}.rs"));
            // A module kept in its own folder (`routes/billing/mod.rs`).
            let path = if flat.exists() {
                flat
            } else {
                dir.join("routes").join(&file).join("mod.rs")
            };
            let file = file.replace('/', "::");
            let Ok(src) = std::fs::read_to_string(&path) else {
                continue;
            };
            let sig = format!("\npub async fn {func}(");
            let Some(start) = src.find(&sig) else {
                continue;
            };
            let end = src[start..]
                .find("\n}\n")
                .map(|e| start + e)
                .unwrap_or(src.len());
            out.insert(format!("{file}::{func}"), guard_level(&src[start..end]));
        }
        out
    }

    #[test]
    fn every_role_checked_route_is_in_the_permissions_table_at_its_level() {
        let guards = routed_guards();
        assert!(guards.len() > 100, "parsed only {} routes", guards.len());
        let mut listed: BTreeMap<&str, u8> = BTreeMap::new();
        for cap in CAPABILITIES {
            let level = role_level(cap.min_role);
            assert!(
                ROLES.iter().any(|r| r.key == cap.min_role),
                "{}: unknown role {}",
                cap.key,
                cap.min_role
            );
            for h in cap.handlers {
                assert!(
                    listed.insert(h, level).is_none(),
                    "{h} is listed under more than one capability"
                );
                let Some(actual) = guards.get(*h) else {
                    if pending_handler(h) {
                        continue;
                    }
                    panic!("{h} (capability {}) is not a routed handler", cap.key);
                };
                assert_eq!(
                    actual.unwrap_or(0),
                    level,
                    "{h} requires level {:?} in code but permissions.rs says {} ({}). \
                     Update CAPABILITIES so the team page stays truthful.",
                    actual,
                    cap.min_role,
                    level
                );
            }
        }
        for (h, level) in &guards {
            if let Some(l) = level {
                if *l > 0 {
                    assert!(
                        listed.contains_key(h.as_str()),
                        "{h} requires role level {l} but is missing from \
                         permissions::CAPABILITIES — add it to the capability it belongs to \
                         so the team page shows it"
                    );
                }
            }
        }
    }

    /// Handlers listed ahead of the pull request that routes them: the relay
    /// billing routes (task 3). Checked like any other once their file exists.
    fn pending_handler(h: &str) -> bool {
        let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src/routes");
        h.starts_with("hybrid_billing::") && !dir.join("hybrid_billing.rs").exists()
    }

    #[test]
    fn every_billing_handler_is_in_a_billing_capability_and_only_the_reads_are_baseline() {
        let main = include_str!("main.rs");
        let mut routed: BTreeSet<String> = BTreeSet::new();
        for chunk in main.split("routes::billing::").skip(1) {
            let name: String = chunk
                .chars()
                .take_while(|c| c.is_alphanumeric() || *c == '_')
                .collect();
            if !name.is_empty() && name != "webhook" {
                routed.insert(format!("billing::{name}"));
            }
        }
        for chunk in main.split("routes::hybrid_billing::").skip(1) {
            let name: String = chunk
                .chars()
                .take_while(|c| c.is_alphanumeric() || *c == '_')
                .collect();
            routed.insert(format!("hybrid_billing::{name}"));
        }
        assert!(routed.len() >= 28, "only {} billing routes", routed.len());
        for h in &routed {
            let cap = handler_capability(h)
                .unwrap_or_else(|| panic!("{h} is routed but in no capability"));
            assert!(
                cap.key == BILLING_VIEW || cap.key == BILLING_MANAGE,
                "{h} is under {}",
                cap.key
            );
        }
        let view = capability(BILLING_VIEW).unwrap();
        assert!(is_baseline(view));
        let reads: BTreeSet<&str> = view.handlers.iter().copied().collect();
        assert_eq!(
            reads,
            BTreeSet::from([
                "billing::get_config",
                "billing::get_summary",
                "billing::get_usage",
                "billing::get_status",
                "hybrid_billing::link_view",
            ])
        );
        let manage = capability(BILLING_MANAGE).unwrap();
        assert_eq!(manage.min_role, "billing");
        assert!(customizable(manage));
        // The webhook is outside the session API: never decided by a role.
        assert!(routed_handler("POST", "/webhooks/stripe").is_none());
    }

    #[test]
    fn the_billing_role_is_assignable_and_holds_billing_with_a_members_work() {
        let billing = ROLES.iter().find(|r| r.key == "billing").unwrap();
        assert!(billing.assignable);
        let caps = builtin_capabilities("billing");
        assert!(caps.contains(BILLING_MANAGE));
        assert!(builtin_capabilities("member").is_subset(&caps));
        assert!(!caps.contains("repos"));
        for r in ["owner", "admin"] {
            assert!(builtin_capabilities(r).contains(BILLING_MANAGE), "{r}");
        }
        for r in ["member", "viewer", "reader"] {
            let c = builtin_capabilities(r);
            assert!(!c.contains(BILLING_MANAGE), "{r}");
            assert!(c.contains(BILLING_VIEW), "{r}");
        }
        // Admins may give the Billing role, as they give Member.
        assert!(can_grant("admin", "billing"));
        assert!(!can_grant("member", "billing"));
        assert!(grantable_roles("admin").contains(&"billing"));
        // A finance custom role: the baseline reads plus billing.manage.
        let finance = custom(&[BILLING_MANAGE]);
        assert!(matches!(
            resolve_access(&finance, Some("billing::subscribe")),
            Access::Allow {
                effective_role: "billing"
            }
        ));
        assert!(matches!(
            resolve_access(&finance, Some("api::sync_repos")),
            Access::Deny { .. }
        ));
    }

    fn custom(caps: &[&str]) -> Holder {
        let caps: Vec<String> = caps.iter().map(|c| c.to_string()).collect();
        Holder::custom("r1", Some(("QA", &caps)))
    }

    #[test]
    fn built_in_roles_resolve_like_their_handlers_check() {
        // For every handler in the table, a built-in role is let through
        // exactly when its level reaches the capability's.
        for role in ["viewer", "member", "billing", "admin", "owner"] {
            let holder = Holder::builtin(role);
            for cap in CAPABILITIES {
                for h in cap.handlers {
                    let allowed = matches!(resolve_access(&holder, Some(h)), Access::Allow { .. });
                    assert_eq!(
                        allowed,
                        role_level(role) >= role_level(cap.min_role),
                        "{role} on {h}"
                    );
                }
            }
        }
        // Handlers outside the table are left to their own checks.
        assert_eq!(
            resolve_access(&Holder::builtin("viewer"), Some("api::me")),
            Access::Allow {
                effective_role: "viewer"
            }
        );
        assert_eq!(
            resolve_access(&Holder::builtin("admin"), None),
            Access::Allow {
                effective_role: "admin"
            }
        );
    }

    #[test]
    fn a_custom_role_runs_only_what_it_holds_at_that_capabilitys_role() {
        let qa = custom(&["plans", "runs", "tests"]);
        // Plans and runs are member capabilities, tests an admin one.
        assert_eq!(
            resolve_access(&qa, Some("plans::create_plan")),
            Access::Allow {
                effective_role: "member"
            }
        );
        assert_eq!(
            resolve_access(&qa, Some("tests::quarantine")),
            Access::Allow {
                effective_role: "admin"
            }
        );
        // Not held: refused, naming the capability.
        match resolve_access(&qa, Some("api::sync_repos")) {
            Access::Deny { capability } => assert_eq!(capability.key, "repos"),
            other => panic!("{other:?}"),
        }
        assert!(matches!(
            resolve_access(&qa, Some("reviewer::rate_review")),
            Access::Deny { .. }
        ));
        // Everyone sees the workspace and manages their own account.
        assert!(matches!(
            resolve_access(&qa, Some("api::list_runs")),
            Access::Allow { .. }
        ));
        assert!(matches!(
            resolve_access(&qa, Some("users::change_password")),
            Access::Allow { .. }
        ));
        // Outside the table it runs as its floor: it lacks some member
        // capabilities, so it is a viewer there.
        assert_eq!(qa.floor(), "viewer");
        assert_eq!(
            resolve_access(&qa, Some("api::me")),
            Access::Allow {
                effective_role: "viewer"
            }
        );
        // With every member capability its floor is member, never more.
        let mut keys: Vec<&str> = builtin_capabilities("member").into_iter().collect();
        keys.push("repos");
        let wide = custom(&keys);
        assert_eq!(wide.floor(), "member");
        assert_eq!(
            resolve_access(&wide, Some("api::sync_repos")),
            Access::Allow {
                effective_role: "admin"
            }
        );
    }

    #[test]
    fn a_custom_role_never_holds_owner_only_capabilities_or_role_management() {
        let all: Vec<&str> = CAPABILITIES.iter().map(|c| c.key).collect();
        let everything = custom(&all);
        for cap in CAPABILITIES {
            let owner_only = role_level(cap.min_role) >= role_level("owner");
            if owner_only || NEVER_IN_CUSTOM_ROLES.contains(&cap.key) {
                assert!(!customizable(cap), "{}", cap.key);
                assert!(!everything.holds(cap.key), "{}", cap.key);
                for h in cap.handlers {
                    assert!(
                        matches!(resolve_access(&everything, Some(h)), Access::Deny { .. }),
                        "{h}"
                    );
                }
            } else {
                assert!(everything.holds(cap.key), "{}", cap.key);
            }
        }
        // The owner-only ones the team page names.
        for key in [
            "manage_admins",
            "manage_owners",
            "team_name",
            "disconnect",
            "reset",
        ] {
            assert!(!customizable(capability(key).unwrap()), "{key}");
        }
        assert!(!everything.manages_roles());
        assert!(Holder::builtin("admin").manages_roles());
        assert!(Holder::builtin("owner").manages_roles());
        assert!(!Holder::builtin("member").manages_roles());
        assert!(!Holder::builtin("viewer").manages_roles());
        // Asking for them is refused, by name.
        let owner = Holder::builtin("owner");
        for key in [
            "reset",
            "team_name",
            "manage_admins",
            "manage_owners",
            "disconnect",
            "roles",
        ] {
            assert!(
                matches!(
                    checked_role_capabilities(&owner, &[key.to_string()]),
                    Err(RoleCapError::NotAllowed(_))
                ),
                "{key}"
            );
        }
        assert!(matches!(
            checked_role_capabilities(&owner, &["superpowers".to_string()]),
            Err(RoleCapError::Unknown(_))
        ));
        // Templates drop them too.
        assert!(!template_capabilities("admin").unwrap().contains(&"roles"));
        assert!(template_capabilities("owner")
            .unwrap()
            .iter()
            .all(|k| customizable(capability(k).unwrap())));
        assert!(template_capabilities("billing")
            .unwrap()
            .contains(&BILLING_MANAGE));
    }

    #[test]
    fn nobody_makes_or_gives_a_role_with_more_than_they_hold() {
        let admin = Holder::builtin("admin");
        let ok = checked_role_capabilities(&admin, &["plans".into(), "repos".into()]).unwrap();
        assert!(ok.contains("plans") && ok.contains("repos"));
        // The baseline is always added.
        assert!(ok.contains("view") && ok.contains("own_account"));

        // A custom-role holder (were it ever let in) can't go past itself.
        let qa = custom(&["plans", "people"]);
        match checked_role_capabilities(&qa, &["plans".into(), "repos".into()]) {
            Err(RoleCapError::MoreThanYouHave(c)) => assert_eq!(c.key, "repos"),
            other => panic!("{other:?}"),
        }
        assert!(checked_role_capabilities(&qa, &["plans".into()]).is_ok());

        // Giving a role: only one that fits inside your own.
        assert!(within(&admin, &builtin_capabilities("member")));
        assert!(!within(&admin, &builtin_capabilities("owner")));
        assert!(!within(&qa, &builtin_capabilities("member")));
        assert!(within(&qa, &custom(&["plans"]).caps));
        assert!(!within(&qa, &custom(&["runs"]).caps));
        // Every custom role fits inside a built-in admin.
        let all: Vec<&str> = CAPABILITIES.iter().map(|c| c.key).collect();
        assert!(within(&admin, &custom(&all).caps));
    }

    #[test]
    fn checks_inside_handlers_follow_the_capability_too() {
        // The auto-merge gate's control runs as a member for a role holding
        // reviews, whatever its floor, and is refused without it.
        let reviewer = custom(&["reviews"]);
        assert_eq!(reviewer.floor(), "viewer");
        assert_eq!(
            resolve_access(&reviewer, Some("reviewer::control_gate")),
            Access::Allow {
                effective_role: "member"
            }
        );
        assert!(matches!(
            resolve_access(&custom(&["repos"]), Some("reviewer::control_gate")),
            Access::Deny { .. }
        ));
        // Support stays with built-in admins and owners.
        assert!(!customizable(capability("support").unwrap()));
        assert!(!custom(&["support"]).holds("support"));
        assert!(Holder::builtin("admin").holds("support"));
    }

    /// The chat is called Chat and its sources Knowledge. The old product
    /// name stays only in identifiers (routes, keys, module names), never in
    /// words people read: capability labels, messages, the model's own name
    /// for itself, or the public API document.
    #[test]
    fn the_old_chat_name_is_never_in_words_people_read() {
        // Built from parts so this test's own source doesn't trip it.
        let word = format!("{}{}", "bra", "in");
        let re = regex::Regex::new(&format!(
            r"(?i)(^|[^A-Za-z0-9_/#:\-]){word}([^A-Za-z0-9_/#:\-]|$)"
        ))
        .unwrap();
        for c in CAPABILITIES {
            for text in [c.label, c.short_label] {
                assert!(!re.is_match(text), "capability {} label: {}", c.key, text);
            }
        }
        let literal = regex::Regex::new(r#""((?:[^"\\]|\\.)*)""#).unwrap();
        let sources: &[(&str, &str)] = &[
            ("permissions.rs", include_str!("permissions.rs")),
            ("routes/brain.rs", include_str!("routes/brain.rs")),
            ("routes/chat_agent.rs", include_str!("routes/chat_agent.rs")),
            ("routes/chat_code.rs", include_str!("routes/chat_code.rs")),
            ("routes/knowledge.rs", include_str!("routes/knowledge.rs")),
            (
                "routes/chat_policy.rs",
                include_str!("routes/chat_policy.rs"),
            ),
            ("openapi.rs", include_str!("openapi.rs")),
            (
                "common agent_policy/model.rs",
                include_str!("../../common/src/agent_policy/model.rs"),
            ),
            (
                "common knowledge/answer.rs",
                include_str!("../../common/src/knowledge/answer.rs"),
            ),
        ];
        let mut found = Vec::new();
        for (file, src) in sources {
            for (n, line) in src.lines().enumerate() {
                if line.trim_start().starts_with("//") {
                    continue;
                }
                for m in literal.captures_iter(line) {
                    let text = &m[1];
                    // A bare key (the usage feature) or a source file name is an identifier.
                    if text.eq_ignore_ascii_case(&word) || text.ends_with(".rs") {
                        continue;
                    }
                    if re.is_match(text) {
                        found.push(format!("{file}:{}: {text}", n + 1));
                    }
                }
            }
        }
        let doc = include_str!("../../../docs/api/openapi.json");
        if re.is_match(doc) {
            found.push("docs/api/openapi.json".into());
        }
        assert!(
            found.is_empty(),
            "say Chat or Knowledge instead:\n{}",
            found.join("\n")
        );
    }

    #[test]
    fn brain_and_knowledge_routes_are_decided_by_their_capabilities() {
        let route = |m: &str, p: &str| routed_handler(m, p);
        assert_eq!(route("GET", "/knowledge"), Some("knowledge::list_bases"));
        assert_eq!(
            route("POST", "/knowledge/:kb_id/files"),
            Some("knowledge::start_upload")
        );
        assert_eq!(route("POST", "/brain/token"), Some("brain::stream_token"));
        assert_eq!(
            route("PUT", "/brain/threads/:thread_id"),
            Some("brain::update_thread")
        );
        assert_eq!(route("GET", "/brain/starters"), Some("brain::starters"));
        assert_eq!(
            route("POST", "/brain/threads/delete"),
            Some("brain::delete_threads")
        );
        assert!(matches!(
            resolve_access(
                &Holder::builtin("viewer"),
                route("POST", "/brain/threads/delete")
            ),
            Access::Deny { .. }
        ));
        assert_eq!(
            resolve_access(
                &custom(&["brain_ask"]),
                route("POST", "/brain/threads/delete")
            ),
            Access::Allow {
                effective_role: "member"
            }
        );
        assert_eq!(
            route("PUT", "/brain/threads/:thread_id/messages/:seq/feedback"),
            Some("brain::rate_message")
        );
        assert_eq!(
            resolve_access(&Holder::builtin("viewer"), route("GET", "/brain/starters")),
            Access::Allow {
                effective_role: "viewer"
            }
        );
        assert!(matches!(
            resolve_access(
                &Holder::builtin("viewer"),
                route("PUT", "/brain/threads/:thread_id/messages/:seq/feedback")
            ),
            Access::Deny { .. }
        ));
        // A custom role can hold the brain capabilities, and only those it holds.
        let asker = custom(&["brain_ask"]);
        assert_eq!(
            resolve_access(&asker, route("POST", "/brain/token")),
            Access::Allow {
                effective_role: "member"
            }
        );
        assert!(matches!(
            resolve_access(&asker, route("POST", "/knowledge")),
            Access::Deny { .. }
        ));
        let librarian = custom(&["knowledge_manage"]);
        assert_eq!(
            resolve_access(
                &librarian,
                route("DELETE", "/knowledge/:kb_id/files/:file_id")
            ),
            Access::Allow {
                effective_role: "admin"
            }
        );
        assert!(matches!(
            resolve_access(&librarian, route("POST", "/brain/attachments")),
            Access::Deny { .. }
        ));
        // Reading is baseline: every role, custom or built-in, reads.
        assert!(is_baseline(capability("brain_read").unwrap()));
        assert!(matches!(
            resolve_access(&custom(&[]), route("GET", "/brain/threads")),
            Access::Allow { .. }
        ));
        // Viewers can't ask; members can't manage; admins do both.
        assert!(matches!(
            resolve_access(&Holder::builtin("viewer"), route("POST", "/brain/token")),
            Access::Deny { .. }
        ));
        assert!(matches!(
            resolve_access(
                &Holder::builtin("member"),
                route("PUT", "/knowledge/:kb_id")
            ),
            Access::Deny { .. }
        ));
        assert!(
            Holder::builtin("admin").holds("knowledge_manage")
                && Holder::builtin("admin").holds("brain_ask")
        );
        for key in ["brain_ask", "knowledge_manage"] {
            assert!(customizable(capability(key).unwrap()), "{key}");
        }
    }

    #[test]
    fn stored_keys_are_read_through_the_table() {
        // A key that is gone from the table, or owner-only, is dropped.
        let caps = custom_capabilities(["plans", "no_such_thing", "reset"]);
        assert!(caps.contains("plans"));
        assert!(!caps.contains("no_such_thing"));
        assert!(!caps.contains("reset"));
        assert_eq!(custom_role_id("custom:abc"), Some("abc"));
        assert_eq!(custom_role_id("custom:"), None);
        assert_eq!(custom_role_id("admin"), None);
    }

    #[test]
    fn every_table_handler_is_found_from_its_route() {
        let routes = api_route_handlers();
        assert!(routes.len() > 150, "read {} routes", routes.len());
        let routed: BTreeSet<&str> = routes.values().map(String::as_str).collect();
        for cap in CAPABILITIES {
            for h in cap.handlers.iter().filter(|h| !pending_handler(h)) {
                assert!(routed.contains(h), "{h} has no route in the API router");
            }
        }
        assert_eq!(
            routed_handler("PUT", "/users/:user_id/role"),
            Some("users::update_role")
        );
        assert_eq!(
            routed_handler("delete", "/api/roles/:role_id"),
            Some("roles::delete_role")
        );
        assert_eq!(routed_handler("GET", "/roles"), Some("roles::list_roles"));
        assert_eq!(routed_handler("POST", "/roles"), Some("roles::create_role"));
        assert_eq!(routed_handler("GET", "/nope"), None);
    }

    #[test]
    fn capabilities_ascend_by_role() {
        let levels: Vec<u8> = CAPABILITIES
            .iter()
            .map(|c| role_level(c.min_role))
            .collect();
        let mut sorted = levels.clone();
        sorted.sort();
        assert_eq!(levels, sorted);
    }

    #[test]
    fn opening_fix_prs_is_for_admins() {
        let c = handler_capability("security::fix").expect("security::fix is in the table");
        assert_eq!((c.key, c.min_role), ("security", "admin"));
        assert_eq!(
            routed_handler("POST", "/api/security/fix"),
            Some("security::fix")
        );
        assert!(
            handler_capability("security::fix_plan").is_none(),
            "the plan only reads"
        );
    }

    #[test]
    fn every_capability_has_a_short_label_of_two_to_five_words() {
        let mut by_label: HashMap<&str, &str> = HashMap::new();
        for c in CAPABILITIES {
            let words = c.short_label.split_whitespace().count();
            assert!(
                (2..=5).contains(&words),
                "{}: \"{}\" has {words} words",
                c.key,
                c.short_label
            );
            assert!(
                c.short_label.len() < c.label.len() || c.short_label == c.label,
                "{}: the short label is longer than the label",
                c.key
            );
            assert!(!c.short_label.ends_with('.'), "{}", c.key);
            // One short label per key (a key may have more than one row),
            // and no two keys read the same in the role editor.
            if let Some(other) = by_label.insert(c.short_label, c.key) {
                assert_eq!(other, c.key, "\"{}\" names two capabilities", c.short_label);
            }
        }
        for c in CAPABILITIES {
            let first = CAPABILITIES.iter().find(|x| x.key == c.key).unwrap();
            assert_eq!(first.short_label, c.short_label, "{}", c.key);
        }
    }

    #[test]
    fn admins_manage_members_owners_manage_everyone() {
        assert!(can_manage("admin", "member"));
        assert!(can_manage("admin", "viewer"));
        assert!(can_manage("admin", "billing"));
        assert!(can_manage("admin", "admin"));
        assert!(!can_manage("admin", "owner"));
        // Two-factor resets keep the stricter rule.
        assert!(!outranks("admin", "admin"));
        assert!(outranks("admin", "member"));
        assert!(outranks("owner", "admin"));
        assert!(can_manage("owner", "owner"));
        assert!(!can_manage("member", "viewer"));
        assert!(!can_manage("viewer", "viewer"));

        assert!(can_grant("admin", "member"));
        assert!(can_grant("admin", "admin"));
        assert!(!can_grant("admin", "owner"));
        assert!(can_grant("owner", "owner"));
        assert!(!can_grant("owner", "superuser"));

        assert_eq!(
            grantable_roles("admin"),
            vec!["reader", "viewer", "member", "billing", "admin"]
        );
        assert_eq!(
            grantable_roles("owner"),
            vec!["reader", "viewer", "member", "billing", "admin", "owner"]
        );
        // A reader (connected from an AI tool, not a seat) reads what a
        // viewer reads, and admins manage readers.
        assert_eq!(
            builtin_capabilities("reader"),
            builtin_capabilities("viewer")
        );
        assert!(can_manage("admin", "reader"));
        assert!(grantable_roles("member").is_empty());

        // Every choice the role menu can't take says why.
        assert_eq!(grant_refusal("owner", "admin"), None);
        assert_eq!(grant_refusal("owner", "owner"), None);
        assert_eq!(grant_refusal("admin", "member"), None);
        assert_eq!(grant_refusal("admin", "admin"), None);
        assert_eq!(
            grant_refusal("admin", "owner"),
            Some("Only an owner can make someone an owner.")
        );
        assert_eq!(
            grant_refusal("member", "viewer"),
            Some("Only admins and owners change roles.")
        );
        for r in ROLES.iter().filter(|r| r.assignable) {
            for actor in VALID_ROLES {
                assert_eq!(
                    grant_refusal(actor, r.key).is_none(),
                    grantable_roles(actor).contains(&r.key),
                    "{actor} giving {}",
                    r.key
                );
            }
        }
        assert!(is_manager_role("owner") && is_manager_role("admin"));
        assert!(!is_manager_role("billing") && !is_manager_role("custom:x"));

        // Invites are not seats: an admin manages every pending invite,
        // including an admin invite an owner sent.
        assert!(Holder::builtin("admin").holds("people"));
        assert!(Holder::builtin("owner").holds("people"));
        assert!(!Holder::builtin("billing").holds("people"));
        assert!(!Holder::builtin("member").holds("people"));
        assert!(!Holder::builtin("viewer").holds("people"));
    }

    #[test]
    fn guard_parser_reads_each_check_style() {
        assert_eq!(guard_level("x claims.require_role(1)?; y"), Some(1));
        assert_eq!(
            guard_level("if !is_admin_or_owner(&claims.role) { return }"),
            Some(3)
        );
        assert_eq!(
            guard_level("let a = is_admin_or_owner(&claims.role);"),
            None
        );
        assert_eq!(guard_level("    admin(&claims)?;"), Some(3));
        assert_eq!(guard_level("if claims.role != \"owner\" {"), Some(4));
        assert_eq!(
            guard_level("if claims.role != \"owner\" && claims.role != \"admin\" {"),
            Some(3)
        );
        assert_eq!(guard_level("nothing here"), None);
    }
}
