//! "Use my MCP servers": the person's own MCP servers in runs on their
//! machine, on by default for the common, safe ones.
//!
//! **What the runner reads.** The servers Claude Code would load for the
//! repository: user scope (`~/.claude.json`, `mcpServers`), local scope
//! (`~/.claude.json`, `projects["<the clone>"].mcpServers`), project scope
//! (the clone's `.mcp.json`, with the person's own approval of it) and the
//! servers of their enabled plugins. With `CLAUDE_CONFIG_DIR` set, Claude
//! Code keeps `.claude.json`, its settings and its plugins inside that
//! folder, and so does the runner read them. What it
//! reports ([`OwnServer`]) is a name, a scope, a transport and the tools'
//! names and annotations: never a command, an argument, a URL, a header or
//! an environment value. Those stay on the machine; the run's MCP file that
//! holds them is private to the runner and denied to Claude.
//!
//! **Which are on.** Each server has a default with a reason
//! ([`classify`]); the person can turn any one on or off ([`McpChoice`],
//! per machine); the team can turn the whole thing off or allow only named
//! servers ([`OwnMcpPolicy`], on by default). Defaults:
//!
//! - **Off** when its settings name production (the runner's production
//!   check), when Claude Code itself doesn't load it for the repository (a
//!   project server the person hasn't approved, or turned off), when it signs
//!   in through Claude Code (runs keep their own sign-ins), when one of its
//!   tools is marked destructive, and when it looks like a server that writes
//!   to live systems (a database, cloud administration, payments, email or
//!   chat) and nothing says it only reads.
//! - **On** otherwise: every tool marked read only, a server the person set
//!   up for this repository, a name that says it only reads, and any other
//!   server whose tools ask first.
//!
//! **What a run may call.** A tool its server marks read only
//! (`readOnlyHint: true`, and not `destructiveHint: true`) is allowed.
//! Every other tool goes to the person as an ask (Allow once, Always in this
//! repo, Deny): nothing writes without a yes ([`tool_rules`]).

use serde::{Deserialize, Serialize};

/// The first runner version that approves a repository's own MCP server
/// only from the person's own files (never from one inside the checkout)
/// and never starts a repository's program from a background listing.
/// Older runners did both, so the server turns "Use my MCP servers" off for
/// them until the machine updates.
pub const MIN_SAFE_VERSION: &str = "0.1.14";

/// The most servers a machine reports.
pub const SERVERS_MAX: usize = 40;
/// The most tools reported per server.
pub const TOOLS_MAX: usize = 80;

/// Where Claude Code keeps a server.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum McpScope {
    /// `~/.claude.json`, for every project.
    User,
    /// The repository's `.mcp.json`, shared with the team.
    Project,
    /// `~/.claude.json`, for one folder only.
    Local,
    /// An enabled Claude Code plugin's `.mcp.json` or `plugin.json`.
    Plugin,
    /// A connector on the person's Claude account (claude.ai), which Claude
    /// Code fetches when it is signed in with that account. Nothing about
    /// it is on the machine: Claude Code reaches it through Anthropic.
    Account,
}

impl McpScope {
    pub fn word(self) -> &'static str {
        match self {
            McpScope::User => "user",
            McpScope::Project => "project",
            McpScope::Local => "local",
            McpScope::Plugin => "plugin",
            McpScope::Account => "account",
        }
    }

    /// The group a list puts it in: "From your Claude account", "On this
    /// Mac", "From this repository".
    pub fn group(self, machine: &str) -> String {
        match self {
            McpScope::Account => "From your Claude account".into(),
            McpScope::Project => "From this repository".into(),
            _ => format!("On this {machine}"),
        }
    }
}

/// How Claude Code names a claude.ai connector's server in tool names:
/// `claude.ai Google Drive` is `claude_ai_Google_Drive`
/// (`mcp__claude_ai_Google_Drive__search`).
pub const CONNECTOR_PREFIX: &str = "claude_ai_";

/// A connector's server name, from the name claude.ai shows ("Notion",
/// "Google Drive"): what its tools are called after, and what a choice
/// or a team's list names.
pub fn connector_name(label: &str) -> String {
    let body: String = label
        .trim()
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '-' || c == '_' {
                c
            } else {
                '_'
            }
        })
        .collect();
    let mut n = format!("{CONNECTOR_PREFIX}{body}");
    n.truncate(64);
    n
}

/// How Claude Code reaches a server.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum McpTransport {
    /// A process on the machine.
    Stdio,
    Http,
    Sse,
}

/// One tool, by name, and what its author marked it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct McpTool {
    pub name: String,
    /// `annotations.readOnlyHint: true`.
    #[serde(default)]
    pub read_only: bool,
    /// `annotations.destructiveHint: true`, said outright.
    #[serde(default)]
    pub destructive: bool,
}

impl McpTool {
    /// A run calls it without asking.
    pub fn runs_freely(&self) -> bool {
        self.read_only && !self.destructive
    }
}

/// One of the person's servers, as the machine reports it: names and
/// annotations, never a value.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct OwnServer {
    pub name: String,
    pub scope: McpScope,
    /// `owner/name`, for a project or local server.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub repo: String,
    pub transport: McpTransport,
    /// Its tools, when the runner could list them.
    #[serde(default)]
    pub tools: Vec<McpTool>,
    /// The runner listed its tools (a local server answered).
    #[serde(default)]
    pub listed: bool,
    /// The default: on or off.
    pub default_on: bool,
    /// Why, in a few plain words.
    pub why: String,
    /// The name as the person sees it, when it differs from `name`: a
    /// connector's name on claude.ai ("Google Drive").
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub label: String,
}

impl OwnServer {
    /// The name to show: a connector's own name, else the server's.
    pub fn shown(&self) -> &str {
        if self.label.is_empty() {
            &self.name
        } else {
            &self.label
        }
    }

    /// Its tools runs call without asking.
    pub fn free_tools(&self) -> Vec<&str> {
        self.tools
            .iter()
            .filter(|t| t.runs_freely())
            .map(|t| t.name.as_str())
            .collect()
    }

    /// Its scope in a few words for a list: "yours", "yours, for
    /// larkspur/checkout", "larkspur/checkout's .mcp.json", "plugin".
    pub fn scope_word(&self) -> String {
        match self.scope {
            McpScope::User => "yours".into(),
            McpScope::Local => format!("yours, for {}", self.repo),
            McpScope::Project => format!("{}'s .mcp.json", self.repo),
            McpScope::Plugin => "plugin".into(),
            McpScope::Account => "your Claude account".into(),
        }
    }

    /// Its default is off because its settings look like production.
    pub fn looks_like_production(&self) -> bool {
        !self.default_on && self.why.ends_with(PRODUCTION_WHY)
    }

    /// "user", "project, larkspur/checkout".
    pub fn where_word(&self) -> String {
        match self.scope {
            McpScope::User => "your Claude settings".into(),
            McpScope::Project => format!("{}'s .mcp.json", self.repo),
            McpScope::Local => format!("your Claude settings for {}", self.repo),
            McpScope::Plugin => "a plugin in your Claude settings".into(),
            McpScope::Account => "your Claude account".into(),
        }
    }
}

/// What a machine has (`PollRequest.own_mcp`, shown on Your machine).
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct OwnMcpInventory {
    #[serde(default)]
    pub servers: Vec<OwnServer>,
}

impl OwnMcpInventory {
    /// Cut to what a heartbeat keeps.
    pub fn fit(mut self) -> Self {
        self.servers.truncate(SERVERS_MAX);
        self.servers
            .retain(|s| server_name_ok(&s.name) && (s.repo.is_empty() || s.repo.len() <= 200));
        for s in &mut self.servers {
            s.tools.truncate(TOOLS_MAX);
            s.tools.retain(|t| server_name_ok(&t.name));
            s.why = s.why.chars().take(160).collect();
            s.label = s.label.chars().take(64).collect();
        }
        self
    }
}

/// The person's choice for one server on one machine. No choice: the
/// default.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct McpChoice {
    pub server: String,
    pub on: bool,
}

/// The team's bounds: "People's own MCP servers". On unless an admin turns
/// it off.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct OwnMcpPolicy {
    #[serde(default = "yes")]
    pub on: bool,
    /// Only these server names; empty: any.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub only: Vec<String>,
}

fn yes() -> bool {
    true
}

impl Default for OwnMcpPolicy {
    fn default() -> Self {
        OwnMcpPolicy {
            on: true,
            only: Vec::new(),
        }
    }
}

impl OwnMcpPolicy {
    /// Why the team keeps `server` out, or `None`.
    pub fn refuses(&self, server: &str) -> Option<String> {
        if !self.on {
            return Some("your team turned off people's own MCP servers".into());
        }
        if !self.only.is_empty() && !self.only.iter().any(|s| s == server) {
            return Some(format!("your team allows only {}", self.only.join(", ")));
        }
        None
    }

    pub fn invalid(&self) -> Option<&'static str> {
        if self.only.len() > 100 || self.only.iter().any(|s| !server_name_ok(s)) {
            return Some(
                "MCP server names are letters, digits, - and _, as Claude Code names them.",
            );
        }
        None
    }
}

/// An MCP server or tool name as Claude Code writes it in a rule.
pub fn server_name_ok(n: &str) -> bool {
    crate::setup::server_name_ok(n)
}

/// Whether one server is on for runs on this machine, and why.
pub fn decide(s: &OwnServer, choices: &[McpChoice], policy: &OwnMcpPolicy) -> (bool, String) {
    if let Some(why) = policy.refuses(&s.name) {
        return (false, why);
    }
    match choices.iter().find(|c| c.server == s.name) {
        Some(c) if c.on => (true, "you turned it on".into()),
        Some(_) => (false, "you turned it off".into()),
        None => (s.default_on, s.why.clone()),
    }
}

/// What [`classify`] knows of a server.
#[derive(Debug, Clone, Default)]
pub struct Facts<'a> {
    pub name: &'a str,
    pub scope: Option<McpScope>,
    pub remote: bool,
    /// A remote server with no headers of its own: it signs in through
    /// Claude Code.
    pub signs_in: bool,
    /// Its tools, when listed.
    pub tools: Option<&'a [McpTool]>,
    /// For a project server: the person approved it in Claude Code
    /// (`Some(true)`), turned it off (`Some(false)`), or neither (`None`).
    pub approved: Option<bool>,
    /// A setting of its own that looks like production (the name only).
    pub production: Option<&'a str>,
    /// For a connector: claude.ai says it is connected (`Some(true)`), not
    /// connected or needing a sign in (`Some(false)`), or nothing.
    pub connected: Option<bool>,
}

/// Kinds of servers that write to live systems.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Writes {
    Database,
    Cloud,
    Payments,
    Messages,
}

impl Writes {
    fn word(self) -> &'static str {
        match self {
            Writes::Database => "a database",
            Writes::Cloud => "cloud administration",
            Writes::Payments => "payments",
            Writes::Messages => "email or chat",
        }
    }
}

const DATABASE_WORDS: &[&str] = &[
    "postgres",
    "postgresql",
    "pg",
    "mysql",
    "mariadb",
    "mongo",
    "mongodb",
    "redis",
    "sqlite",
    "dynamo",
    "dynamodb",
    "supabase",
    "neon",
    "planetscale",
    "snowflake",
    "bigquery",
    "clickhouse",
    "cockroach",
    "cockroachdb",
    "database",
    "db",
    "sql",
    "mssql",
    "oracle",
    "firestore",
    "firebase",
    "elasticsearch",
    "opensearch",
    "cassandra",
    "prisma",
];

const CLOUD_WORDS: &[&str] = &[
    "aws",
    "gcp",
    "gcloud",
    "azure",
    "k8s",
    "kubernetes",
    "kubectl",
    "eks",
    "gke",
    "aks",
    "ecs",
    "ec2",
    "iam",
    "terraform",
    "pulumi",
    "cloudformation",
    "cdk",
    "cloudflare",
    "vercel",
    "netlify",
    "heroku",
    "fly",
    "render",
    "digitalocean",
    "linode",
    "hetzner",
    "docker",
    "helm",
    "argocd",
];

const PAYMENT_WORDS: &[&str] = &[
    "stripe",
    "paypal",
    "braintree",
    "adyen",
    "square",
    "billing",
];

const MESSAGE_WORDS: &[&str] = &[
    "gmail", "mail", "email", "smtp", "sendgrid", "mailgun", "postmark", "ses", "slack", "discord",
    "teams", "telegram", "twilio", "sms", "whatsapp", "intercom", "outlook",
];

/// Words in a server's name that say it only reads.
const READ_ONLY_WORDS: &[&str] = &[
    "readonly",
    "read-only",
    "read_only",
    "ro",
    "reader",
    "viewer",
    "view",
    "audit",
    "docs",
];

/// First words of tool names that change things.
const WRITE_VERBS: &[&str] = &[
    "create",
    "delete",
    "drop",
    "remove",
    "destroy",
    "terminate",
    "update",
    "put",
    "insert",
    "write",
    "modify",
    "set",
    "deploy",
    "execute",
    "exec",
    "run",
    "apply",
    "send",
    "post",
    "publish",
    "invoke",
    "start",
    "stop",
    "reboot",
    "restart",
    "truncate",
    "purge",
    "grant",
    "revoke",
    "attach",
    "detach",
    "rotate",
    "reply",
    "forward",
    "charge",
    "refund",
    "cancel",
];

fn words_of(s: &str) -> Vec<String> {
    s.to_ascii_lowercase()
        .split(['-', '_', '.', ' ', '/', '@'])
        .filter(|w| !w.is_empty())
        .map(str::to_string)
        .collect()
}

fn names(words: &[String], list: &[&str]) -> bool {
    words.iter().any(|w| list.contains(&w.as_str()))
}

/// The kind of live system a server writes to, by its name and its tools'
/// names, if it looks like one.
pub fn writes_to(name: &str, tools: &[McpTool]) -> Option<Writes> {
    let w = words_of(name);
    if names(&w, PAYMENT_WORDS) {
        return Some(Writes::Payments);
    }
    if names(&w, MESSAGE_WORDS) {
        return Some(Writes::Messages);
    }
    if names(&w, DATABASE_WORDS) {
        return Some(Writes::Database);
    }
    if names(&w, CLOUD_WORDS) {
        return Some(Writes::Cloud);
    }
    // A neutral name: what its tools do.
    for t in tools.iter().filter(|t| !t.read_only) {
        let tw = words_of(&t.name);
        let verb = tw.first().map(String::as_str).unwrap_or("");
        if matches!(verb, "send" | "post" | "reply" | "forward")
            && names(
                &tw,
                &["email", "mail", "message", "messages", "chat", "sms"],
            )
        {
            return Some(Writes::Messages);
        }
        if names(&tw, &["sql", "query"]) && matches!(verb, "execute" | "exec" | "run" | "write") {
            return Some(Writes::Database);
        }
        if matches!(verb, "charge" | "refund") {
            return Some(Writes::Payments);
        }
    }
    None
}

/// A tool name that reads as a change ("delete_stack", "send_message").
pub fn sounds_like_a_write(tool: &str) -> bool {
    words_of(tool)
        .first()
        .is_some_and(|v| WRITE_VERBS.contains(&v.as_str()))
}

/// The name says it only reads (`aws-readonly`, `pg-reader`).
pub fn named_read_only(name: &str) -> bool {
    let low = name.to_ascii_lowercase();
    low.contains("readonly")
        || low.contains("read-only")
        || low.contains("read_only")
        || names(&words_of(name), READ_ONLY_WORDS)
}

fn tools_word(n: usize) -> String {
    if n == 1 {
        "1 tool".into()
    } else {
        format!("{n} tools")
    }
}

/// How [`classify`] ends the reason for a server whose settings look like
/// production: such a server would stop a run's round, so nothing turns it
/// on without the person.
pub const PRODUCTION_WHY: &str = "in its settings looks like production";

/// Why a connector is on by default.
pub const ACCOUNT_WHY: &str = "connected on claude.ai";
/// Why a connector that isn't connected on claude.ai is off.
pub const ACCOUNT_NOT_CONNECTED_WHY: &str = "not connected on claude.ai yet; connect it there";
/// Why a server in the repository's `.mcp.json` that Claude Code on this
/// machine was never told to use is off. Turning it on here is the approval
/// runs need: it goes in the run's own MCP file, not in Claude Code's.
pub const PROJECT_NOT_USED_WHY: &str = "came with the repo; turn it on to use it in runs";
/// A repository's server whose config changed since the person's yes.
pub const CONFIG_CHANGED_WHY: &str =
    "it changed in the repo since you approved it; to approve the change, turn it off, wait a minute and turn it on";
/// A repository's server that is on, with nothing on this machine saying
/// which config the yes was for.
pub const APPROVE_AGAIN_WHY: &str =
    "approve it again on this machine: turn it off, wait a minute and turn it on";

/// The default for one server and why. See the module's notes for the
/// order; the first that fits decides.
pub fn classify(f: &Facts) -> (bool, String) {
    if let Some(name) = f.production {
        return (false, format!("{name} {PRODUCTION_WHY}"));
    }
    // A connector: Claude Code reaches it through the person's account,
    // and the runner can't see its tools, so every call asks first.
    if f.scope == Some(McpScope::Account) {
        return match f.connected {
            Some(false) => (false, ACCOUNT_NOT_CONNECTED_WHY.into()),
            _ => (true, ACCOUNT_WHY.into()),
        };
    }
    match (f.scope, f.approved) {
        (Some(McpScope::Project), Some(false)) => {
            return (
                false,
                "you turned it off for this repo in Claude Code".into(),
            )
        }
        (Some(McpScope::Project), None) => return (false, PROJECT_NOT_USED_WHY.into()),
        _ => {}
    }
    if f.remote && f.signs_in {
        return (
            false,
            "it signs in through Claude Code, and runs keep their own sign-ins".into(),
        );
    }
    let tools = f.tools.unwrap_or(&[]);
    if let Some(t) = tools.iter().find(|t| t.destructive && !t.read_only) {
        return (false, format!("its tool {} is marked destructive", t.name));
    }
    let all_read_only = f.tools.is_some() && !tools.is_empty() && tools.iter().all(|t| t.read_only);
    if all_read_only {
        return (
            true,
            format!("all {} are marked read only", tools_word(tools.len())),
        );
    }
    if let Some(kind) = writes_to(f.name, tools) {
        if named_read_only(f.name) {
            return (
                true,
                "its name says it only reads; a tool not marked read only asks you first".into(),
            );
        }
        let evidence = tools
            .iter()
            .find(|t| !t.read_only && sounds_like_a_write(&t.name))
            .map(|t| format!(" ({})", t.name))
            .unwrap_or_default();
        return (
            false,
            format!(
                "it looks like {} that can change live data{evidence}",
                kind.word()
            ),
        );
    }
    if f.scope == Some(McpScope::Project) {
        return (
            true,
            "you use it in this repo; a tool not marked read only asks you first".into(),
        );
    }
    let free = tools.iter().filter(|t| t.runs_freely()).count();
    if f.tools.is_some() && !tools.is_empty() {
        return (
            true,
            format!(
                "{free} of {} marked read only; the others ask you first",
                tools_word(tools.len())
            ),
        );
    }
    (true, "a tool not marked read only asks you first".into())
}

/// A tool the person said "Always" to, for one repository on one machine.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct AllowedTool {
    pub server: String,
    pub tool: String,
    /// `owner/name`.
    pub repo: String,
    #[serde(default)]
    pub note: String,
    #[serde(default)]
    pub on: bool,
}

/// An ask's subject for an MCP tool: `server/tool`, then its arguments in
/// one line.
pub fn tool_subject(server: &str, tool: &str, args: &str) -> String {
    let args = args.split_whitespace().collect::<Vec<_>>().join(" ");
    let s = if args.is_empty() || args == "{}" {
        format!("{server}/{tool}")
    } else {
        format!("{server}/{tool} {args}")
    };
    crate::asks::subject(&s)
}

/// The server and tool of an ask's subject.
pub fn split_subject(subject: &str) -> Option<(&str, &str, &str)> {
    let (head, args) = subject.split_once(' ').unwrap_or((subject, ""));
    let (server, tool) = head.split_once('/')?;
    (server_name_ok(server) && server_name_ok(tool)).then_some((server, tool, args))
}

/// The server and tool of a Claude Code tool name (`mcp__aws__describe`).
pub fn split_tool_name(name: &str) -> Option<(&str, &str)> {
    let rest = name.strip_prefix("mcp__")?;
    let (server, tool) = rest.split_once("__")?;
    (server_name_ok(server) && !tool.is_empty()).then_some((server, tool))
}

/// The allow rules for the servers on in a run: their tools marked read
/// only, and the tools the person said Always to for this repository.
/// Nothing is denied here: what isn't allowed is asked.
pub fn tool_rules(on: &[OwnServer], always: &[AllowedTool], repo: &str) -> Vec<String> {
    let mut out = Vec::new();
    for s in on.iter().filter(|s| server_name_ok(&s.name)) {
        for t in s.free_tools() {
            if server_name_ok(t) {
                out.push(format!("mcp__{}__{}", s.name, t));
            }
        }
        for a in always.iter().filter(|a| {
            a.on && a.server == s.name
                && a.repo.eq_ignore_ascii_case(repo)
                && server_name_ok(&a.tool)
        }) {
            let r = format!("mcp__{}__{}", s.name, a.tool);
            if !out.contains(&r) {
                out.push(r);
            }
        }
    }
    out
}

/// The run page's line for one server: "Used your aws-readonly MCP: 3
/// calls".
pub fn used_line(server: &str, calls: u32) -> String {
    // A connector reads as its own name: "Used your Notion connector".
    let (name, what) = match server.strip_prefix(CONNECTOR_PREFIX) {
        Some(rest) if !rest.is_empty() => (rest.replace('_', " "), "connector"),
        _ => (server.to_string(), "MCP"),
    };
    match calls {
        0 => format!("Your {name} {what} was on; not called"),
        1 => format!("Used your {name} {what}: 1 call"),
        n => format!("Used your {name} {what}: {n} calls"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn t(name: &str, read_only: bool, destructive: bool) -> McpTool {
        McpTool {
            name: name.into(),
            read_only,
            destructive,
        }
    }

    fn facts<'a>(name: &'a str, tools: Option<&'a [McpTool]>) -> Facts<'a> {
        Facts {
            name,
            scope: Some(McpScope::User),
            tools,
            ..Default::default()
        }
    }

    #[test]
    fn connectors_are_on_and_ask_first_unless_not_connected() {
        assert_eq!(connector_name("Notion"), "claude_ai_Notion");
        assert_eq!(connector_name("Google Drive"), "claude_ai_Google_Drive");
        assert_eq!(
            connector_name("Zoom for Claude"),
            "claude_ai_Zoom_for_Claude"
        );
        assert!(server_name_ok(&connector_name(
            "Fernway · Orders & Returns"
        )));
        let on = Facts {
            name: "claude_ai_Gmail",
            scope: Some(McpScope::Account),
            remote: true,
            connected: Some(true),
            ..Default::default()
        };
        // Not "email or chat": every connector tool asks first anyway.
        assert_eq!(classify(&on), (true, ACCOUNT_WHY.to_string()));
        let off = Facts {
            connected: Some(false),
            ..on
        };
        assert_eq!(
            classify(&off),
            (false, ACCOUNT_NOT_CONNECTED_WHY.to_string())
        );
        assert_eq!(McpScope::Account.group("Mac"), "From your Claude account");
        assert_eq!(McpScope::User.group("Mac"), "On this Mac");
        assert_eq!(McpScope::Plugin.group("Mac"), "On this Mac");
        assert_eq!(McpScope::Project.group("Mac"), "From this repository");
        assert_eq!(
            used_line("claude_ai_Google_Drive", 2),
            "Used your Google Drive connector: 2 calls"
        );
        // An older gateway's record without a label still reads.
        let s: OwnServer = serde_json::from_value(serde_json::json!({
            "name": "tracker", "scope": "user", "transport": "stdio",
            "default_on": true, "why": "x"
        }))
        .unwrap();
        assert_eq!(s.shown(), "tracker");
    }

    #[test]
    fn a_repo_server_never_used_here_is_off_in_plain_words() {
        let f = Facts {
            name: "orders-search",
            scope: Some(McpScope::Project),
            approved: None,
            ..Default::default()
        };
        let (on, why) = classify(&f);
        assert!(!on);
        assert!(!why.contains("approved"), "{why}");
        assert!(why.contains("turn it on to use it in runs"), "{why}");
    }

    #[test]
    fn read_only_servers_are_on() {
        let tools = [
            t("describe_stacks", true, false),
            t("list_findings", true, false),
        ];
        let (on, why) = classify(&facts("aws-readonly", Some(&tools)));
        assert!(on);
        assert_eq!(why, "all 2 tools are marked read only");
        // A cloud server whose every tool reads is on too.
        let (on, _) = classify(&facts("aws-admin", Some(&tools)));
        assert!(on);
    }

    #[test]
    fn a_name_that_says_read_only_is_on_without_annotations() {
        let (on, why) = classify(&facts("aws-readonly", None));
        assert!(on, "{why}");
        assert!(why.contains("only reads"));
        let (on, _) = classify(&facts("pg-reader", None));
        assert!(on);
    }

    #[test]
    fn writers_to_live_systems_are_off() {
        for (name, kind) in [
            ("postgres-main", "a database"),
            ("orders-db", "a database"),
            ("aws-admin", "cloud administration"),
            ("k8s", "cloud administration"),
            ("gmail", "email or chat"),
            ("slack-bot", "email or chat"),
            ("stripe", "payments"),
        ] {
            let (on, why) = classify(&facts(name, None));
            assert!(!on, "{name} is on");
            assert!(why.contains(kind), "{name}: {why}");
        }
        // A neutral name whose tools send or run SQL.
        let tools = [
            t("list_threads", true, false),
            t("send_message", false, false),
        ];
        let (on, why) = classify(&facts("helpdesk", Some(&tools)));
        assert!(!on);
        assert!(
            why.contains("email or chat") && why.contains("send_message"),
            "{why}"
        );
        let tools = [t("execute_sql", false, false)];
        assert!(!classify(&facts("warehouse", Some(&tools))).0);
    }

    #[test]
    fn a_destructive_tool_turns_the_server_off() {
        let tools = [
            t("search_issues", true, false),
            t("delete_project", false, true),
        ];
        let (on, why) = classify(&facts("tracker", Some(&tools)));
        assert!(!on);
        assert_eq!(why, "its tool delete_project is marked destructive");
    }

    #[test]
    fn other_servers_are_on_and_their_writes_ask() {
        let tools = [
            t("search_issues", true, false),
            t("create_issue", false, false),
        ];
        let (on, why) = classify(&facts("tracker", Some(&tools)));
        assert!(on);
        assert_eq!(
            why,
            "1 of 2 tools marked read only; the others ask you first"
        );
        let (on, why) = classify(&facts("docs-search", None));
        assert!(on);
        assert!(why.contains("asks you first"));
    }

    #[test]
    fn project_servers_follow_the_persons_approval() {
        let mut f = facts("design-tokens", None);
        f.scope = Some(McpScope::Project);
        f.approved = Some(true);
        let (on, why) = classify(&f);
        assert!(on);
        assert!(why.contains("you use it in this repo"));
        f.approved = None;
        assert!(!classify(&f).0);
        f.approved = Some(false);
        assert_eq!(
            classify(&f).1,
            "you turned it off for this repo in Claude Code"
        );
        // A project database that writes is still off.
        let mut f = facts("orders-db", None);
        f.scope = Some(McpScope::Project);
        f.approved = Some(true);
        assert!(!classify(&f).0);
    }

    #[test]
    fn production_settings_and_sign_ins_turn_it_off() {
        let mut f = facts("aws-readonly", None);
        f.production = Some("AWS_PROFILE");
        assert_eq!(
            classify(&f),
            (
                false,
                "AWS_PROFILE in its settings looks like production".into()
            )
        );
        let mut f = facts("tracker", None);
        f.remote = true;
        f.signs_in = true;
        assert!(!classify(&f).0);
        f.signs_in = false;
        assert!(classify(&f).0);
    }

    #[test]
    fn the_person_and_the_team_decide_over_the_default() {
        let s = OwnServer {
            name: "orders-db".into(),
            scope: McpScope::User,
            repo: String::new(),
            transport: McpTransport::Stdio,
            tools: vec![],
            listed: false,
            default_on: false,
            why: "it looks like a database that can change live data".into(),
            label: String::new(),
        };
        let p = OwnMcpPolicy::default();
        assert!(!decide(&s, &[], &p).0);
        let on = [McpChoice {
            server: "orders-db".into(),
            on: true,
        }];
        assert_eq!(decide(&s, &on, &p), (true, "you turned it on".into()));
        let only = OwnMcpPolicy {
            on: true,
            only: vec!["aws-readonly".into()],
        };
        assert_eq!(
            decide(&s, &on, &only),
            (false, "your team allows only aws-readonly".into())
        );
        let off = OwnMcpPolicy {
            on: false,
            only: vec![],
        };
        assert!(!decide(&s, &on, &off).0);
        // On unless an admin turns it off, also when the block is absent.
        let p: OwnMcpPolicy = serde_json::from_str("{}").unwrap();
        assert!(p.on);
    }

    #[test]
    fn only_read_only_tools_and_always_tools_are_allowed() {
        let s = OwnServer {
            name: "aws-readonly".into(),
            scope: McpScope::User,
            repo: String::new(),
            transport: McpTransport::Stdio,
            tools: vec![
                t("describe_stacks", true, false),
                t("get_findings", true, false),
                t("delete_stack", false, true),
                t("odd", true, true),
                t("tag_resource", false, false),
            ],
            listed: true,
            default_on: true,
            why: String::new(),
            label: String::new(),
        };
        let always = [
            AllowedTool {
                server: "aws-readonly".into(),
                tool: "tag_resource".into(),
                repo: "larkspur/checkout".into(),
                note: String::new(),
                on: true,
            },
            AllowedTool {
                server: "aws-readonly".into(),
                tool: "delete_stack".into(),
                repo: "larkspur/api".into(),
                note: String::new(),
                on: true,
            },
        ];
        let r = tool_rules(&[s], &always, "larkspur/checkout");
        assert_eq!(
            r,
            vec![
                "mcp__aws-readonly__describe_stacks",
                "mcp__aws-readonly__get_findings",
                "mcp__aws-readonly__tag_resource",
            ]
        );
    }

    #[test]
    fn subjects_and_tool_names_split() {
        let s = tool_subject("aws-admin", "delete_stack", "{\"StackName\": \"web-dev\"}");
        assert_eq!(s, "aws-admin/delete_stack {\"StackName\": \"web-dev\"}");
        assert_eq!(
            split_subject(&s),
            Some(("aws-admin", "delete_stack", "{\"StackName\": \"web-dev\"}"))
        );
        assert_eq!(tool_subject("a", "b", "{}"), "a/b");
        assert_eq!(split_subject("not a tool"), None);
        assert_eq!(
            split_tool_name("mcp__aws-readonly__describe_stacks"),
            Some(("aws-readonly", "describe_stacks"))
        );
        assert_eq!(split_tool_name("Bash"), None);
        assert_eq!(
            used_line("aws-readonly", 3),
            "Used your aws-readonly MCP: 3 calls"
        );
    }
}
