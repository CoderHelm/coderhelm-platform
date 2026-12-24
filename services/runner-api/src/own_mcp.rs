//! "Use my MCP servers": the person's own MCP servers in runs on their
//! machine, on by default.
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
//! holds them is private to the runner and denied to Claude. The exception
//! is a repository's server that waits for the person's yes: its person sees
//! what it would start first ([`crate::mcp_shown`]), without any value.
//!
//! **Which are on.** Each server has a default with a reason
//! ([`classify`]); the person can turn any one on or off ([`McpChoice`],
//! per machine); the team can turn the whole thing off or allow only named
//! servers ([`OwnMcpPolicy`], on by default). Defaults:
//!
//! - **Off** when its settings name production (the runner's production
//!   check), when Claude Code itself doesn't load it for the repository (a
//!   project server the person hasn't approved, or turned off), when it is a
//!   connector that isn't connected, and when it has CoderHelm's own name
//!   ([`reserved`]).
//! - **On** otherwise, also a server that can change or delete things: what
//!   isn't marked read only asks first.
//!
//! **What a run may call.** A tool its server marks read only
//! (`readOnlyHint: true`, and not `destructiveHint: true`) is allowed.
//! Every other tool goes to the person as an ask (Allow once, Always in this
//! repo, Deny): nothing writes without a yes ([`tool_rules`]). A server
//! that looks like a live system (a database, cloud administration,
//! payments, email or chat) and is on only by default asks for its read
//! only tools as well, and on a ticket that isn't the machine owner's own
//! each of its calls asks, whatever was saved ([`Ticket`]). Only the
//! machine's owner answers.

use serde::{Deserialize, Serialize};

/// The first runner version that approves a repository's own MCP server
/// only from the person's own files (never from one inside the checkout)
/// and never starts a repository's program from a background listing.
/// Older runners did both, so the server turns "Use my MCP servers" off for
/// them until the machine updates.
pub const MIN_SAFE_VERSION: &str = "0.1.14";

/// The most servers a machine reports.
pub const SERVERS_MAX: usize = 40;
/// The most servers and connectors one run takes.
pub const RUN_MAX: usize = 20;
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
    /// Mac", "From your repositories".
    pub fn group(self, machine: &str) -> String {
        match self {
            McpScope::Account => "From your Claude account".into(),
            McpScope::Project => "From your repositories".into(),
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

/// What keeps a server from working in runs just now.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum McpState {
    /// It signs in through Claude Code and isn't signed in for runs, as far
    /// as the machine knows.
    NeedsSignIn,
    /// It didn't answer when it was last asked.
    Unreachable,
    /// A connector the person hasn't connected on claude.ai.
    NotConnected,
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
    /// What keeps it from working just now, when the machine knows.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub state: Option<McpState>,
    /// A repository's server the person said yes to that runs leave out,
    /// and why.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub left_out: String,
    /// A repository's server as this listing has it, in a word only the
    /// machine can read. A choice made from the listing carries it back
    /// ([`McpChoice::look`]).
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub look: String,
    /// A repository's server that waits for the person's yes: what it would
    /// start, for them to see first ([`crate::poll::PersonState::shows_mcp`]).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub shown: Option<Box<crate::mcp_shown::McpShown>>,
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
    /// The last servers approved on this machine, newest first.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub approved: Vec<crate::mcp_shown::McpApproval>,
}

impl OwnMcpInventory {
    /// Cut to what a heartbeat keeps.
    pub fn fit(mut self) -> Self {
        self.servers.truncate(SERVERS_MAX);
        self.servers
            .retain(|s| server_name_ok(&s.name) && (s.repo.is_empty() || s.repo.len() <= 200));
        self.approved.truncate(crate::mcp_shown::APPROVALS_MAX);
        self.approved
            .retain(|a| server_name_ok(&a.server) && a.repo.len() <= 200);
        let mut left = crate::mcp_shown::ALL_MAX;
        for s in &mut self.servers {
            // One that doesn't fit is approved on the machine.
            s.shown = s.shown.take().and_then(|x| {
                let x = x.fit();
                left = left.checked_sub(x.size())?;
                (!x.look.is_empty() && x.look.len() <= LOOK_MAX).then(|| Box::new(x))
            });
            s.tools.truncate(TOOLS_MAX);
            s.tools.retain(|t| server_name_ok(&t.name));
            s.why = s.why.chars().take(160).collect();
            s.label = s.label.chars().take(64).collect();
            s.left_out = s.left_out.chars().take(300).collect();
            s.look = s.look.chars().take(LOOK_MAX).collect();
        }
        self
    }
}

/// The longest [`OwnServer::look`] kept.
pub const LOOK_MAX: usize = 32;

/// The runner version that knows a choice for one repository's server.
pub const REPO_CHOICES_RUNNER: &str = "0.1.26";

/// The person's choice for one server on one machine. No choice: the
/// default. One without `repo` turns on only the person's own server or
/// connector of that name, and turns off every server of that name.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct McpChoice {
    pub server: String,
    pub on: bool,
    /// `owner/name`: the choice is for the server in that repository's
    /// `.mcp.json` alone.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub repo: String,
    /// What the person was looking at when they turned it on
    /// ([`OwnServer::look`]). Empty when they did on the machine itself.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub look: String,
}

impl McpChoice {
    /// "orders-db", "orders-db (larkspur/checkout)".
    pub fn shown(&self) -> String {
        if self.repo.is_empty() {
            self.server.clone()
        } else {
            format!("{} ({})", self.server, self.repo)
        }
    }

    /// It names the same server as `other` does.
    pub fn same_as(&self, other: &McpChoice) -> bool {
        self.server == other.server && self.repo.eq_ignore_ascii_case(&other.repo)
    }

    /// Why it can't be saved.
    pub fn invalid(&self) -> Option<&'static str> {
        if !server_name_ok(&self.server) {
            return Some(
                "MCP server names are letters, digits, - and _, as Claude Code names them.",
            );
        }
        if !self.repo.is_empty() && !crate::choices::repo_ok(&self.repo) {
            return Some("Repositories are written as owner/name.");
        }
        if self.look.len() > LOOK_MAX || !self.look.chars().all(|c| c.is_ascii_alphanumeric()) {
            return Some("That isn't a listing this machine sent. Open the page again.");
        }
        None
    }

    /// Puts this choice in `list`, in place of the one it changes. Turning
    /// a name off without a repository covers the repositories' too.
    pub fn put_in(&self, list: &mut Vec<McpChoice>) {
        if self.repo.is_empty() && !self.on {
            list.retain(|x| x.server != self.server);
        }
        match list.iter_mut().find(|x| x.same_as(self)) {
            Some(x) => *x = self.clone(),
            None => list.push(self.clone()),
        }
    }
}

/// The person's choice that covers one server; `repo` is the repository
/// whose `.mcp.json` it is in, for one with that scope.
pub fn choice_for<'a>(
    choices: &'a [McpChoice],
    name: &str,
    scope: McpScope,
    repo: &str,
) -> Option<&'a McpChoice> {
    let mut named = choices.iter().filter(|c| c.server == name);
    if scope != McpScope::Project {
        return named.find(|c| c.repo.is_empty());
    }
    named
        .clone()
        .find(|c| !c.repo.is_empty() && c.repo.eq_ignore_ascii_case(repo))
        .or_else(|| named.find(|c| c.repo.is_empty() && !c.on))
}

/// The choices as a runner of `version` reads them. One from before
/// [`REPO_CHOICES_RUNNER`] takes a name for every server with it, so it
/// gets no server turned on for one repository, and one turned off for a
/// repository is off for all.
pub fn choices_for(choices: &[McpChoice], version: &str) -> Vec<McpChoice> {
    if crate::at_least(version, REPO_CHOICES_RUNNER) {
        return choices.to_vec();
    }
    let (one, mut out): (Vec<McpChoice>, Vec<McpChoice>) =
        choices.iter().cloned().partition(|c| !c.repo.is_empty());
    for c in one.into_iter().filter(|c| !c.on) {
        McpChoice {
            server: c.server,
            ..Default::default()
        }
        .put_in(&mut out);
    }
    out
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

/// CoderHelm's own server in every run, whose name no other server has.
pub const OWN_NAME: &str = "coderhelm";

/// Why a server with CoderHelm's own name is off.
pub const RESERVED_WHY: &str =
    "runs keep the name coderhelm for CoderHelm's own tools; rename it to use it in runs";

/// A name that reads as CoderHelm's own server.
pub fn reserved(name: &str) -> bool {
    let n = name.to_ascii_lowercase();
    n == OWN_NAME || n.starts_with("coderhelm_")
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
    if reserved(&s.name) {
        return (false, RESERVED_WHY.into());
    }
    match choice_for(choices, &s.name, s.scope, &s.repo) {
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
    /// For a connector: claude.ai couldn't reach it when it was listed.
    pub unreachable: bool,
}

/// Kinds of live systems.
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
    "teams", "telegram", "twilio", "sms", "whatsapp", "intercom", "outlook", "imap", "mailbox",
    "mailer", "slackbot",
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

fn words_of(s: &str) -> Vec<String> {
    s.to_ascii_lowercase()
        .split(['-', '_', '.', ' ', '/', '@'])
        .filter(|w| !w.is_empty())
        .map(str::to_string)
        .collect()
}

/// Every word a name may hold: also where the case changes or a number
/// starts (`sendEmail`, `postgres1`), each part before its whole.
fn parts_of(s: &str) -> Vec<String> {
    let mut out = Vec::new();
    for word in s.split(['-', '_', '.', ' ', '/', '@']) {
        let c: Vec<char> = word.chars().collect();
        let mut from = 0;
        for i in 1..=c.len() {
            let cut = i == c.len()
                || (c[i - 1].is_lowercase() && c[i].is_uppercase())
                || (c[i - 1].is_ascii_digit() != c[i].is_ascii_digit())
                || (c[i - 1].is_uppercase()
                    && c[i].is_uppercase()
                    && c.get(i + 1).is_some_and(|n| n.is_lowercase()));
            if cut {
                out.push(c[from..i].iter().collect::<String>().to_lowercase());
                from = i;
            }
        }
        if out.last().is_some_and(|l| *l != word.to_lowercase()) && !word.is_empty() {
            out.push(word.to_lowercase());
        }
    }
    out
}

fn names(words: &[String], list: &[&str]) -> bool {
    words.iter().any(|w| list.contains(&w.as_str()))
}

/// The kind of live system a server writes to, by its name and its tools'
/// names, if it looks like one.
pub fn writes_to(name: &str, tools: &[McpTool]) -> Option<Writes> {
    let w = parts_of(name);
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
        let tw = parts_of(&t.name);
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
/// Why a connector that didn't answer is on all the same.
pub const ACCOUNT_UNREACHABLE_WHY: &str = "claude.ai couldn't reach it when it last looked";
/// Why a server that signs in through Claude Code is on.
pub const SIGN_IN_WHY: &str =
    "it signs in through Claude Code; a tool not marked read only asks you first";
/// Why a connector that isn't connected on claude.ai is off.
pub const ACCOUNT_NOT_CONNECTED_WHY: &str = "not connected on claude.ai yet; connect it there";
/// Why a server in the repository's `.mcp.json` that Claude Code on this
/// machine was never told to use is off. Turning it on here is the approval
/// runs need: it goes in the run's own MCP file, not in Claude Code's.
pub const PROJECT_NOT_USED_WHY: &str = "came with the repo; turn it on to use it in runs";
/// A repository's server that isn't as it was at the person's yes, after
/// the files that differ ([`config_changed`]).
pub const CONFIG_CHANGED_WHY: &str =
    "as you approved it; update your clone on this machine, then see what changed and approve it in this machine's settings in CoderHelm, or run coderhelm settings mcp on with its name";
/// [`CONFIG_CHANGED_WHY`] with the files that differ, `.mcp.json` when it
/// is the server's own entry.
pub fn config_changed(files: &[String]) -> String {
    let more = files.len().saturating_sub(3);
    let shown = files.iter().take(3).cloned().collect::<Vec<_>>().join(", ");
    match (files.len(), more) {
        (0, _) => format!("it isn't {CONFIG_CHANGED_WHY}"),
        (1, _) => format!("{shown} isn't {CONFIG_CHANGED_WHY}"),
        (_, 0) => format!("{shown} aren't {CONFIG_CHANGED_WHY}"),
        _ => format!("{shown} and {more} more aren't {CONFIG_CHANGED_WHY}"),
    }
}
/// Why a server is taken out when the round itself changed its files.
pub fn changed_in_round(files: &[String]) -> String {
    format!(
        "the round's setup changed {}, so it isn't as you approved it",
        files.join(", ")
    )
}
/// A repository's server that is on, with nothing on this machine saying
/// which config the yes was for.
pub const APPROVE_AGAIN_WHY: &str =
    "approve it again in this machine's settings in CoderHelm, or run coderhelm settings mcp on with its name";

/// The default for one server and why. See the module's notes for the
/// order; the first that fits decides.
pub fn classify(f: &Facts) -> (bool, String) {
    if reserved(f.name) {
        return (false, RESERVED_WHY.into());
    }
    if let Some(name) = f.production {
        return (false, format!("{name} {PRODUCTION_WHY}"));
    }
    // A connector: Claude Code reaches it through the person's account,
    // and the runner can't see its tools, so every call asks first.
    if f.scope == Some(McpScope::Account) {
        return match f.connected {
            _ if f.unreachable => (true, ACCOUNT_UNREACHABLE_WHY.into()),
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
    let tools = f.tools.unwrap_or(&[]);
    if let Some(kind) = asks_for_all(f.name, tools) {
        return (
            true,
            format!("it looks like {}, so each tool asks you first", kind.word()),
        );
    }
    if f.remote && f.signs_in {
        return (true, SIGN_IN_WHY.into());
    }
    if let Some(t) = tools.iter().find(|t| t.destructive && !t.read_only) {
        return (
            true,
            format!("{} can delete things and asks you first", t.name),
        );
    }
    if all_read_only(tools) {
        return (
            true,
            format!("all {} are marked read only", tools_word(tools.len())),
        );
    }
    if writes_to(f.name, tools).is_some() {
        return (
            true,
            "its name says it only reads; a tool not marked read only asks you first".into(),
        );
    }
    if f.scope == Some(McpScope::Project) {
        return (
            true,
            "you use it in this repo; a tool not marked read only asks you first".into(),
        );
    }
    let free = tools.iter().filter(|t| t.runs_freely()).count();
    if !tools.is_empty() {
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

fn all_read_only(tools: &[McpTool]) -> bool {
    !tools.is_empty() && tools.iter().all(McpTool::runs_freely)
}

/// The live system a server looks like, when each of its tools asks while
/// it is on by default: nothing says the whole server only reads.
fn asks_for_all(name: &str, tools: &[McpTool]) -> Option<Writes> {
    writes_to(name, tools).filter(|_| !all_read_only(tools) && !named_read_only(name))
}

/// Why a live system is off while the server is an older one.
pub const OLDER_SERVER_WHY: &str =
    "on by default once your CoderHelm server is updated; turn it on to use it now";

/// The defaults with a server that doesn't say only the machine's owner
/// answers a run's asks (an older one): what may change a live system or
/// delete things stays off until the person turns it on.
pub fn with_older_server(s: &mut OwnServer) {
    if s.default_on
        && s.scope != McpScope::Account
        && (asks_for_all(&s.name, &s.tools).is_some() || s.tools.iter().any(|t| t.destructive))
    {
        s.default_on = false;
        s.why = OLDER_SERVER_WHY.into();
    }
}

/// The servers in `were_on` (on before the defaults changed) that are off
/// now by their default, each once, with why; and the repositories' servers
/// turned on by name alone, which takes a yes for that repository.
pub fn went_off<'a>(
    servers: &'a [OwnServer],
    were_on: &[String],
    choices: &[McpChoice],
    policy: &OwnMcpPolicy,
) -> Vec<(&'a OwnServer, String)> {
    let mut out: Vec<(&OwnServer, String)> = Vec::new();
    for s in servers {
        let project = s.scope == McpScope::Project;
        let by_name = |c: &McpChoice| c.on && c.repo.is_empty() && c.server == s.name;
        let was = were_on.contains(&s.name) || (project && choices.iter().any(by_name));
        let same = |o: &OwnServer| {
            o.name == s.name
                && (o.scope == McpScope::Project) == project
                && (!project || o.repo.eq_ignore_ascii_case(&s.repo))
        };
        if !was
            || reserved(&s.name)
            || policy.refuses(&s.name).is_some()
            || choice_for(choices, &s.name, s.scope, &s.repo).is_some()
            || out.iter().any(|(o, _)| same(o))
        {
            continue;
        }
        let (on, why) = decide(s, choices, policy);
        if !on {
            out.push((s, why));
        }
    }
    out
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

/// Whose ticket a round works on, for what may run without asking.
#[derive(Debug, Clone, Copy)]
pub struct Ticket<'a> {
    /// The machine's owner is the ticket's assignee.
    pub owners: bool,
    /// The person's own on and off.
    pub choices: &'a [McpChoice],
}

impl Ticket<'_> {
    /// The allow rules one server gets here: `(read only tools, tools saved
    /// with Always)`.
    fn frees(&self, s: &OwnServer) -> (bool, bool) {
        // All of its tools are known.
        let known = s.listed && s.tools.len() < TOOLS_MAX;
        if !self.owners && (!known || writes_to(&s.name, &s.tools).is_some()) {
            return (false, false);
        }
        let chosen = choice_for(self.choices, &s.name, s.scope, &s.repo).is_some_and(|c| c.on);
        (chosen || asks_for_all(&s.name, &s.tools).is_none(), true)
    }
}

/// The allow rules for the servers on in a run: their tools marked read
/// only, and the tools the person said Always to for this repository, as
/// far as the ticket allows ([`Ticket`]). On a ticket that isn't the
/// owner's, neither a live system nor a server whose tools aren't known
/// gets one. A name that could be read as another server's tool gets no
/// rule. Nothing is denied here: what isn't
/// allowed is asked.
pub fn tool_rules(
    on: &[OwnServer],
    always: &[AllowedTool],
    repo: &str,
    ticket: &Ticket,
) -> Vec<String> {
    let mut out: Vec<String> = Vec::new();
    for s in on
        .iter()
        .filter(|s| server_name_ok(&s.name) && !reserved(&s.name))
    {
        let (read_only, saved) = ticket.frees(s);
        let marked = s.free_tools().into_iter().filter(|_| read_only);
        let kept = always
            .iter()
            .filter(|a| saved && a.on && a.server == s.name && a.repo.eq_ignore_ascii_case(repo))
            .map(|a| a.tool.as_str());
        for t in marked.chain(kept).filter(|t| server_name_ok(t)) {
            let rule = format!("mcp__{}__{t}", s.name);
            let one_reading = split_tool_name(&rule) == Some((s.name.as_str(), t))
                && on
                    .iter()
                    .filter(|o| rule.starts_with(&format!("mcp__{}__", o.name)))
                    .count()
                    == 1;
            if one_reading && !out.contains(&rule) {
                out.push(rule);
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
    fn a_choice_covers_the_server_it_was_made_for() {
        let c = |repo: &str, on: bool| McpChoice {
            server: "docs".into(),
            on,
            repo: repo.into(),
            ..Default::default()
        };
        let on = |choices: &[McpChoice], scope: McpScope, repo: &str| {
            choice_for(choices, "docs", scope, repo).map(|c| c.on)
        };
        use McpScope::{Project, User};
        // On by name: the person's own, never a repository's.
        let list = [c("", true)];
        assert_eq!(on(&list, User, ""), Some(true));
        assert_eq!(on(&list, Project, "fernway/shop"), None);
        // On for a repository: that one's, however it is written.
        let list = [c("Fernway/Shop", true)];
        assert_eq!(on(&list, Project, "fernway/shop"), Some(true));
        assert_eq!(on(&list, Project, "fernway/mail"), None);
        assert_eq!(on(&list, User, ""), None);
        // Off by name covers all, but one turned on since.
        let mut list = vec![c("fernway/mail", true)];
        c("", false).put_in(&mut list);
        assert_eq!(list, [c("", false)]);
        c("fernway/shop", true).put_in(&mut list);
        assert_eq!(on(&list, Project, "fernway/shop"), Some(true));
        assert_eq!(on(&list, Project, "fernway/mail"), Some(false));
        assert_eq!(on(&list, User, ""), Some(false));

        // An older runner gets no repository, and never more than was
        // turned on.
        let list = [
            c("", true),
            c("fernway/shop", false),
            McpChoice {
                server: "tokens".into(),
                ..c("fernway/shop", true)
            },
        ];
        assert_eq!(choices_for(&list, "0.1.25"), [c("", false)]);
        assert_eq!(choices_for(&list, ""), [c("", false)]);
        assert_eq!(choices_for(&list, REPO_CHOICES_RUNNER), list);

        for bad in ["fernway", "../shop/x"] {
            assert!(c(bad, true).invalid().is_some());
        }
        let look = McpChoice {
            look: "a b".into(),
            shown: None,
            ..c("fernway/shop", true)
        };
        assert!(look.invalid().is_some() && c("fernway/shop", true).invalid().is_none());
    }

    #[test]
    fn a_repositorys_server_on_by_name_alone_is_named_as_gone_off() {
        let srv = |scope: McpScope, repo: &str| OwnServer {
            name: "docs".into(),
            scope,
            repo: repo.into(),
            transport: McpTransport::Stdio,
            tools: vec![],
            listed: false,
            default_on: scope == McpScope::User,
            why: PROJECT_NOT_USED_WHY.into(),
            label: String::new(),
            state: None,
            left_out: String::new(),
            look: String::new(),
            shown: None,
        };
        let servers = [
            srv(McpScope::User, ""),
            srv(McpScope::Project, "fernway/shop"),
            srv(McpScope::Project, "fernway/mail"),
        ];
        let c = |repo: &str| McpChoice {
            server: "docs".into(),
            on: true,
            repo: repo.into(),
            ..Default::default()
        };
        let off = |choices: &[McpChoice]| -> Vec<String> {
            went_off(&servers, &[], choices, &OwnMcpPolicy::default())
                .into_iter()
                .map(|(s, _)| s.repo.clone())
                .collect()
        };
        assert_eq!(off(&[c("")]), ["fernway/shop", "fernway/mail"]);
        assert_eq!(off(&[c(""), c("fernway/shop")]), ["fernway/mail"]);
        assert!(off(&[]).is_empty());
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
        let quiet = Facts {
            unreachable: true,
            ..off
        };
        assert_eq!(classify(&quiet), (true, ACCOUNT_UNREACHABLE_WHY.into()));
        assert_eq!(McpScope::Account.group("Mac"), "From your Claude account");
        assert_eq!(McpScope::User.group("Mac"), "On this Mac");
        assert_eq!(McpScope::Plugin.group("Mac"), "On this Mac");
        assert_eq!(McpScope::Project.group("Mac"), "From your repositories");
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
    fn a_live_system_is_on_and_each_of_its_tools_asks() {
        let list = [
            t("list_threads", true, false),
            t("send_message", false, false),
        ];
        for (name, tools, kind) in [
            ("postgres-main", None, "a database"),
            ("orders-db", None, "a database"),
            ("aws-admin", None, "cloud administration"),
            ("gmail", None, "email or chat"),
            ("slack-bot", None, "email or chat"),
            ("stripe", None, "payments"),
            // A neutral name whose tools send.
            ("helpdesk", Some(&list[..]), "email or chat"),
        ] {
            let (on, why) = classify(&facts(name, tools));
            assert!(on, "{name} is off");
            assert_eq!(
                why,
                format!("it looks like {kind}, so each tool asks you first")
            );
        }
    }

    #[test]
    fn a_server_that_can_delete_is_on_and_asks_first() {
        let tools = [
            t("search_issues", true, false),
            t("delete_project", false, true),
        ];
        assert_eq!(
            classify(&facts("tracker", Some(&tools))),
            (
                true,
                "delete_project can delete things and asks you first".into()
            )
        );
    }

    #[test]
    fn the_name_coderhelm_stays_with_coderhelm() {
        for name in ["coderhelm", "CoderHelm", "coderhelm_", "coderhelm__x"] {
            assert_eq!(classify(&facts(name, None)), (false, RESERVED_WHY.into()));
            let mut s = server(name, vec![t("read", true, false)]);
            s.default_on = true;
            let on = [McpChoice {
                server: name.into(),
                on: true,
                ..Default::default()
            }];
            assert!(!decide(&s, &on, &OwnMcpPolicy::default()).0);
            assert!(rules(&[s], &[], true, &on).is_empty());
        }
        assert!(!reserved("coderhelm-notes"));
    }

    fn server(name: &str, tools: Vec<McpTool>) -> OwnServer {
        let (default_on, why) = classify(&facts(name, Some(&tools)));
        OwnServer {
            name: name.into(),
            scope: McpScope::User,
            repo: String::new(),
            transport: McpTransport::Stdio,
            tools,
            listed: true,
            default_on,
            why,
            label: String::new(),
            state: None,
            left_out: String::new(),
            look: String::new(),
            shown: None,
        }
    }

    fn rules(
        on: &[OwnServer],
        always: &[(&str, &str)],
        owners: bool,
        choices: &[McpChoice],
    ) -> Vec<String> {
        let always: Vec<AllowedTool> = always
            .iter()
            .map(|(s, t)| AllowedTool {
                server: s.to_string(),
                tool: t.to_string(),
                repo: "fernway/shop".into(),
                note: String::new(),
                on: true,
            })
            .collect();
        tool_rules(on, &always, "fernway/shop", &Ticket { owners, choices })
    }

    #[test]
    fn a_live_system_on_by_default_frees_only_what_the_person_said_always_to() {
        for name in ["orders-db", "gmail", "stripe", "aws-admin"] {
            let s = [server(
                name,
                vec![
                    t("search", true, false),
                    t("get_one", true, false),
                    t("change", false, false),
                ],
            )];
            assert!(rules(&s, &[], true, &[]).is_empty(), "{name}");
            let one = format!("mcp__{name}__search");
            assert_eq!(
                rules(&s, &[(name, "search")], true, &[]),
                std::slice::from_ref(&one)
            );
            // The person turned it on: its read only tools run.
            let on = [McpChoice {
                server: name.into(),
                on: true,
                ..Default::default()
            }];
            let two = format!("mcp__{name}__get_one");
            assert_eq!(rules(&s, &[], true, &on), [one, two]);
        }
        // One that only reads, by its tools or by its name.
        let s = server("orders-db", vec![t("search", true, false)]);
        assert_eq!(rules(&[s], &[], true, &[]), ["mcp__orders-db__search"]);
        let s = server(
            "pg-reader",
            vec![t("search", true, false), t("explain", false, false)],
        );
        assert_eq!(rules(&[s], &[], true, &[]), ["mcp__pg-reader__search"]);
    }

    #[test]
    fn with_an_older_server_a_live_system_stays_off_until_turned_on() {
        let policy = OwnMcpPolicy::default();
        let on = |s: &OwnServer, c: &[McpChoice]| decide(s, c, &policy).0;
        for (name, tools) in [
            (
                "orders-db",
                vec![t("search", true, false), t("run", false, false)],
            ),
            ("gmail", vec![]),
            ("cleaner", vec![t("wipe", false, true)]),
        ] {
            let mut s = server(name, tools);
            assert!(on(&s, &[]), "{name}");
            with_older_server(&mut s);
            assert!(!on(&s, &[]), "{name}");
            let choice = [McpChoice {
                server: name.into(),
                on: true,
                ..Default::default()
            }];
            assert!(on(&s, &choice), "{name}");
        }
        // The others, and connectors, keep their default.
        let mut s = server("tracker", vec![t("create", false, false)]);
        with_older_server(&mut s);
        assert!(on(&s, &[]));
        let mut s = server("claude_ai_Gmail", vec![]);
        s.scope = McpScope::Account;
        with_older_server(&mut s);
        assert!(on(&s, &[]));
    }

    #[test]
    fn a_server_that_was_on_and_went_off_is_named_with_why() {
        let mut from_repo = server("design-tokens", vec![]);
        (from_repo.default_on, from_repo.why) = (false, PROJECT_NOT_USED_WHY.into());
        let servers = [from_repo.clone(), from_repo, server("tracker", vec![])];
        let were_on = ["design-tokens".to_string(), "tracker".to_string()];
        let policy = OwnMcpPolicy::default();
        let off = went_off(&servers, &were_on, &[], &policy);
        assert_eq!(off.len(), 1);
        assert_eq!(off[0].0.name, "design-tokens");
        assert_eq!(off[0].1, PROJECT_NOT_USED_WHY);
        // Chosen since, on or off: nothing to say.
        for on in [true, false] {
            let choice = [McpChoice {
                server: "design-tokens".into(),
                on,
                ..Default::default()
            }];
            assert!(went_off(&servers, &were_on, &choice, &policy).is_empty());
        }
    }

    #[test]
    fn on_a_ticket_that_is_not_the_owners_a_live_system_always_asks() {
        let read = || vec![t("search", true, false)];
        let on = [McpChoice {
            server: "gmail".into(),
            on: true,
            ..Default::default()
        }];
        let s = [server("gmail", read()), server("pg-reader", read())];
        let saved = [("gmail", "search"), ("pg-reader", "search")];
        assert!(rules(&s, &saved, false, &on).is_empty());
        // So does one whose tools aren't known.
        let mut quiet = server("helpdesk", vec![]);
        quiet.listed = false;
        assert!(rules(&[quiet], &[("helpdesk", "send")], false, &[]).is_empty());
        // Another server keeps its rule.
        let s = [server("tracker", read())];
        assert_eq!(
            rules(&s, &[("tracker", "create")], false, &[]),
            ["mcp__tracker__search", "mcp__tracker__create"]
        );
    }

    #[test]
    fn a_live_system_is_known_by_every_word_of_its_name() {
        for name in [
            "awsAdmin",
            "PostgresMCP",
            "postgres1",
            "slackbot",
            "MySQL",
            "AWSTools",
            "ec2",
            "team-gmail2",
        ] {
            assert!(writes_to(name, &[]).is_some(), "{name}");
        }
        for tool in ["sendEmail", "executeSql", "send_message", "runQuery"] {
            assert!(
                writes_to("helper", &[t(tool, false, false)]).is_some(),
                "{tool}"
            );
        }
        for name in ["tracker", "GitHub", "designTokens", "notes2"] {
            assert!(writes_to(name, &[]).is_none(), "{name}");
        }
    }

    #[test]
    fn a_name_that_could_be_read_two_ways_always_asks() {
        let read = |n: &str| vec![t(n, true, false)];
        // A server whose name holds the separator.
        let s = [server("notes__team", read("find"))];
        let all = [("notes__team", "find"), ("notes", "team__find")];
        assert!(rules(&s, &all, true, &[]).is_empty());
        // Two servers that could both own the name.
        let s = [
            server("notes", read("team__find")),
            server("notes__team", read("find")),
        ];
        assert!(rules(&s, &all, true, &[]).is_empty());
        // Two servers of one name.
        let s2 = [
            server("notes", read("find")),
            server("notes", read("change")),
        ];
        assert!(rules(&s2, &[], true, &[]).is_empty());
        // Alone, only one reading is left.
        assert_eq!(rules(&s[..1], &[], true, &[]), ["mcp__notes__team__find"]);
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
        // A database asks for each tool there too, and one the person
        // never approved stays off.
        let mut f = facts("orders-db", None);
        f.scope = Some(McpScope::Project);
        f.approved = Some(true);
        assert!(classify(&f).0 && classify(&f).1.contains("each tool asks"));
        f.approved = None;
        assert!(!classify(&f).0);
    }

    #[test]
    fn production_settings_turn_it_off_and_a_sign_in_does_not() {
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
        assert_eq!(classify(&f), (true, SIGN_IN_WHY.into()));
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
            state: None,
            left_out: String::new(),
            look: String::new(),
            shown: None,
        };
        let p = OwnMcpPolicy::default();
        assert!(!decide(&s, &[], &p).0);
        let on = [McpChoice {
            server: "orders-db".into(),
            on: true,
            ..Default::default()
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
            state: None,
            left_out: String::new(),
            look: String::new(),
            shown: None,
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
        let mine = Ticket {
            owners: true,
            choices: &[],
        };
        let r = tool_rules(&[s], &always, "larkspur/checkout", &mine);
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
        // A long call says that it is cut.
        let long = tool_subject("a", "b", &"word ".repeat(200));
        assert!(long.chars().count() <= crate::asks::SUBJECT_MAX);
        assert!(long.ends_with(" more characters)"), "{long}");
        assert_eq!(crate::asks::subject(&long), long);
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
