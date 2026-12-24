//! Permission asks: what a run may do that its rules don't already allow,
//! put to the person instead of denied without a word.
//!
//! Sandboxed commands run without a rule and the hard denials never ask
//! (`crate::commands`). What is left to ask about is a command Claude Code
//! still wants approved (a variable before the command, a command outside
//! the Bash tool) and a network host outside the run's allowed list. The
//! runner's MCP bridge answers Claude Code's permission prompt tool: it
//! posts the ask (`POST /api/runner/runs/{run_id}/asks`), the person
//! answers on the run page, in a notification's page or with
//! `coderhelm allow`, and the runner reads the answer
//! (`POST /api/runner/runs/{run_id}/asks/{ask_id}`) until
//! [`ASK_WAIT_SECS`] pass. No answer by then denies, and the run goes on.
//!
//! "Always in this repo" writes the person's own lists: a command becomes
//! an [`crate::machines::AllowedCommand`] (no second store), a host an
//! [`AllowedDomain`]; both are per machine and per repository.

use serde::{Deserialize, Serialize};

/// How long a round waits for an answer before it denies and goes on.
pub const ASK_WAIT_SECS: i64 = 600;

/// After this many asks in one round went unanswered, the round stops
/// asking (the person is away) and denies at once.
pub const UNANSWERED_STOP: usize = 3;

/// The most asks a run keeps.
pub const MAX_ASKS: usize = 50;

/// The longest subject an ask carries.
pub const SUBJECT_MAX: usize = 300;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum AskKind {
    /// A shell command.
    Command,
    /// A network host a command wants to reach.
    Domain,
    /// A tool of one of the person's own MCP servers not marked read only
    /// (`server/tool` and its arguments, `crate::own_mcp::tool_subject`).
    Tool,
    /// The person's setup command on a commit that isn't on the default
    /// branch: once, for that commit, and only the machine's owner answers.
    Setup,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum AskAnswer {
    /// Nobody answered yet.
    #[default]
    Pending,
    /// Allowed this one time.
    Once,
    /// Allowed, and added to the person's list for this repository on this
    /// machine.
    Always,
    Deny,
    /// Nobody answered within [`ASK_WAIT_SECS`]: denied, the run went on.
    Expired,
}

impl AskAnswer {
    pub fn allows(self) -> bool {
        matches!(self, AskAnswer::Once | AskAnswer::Always)
    }
    pub fn settled(self) -> bool {
        self != AskAnswer::Pending
    }
}

/// `POST /api/runner/runs/{run_id}/asks`, fenced by the round's lease.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct AskPost {
    pub round: u32,
    pub epoch: u64,
    pub kind: AskKind,
    /// The command as Claude wants to run it, or the host.
    pub subject: String,
    /// Learned from a denial the round already went past (a host the
    /// sandbox refused): nothing waits on it; the answer is for later runs.
    #[serde(default)]
    pub learned: bool,
}

/// How long a learned ask stays open for an answer.
pub const LEARNED_SECS: i64 = 7 * 24 * 3600;

/// One ask, as stored and shown.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct Ask {
    pub ask_id: String,
    pub run_id: String,
    #[serde(default)]
    pub ticket_key: String,
    /// `owner/name`.
    pub repo: String,
    pub device_id: String,
    #[serde(default)]
    pub machine_name: String,
    pub round: u32,
    pub kind: AskKind,
    pub subject: String,
    /// Learned from a denial the round already went past: no "Allow once",
    /// nothing waits on the answer.
    #[serde(default)]
    pub learned: bool,
    /// Whether "Always in this repo" is offered: a command that could be a
    /// rule, a host that may be added.
    pub can_always: bool,
    /// RFC 3339.
    pub asked_at: String,
    /// RFC 3339: no answer by then denies.
    pub deadline: String,
    #[serde(default)]
    pub answer: AskAnswer,
    /// RFC 3339, when answered.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub answered_at: String,
    /// Where it was answered: `dashboard`, `cli`, or empty.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub answered_in: String,
    /// One plain sentence when "Always" could only allow it once.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub note: String,
}

impl Ask {
    /// The answer as of `now` (RFC 3339): pending past its deadline is
    /// expired.
    pub fn answer_at(&self, now: &str) -> AskAnswer {
        if self.answer == AskAnswer::Pending && now > self.deadline.as_str() {
            AskAnswer::Expired
        } else {
            self.answer
        }
    }

    /// What the person reads.
    pub fn line(&self) -> String {
        match (self.kind, self.learned) {
            (AskKind::Command, _) => format!("Claude wants to run `{}`", self.subject),
            (AskKind::Domain, false) => format!("Claude wants to reach {}", self.subject),
            (AskKind::Domain, true) => format!("Claude couldn't reach {}", self.subject),
            (AskKind::Setup, _) => {
                format!(
                    "Your setup command would run outside the sandbox: {}",
                    self.subject
                )
            }
            (AskKind::Tool, _) => match crate::own_mcp::split_subject(&self.subject) {
                Some((server, tool, "")) => {
                    format!("Claude wants to use {tool} from your {server} MCP")
                }
                Some((server, tool, args)) => {
                    format!("Claude wants to use {tool} from your {server} MCP: {args}")
                }
                None => format!("Claude wants to use {}", self.subject),
            },
        }
    }
}

/// The person's answer (`POST /api/runs/{run_id}/local/asks/{ask_id}` and
/// `POST /api/runner/asks/{run_id}/{ask_id}/answer`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct AskAnswerBody {
    /// `once`, `always` or `deny`.
    pub answer: AskAnswer,
}

/// The asks a machine or a page lists.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct AskList {
    pub asks: Vec<Ask>,
}

/// A host the person allows runs on one machine to reach, for one
/// repository.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct AllowedDomain {
    /// `registry.example.com` or `*.example.com`.
    pub host: String,
    /// `owner/name`.
    pub repo: String,
    #[serde(default)]
    pub note: String,
    #[serde(default)]
    pub on: bool,
}

/// A rule the runner suggests before the first run in a repository, from
/// the repository's own scripts or the person's own Claude allow rules.
/// Nothing is used until the person confirms it on Your machine.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct Suggestion {
    /// `owner/name`.
    pub repo: String,
    /// A command shape, as `pnpm run test:e2e *`.
    pub shape: String,
    /// Where it comes from: `package.json`, `Makefile`, `your Claude
    /// settings`, `the repository's Claude settings`.
    pub from: String,
    /// The repository's own script or target: allowed in every run by
    /// default (the person can remove it). Otherwise a suggestion to
    /// confirm.
    #[serde(default)]
    pub default: bool,
}

/// Hosts runs may never be allowed to reach: CoderHelm's own, cloud
/// metadata services, and the local machine (local services have their
/// own grant).
const NEVER_HOSTS: &[&str] = &[
    "coderhelm.com",
    "coderhelm.dev",
    "metadata.google.internal",
    "metadata.goog",
    "metadata.azure.com",
    "169.254.169.254",
    "169.254.170.2",
    "fd00:ec2::254",
    "localhost",
    "127.0.0.1",
    "::1",
    "0.0.0.0",
];

/// Words in a host that say production. A production host is never added
/// for good; the person can still allow it once.
const PRODUCTION_WORDS: &[&str] = &["prod", "production", "live"];

/// Why `host` can't be allowed, or `None`. A leading `*.` is the only
/// wildcard; no scheme, port, path or IP literal.
pub fn domain_refusal(host: &str) -> Option<&'static str> {
    let h = host.trim().to_ascii_lowercase();
    if h.is_empty() || h.len() > 253 {
        return Some("empty or too long");
    }
    let bare = h.strip_prefix("*.").unwrap_or(&h);
    if bare.contains('*') {
        return Some("only a leading `*.` may be a wildcard");
    }
    if !bare
        .chars()
        .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '.')
        || bare.starts_with('.')
        || bare.ends_with('.')
        || !bare.contains('.')
    {
        return Some("a host name only, as `registry.example.com`");
    }
    if bare
        .split('.')
        .all(|p| p.chars().all(|c| c.is_ascii_digit()))
    {
        return Some("a host name, not an address");
    }
    if NEVER_HOSTS
        .iter()
        .any(|n| bare == *n || bare.ends_with(&format!(".{n}")))
        || bare.ends_with(".internal")
    {
        return Some("a host runs never reach");
    }
    // `*.com` and the like would open everything.
    if h.starts_with("*.") && bare.split('.').count() < 2 {
        return Some("too wide");
    }
    None
}

/// Whether `host` looks like a production host, by its labels.
pub fn host_looks_production(host: &str) -> Option<&'static str> {
    let h = host.trim().to_ascii_lowercase();
    h.split(['.', '-'])
        .find_map(|label| PRODUCTION_WORDS.iter().find(|w| label == **w).copied())
}

/// Whether "Always in this repo" may be offered for a host.
pub fn domain_can_always(host: &str) -> bool {
    domain_refusal(host).is_none() && host_looks_production(host).is_none()
}

/// A subject in one line of at most [`SUBJECT_MAX`] characters. One that is
/// cut ends by saying how much of it isn't shown.
pub fn subject(s: &str) -> String {
    let one: String = s.split_whitespace().collect::<Vec<_>>().join(" ");
    let all = one.chars().count();
    if all <= SUBJECT_MAX {
        return one;
    }
    let tail = |left: usize| format!("... ({left} more characters)");
    let kept = SUBJECT_MAX - tail(all).len();
    let mut out: String = one.chars().take(kept).collect();
    out.push_str(&tail(all - kept));
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hosts_that_may_be_allowed() {
        assert_eq!(domain_refusal("registry.acme.example"), None);
        assert_eq!(domain_refusal("*.pkgs.acme.example"), None);
        assert!(domain_refusal("https://acme.example").is_some());
        assert!(domain_refusal("acme.example:443").is_some());
        assert!(domain_refusal("*.com").is_some());
        assert!(domain_refusal("api.*.example").is_some());
        assert!(domain_refusal("10.0.0.4").is_some());
        assert!(domain_refusal("169.254.169.254").is_some());
        assert!(domain_refusal("metadata.google.internal").is_some());
        assert!(domain_refusal("svc.cluster.internal").is_some());
        assert!(domain_refusal("api.coderhelm.com").is_some());
        assert!(domain_refusal("localhost").is_some());
        assert!(domain_refusal("intranet").is_some());
    }

    #[test]
    fn production_hosts_are_once_only() {
        assert_eq!(host_looks_production("db.prod.acme.example"), Some("prod"));
        assert_eq!(
            host_looks_production("api-production.acme.example"),
            Some("production")
        );
        assert_eq!(host_looks_production("staging.acme.example"), None);
        assert_eq!(host_looks_production("product.acme.example"), None);
        assert!(!domain_can_always("db.prod.acme.example"));
        assert!(domain_can_always("registry.acme.example"));
    }

    #[test]
    fn an_unanswered_ask_expires_at_its_deadline() {
        let a = Ask {
            ask_id: "a1".into(),
            run_id: "run_1".into(),
            ticket_key: "SHOP-412".into(),
            repo: "larkspur/checkout".into(),
            device_id: "dev_1".into(),
            machine_name: "Priya's MacBook".into(),
            round: 1,
            kind: AskKind::Domain,
            subject: "registry.larkspur.example".into(),
            learned: false,
            can_always: true,
            asked_at: "2026-12-16T10:00:00Z".into(),
            deadline: "2026-12-16T10:10:00Z".into(),
            answer: AskAnswer::Pending,
            answered_at: String::new(),
            answered_in: String::new(),
            note: String::new(),
        };
        assert_eq!(a.answer_at("2026-12-16T10:05:00Z"), AskAnswer::Pending);
        assert_eq!(a.answer_at("2026-12-16T10:10:01Z"), AskAnswer::Expired);
        assert_eq!(a.line(), "Claude wants to reach registry.larkspur.example");
        let t = Ask {
            kind: AskKind::Tool,
            subject: "aws-admin/delete_stack {\"StackName\":\"web-dev\"}".into(),
            ..a.clone()
        };
        assert_eq!(
            t.line(),
            "Claude wants to use delete_stack from your aws-admin MCP: {\"StackName\":\"web-dev\"}"
        );
        assert!(!AskAnswer::Expired.allows());
        assert!(AskAnswer::Always.allows());
    }
}
