//! Progress summaries: `POST /api/runner/runs/{run_id}/events`.
//!
//! A summary is a typed record built on the machine from structured fields
//! of Claude's stream (tool names, file paths, test counts, result usage),
//! never from Claude's text. Free text exists in two places only: a
//! `report_step` note and the questions of `ask`, both scrubbed. The rules:
//!
//! - paths are repository-relative ([`crate::paths::normal`]), at most
//!   [`MAX_PATHS`] per summary, and never secret-shaped names;
//! - commands are a [`CommandClass`] and their first word, never their
//!   arguments;
//! - every string passes the secret scan ([`crate::scan::text_hit`]); a hit
//!   becomes [`HIDDEN`];
//! - every post names `round` and `epoch`, and each summary a `seq` that
//!   only goes up. The server keeps the ones above the last it took, and
//!   refuses the whole post when the epoch moved.
//!
//! [`check`] is the schema both sides apply: the runner before sending
//! ([`redact`] first), the server on arrival.

use serde::{Deserialize, Serialize};

/// What replaces a field that looked like a secret.
pub const HIDDEN: &str = "[hidden: looked like a secret]";
/// At most this many paths in one summary.
pub const MAX_PATHS: usize = 10;
/// At most this many summaries in one post (an offline buffer replays in
/// several posts).
pub const MAX_EVENTS: usize = 50;
/// The offline buffer holds at most this many summaries per run.
pub const BUFFER_MAX: usize = 500;

/// What kind of command ran.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum CommandClass {
    Test,
    Build,
    Lint,
    Typecheck,
    Install,
    Git,
    Network,
    Other,
}

/// Why an action was blocked.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum BlockedClass {
    /// A command that reaches the network (curl, wget).
    Network,
    /// A credential path (`~/.ssh`, `~/.aws`, `.env`).
    Credential,
    /// A read or write outside the repository copy.
    OutsideRepo,
    /// `git push`, which only CoderHelm does.
    Push,
    /// A command not on the run's allowlist.
    NotAllowed,
    /// An MCP server other than CoderHelm's.
    OtherMcp,
}

impl BlockedClass {
    pub fn line(self) -> &'static str {
        match self {
            BlockedClass::Network => "Network access",
            BlockedClass::Credential => "Read of a credential file",
            BlockedClass::OutsideRepo => "Read or write outside the repo",
            BlockedClass::Push => "Push to GitHub",
            BlockedClass::NotAllowed => "A command not on the run's list",
            BlockedClass::OtherMcp => "Another tool server",
        }
    }
}

/// A plan task's state, from `report_step`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum StepStatus {
    Started,
    Done,
    Blocked,
    Skipped,
}

/// One summary. `kind` names the variant on the wire.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Summary {
    /// The round started: Claude's version, the model, whether only
    /// CoderHelm's MCP server connected.
    Started {
        claude_version: String,
        /// The model that runs the round, as Claude Code said it.
        model: String,
        only_coderhelm_mcp: bool,
        /// The model CoderHelm asked for (`run::Limits::model`), when it
        /// asked for one.
        #[serde(default, skip_serializing_if = "String::is_empty")]
        requested_model: String,
        /// Why `model` isn't the one asked (`plan_here::model_note`).
        #[serde(default, skip_serializing_if = "String::is_empty")]
        model_note: String,
    },
    /// A plan task moved (`report_step`). `note` is at most 140 characters.
    PlanTask {
        task_id: String,
        status: StepStatus,
        #[serde(default, skip_serializing_if = "String::is_empty")]
        note: String,
    },
    /// Files edited or written since the last summary.
    Editing { paths: Vec<String>, count: u32 },
    /// A recognised test command's result.
    Tests {
        passed: u32,
        failed: u32,
        skipped: u32,
        /// `jest`, `vitest`, `pytest`, `go`, `cargo`, `rspec`, or empty
        /// when the counts couldn't be read (then only `ok` counts).
        #[serde(default, skip_serializing_if = "String::is_empty")]
        framework: String,
        ok: bool,
    },
    /// A build, lint or type check.
    Check { class: CommandClass, ok: bool },
    /// A tool still running (from Claude's tool heartbeats).
    ToolRunning { class: CommandClass, seconds: u32 },
    /// An action the profile denied.
    Blocked {
        class: BlockedClass,
        /// The tool (`Bash`, `Read`, `WebFetch`).
        tool: String,
        /// For Bash, the command's first word.
        #[serde(default, skip_serializing_if = "String::is_empty")]
        first_word: String,
    },
    /// Claude's API retried (`system/api_retry`).
    ApiRetry { attempt: u32, error: String },
    /// A plan limit warning or stop.
    Limit {
        /// `warning` or `rejected`.
        status: String,
        #[serde(default, skip_serializing_if = "String::is_empty")]
        resets_at: String,
    },
    /// Tokens and time so far (self-reported: a label, never a score).
    Usage {
        /// All input, cache reads included.
        input_tokens: u64,
        output_tokens: u64,
        turns: u32,
        minutes: u32,
        /// The part of `input_tokens` read again from the cache. Absent
        /// from a runner that doesn't tell them apart.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        cache_read_tokens: Option<u64>,
    },
    /// The work so far, hashed as [`crate::upload::diff_hash`] does. The
    /// last one of the round must match the upload.
    Diff { hash: String, files: u32 },
    /// No progress for `minutes`.
    Stall { minutes: u32 },
    /// Claude asked; the round ends.
    Waiting { questions: u32 },
    /// The round's local services, as the runner started, saw or removed
    /// them (the run page's "Local services" panel). Runner-made only.
    Services {
        used: Box<crate::services::ServicesUsed>,
    },
    /// How the round uses the person's own project (the run page's "Works
    /// in" and "Your files"): which copy, the local files brought along
    /// (names only), setup, shell, port. Runner-made, sent before Claude
    /// starts.
    Project {
        used: Box<crate::project::ProjectUsed>,
    },
}

/// One summary with its place in the round.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct Event {
    pub seq: u64,
    /// RFC 3339.
    pub at: String,
    #[serde(flatten)]
    pub summary: Summary,
}

/// `POST /api/runner/runs/{run_id}/events`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct EventsPost {
    pub round: u32,
    pub epoch: u64,
    pub events: Vec<Event>,
}

/// The answer to [`EventsPost`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct EventsAck {
    /// The highest `seq` the server holds for the round.
    pub acked_seq: u64,
    /// How many of the posted summaries were new.
    pub taken: u32,
}

fn short(s: &str, max: usize) -> String {
    s.chars().take(max).collect()
}

fn scrub(s: &mut String) {
    if crate::scan::text_hit(s).is_some() {
        *s = HIDDEN.to_string();
    }
}

/// Make a summary fit the rules: paths normalized, secret-shaped ones and
/// any past [`MAX_PATHS`] dropped, free text cut and scanned. The runner
/// calls it on every summary before it is buffered or sent.
pub fn redact(s: &mut Summary) {
    match s {
        Summary::PlanTask { task_id, note, .. } => {
            *task_id = short(task_id, 64);
            *note = short(note.trim(), crate::run::NOTE_MAX);
            scrub(note);
        }
        Summary::Editing { paths, .. } => {
            let kept: Vec<String> = paths
                .iter()
                .filter_map(|p| crate::paths::normal(p))
                .filter(|p| !crate::paths::secret_shaped(p))
                .filter(|p| crate::scan::text_hit(p).is_none())
                .take(MAX_PATHS)
                .collect();
            *paths = kept;
        }
        Summary::Blocked {
            tool, first_word, ..
        } => {
            *tool = short(tool, 40);
            *first_word = short(first_word.split_whitespace().next().unwrap_or(""), 40);
            scrub(first_word);
        }
        Summary::Started {
            claude_version,
            model,
            requested_model,
            model_note,
            ..
        } => {
            *claude_version = short(claude_version, 40);
            *model = short(model, 80);
            *requested_model = short(requested_model, 80);
            *model_note = short(model_note, 160);
        }
        Summary::ApiRetry { error, .. } => *error = short(error, 40),
        Summary::Limit { status, resets_at } => {
            *status = short(status, 20);
            *resets_at = short(resets_at, 40);
        }
        Summary::Tests { framework, .. } => *framework = short(framework, 20),
        Summary::Diff { hash, .. } => *hash = short(hash, 80),
        Summary::Services { used } => used.redact(),
        _ => {}
    }
}

/// Why a summary breaks the schema, or `None` when it fits. The server
/// refuses a post with any summary that doesn't.
pub fn check(e: &Event) -> Option<&'static str> {
    let fits_text = |s: &str, max: usize| s.chars().count() <= max && !s.contains('\n');
    match &e.summary {
        Summary::PlanTask { task_id, note, .. } => {
            if task_id.is_empty() || !fits_text(task_id, 64) {
                return Some("a plan task needs a task id");
            }
            if !fits_text(note, crate::run::NOTE_MAX) {
                return Some("a note is at most 140 characters on one line");
            }
            if note != HIDDEN && crate::scan::text_hit(note).is_some() {
                return Some("a note looked like a secret");
            }
        }
        Summary::Editing { paths, .. } => {
            if paths.len() > MAX_PATHS {
                return Some("at most 10 paths in a summary");
            }
            for p in paths {
                if crate::paths::normal(p).as_deref() != Some(p.as_str()) {
                    return Some("paths are relative to the repository");
                }
                if crate::paths::secret_shaped(p) {
                    return Some("a secret-shaped file name");
                }
            }
        }
        Summary::Blocked {
            tool, first_word, ..
        } => {
            if !fits_text(tool, 40) || !fits_text(first_word, 40) || first_word.contains(' ') {
                return Some("a blocked action names its tool and first word only");
            }
        }
        Summary::Started {
            claude_version,
            model,
            requested_model,
            model_note,
            ..
        } => {
            if !fits_text(claude_version, 40)
                || !fits_text(model, 80)
                || !fits_text(requested_model, 80)
                || !fits_text(model_note, 160)
            {
                return Some("version or model too long");
            }
        }
        Summary::ApiRetry { error, .. } => {
            if !fits_text(error, 40) {
                return Some("an error class is one short word");
            }
        }
        Summary::Limit { status, resets_at } => {
            if !matches!(status.as_str(), "warning" | "rejected") || !fits_text(resets_at, 40) {
                return Some("a limit is a warning or a stop");
            }
        }
        Summary::Tests { framework, .. } => {
            if !fits_text(framework, 20) {
                return Some("a test framework is one short word");
            }
        }
        Summary::Diff { hash, .. } if !crate::upload::looks_like_hash(hash) => {
            return Some("a diff hash is sha256 hex");
        }
        Summary::Services { used } => {
            if let Some(why) = used.invalid() {
                return Some(why);
            }
        }
        Summary::Project { used } if crate::project::check_used(used).is_err() => {
            return Some("a project summary is names and short notes, no secrets");
        }
        _ => {}
    }
    if e.at.len() > 40 {
        return Some("a time is RFC 3339");
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ev(summary: Summary) -> Event {
        Event {
            seq: 1,
            at: "2026-12-14T10:00:00Z".into(),
            summary,
        }
    }

    #[test]
    fn a_secret_in_a_note_is_hidden_before_sending() {
        let mut s = Summary::PlanTask {
            task_id: "t1".into(),
            status: StepStatus::Done,
            note: "used key AKIAQWERTYUIOPASDFGH to test".into(),
        };
        redact(&mut s);
        let Summary::PlanTask { note, .. } = &s else {
            unreachable!()
        };
        assert_eq!(note, HIDDEN);
        assert_eq!(check(&ev(s)), None);
    }

    #[test]
    fn the_server_refuses_what_redaction_would_have_removed() {
        let raw = Summary::PlanTask {
            task_id: "t1".into(),
            status: StepStatus::Done,
            note: "token ghp_aB3dE5fG7hJ9kL1mN3pQ5rS7tU9vW1xY3zA5".into(),
        };
        assert!(check(&ev(raw)).is_some());
        let paths = Summary::Editing {
            paths: vec!["/etc/hosts".into()],
            count: 1,
        };
        assert!(check(&ev(paths)).is_some());
        let env = Summary::Editing {
            paths: vec!["app/.env".into()],
            count: 1,
        };
        assert!(check(&ev(env)).is_some());
    }

    #[test]
    fn redaction_keeps_ten_plain_paths() {
        let mut s = Summary::Editing {
            paths: (0..15)
                .map(|i| format!("src/f{i}.ts"))
                .chain(["../up".to_string(), ".env".to_string()])
                .collect(),
            count: 17,
        };
        redact(&mut s);
        let Summary::Editing { paths, .. } = &s else {
            unreachable!()
        };
        assert_eq!(paths.len(), MAX_PATHS);
        assert!(paths.iter().all(|p| p.starts_with("src/")));
    }

    #[test]
    fn a_blocked_command_keeps_only_its_first_word() {
        let mut s = Summary::Blocked {
            class: BlockedClass::Network,
            tool: "Bash".into(),
            first_word: "curl https://example.org/x?token=abc".into(),
        };
        redact(&mut s);
        assert_eq!(
            serde_json::to_value(&s).unwrap()["first_word"],
            serde_json::json!("curl")
        );
        assert_eq!(check(&ev(s)), None);
    }

    #[test]
    fn a_services_summary_is_redacted_and_checked() {
        let mut s = Summary::Services {
            used: Box::new(crate::services::ServicesUsed {
                state: "running".into(),
                source: "docker-compose.yml".into(),
                note: "token AKIAQWERTYUIOPASDFGH".into(),
                ..Default::default()
            }),
        };
        redact(&mut s);
        assert_eq!(check(&ev(s.clone())), None);
        let v = serde_json::to_value(ev(s)).unwrap();
        assert_eq!(v["kind"], "services");
        assert_eq!(v["used"]["note"], HIDDEN);
        let bad = Summary::Services {
            used: Box::new(crate::services::ServicesUsed {
                state: "exploded".into(),
                ..Default::default()
            }),
        };
        assert!(check(&ev(bad)).is_some());
    }

    #[test]
    fn summaries_are_tagged_by_kind() {
        let v = serde_json::to_value(ev(Summary::Stall { minutes: 15 })).unwrap();
        assert_eq!(v["kind"], "stall");
        assert_eq!(v["minutes"], 15);
        let back: Event = serde_json::from_value(v).unwrap();
        assert_eq!(back.summary, Summary::Stall { minutes: 15 });
    }
}
