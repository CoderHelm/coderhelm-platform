//! Permission asks on this machine: Claude Code's permission prompt tool
//! (`profile::PROMPT_TOOL`), answered by asking the person.
//!
//! Claude Code decides every call by the run's rules first: the deny rules
//! and the hard denials refuse, the allow rules and the sandbox's
//! auto-allow approve. Only what is left reaches this tool: a command the
//! sandbox doesn't cover, or a host outside the run's allowed list. A
//! command or host the run may never have is refused here too, without
//! asking. Everything else becomes an ask (`runner_api::asks`): the round
//! waits for the answer up to `ASK_WAIT_SECS` (the stall timer doesn't
//! count the wait), then denies and goes on. After `UNANSWERED_STOP`
//! unanswered asks the round stops asking: the person is away.
//!
//! The CLI side: `coderhelm asks` lists what waits on the person, and
//! `coderhelm allow <ask> once|always|deny` answers.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use runner_api::asks::{Ask, AskAnswer, AskAnswerBody, AskKind, AskList, AskPost, ASK_WAIT_SECS};
use serde_json::{json, Value};

use crate::api::{Api, ApiError};

/// What one permission prompt becomes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Prompt {
    /// Refused now, with words Claude reads.
    Deny(String),
    /// Put to the person.
    Ask(AskKind, String),
}

/// A host from a network request's input: `host`, `hostname` or `domain`,
/// or a URL's host, without a port.
fn host_of(input: &Value) -> Option<String> {
    let raw = ["host", "hostname", "domain"]
        .iter()
        .find_map(|k| input[*k].as_str())
        .map(str::to_string)
        .or_else(|| {
            input["url"].as_str().and_then(|u| {
                let rest = u.split("://").nth(1)?;
                Some(rest.split(['/', '?', '#']).next()?.to_string())
            })
        })?;
    let h = raw.trim().trim_end_matches('.').to_ascii_lowercase();
    // `host:443`, but not an IPv6 literal.
    let h = match h.rsplit_once(':') {
        Some((host, port)) if !host.contains(':') && port.chars().all(|c| c.is_ascii_digit()) => {
            host.to_string()
        }
        _ => h,
    };
    (!h.is_empty()).then_some(h)
}

/// A command that names the home folder or an absolute path outside the
/// system's own folders: never asked about (shell history, dotfiles and
/// other repositories stay out of runs).
pub fn reaches_outside(cmd: &str) -> bool {
    if cmd.contains('~') || cmd.contains("$HOME") || cmd.contains("${HOME}") {
        return true;
    }
    cmd.split(|c: char| c.is_whitespace() || matches!(c, '=' | '"' | '\'' | '(' | ')'))
        .filter(|w| w.starts_with('/'))
        .any(|w| {
            ![
                "/dev/null",
                "/tmp/",
                "/usr/",
                "/bin/",
                "/opt/homebrew/",
                "/private/tmp/",
            ]
            .iter()
            .any(|ok| w == ok.trim_end_matches('/') || w.starts_with(ok))
        })
}

/// Decides one permission prompt from Claude Code: `{tool_name, input}`.
pub fn decide(args: &Value) -> Prompt {
    let tool = args["tool_name"].as_str().unwrap_or("");
    let input = &args["input"];
    if tool == "Bash" {
        // Checked whole; what the person reads says when it is cut.
        let runs = input["command"].as_str().unwrap_or("");
        let cmd = runs.split_whitespace().collect::<Vec<_>>().join(" ");
        if cmd.is_empty() {
            return Prompt::Deny("There was no command to ask about.".into());
        }
        let never = runner_api::commands::denied_first_word(&cmd)
            .or_else(|| runner_api::commands::never_in(runs));
        if let Some(w) = never {
            return Prompt::Deny(format!(
                "This command starts `{w}`, which runs never do; do the work another way."
            ));
        }
        if reaches_outside(&cmd) {
            return Prompt::Deny(
                "Runs work inside their own copy: that command names your home folder or a path outside it.".into(),
            );
        }
        let subject = runner_api::asks::subject(runs);
        let hit = |s: &str| runner_api::scan::text_hit(s).is_some();
        if hit(&cmd) || hit(&subject) {
            return Prompt::Deny(
                "That command carries what looks like a secret; it isn't asked about. Run it without the value.".into(),
            );
        }
        return Prompt::Ask(AskKind::Command, subject);
    }
    // A tool of the person's own MCP servers the rules didn't allow: one
    // not marked read only (or marked destructive). Never silently.
    if let Some((server, name)) = runner_api::own_mcp::split_tool_name(tool) {
        if runner_api::own_mcp::reserved(server) {
            return Prompt::Deny("CoderHelm's own tools are allowed or not by the run.".into());
        }
        // Claude Code's own stand-ins for a server that isn't signed in.
        if matches!(name, "authenticate" | "complete_authentication") {
            return Prompt::Deny(format!(
                "Runs don't sign in to a server. Go on without {server} and say in your summary that it needs a sign-in."
            ));
        }
        let args = if input.is_null() {
            String::new()
        } else {
            input.to_string()
        };
        if runner_api::scan::text_hit(&args).is_some() {
            return Prompt::Deny(
                "That call carries what looks like a secret; it isn't asked about. Call it without the value.".into(),
            );
        }
        return Prompt::Ask(
            AskKind::Tool,
            runner_api::own_mcp::tool_subject(server, name, &args),
        );
    }
    let network = tool.to_ascii_lowercase().contains("network")
        || tool.to_ascii_lowercase().contains("sandbox")
        || input.get("host").is_some()
        || input.get("hostname").is_some();
    if network {
        return match host_of(input) {
            Some(h) => match runner_api::asks::domain_refusal(&h) {
                None => Prompt::Ask(AskKind::Domain, h),
                Some(why) => Prompt::Deny(format!("Runs can't reach `{h}`: {why}.")),
            },
            None => Prompt::Deny("Runs can't reach that host.".into()),
        };
    }
    Prompt::Deny(format!(
        "Runs on this machine can't use {} for that. Work inside the run's copy with the tools it has.",
        if tool.is_empty() { "that tool" } else { tool }
    ))
}

/// The prompt tool's answer, as Claude Code reads it: one text block.
pub fn answer_text(allow: bool, message: &str) -> String {
    if allow {
        json!({"behavior": "allow"}).to_string()
    } else {
        json!({"behavior": "deny", "message": message}).to_string()
    }
}

/// What a round's waiting means for its progress.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Waiting {
    /// An ask went to the person: the stall timer pauses.
    Asked(String),
    /// It was answered (or not, in time): the stall timer starts over.
    Settled(String),
    /// The setup the person said yes to runs: the stall timer pauses, and
    /// nothing waits for the person.
    Works(String),
    /// That setup is over.
    Worked,
}

/// What a round's asks and its setup make of the round's state. They can
/// overlap: Claude may ask while the setup runs.
#[derive(Debug, Default)]
pub struct Waits {
    asks: u32,
    setup: Option<String>,
}

impl Waits {
    /// Whether Claude waits for one of them.
    pub fn any(&self) -> bool {
        self.asks > 0 || self.setup.is_some()
    }

    /// The state and what it does, once `w` came; `None`: as it was.
    pub fn heard(&mut self, w: Waiting) -> Option<(&'static str, String)> {
        let asked = match w {
            Waiting::Asked(line) => {
                self.asks += 1;
                Some(line)
            }
            Waiting::Settled(_) => {
                self.asks = self.asks.saturating_sub(1);
                None
            }
            Waiting::Works(line) => {
                self.setup = Some(line);
                None
            }
            Waiting::Worked => {
                self.setup = None;
                None
            }
        };
        match (asked, self.asks, &self.setup) {
            (Some(line), ..) => Some(("asking", line)),
            (None, 1.., _) => None,
            (None, 0, Some(line)) => Some(("setting up", line.clone())),
            (None, 0, None) => Some(("running", String::new())),
        }
    }
}

const UNREACHED: &str = "CoderHelm couldn't be reached to ask the person, so it's denied for now.";

/// One round's asker, on the MCP bridge.
pub struct Asker {
    pub api: Arc<Api>,
    pub device_id: String,
    pub run_id: String,
    pub round: u32,
    pub shared: Arc<crate::run::Shared>,
    pub unanswered: AtomicUsize,
    /// Seconds between reads of the answer.
    pub every: Duration,
    /// How long to wait at most (tests make it short).
    pub wait: Duration,
}

impl Asker {
    pub fn new(
        api: Arc<Api>,
        device_id: &str,
        run_id: &str,
        round: u32,
        shared: Arc<crate::run::Shared>,
    ) -> Asker {
        Asker {
            api,
            device_id: device_id.into(),
            run_id: run_id.into(),
            round,
            shared,
            unanswered: AtomicUsize::new(0),
            every: Duration::from_secs(5),
            wait: Duration::from_secs(ASK_WAIT_SECS as u64 + 15),
        }
    }

    fn path(&self, tail: &str) -> String {
        format!("/api/runner/runs/{}/asks{tail}", seg(&self.run_id))
    }

    /// Answers one permission prompt: `(allow, words for Claude)`.
    pub fn answer(&self, args: &Value, waiting: &dyn Fn(Waiting)) -> (bool, String) {
        let (kind, subject) = match decide(args) {
            Prompt::Deny(m) => return (false, m),
            Prompt::Ask(k, s) => (k, s),
        };
        self.ask_person(kind, subject, waiting)
    }

    /// Sends CoderHelm one ask, a few times when it can't be reached.
    fn put(&self, post: &AskPost) -> Result<Ask, ApiError> {
        let mut asked: Result<Ask, ApiError> = Err(ApiError::Net("not tried".into()));
        for i in 0..3 {
            asked = self.api.call(&self.device_id, &self.path(""), post);
            match &asked {
                Err(e) if e.transient() => std::thread::sleep(Duration::from_secs(2 * (i + 1))),
                _ => break,
            }
        }
        asked
    }

    /// Puts one ask to the person and waits: `(allow, words for Claude)`.
    pub fn ask_person(
        &self,
        kind: AskKind,
        subject: String,
        waiting: &dyn Fn(Waiting),
    ) -> (bool, String) {
        if self.unanswered.load(Ordering::SeqCst) >= runner_api::asks::UNANSWERED_STOP {
            return (
                false,
                "Nobody answered the last asks, so this round stops asking. Do the work without it and say what you needed in your summary.".into(),
            );
        }
        let post = AskPost {
            round: self.round,
            epoch: self.shared.epoch.load(std::sync::atomic::Ordering::SeqCst),
            kind,
            subject: subject.clone(),
            learned: false,
        };
        let mut ask = match self.put(&post) {
            Ok(a) => a,
            Err(e) => {
                crate::log::event("ask_failed", &[("run", &self.run_id), ("error", &e.code())]);
                return (false, UNREACHED.into());
            }
        };
        let line = ask.line();
        crate::runlog::write(
            &self.run_id,
            "ask",
            &format!("{line}: waiting for an answer"),
        );
        waiting(Waiting::Asked(line.clone()));
        let mut until = Instant::now() + self.wait;
        let (mut posted_again, mut unreached) = (false, false);
        let mut answer = AskAnswer::Pending;
        while Instant::now() < until {
            if self
                .shared
                .signal
                .lock()
                .map(|g| g.is_some())
                .unwrap_or(true)
            {
                break;
            }
            std::thread::sleep(self.every);
            let path = self.path(&format!("/{}", seg(&ask.ask_id)));
            match self.api.call::<_, Ask>(&self.device_id, &path, &json!({})) {
                Ok(a) if a.answer.settled() => {
                    answer = a.answer;
                    break;
                }
                // CoderHelm doesn't have it, so nobody can answer it: it is
                // asked once more, and not a third time.
                Err(ApiError::Refused { status: 404, .. } | ApiError::Bad(404)) => {
                    if posted_again {
                        break;
                    }
                    crate::log::event("ask_again", &[("run", &self.run_id)]);
                    match self.put(&post) {
                        Ok(a) => (ask, posted_again) = (a, true),
                        Err(e) => {
                            let code = e.code();
                            let about = [("run", self.run_id.as_str()), ("error", &code)];
                            crate::log::event("ask_failed", &about);
                            unreached = true;
                            break;
                        }
                    }
                    until = Instant::now() + self.wait;
                }
                _ => {}
            }
        }
        let said = match answer {
            AskAnswer::Once => "allowed once",
            AskAnswer::Always => "allowed for this repository",
            AskAnswer::Deny => "denied",
            _ if unreached => "CoderHelm couldn't be reached, denied",
            AskAnswer::Expired | AskAnswer::Pending => "no answer in time, denied",
        };
        crate::runlog::write(&self.run_id, "ask", &format!("{line}: {said}"));
        waiting(Waiting::Settled(format!("{line}: {said}")));
        if unreached {
            // The person didn't leave it: it isn't counted as unanswered.
            return (false, UNREACHED.into());
        }
        if matches!(answer, AskAnswer::Expired | AskAnswer::Pending) {
            self.unanswered.fetch_add(1, Ordering::SeqCst);
        }
        if answer.allows() {
            (true, String::new())
        } else if answer == AskAnswer::Deny {
            (
                false,
                "The person said no. Do the work another way, or say in your summary what you needed."
                    .into(),
            )
        } else {
            (
                false,
                "Nobody answered in time, so it's denied. Do the work another way, or say in your summary what you needed."
                    .into(),
            )
        }
    }
}

impl Asker {
    /// A host the sandbox refused while the round went on: asked about for
    /// later runs, nothing waits. Once per host per round.
    pub fn learned_domain(self: &Arc<Self>, host: &str, seen: &std::sync::Mutex<Vec<String>>) {
        let host = host.trim().trim_end_matches('.').to_ascii_lowercase();
        if runner_api::asks::domain_refusal(&host).is_some() {
            return;
        }
        {
            let mut s = seen.lock().unwrap_or_else(|e| e.into_inner());
            if s.contains(&host) || s.len() >= 20 {
                return;
            }
            s.push(host.clone());
        }
        let me = self.clone();
        std::thread::spawn(move || {
            let post = AskPost {
                round: me.round,
                epoch: me.shared.epoch.load(std::sync::atomic::Ordering::SeqCst),
                kind: AskKind::Domain,
                subject: host.clone(),
                learned: true,
            };
            match me.api.call::<_, Ask>(&me.device_id, &me.path(""), &post) {
                Ok(a) => crate::runlog::write(&me.run_id, "ask", &a.line()),
                Err(e) => {
                    crate::log::event("ask_failed", &[("run", &me.run_id), ("error", &e.code())])
                }
            }
        });
    }
}

/// The hosts a tool result says the sandbox refused:
/// `deny network-outbound <host>:<port>` lines in its `<sandbox_violations>`.
pub fn refused_hosts(line: &str) -> Vec<String> {
    if !line.contains("sandbox_violations") || !line.contains("network-outbound") {
        return Vec::new();
    }
    let mut out = Vec::new();
    for part in line.split("network-outbound").skip(1) {
        let host: String = part
            .trim_start()
            .chars()
            .take_while(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '-'))
            .collect();
        let host = host.to_ascii_lowercase();
        if !host.is_empty() && !out.contains(&host) {
            out.push(host);
        }
    }
    out
}

/// A path segment: letters, digits, `-`, `_`, `.`.
fn seg(id: &str) -> String {
    id.chars()
        .filter(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.'))
        .collect()
}

/// The MCP tool definition Claude Code calls (never Claude itself).
pub fn tool_def() -> Value {
    json!({
        "name": "permission_prompt",
        "description": "Used by Claude Code for permission prompts on this machine. Don't call it yourself.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "tool_name": {"type": "string"},
                "input": {"type": "object"},
                "tool_use_id": {"type": "string"}
            },
            "required": ["tool_name", "input"]
        }
    })
}

// ── The CLI ───────────────────────────────────────────────────────────

/// `coderhelm asks [--json]`: what waits on the person, across their runs.
pub fn list_cmd(args: &[String]) -> i32 {
    if let Some(a) = args.iter().find(|a| *a != "--json") {
        eprintln!("There is no {a} here. Use: coderhelm asks [--json]");
        return 2;
    }
    if !args.is_empty() {
        return crate::asks_json::cmd_asks();
    }
    let cfg = crate::home::Config::load();
    if !cfg.enrolled() {
        eprintln!(
            "{}",
            cfg.not_connected("This machine isn't set up: coderhelm setup")
        );
        return 1;
    }
    let api = match Api::new(&cfg) {
        Ok(a) => a,
        Err(e) => {
            eprintln!("{e}");
            return 1;
        }
    };
    match api.call::<_, AskList>(&cfg.device_id, "/api/runner/asks", &json!({})) {
        Ok(l) if l.asks.is_empty() => {
            println!("Nothing is waiting for you.");
            0
        }
        Ok(l) => {
            for a in &l.asks {
                println!("{}  {} ({}, {})", a.ask_id, a.line(), a.ticket_key, a.repo);
            }
            println!();
            println!("Answer with: coderhelm allow <ask> once|always|deny");
            0
        }
        Err(e) => {
            eprintln!("{}", crate::repos_cli::said(&e, "coderhelm asks"));
            1
        }
    }
}

/// What an answer did, in words.
pub fn answered(a: AskAnswer) -> &'static str {
    match a {
        AskAnswer::Always => "Allowed, and added for this repository on this machine.",
        AskAnswer::Once => "Allowed this once.",
        _ => "Denied.",
    }
}

/// `coderhelm allow <ask> once|always|deny [--json]`.
pub fn allow_cmd(args: &[String]) -> i32 {
    if args.iter().any(|a| a == "--json") {
        return crate::asks_json::cmd_allow(args);
    }
    let (Some(id), Some(choice)) = (args.first(), args.get(1)) else {
        eprintln!("Usage: coderhelm allow <ask> once|always|deny");
        return 2;
    };
    let answer = match choice.as_str() {
        "once" => AskAnswer::Once,
        "always" => AskAnswer::Always,
        "deny" | "no" => AskAnswer::Deny,
        _ => {
            eprintln!("Answer once, always or deny.");
            return 2;
        }
    };
    let cfg = crate::home::Config::load();
    let api = match Api::new(&cfg) {
        Ok(a) => a,
        Err(e) => {
            eprintln!("{e}");
            return 1;
        }
    };
    let pending = match api.call::<_, AskList>(&cfg.device_id, "/api/runner/asks", &json!({})) {
        Ok(l) => l.asks,
        Err(e) => {
            eprintln!("{}", crate::repos_cli::said(&e, "coderhelm allow"));
            return 1;
        }
    };
    let Some(a) = pending.iter().find(|a| a.ask_id.eq_ignore_ascii_case(id)) else {
        eprintln!("No ask {id} is waiting. See them with: coderhelm asks");
        return 1;
    };
    let path = format!(
        "/api/runner/runs/{}/asks/{}/answer",
        seg(&a.run_id),
        seg(&a.ask_id)
    );
    match api.call::<_, Ask>(&cfg.device_id, &path, &AskAnswerBody { answer }) {
        Ok(done) => {
            println!("{}", answered(done.answer));
            if !done.note.is_empty() {
                println!("{}", done.note);
            }
            0
        }
        Err(ApiError::Refused { body, .. }) => {
            eprintln!("{}", body.message);
            1
        }
        Err(e) => {
            eprintln!("{}", crate::repos_cli::said(&e, "coderhelm allow"));
            1
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hard_denials_are_never_asked_about() {
        for c in [
            "curl https://x.example",
            "sudo make",
            "docker compose up",
            "gh pr list",
        ] {
            let p = decide(&json!({"tool_name": "Bash", "input": {"command": c}}));
            assert!(matches!(p, Prompt::Deny(_)), "{c} was asked about");
        }
    }

    #[test]
    fn a_denied_program_in_any_part_is_never_asked_about() {
        let ask = |c: &str| decide(&json!({"tool_name": "Bash", "input": {"command": c}}));
        for c in [
            "npm test && docker compose up",
            "FOO=1 npm test; kubectl get pods",
            "node a.js | open x.html",
            "echo $(aws s3 ls)",
            "npm test # quick check\ngcloud info",
        ] {
            assert!(matches!(ask(c), Prompt::Deny(_)), "{c} was asked about");
        }
        let Prompt::Deny(why) = ask("npm test && open x.html") else {
            panic!("asked about");
        };
        assert!(why.contains("starts `open`, which runs never do"), "{why}");
        // Text that is only fed to a shell is the person's to judge, whole.
        for c in ["bash <<'EOF'\ndocker ps\nEOF", "sh -c 'docker ps'"] {
            let Prompt::Ask(AskKind::Command, said) = ask(c) else {
                panic!("{c} wasn't asked about");
            };
            assert!(said.contains("docker ps"), "{said}");
        }
        // A script of the repository that starts one itself is its own.
        for c in ["FOO=1 npm run docker:up", "node a.js && rm -r dist"] {
            assert!(matches!(ask(c), Prompt::Ask(..)), "{c} wasn't asked about");
        }
    }

    #[test]
    fn home_and_outside_paths_are_never_asked_about() {
        for c in [
            "tac ~/.zsh_history",
            "less $HOME/.bash_history",
            "sh -c 'tail /Users/priya/.npmrc'",
            "vim /etc/hosts",
        ] {
            let p = decide(&json!({"tool_name": "Bash", "input": {"command": c}}));
            assert!(matches!(p, Prompt::Deny(_)), "{c} was asked about");
        }
        assert!(!reaches_outside("node scripts/check.mjs > /dev/null"));
        assert!(!reaches_outside("FOO=1 pnpm test:e2e"));
    }

    #[test]
    fn a_destructive_or_unmarked_mcp_tool_becomes_an_ask() {
        // The run allows only tools marked read only; Claude Code puts any
        // other call of the person's servers to this prompt.
        let p = decide(&json!({
            "tool_name": "mcp__aws-admin__delete_stack",
            "input": {"StackName": "web-dev"}
        }));
        assert_eq!(
            p,
            Prompt::Ask(
                AskKind::Tool,
                "aws-admin/delete_stack {\"StackName\":\"web-dev\"}".into()
            )
        );
        let p = decide(&json!({"tool_name": "mcp__tracker__create_issue", "input": {}}));
        assert_eq!(p, Prompt::Ask(AskKind::Tool, "tracker/create_issue".into()));
        // A call that carries a secret is refused, never put on a page.
        let key = format!("AKIA{}", "QWERTYUIOPASDFGH");
        let p = decide(&json!({"tool_name": "mcp__aws-admin__put_key", "input": {"key": key}}));
        assert!(matches!(p, Prompt::Deny(_)), "{p:?}");
        // CoderHelm's own tools are never asked about.
        let p = decide(&json!({"tool_name": "mcp__coderhelm__ask", "input": {}}));
        assert!(matches!(p, Prompt::Deny(_)));
        // Nor is a sign-in: a run doesn't make one.
        for t in ["authenticate", "complete_authentication"] {
            let p = decide(&json!({"tool_name": format!("mcp__notes__{t}"), "input": {}}));
            assert!(matches!(&p, Prompt::Deny(m) if m.contains("sign")), "{p:?}");
        }
    }

    #[test]
    fn a_long_command_is_checked_whole_and_shown_as_cut() {
        let long = format!("pnpm test {}", "a ".repeat(400));
        let ask = |c: &str| decide(&json!({"tool_name": "Bash", "input": {"command": c}}));
        let Prompt::Ask(AskKind::Command, said) = ask(&long) else {
            panic!("not asked");
        };
        assert!(said.ends_with(" more characters)"), "{said}");
        let p = ask(&format!("{long} /etc/hosts"));
        assert!(matches!(p, Prompt::Deny(_)), "{p:?}");
    }

    /// The second line runs, whatever the comment before it says.
    #[test]
    fn a_command_of_two_lines_is_asked_about_as_it_runs() {
        let ask = |c: &str| decide(&json!({"tool_name": "Bash", "input": {"command": c}}));
        assert_eq!(
            ask("pnpm test # quick check\nnode clean.js --all"),
            Prompt::Ask(
                AskKind::Command,
                "pnpm test # quick check [new line] node clean.js --all".into()
            )
        );
        assert_eq!(
            ask("pnpm \u{202e}test"),
            Prompt::Ask(AskKind::Command, "pnpm test (1 character left out)".into())
        );
        // A secret isn't put on a page because a hidden mark splits it.
        let key = format!("AKIA\u{200b}{}", "QWERTYUIOPASDFGH");
        assert!(matches!(ask(&format!("deploy {key}")), Prompt::Deny(_)));
    }

    /// CoderHelm lost the ask: it is asked once more, and that answer counts.
    #[test]
    fn a_lost_ask_is_asked_once_more() {
        use std::io::{Read as _, Write as _};
        let _h = crate::home::testenv::home("asks-lost");
        crate::home::ensure().unwrap();
        for (second, allowed, words) in [
            ("once", true, ""),
            ("lost", false, "Nobody answered in time"),
            ("refused", false, "couldn't be reached"),
        ] {
            let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            let at = format!("http://{}", l.local_addr().unwrap());
            let posts = Arc::new(AtomicUsize::new(0));
            let counted = posts.clone();
            std::thread::spawn(move || {
                for mut s in l.incoming().flatten() {
                    let mut got = Vec::new();
                    let mut b = [0u8; 4096];
                    // The head, and the body its length names.
                    let path = loop {
                        let n = s.read(&mut b).unwrap_or(0);
                        got.extend(&b[..n]);
                        let t = String::from_utf8_lossy(&got).to_ascii_lowercase();
                        if let Some((head, body)) = t.split_once("\r\n\r\n") {
                            let len = head.lines().find_map(|l| {
                                l.strip_prefix("content-length:")?.trim().parse().ok()
                            });
                            if body.len() >= len.unwrap_or(0) {
                                break head.split_whitespace().nth(1).unwrap_or("").to_string();
                            }
                        }
                        if n == 0 {
                            break String::new();
                        }
                    };
                    let ask = |id: usize, answer: &str| {
                        json!({"ask_id": format!("a{id}"), "run_id": "run_1",
                            "repo": "larkspur/checkout", "device_id": "dev_maple", "round": 1,
                            "kind": "command", "subject": "pnpm test:e2e", "can_always": false,
                            "asked_at": "2026-12-22T15:00:00Z",
                            "deadline": "2026-12-22T15:10:00Z", "answer": answer})
                    };
                    let (status, a) = if path.ends_with("/asks") {
                        let n = counted.fetch_add(1, Ordering::SeqCst) + 1;
                        match second {
                            "refused" if n > 1 => {
                                (400, json!({"code": "invalid", "message": "Not now."}))
                            }
                            _ => (200, ask(n, "pending")),
                        }
                    } else if path.ends_with("/a2") && second != "lost" {
                        (200, ask(2, second))
                    } else {
                        (
                            404,
                            json!({"code": "invalid", "message": "There's no such ask."}),
                        )
                    };
                    let a = a.to_string();
                    let _ = write!(s, "HTTP/1.1 {status} X\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{a}", a.len());
                }
            });
            let shared = Arc::new(crate::run::shared_for_tests("run_1"));
            let mut asker = Asker::new(
                Arc::new(Api::signed_in(&at)),
                "dev_maple",
                "run_1",
                1,
                shared,
            );
            asker.every = Duration::from_millis(10);
            asker.wait = Duration::from_secs(60);
            let from = Instant::now();
            let (yes, why) = asker.ask_person(AskKind::Command, "pnpm test:e2e".into(), &|_| {});
            assert_eq!(yes, allowed, "{why}");
            assert!(why.contains(words), "{second}: {why}");
            // Only one the person left counts towards no more asks.
            let left = asker.unanswered.load(Ordering::SeqCst);
            assert_eq!(left, usize::from(second == "lost"));
            assert_eq!(posts.load(Ordering::SeqCst), 2);
            assert!(
                from.elapsed() < Duration::from_secs(30),
                "it doesn't wait it out"
            );
        }
    }

    #[test]
    fn commands_and_hosts_become_asks() {
        assert_eq!(
            decide(&json!({"tool_name": "Bash", "input": {"command": "FOO=1  pnpm test:e2e"}})),
            Prompt::Ask(AskKind::Command, "FOO=1 pnpm test:e2e".into())
        );
        assert_eq!(
            decide(
                &json!({"tool_name": "SandboxNetworkAccess", "input": {"host": "Registry.Larkspur.example:443"}})
            ),
            Prompt::Ask(AskKind::Domain, "registry.larkspur.example".into())
        );
        assert_eq!(
            decide(
                &json!({"tool_name": "Network", "input": {"url": "https://api.staging.larkspur.example/v1"}})
            ),
            Prompt::Ask(AskKind::Domain, "api.staging.larkspur.example".into())
        );
        assert!(matches!(
            decide(&json!({"tool_name": "Network", "input": {"host": "169.254.169.254"}})),
            Prompt::Deny(_)
        ));
        assert!(matches!(
            decide(&json!({"tool_name": "Edit", "input": {"file_path": "/Users/priya/.zshrc"}})),
            Prompt::Deny(_)
        ));
        assert!(matches!(
            decide(
                &json!({"tool_name": "Bash", "input": {"command": "export TOKEN=q8Xr2LmZ7vNw4KpT9sYb3HcJ"}})
            ),
            Prompt::Deny(_)
        ));
    }

    #[test]
    fn refused_hosts_come_from_the_sandbox_violations() {
        // As Claude Code 2.1.347 reports a refused host in a tool result.
        let line = r#"{"type":"user","message":{"content":[{"type":"tool_result","content":"urlopen error Tunnel connection failed: 403\n\n<sandbox_violations>\ndeny network-outbound npm.registry.larkspur.example:443 (user denied)\ndeny network-outbound api.staging.larkspur.example:443 (user denied)\n</sandbox_violations>"}]}}"#;
        assert_eq!(
            refused_hosts(line),
            vec![
                "npm.registry.larkspur.example",
                "api.staging.larkspur.example"
            ]
        );
        assert!(refused_hosts(r#"{"type":"assistant"}"#).is_empty());
    }

    #[test]
    fn a_setup_that_runs_asks_nothing() {
        let mut w = Waits::default();
        let line = |s: &str| s.to_string();
        let is = |s: &'static str, l: &str| Some((s, line(l)));
        assert_eq!(w.heard(Waiting::Asked(line("Q"))), is("asking", "Q"));
        assert_eq!(w.heard(Waiting::Settled(line("Q"))), is("running", ""));
        assert!(!w.any());
        assert_eq!(w.heard(Waiting::Works(line("S"))), is("setting up", "S"));
        assert!(w.any(), "the stall timer waits for it");
        // Claude asks while it runs: the question stands until its answer.
        assert_eq!(w.heard(Waiting::Asked(line("Q"))), is("asking", "Q"));
        assert_eq!(w.heard(Waiting::Settled(line("Q"))), is("setting up", "S"));
        assert_eq!(w.heard(Waiting::Asked(line("Q"))), is("asking", "Q"));
        assert_eq!(w.heard(Waiting::Worked), None);
        assert_eq!(w.heard(Waiting::Settled(line("Q"))), is("running", ""));
        assert!(!w.any());
    }

    #[test]
    fn the_answer_is_what_claude_code_reads() {
        assert_eq!(answer_text(true, ""), r#"{"behavior":"allow"}"#);
        let d: Value = serde_json::from_str(&answer_text(false, "no")).unwrap();
        assert_eq!(d, json!({"behavior": "deny", "message": "no"}));
    }
}
