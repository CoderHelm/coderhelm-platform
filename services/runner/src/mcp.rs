//! CoderHelm's MCP server for one run, as Claude sees it: a stdio child
//! (`coderhelm mcp --run <id> --nonce <n>`) that only pipes JSON-RPC lines
//! to the daemon over a Unix socket at `~/.coderhelm/run/<id>/mcp.sock`.
//!
//! The socket is 0600 in a 0700 folder; the daemon checks the peer's uid
//! and a one-time nonce (the first line) before it reads anything else.
//! The daemon holds the run token in memory and makes the HTTPS calls
//! itself (`POST {server}/mcp`), so the token is never in Claude's
//! environment, a file Claude can read, or the sandbox. It answers only
//! the run's tools (`runner_api::run::RUN_TOOLS`), and scrubs the free text
//! of `report_step` and `ask` with the secret scan before relaying.

use std::io::{BufRead, BufReader, Write};
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use runner_api::progress::{StepStatus, Summary};
use runner_api::run::{NOTE_MAX, QUESTIONS_MAX, QUESTION_MAX, RUN_TOOLS};
use serde_json::{json, Value};

use crate::home;

pub fn socket_path(run_id: &str) -> PathBuf {
    home::run_dir().join(run_id).join("mcp.sock")
}

/// What a tool call becomes on the run's progress.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Seen {
    Step(Summary),
    Asked(u32),
    /// One of the round's own tools answered (`ci_reproduce`,
    /// `run_check`): its name, the first line of its answer, and whether
    /// it was an error. For the run's log on this machine only.
    Tool(String, String, bool),
    /// A permission ask went to the person, or was settled
    /// (`crate::asks`).
    Waiting(crate::asks::Waiting),
    /// `run_setup` settled (`crate::again`).
    Setup(runner_api::project::SetupRun),
}

/// Applies the run's rules to one JSON-RPC message from Claude: the answer
/// to send back now (refusals, notifications), or the message to relay.
pub enum Decision {
    /// Answer Claude with this (or nothing, for a notification).
    Answer(Option<Value>),
    /// Relay this (possibly scrubbed) message to the server; `seen` is what
    /// it means for progress.
    Relay(Value, Option<Seen>),
    /// `my_db_query`: answered here, by the runner, from the person's own
    /// dev database. Never relayed.
    MyDb(Value),
    /// One of the runner's own tools (`crate::repro::LOCAL_TOOLS`): the
    /// runner answers it itself, never the server.
    Local(Value),
    /// One of the runner's services tools: the daemon answers it itself,
    /// never the server, and never Claude's sandbox.
    Services(Value),
    /// Claude Code's permission prompt (`profile::PROMPT_TOOL`): the
    /// runner asks the person (`crate::asks`), never relayed as is.
    Approve(Value),
    /// `run_setup` (`crate::again`): the runner asks the person and
    /// answers it itself.
    Again(Value),
}

fn rpc_error(id: &Value, code: i64, msg: &str) -> Value {
    json!({"jsonrpc": "2.0", "id": id, "error": {"code": code, "message": msg}})
}

fn scrub(s: &str, max: usize) -> String {
    let one: String = s.split_whitespace().collect::<Vec<_>>().join(" ");
    let cut: String = one.chars().take(max).collect();
    runner_api::scan::scrub(&cut)
}

pub fn decide(msg: &Value) -> Decision {
    let id = msg.get("id").cloned().unwrap_or(Value::Null);
    let method = msg["method"].as_str().unwrap_or("");
    if msg.get("id").is_none() {
        // A notification (initialized, cancelled): nothing to answer.
        return Decision::Answer(None);
    }
    match method {
        "initialize" | "tools/list" | "ping" => Decision::Relay(msg.clone(), None),
        "tools/call" => {
            let name = msg["params"]["name"].as_str().unwrap_or("");
            if crate::services::is_tool(name) {
                return Decision::Services(msg.clone());
            }
            if name == "permission_prompt" {
                return Decision::Approve(msg.clone());
            }
            if name == crate::again::TOOL {
                return Decision::Again(msg.clone());
            }
            if name == runner_api::data::MY_DB_QUERY {
                return Decision::MyDb(msg.clone());
            }
            if crate::repro::LOCAL_TOOLS.contains(&name) {
                return Decision::Local(msg.clone());
            }
            // The team's data tools are on the run token only when the
            // team turned them on; the server checks the token's claims.
            if !RUN_TOOLS.contains(&name) && !runner_api::data::opt_in_tool(name) {
                return Decision::Answer(Some(rpc_error(
                    &id,
                    -32601,
                    "That tool isn't available to this run.",
                )));
            }
            let mut m = msg.clone();
            let args = &mut m["params"]["arguments"];
            let seen = match name {
                "report_step" => {
                    let note = scrub(args["note"].as_str().unwrap_or(""), NOTE_MAX);
                    args["note"] = json!(note);
                    let status = match args["status"].as_str().unwrap_or("") {
                        "started" => Some(StepStatus::Started),
                        "done" => Some(StepStatus::Done),
                        "blocked" => Some(StepStatus::Blocked),
                        "skipped" => Some(StepStatus::Skipped),
                        _ => None,
                    };
                    let task = args["task_id"].as_str().unwrap_or("").to_string();
                    status.filter(|_| !task.is_empty()).map(|status| {
                        Seen::Step(Summary::PlanTask {
                            task_id: task,
                            status,
                            note,
                        })
                    })
                }
                "ask" => {
                    let qs: Vec<Value> = args["questions"]
                        .as_array()
                        .cloned()
                        .unwrap_or_default()
                        .into_iter()
                        .take(QUESTIONS_MAX)
                        .map(|q| match q {
                            Value::String(s) => json!(scrub(&s, QUESTION_MAX)),
                            Value::Object(mut o) => {
                                for k in ["question", "text", "default", "why"] {
                                    if let Some(Value::String(s)) = o.get(k).cloned() {
                                        o.insert(k.into(), json!(scrub(&s, QUESTION_MAX)));
                                    }
                                }
                                Value::Object(o)
                            }
                            other => other,
                        })
                        .collect();
                    let n = qs.len() as u32;
                    args["questions"] = json!(qs);
                    Some(Seen::Asked(n))
                }
                // The brain tools' free text: the same secret scan, capped
                // (`runner_api::brain`).
                "deviate" | "propose_memory" | "ask_coderhelm" => {
                    for (k, max) in [
                        ("reason", runner_api::brain::DEVIATE_WHY_MAX),
                        ("change", runner_api::brain::DEVIATE_WHY_MAX),
                        ("text", runner_api::brain::PROPOSAL_MAX),
                        ("question", runner_api::brain::ASK_QUESTION_MAX),
                    ] {
                        if let Some(v) = args[k].as_str().map(str::to_string) {
                            args[k] = json!(scrub(&v, max));
                        }
                    }
                    None
                }
                _ => None,
            };
            Decision::Relay(m, seen)
        }
        _ => Decision::Answer(Some(rpc_error(&id, -32601, "Method not found"))),
    }
}

/// Keeps only the run's tools in a `tools/list` answer.
pub fn filter_tools(mut answer: Value) -> Value {
    if let Some(tools) = answer["result"]["tools"].as_array_mut() {
        tools.retain(|t| {
            t["name"]
                .as_str()
                .is_some_and(|n| RUN_TOOLS.contains(&n) || runner_api::data::opt_in_tool(n))
        });
    }
    answer
}

/// A plan round's tools: the ones that say they only read. Claude Code
/// refuses every other one while it plans, so none of them is offered.
pub fn plan_tools(mut answer: Value) -> Value {
    if let Some(tools) = answer["result"]["tools"].as_array_mut() {
        tools.retain(|t| t["annotations"]["readOnlyHint"] == true);
    }
    answer
}

/// Adds `my_db_query` to a `tools/list` answer, when this round has the
/// person's own dev database.
pub fn with_my_db(mut answer: Value, on: bool) -> Value {
    if on {
        if let Some(tools) = answer["result"]["tools"].as_array_mut() {
            tools.push(crate::mydb::MyDb::listing());
        }
    }
    answer
}

/// The daemon side: what one connection needs.
pub struct Bridge {
    pub nonce: String,
    /// The current run token (renewed by heartbeats).
    pub token: Arc<Mutex<String>>,
    pub api: Arc<crate::api::Api>,
    /// Where tool calls report what they mean for progress.
    pub seen: std::sync::mpsc::Sender<Seen>,
    /// The person's own dev database, when the team and the person allow
    /// it for this round.
    pub my_db: Option<Arc<crate::mydb::MyDb>>,
    /// The round's own tools (`ci_reproduce`, `run_check`), when it has
    /// any.
    pub local: Option<Arc<Mutex<crate::repro::Session>>>,
    /// The round's local services, when the team and the person allow
    /// them for this repository on this machine.
    pub services: Option<Arc<Mutex<crate::services::Round>>>,
    /// Who answers Claude Code's permission prompts: the round's asker,
    /// when asks are on. Without one, every prompt is denied.
    pub asker: Option<Arc<crate::asks::Asker>>,
    /// The setup command on the round's own commit, when that differs from
    /// what setup ran with.
    pub again: Option<Arc<crate::again::Again>>,
    /// A plan round: only tools that read ([`plan_tools`]).
    pub plan: bool,
}

/// The answer to `run_setup`.
pub fn again_answer(msg: &Value, b: &Bridge) -> Value {
    let id = msg.get("id").cloned().unwrap_or(Value::Null);
    let Some(again) = &b.again else {
        return rpc_error(&id, -32601, "That tool isn't available to this run.");
    };
    let seen = b.seen.clone();
    let (text, is_error, run) = again.call(b.asker.as_ref(), &move |w| {
        let _ = seen.send(Seen::Waiting(w));
    });
    if let Some(r) = run {
        let _ = b.seen.send(Seen::Setup(r));
    }
    json!({"jsonrpc": "2.0", "id": id, "result": {"content": [{"type": "text", "text": text}], "isError": is_error}})
}

/// The server's tool list with `run_setup` added, when the round has it.
fn with_again(mut answer: Value, again: Option<&Arc<crate::again::Again>>) -> Value {
    if let (Some(a), Some(tools)) = (again, answer["result"]["tools"].as_array_mut()) {
        tools.push(crate::again::tool_def(&a.command));
    }
    answer
}

/// The answer to a permission prompt: the person's, through the asker, or
/// a denial when the round has none.
pub fn approve_answer(msg: &Value, b: &Bridge) -> Value {
    let id = msg.get("id").cloned().unwrap_or(Value::Null);
    let args = &msg["params"]["arguments"];
    let (allow, words) = match &b.asker {
        Some(a) => {
            let seen = b.seen.clone();
            a.answer(args, &move |w| {
                let _ = seen.send(Seen::Waiting(w));
            })
        }
        None => (false, "Nobody can answer on this run.".to_string()),
    };
    json!({"jsonrpc": "2.0", "id": id, "result": {"content": [
        {"type": "text", "text": crate::asks::answer_text(allow, &words)}
    ]}})
}

/// Adds the permission prompt tool to a `tools/list` answer when the round
/// asks.
pub fn with_prompt_tool(mut answer: Value, on: bool) -> Value {
    if on {
        if let Some(tools) = answer["result"]["tools"].as_array_mut() {
            tools.push(crate::asks::tool_def());
        }
    }
    answer
}

/// The answer to a services tool. Without services for the round, the
/// tool doesn't exist.
pub fn services_answer(
    msg: &Value,
    services: Option<&Arc<Mutex<crate::services::Round>>>,
) -> Value {
    let id = msg.get("id").cloned().unwrap_or(Value::Null);
    let Some(svc) = services else {
        return rpc_error(&id, -32601, "That tool isn't available to this run.");
    };
    let name = msg["params"]["name"].as_str().unwrap_or("");
    let args = &msg["params"]["arguments"];
    let (text, is_error) = svc
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .call(name, args);
    json!({"jsonrpc": "2.0", "id": id, "result": {"content": [{"type": "text", "text": text}], "isError": is_error}})
}

/// The server's tool list with the services tools added, when the round
/// has services.
pub fn with_services_tools(mut answer: Value, services: bool) -> Value {
    if services {
        if let Some(tools) = answer["result"]["tools"].as_array_mut() {
            tools.extend(crate::services::tool_list());
        }
    }
    answer
}

/// The answer to one of the runner's own tools.
pub fn local_answer(msg: &Value, local: Option<&Arc<Mutex<crate::repro::Session>>>) -> Value {
    let id = msg.get("id").cloned().unwrap_or(Value::Null);
    let Some(session) = local else {
        return rpc_error(&id, -32601, "That tool isn't available to this run.");
    };
    let name = msg["params"]["name"].as_str().unwrap_or("");
    let args = &msg["params"]["arguments"];
    let mut s = session.lock().unwrap_or_else(|e| e.into_inner());
    let (text, is_error) = match name {
        "ci_reproduce" if s.has_tools().0 => s.ci_reproduce(args),
        "run_check" if s.has_tools().1 => s.run_check(args),
        _ => return rpc_error(&id, -32601, "That tool isn't available to this run."),
    };
    json!({"jsonrpc": "2.0", "id": id, "result": {"content": [{"type": "text", "text": text}], "isError": is_error}})
}

/// The server's tool list with the round's own tools added.
pub fn with_local_tools(
    mut answer: Value,
    local: Option<&Arc<Mutex<crate::repro::Session>>>,
) -> Value {
    if let Some(session) = local {
        let (brief, commands) = session
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .has_tools();
        if let Some(tools) = answer["result"]["tools"].as_array_mut() {
            tools.extend(crate::repro::tool_list(brief, commands));
        }
    }
    answer
}

/// The peer's uid of a Unix stream.
#[cfg(any(target_os = "macos", target_os = "freebsd", target_os = "openbsd"))]
pub fn peer_uid(s: &UnixStream) -> Option<u32> {
    use std::os::fd::AsRawFd;
    let mut uid: libc::uid_t = 0;
    let mut gid: libc::gid_t = 0;
    // SAFETY: getpeereid writes two integers through valid pointers.
    let r = unsafe { libc::getpeereid(s.as_raw_fd(), &mut uid, &mut gid) };
    (r == 0).then_some(uid)
}

/// The peer's uid of a Unix stream.
#[cfg(target_os = "linux")]
pub fn peer_uid(s: &UnixStream) -> Option<u32> {
    use std::os::fd::AsRawFd;
    let mut cred = libc::ucred {
        pid: 0,
        uid: 0,
        gid: 0,
    };
    let mut len = std::mem::size_of::<libc::ucred>() as libc::socklen_t;
    // SAFETY: SO_PEERCRED fills a ucred of the length we pass.
    let r = unsafe {
        libc::getsockopt(
            s.as_raw_fd(),
            libc::SOL_SOCKET,
            libc::SO_PEERCRED,
            &mut cred as *mut libc::ucred as *mut libc::c_void,
            &mut len,
        )
    };
    (r == 0).then_some(cred.uid)
}

/// Listens for the run's one MCP child. The nonce is good once: after the
/// first good connection the listener refuses others.
pub fn serve(path: &Path, bridge: Bridge) -> std::io::Result<std::thread::JoinHandle<()>> {
    if let Some(dir) = path.parent() {
        home::private_dir(dir)?;
    }
    home::remove(path);
    let listener = UnixListener::bind(path)?;
    use std::os::unix::fs::PermissionsExt;
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600))?;
    Ok(std::thread::spawn(move || {
        // SAFETY: getuid has no preconditions.
        let me = unsafe { libc::getuid() };
        for conn in listener.incoming() {
            let Ok(stream) = conn else { break };
            if peer_uid(&stream) != Some(me) {
                crate::log::event("mcp_refused", &[("why", "peer")]);
                continue;
            }
            let mut reader = BufReader::new(match stream.try_clone() {
                Ok(s) => s,
                Err(_) => continue,
            });
            let mut first = String::new();
            if reader.read_line(&mut first).is_err() || first.trim() != bridge.nonce {
                crate::log::event("mcp_refused", &[("why", "nonce")]);
                continue;
            }
            // The nonce is good once: after this connection, no other.
            handle(reader, stream, &bridge);
            break;
        }
    }))
}

fn handle(reader: BufReader<UnixStream>, mut out: UnixStream, b: &Bridge) {
    for line in reader.lines() {
        let Ok(line) = line else { break };
        if line.trim().is_empty() {
            continue;
        }
        let Ok(msg) = serde_json::from_str::<Value>(&line) else {
            let _ = writeln!(out, "{}", rpc_error(&Value::Null, -32700, "Parse error"));
            continue;
        };
        let answer = match decide(&msg) {
            Decision::Answer(a) => a,
            Decision::Services(m) => Some(services_answer(&m, b.services.as_ref())),
            Decision::Approve(m) => Some(approve_answer(&m, b)),
            Decision::Again(m) => Some(again_answer(&m, b)),
            Decision::MyDb(m) => {
                let id = m.get("id").cloned().unwrap_or(Value::Null);
                Some(match &b.my_db {
                    Some(db) => db.answer(&id, &m["params"]["arguments"]),
                    None => rpc_error(&id, -32601, "That tool isn't available to this run."),
                })
            }
            Decision::Local(m) => {
                let a = local_answer(&m, b.local.as_ref());
                let _ = b.seen.send(Seen::Tool(
                    m["params"]["name"].as_str().unwrap_or("").to_string(),
                    a["result"]["content"][0]["text"]
                        .as_str()
                        .or(a["error"]["message"].as_str())
                        .unwrap_or("")
                        .lines()
                        .take(3)
                        .collect::<Vec<_>>()
                        .join(" "),
                    a["result"]["isError"].as_bool().unwrap_or(true),
                ));
                // A reproduction's counts show on the run page as they
                // come, like the tests Claude runs.
                if let Some(t) = b
                    .local
                    .as_ref()
                    .and_then(|s| s.lock().unwrap_or_else(|e| e.into_inner()).last_tests())
                {
                    if m["params"]["name"] == "ci_reproduce" {
                        let _ = b.seen.send(Seen::Step(t));
                    }
                }
                Some(a)
            }
            Decision::Relay(m, seen) => {
                let token = b.token.lock().unwrap_or_else(|e| e.into_inner()).clone();
                let id = m.get("id").cloned().unwrap_or(Value::Null);
                match b.api.mcp(&token, &m) {
                    Ok(a) => {
                        if let Some(s) = seen {
                            if a.get("error").is_none() && a["result"]["isError"] != json!(true) {
                                let _ = b.seen.send(s);
                            }
                        }
                        if m["method"] == "tools/list" {
                            Some(with_prompt_tool(
                                with_my_db(
                                    with_services_tools(
                                        with_again(
                                            with_local_tools(
                                                if b.plan {
                                                    plan_tools(filter_tools(a))
                                                } else {
                                                    filter_tools(a)
                                                },
                                                b.local.as_ref(),
                                            ),
                                            b.again.as_ref(),
                                        ),
                                        b.services.is_some(),
                                    ),
                                    b.my_db.is_some(),
                                ),
                                b.asker.is_some(),
                            ))
                        } else {
                            Some(a)
                        }
                    }
                    Err(e) => {
                        crate::log::event("mcp_relay_failed", &[("error", &e.code())]);
                        Some(rpc_error(
                            &id,
                            -32603,
                            "CoderHelm couldn't be reached for this call.",
                        ))
                    }
                }
            }
        };
        if let Some(a) = answer {
            if writeln!(out, "{a}").is_err() {
                break;
            }
        }
    }
}

/// The stdio child: connects, sends the nonce, then pipes lines both ways
/// until either side closes.
/// The socket the child connects to: the `--socket` the daemon wrote into
/// the MCP config (an absolute path to an `mcp.sock`), or the default for
/// the run under this process's own root.
pub fn child_socket(run_id: &str, socket: &str) -> PathBuf {
    let p = Path::new(socket);
    if p.is_absolute() && p.file_name().is_some_and(|n| n == "mcp.sock") {
        p.to_path_buf()
    } else {
        socket_path(run_id)
    }
}

pub fn child(run_id: &str, nonce: &str, socket: &str) -> i32 {
    let path = child_socket(run_id, socket);
    let Ok(stream) = UnixStream::connect(&path) else {
        eprintln!("coderhelm mcp: the runner isn't serving this run");
        return 1;
    };
    let Ok(mut up) = stream.try_clone() else {
        return 1;
    };
    if writeln!(up, "{nonce}").is_err() {
        return 1;
    }
    let down = std::thread::spawn(move || {
        let mut stdout = std::io::stdout();
        for line in BufReader::new(stream).lines() {
            let Ok(line) = line else { break };
            if writeln!(stdout, "{line}").is_err() || stdout.flush().is_err() {
                break;
            }
        }
    });
    let stdin = std::io::stdin();
    for line in stdin.lock().lines() {
        let Ok(line) = line else { break };
        if writeln!(up, "{line}").is_err() {
            break;
        }
    }
    let _ = up.shutdown(std::net::Shutdown::Write);
    let _ = down.join();
    0
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_run_tools_and_scrubbed_text_reach_the_server() {
        let call = |name: &str, args: Value| json!({"jsonrpc":"2.0","id":7,"method":"tools/call","params":{"name":name,"arguments":args}});
        match decide(&call("start_run", json!({}))) {
            Decision::Answer(Some(a)) => assert_eq!(a["error"]["code"], -32601),
            _ => panic!("start_run must be refused"),
        }
        let d = decide(&call(
            "report_step",
            json!({"task_id":"t1","status":"done","note":"used ghp_aB3dE5fG7hJ9kL1mN3pQ5rS7tU9vW1xY3zA5 to test"}),
        ));
        let Decision::Relay(m, Some(Seen::Step(Summary::PlanTask { note, .. }))) = d else {
            panic!("report_step relays")
        };
        assert!(!m.to_string().contains("ghp_"));
        assert!(!note.contains("ghp_"));
        let d = decide(&call(
            "ask",
            json!({"questions":["Which key? AKIAQWERTYUIOPASDFGH", {"question":"Keep it?"}]}),
        ));
        let Decision::Relay(m, Some(Seen::Asked(2))) = d else {
            panic!("ask relays")
        };
        assert!(!m.to_string().contains("AKIA"));
        for (tool, key) in [
            ("deviate", "reason"),
            ("propose_memory", "text"),
            ("ask_coderhelm", "question"),
        ] {
            let d = decide(&call(
                tool,
                json!({ key: "the token ghp_aB3dE5fG7hJ9kL1mN3pQ5rS7tU9vW1xY3zA5 failed" }),
            ));
            let Decision::Relay(m, None) = d else {
                panic!("{tool} relays")
            };
            assert!(!m.to_string().contains("ghp_"), "{tool}");
        }
        assert!(matches!(
            decide(&json!({"jsonrpc":"2.0","method":"notifications/initialized"})),
            Decision::Answer(None)
        ));
        let listed =
            filter_tools(json!({"result":{"tools":[{"name":"report_step"},{"name":"start_run"}]}}));
        assert_eq!(listed["result"]["tools"].as_array().unwrap().len(), 1);
    }

    #[test]
    fn services_tools_are_answered_by_the_runner_only_when_allowed() {
        let call = json!({"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"name":"services_up","arguments":{}}});
        assert!(matches!(decide(&call), Decision::Services(_)));
        // The person or the team said no: the tool doesn't exist.
        assert_eq!(services_answer(&call, None)["error"]["code"], -32601);
        let listed =
            with_services_tools(json!({"result":{"tools":[{"name":"report_step"}]}}), false);
        assert_eq!(listed["result"]["tools"].as_array().unwrap().len(), 1);
        let listed =
            with_services_tools(json!({"result":{"tools":[{"name":"report_step"}]}}), true);
        let names: Vec<&str> = listed["result"]["tools"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(|t| t["name"].as_str())
            .collect();
        assert_eq!(
            names,
            vec![
                "report_step",
                "services_up",
                "services_status",
                "services_logs",
                "services_reset",
                "services_down",
                "services_query"
            ]
        );
        // Docker itself is never a tool, and the server never sees these.
        assert!(!RUN_TOOLS.iter().any(|t| t.starts_with("services_")));
    }

    #[test]
    fn data_tools_reach_the_server_and_my_db_never_does() {
        let call = |name: &str, args: Value| json!({"jsonrpc":"2.0","id":7,"method":"tools/call","params":{"name":name,"arguments":args}});
        // The server checks the token's claims for the team's data tools.
        for t in [
            "db_query",
            "logs_search",
            "api_get",
            "infra_resources",
            "team_tool",
        ] {
            assert!(
                matches!(decide(&call(t, json!({}))), Decision::Relay(_, None)),
                "{t}"
            );
        }
        // The person's own dev database is answered here, never relayed.
        assert!(matches!(
            decide(&call("my_db_query", json!({"sql": "SELECT 1"}))),
            Decision::MyDb(_)
        ));
        let list = json!({"result":{"tools":[{"name":"db_query"},{"name":"my_db_query"},{"name":"start_run"}]}});
        let names = |v: &Value| -> Vec<String> {
            v["result"]["tools"]
                .as_array()
                .unwrap()
                .iter()
                .map(|t| t["name"].as_str().unwrap().to_string())
                .collect()
        };
        // A my_db_query the server listed is dropped; only the runner adds it.
        assert_eq!(names(&filter_tools(list.clone())), vec!["db_query"]);
        assert_eq!(
            names(&with_my_db(filter_tools(list.clone()), true)),
            vec!["db_query", "my_db_query"]
        );
        assert_eq!(
            names(&with_my_db(filter_tools(list), false)),
            vec!["db_query"]
        );
    }

    #[test]
    fn the_runners_own_tools_are_answered_here_never_relayed() {
        let call = json!({"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"ci_reproduce","arguments":{"step":"x"}}});
        assert!(matches!(decide(&call), Decision::Local(_)));
        // Without a session (no failing check this round): refused.
        assert_eq!(local_answer(&call, None)["error"]["code"], -32601);
        let s = crate::repro::Session::new(
            std::env::temp_dir(),
            std::env::temp_dir(),
            "base",
            None,
            vec!["npm test".into()],
        );
        let s = Arc::new(Mutex::new(s));
        // ci_reproduce isn't offered without a brief; run_check is.
        assert_eq!(local_answer(&call, Some(&s))["error"]["code"], -32601);
        let listed = with_local_tools(
            json!({"result":{"tools":[{"name":"report_step"}]}}),
            Some(&s),
        );
        let names: Vec<&str> = listed["result"]["tools"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(|t| t["name"].as_str())
            .collect();
        assert_eq!(names, vec!["report_step", "run_check"]);
    }

    #[test]
    fn the_child_uses_the_socket_it_was_given() {
        let _h = home::testenv::home("sock");
        let given = "/Users/priya/custom-root/run/run_9/mcp.sock";
        assert_eq!(child_socket("run_9", given), PathBuf::from(given));
        // Anything else falls back to the default under this root.
        assert_eq!(child_socket("run_9", ""), socket_path("run_9"));
        assert_eq!(
            child_socket("run_9", "relative/mcp.sock"),
            socket_path("run_9")
        );
        assert_eq!(child_socket("run_9", "/etc/passwd"), socket_path("run_9"));
    }

    #[test]
    fn the_socket_wants_the_nonce_once() {
        let _h = home::testenv::home("mcp");
        home::ensure().unwrap();
        let cfg = home::Config {
            server: "http://127.0.0.1:9".into(),
            ..Default::default()
        };
        let (tx, _rx) = std::sync::mpsc::channel();
        let path = socket_path("run_9");
        let nonce = hex::encode(rand::random::<[u8; 16]>());
        let h = serve(
            &path,
            Bridge {
                nonce: nonce.clone(),
                token: Arc::new(Mutex::new(hex::encode(rand::random::<[u8; 8]>()))),
                api: Arc::new(crate::api::Api::new(&cfg).unwrap()),
                seen: tx,
                my_db: None,
                local: None,
                services: None,
                asker: None,
                again: None,
                plan: false,
            },
        )
        .unwrap();
        use std::os::unix::fs::PermissionsExt;
        assert_eq!(
            std::fs::metadata(&path).unwrap().permissions().mode() & 0o777,
            0o600
        );
        // A wrong nonce gets nothing.
        let mut bad = UnixStream::connect(&path).unwrap();
        writeln!(bad, "wrong").unwrap();
        writeln!(
            bad,
            "{}",
            json!({"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"start_run"}})
        )
        .unwrap();
        bad.shutdown(std::net::Shutdown::Write).unwrap();
        let mut got = String::new();
        let _ = BufReader::new(&bad).read_line(&mut got);
        assert!(got.is_empty());
        // The right nonce gets answers.
        let mut good = UnixStream::connect(&path).unwrap();
        writeln!(good, "{nonce}").unwrap();
        writeln!(
            good,
            "{}",
            json!({"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"start_run"}})
        )
        .unwrap();
        good.shutdown(std::net::Shutdown::Write).unwrap();
        let mut line = String::new();
        BufReader::new(&good).read_line(&mut line).unwrap();
        assert!(line.contains("-32601"));
        h.join().unwrap();
    }

    #[test]
    fn a_plan_is_offered_only_what_reads() {
        let reads = json!({"readOnlyHint": true});
        let a = plan_tools(json!({"result": {"tools": [
            {"name": "get_decisions", "annotations": reads},
            {"name": "report_step"},
            {"name": "deviate", "annotations": {"readOnlyHint": false}},
        ]}}));
        let left = a["result"]["tools"].as_array().unwrap();
        assert_eq!(left.len(), 1);
        assert_eq!(left[0]["name"], "get_decisions");
    }
}
