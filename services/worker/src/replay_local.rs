//! Whole runs replayed against stand-ins, counting what CoderHelm's cloud
//! does itself: every model call (which step asked, on which model) and every
//! sandbox job. AWS is the stand-in the gateway's tests use, the model is a
//! local Messages endpoint, and GitHub's address is answered over TLS by a
//! local server, so the code under test is the worker's own from the queue
//! message on. Invented data only: the shop is Fernway.

use std::sync::{Arc, Mutex, OnceLock};

use common::local_runs::api::machines::RouteReason;
use common::local_runs::api::plan_here::{PlanReview, PlanReviewOutcome, PLAN_ROUND};
use common::local_runs::api::poll::{ClaudeInfo, PollRequest, RepoReadiness};
use common::local_runs::api::run::{Brief, RoundKind};
use common::local_runs::store::{Device, Tables};
use serde_json::{json, Value};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

use common::local_runs::api::evidence::RunResult;
use common::local_runs::api::recheck::{Recheck, StepResult, Without};
use common::local_runs::api::upload::FileChange;
use common::local_runs::store::{Accepted, AcceptedCommit};
use common::local_runs::LandMessage;
use common::messages::{AwaitMergeMessage, WorkerMessage};

use crate::clients::github::MergeOutcome;
use crate::models::{TicketMessage, TicketSource};
use crate::passes::local_run::plan_here::{after_round, Draft, BEFORE_PLANNING};
use crate::replay_git::Git;
use crate::WorkerState;

mod limit;

pub(crate) const TEAM: &str = "TEAM#fernway";
pub(crate) const ANA: &str = "USER#ana";

// ── The model ──────────────────────────────────────────────────────────

/// The Messages endpoint of each replay's own model key.
static ENDPOINTS: Mutex<Vec<(String, String)>> = Mutex::new(Vec::new());

/// The Messages endpoint of a replay's own model key; `None` for any other.
pub(crate) fn model_url(api_key: &str) -> Option<String> {
    let known = ENDPOINTS.lock().unwrap();
    known
        .iter()
        .rev()
        .find(|(k, _)| k == api_key)
        .map(|(_, u)| u.clone())
}

/// One call the worker made to the model.
#[derive(Clone, PartialEq, Eq)]
struct Call {
    step: &'static str,
    model: String,
    /// The messages it sent, too long for a failed test's words.
    asked: String,
}

impl std::fmt::Debug for Call {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{} ({})", self.step, self.model)
    }
}

/// Which step a request is, by what its system prompt says it is.
fn step_of(system: &str) -> &'static str {
    let first = |s: &str| system.contains(s);
    if first("You are the planning engineer") {
        "plan"
    } else if first("You are a ticket triage agent") {
        "triage"
    } else if first("You are a context-gathering agent") {
        "context"
    } else if first("You write a repository's code map") {
        "code map"
    } else if first("You are a repo-selection agent") {
        "repository"
    } else if first("A person approved an implementation plan") {
        "words"
    } else if first("You check a code change before its pull request opens") {
        "proof"
    } else {
        "other"
    }
}

/// Reads one HTTP request: its method, path and body.
async fn read_request<S: AsyncRead + Unpin>(s: &mut S) -> Option<(String, String, Vec<u8>)> {
    let mut buf = Vec::new();
    let mut chunk = [0u8; 16 * 1024];
    let head = loop {
        if let Some(i) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
            break i + 4;
        }
        match s.read(&mut chunk).await {
            Ok(n) if n > 0 => buf.extend_from_slice(&chunk[..n]),
            _ => return None,
        }
    };
    let text = String::from_utf8_lossy(&buf[..head]).to_string();
    let len = text
        .lines()
        .filter_map(|l| l.split_once(':'))
        .find(|(k, _)| k.eq_ignore_ascii_case("content-length"))
        .and_then(|(_, v)| v.trim().parse::<usize>().ok())
        .unwrap_or(0);
    while buf.len() < head + len {
        match s.read(&mut chunk).await {
            Ok(n) if n > 0 => buf.extend_from_slice(&chunk[..n]),
            _ => return None,
        }
    }
    let mut line = text.lines().next()?.split(' ');
    let (method, path) = (line.next()?.to_string(), line.next()?.to_string());
    Some((method, path, buf[head..head + len].to_vec()))
}

async fn answer<S: AsyncWrite + Unpin>(s: &mut S, status: u16, kind: &str, body: impl AsRef<[u8]>) {
    let body = body.as_ref();
    let head = format!(
        "HTTP/1.1 {status} X\r\ncontent-type: {kind}\r\ncontent-length: {}\r\nconnection: close\r\n\r\n",
        body.len()
    );
    let _ = s.write_all(head.as_bytes()).await;
    let _ = s.write_all(body).await;
    let _ = s.flush().await;
    let _ = s.shutdown().await;
}

pub(crate) fn streamed(text: &str) -> String {
    [
        json!({"type":"message_start","message":{"id":"m","type":"message","role":"assistant","model":"x","content":[],"stop_reason":null,
            "usage":{"input_tokens":10,"output_tokens":1}}}),
        json!({"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}}),
        json!({"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":text}}),
        json!({"type":"content_block_stop","index":0}),
        json!({"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{"output_tokens":5}}),
        json!({"type":"message_stop"}),
    ]
    .iter()
    .map(|e| format!("event: {}\ndata: {e}\n\n", e["type"].as_str().unwrap()))
    .collect()
}

/// In a comment that the model's stand-in can't read.
const UNREAD: &str = "(can't be read)";
/// In a comment that the model's stand-in reads as asking for a change.
const CHANGE: &str = "(a change)";
/// In a change the model's stand-in judges as lacking planned work.
const LACKS: &str = "(the note is left out)";
/// In what a coder is asked; after it the security check finds nothing more.
const MENDED: &str = "(and it is mended)";
/// In a message the model's stand-in reads as saying only how to build it.
const HOW: &str = "(only how)";

/// For a [`Coder`]: what it has changed in the description, instead of a file.
const DESCRIPTION: &str = "(the description)";
/// What somebody wants in the description.
const MONDAY: &str = "Ana starts it on Monday.";

/// The model's stand-in: answers each step, and keeps every call. The plan it
/// answers can be changed.
async fn model(key: &str) -> (Arc<Mutex<Vec<Call>>>, Arc<Mutex<String>>, Coder) {
    let calls: Arc<Mutex<Vec<Call>>> = Default::default();
    let kept = calls.clone();
    let plan = Arc::new(Mutex::new(good_plan()));
    let planned = plan.clone();
    let coder = Coder::default();
    let codes = coder.clone();
    let reply = move |req: &Value| {
        let step = step_of(&req["system"].to_string());
        kept.lock().unwrap().push(Call {
            step,
            model: req["model"].as_str().unwrap_or("").to_string(),
            asked: req["messages"].to_string(),
        });
        let writes = codes.lock().unwrap().clone();
        if !writes.is_empty() && can_write(req) {
            let file = |(path, text, message): &(&str, String, String)| {
                if *path == DESCRIPTION {
                    return ("update_pr_description", json!({"change": text}));
                }
                let file = json!({"path": path, "content": text, "message": message,
                    "reason": "The ticket asks for it."});
                ("write_file", file)
            };
            return asks_for_tools(&writes.iter().map(file).collect::<Vec<_>>());
        }
        if req["system"]
            .to_string()
            .contains("You keep pull request descriptions accurate")
            && req["messages"].to_string().contains(MONDAY)
        {
            return streamed(&format!(
                "## Changes\n- The cart summary is shorter.\n\n{}\n- {MONDAY}\n{}\n\n---CHANGES---\n- Said who starts it",
                common::asked_words::START,
                common::asked_words::END,
            ));
        }
        streamed(&match step {
            "plan" => planned.lock().unwrap().clone(),
            "triage" => json!({"complexity": "simple", "summary": "Show the gift note.",
                "branch_slug": "gift-note", "clarity": "clear", "questions": [],
                "intent": "feature"})
            .to_string(),
            "words" => {
                let how = req["messages"].to_string().contains(HOW);
                json!({"changes": if how { "how" } else { "what" }}).to_string()
            }
            "proof" if req["messages"].to_string().contains(LACKS) => {
                json!({"findings": [not_built()]}).to_string()
            }
            _ if req["system"].to_string().contains("security audit agent")
                && kept
                    .lock()
                    .unwrap()
                    .iter()
                    .any(|c| c.asked.contains(MENDED)) =>
            {
                "SECURITY_PASS".to_string()
            }
            // A model that answers nothing anyone can read.
            _ if req["messages"].to_string().contains(UNREAD) => "nothing".to_string(),
            _ if req["messages"].to_string().contains(CHANGE) => {
                json!({"intent": "new_requirement", "reason": "it asks for a change"}).to_string()
            }
            _ => "{}".to_string(),
        })
    };
    serve_model(key, Arc::new(reply)).await;
    (calls, plan, coder)
}

/// What the cloud's coder writes: each file's path, its text and its commit's
/// message; nothing at first.
type Coder = Arc<Mutex<Vec<(&'static str, String, String)>>>;

/// A coder's first turn.
fn can_write(req: &Value) -> bool {
    let tools = req["tools"].as_array();
    tools.is_some_and(|t| t.iter().any(|t| t["name"] == "write_file"))
        && !req["messages"].to_string().contains("tool_result")
}

/// What a model streams back when it uses these tools.
pub(crate) fn asks_for_tools(calls: &[(&str, Value)]) -> String {
    let mut events = vec![
        json!({"type":"message_start","message":{"id":"m","type":"message","role":"assistant","model":"x",
        "content":[],"stop_reason":null,"usage":{"input_tokens":10,"output_tokens":1}}}),
    ];
    for (i, (name, input)) in calls.iter().enumerate() {
        events.push(json!({"type":"content_block_start","index":i,
            "content_block":{"type":"tool_use","id":format!("t{i}"),"name":name,"input":{}}}));
        events.push(json!({"type":"content_block_delta","index":i,
            "delta":{"type":"input_json_delta","partial_json":input.to_string()}}));
        events.push(json!({"type":"content_block_stop","index":i}));
    }
    events.push(json!({"type":"message_delta","delta":{"stop_reason":"tool_use"},"usage":{"output_tokens":5}}));
    events.push(json!({"type":"message_stop"}));
    events
        .iter()
        .map(|e| format!("event: {}\ndata: {e}\n\n", e["type"].as_str().unwrap()))
        .collect()
}

/// What a model's stand-in streams back for a request.
pub(crate) type Reply = Arc<dyn Fn(&Value) -> String + Send + Sync>;

/// A Messages endpoint for the model key `key`, answered by `reply`.
pub(crate) async fn serve_model(key: &str, reply: Reply) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/v1/messages", listener.local_addr().unwrap());
    ENDPOINTS.lock().unwrap().push((key.into(), url));
    tokio::spawn(async move {
        while let Ok((mut sock, _)) = listener.accept().await {
            let reply = reply.clone();
            tokio::spawn(async move {
                let Some((_, _, body)) = read_request(&mut sock).await else {
                    return;
                };
                let req: Value = serde_json::from_slice(&body).unwrap_or(Value::Null);
                answer(&mut sock, 200, "text/event-stream", &reply(&req)).await;
            });
        }
    });
}

// ── GitHub ─────────────────────────────────────────────────────────────

/// A key and certificate made for this test run alone: a server's own
/// certificate for the addresses the replays answer, not an authority's.
pub(crate) fn self_signed() -> (String, String) {
    static KEYS: OnceLock<(String, String)> = OnceLock::new();
    KEYS.get_or_init(|| {
        let dir = std::env::temp_dir().join(format!("replay-{}", ulid::Ulid::new()));
        std::fs::create_dir_all(&dir).unwrap();
        let (key, cert) = (dir.join("key.pem"), dir.join("cert.pem"));
        let config = dir.join("cert.cnf");
        std::fs::write(
            &config,
            "[req]\nprompt = no\ndistinguished_name = name\nx509_extensions = server\n\
             [name]\nCN = api.github.com\n\
             [server]\nbasicConstraints = critical, CA:FALSE\n\
             extendedKeyUsage = serverAuth\n\
             subjectAltName = DNS:api.github.com, DNS:registry.npmjs.org\n",
        )
        .unwrap();
        let made = std::process::Command::new("openssl")
            .args([
                "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "2",
            ])
            .arg("-config")
            .arg(&config)
            .arg("-keyout")
            .arg(&key)
            .arg("-out")
            .arg(&cert)
            .output()
            .expect("openssl runs");
        assert!(made.status.success(), "openssl made no certificate");
        let out = (
            std::fs::read_to_string(&key).unwrap(),
            std::fs::read_to_string(&cert).unwrap(),
        );
        let _ = std::fs::remove_dir_all(&dir);
        out
    })
    .clone()
}

/// What a GitHub stand-in answers a method, path and body.
pub(crate) type GitHubAnswer = Arc<dyn Fn(&str, &str, &[u8]) -> (u16, Value) + Send + Sync>;

/// GitHub's stand-in: the HTTP client that reaches it at GitHub's own
/// address.
pub(crate) async fn github(answers: GitHubAnswer) -> reqwest::Client {
    use tokio_rustls::rustls;
    use tokio_rustls::rustls::pki_types::pem::PemObject;
    let (key, cert) = self_signed();
    let config = rustls::ServerConfig::builder_with_provider(Arc::new(
        rustls::crypto::aws_lc_rs::default_provider(),
    ))
    .with_safe_default_protocol_versions()
    .unwrap()
    .with_no_client_auth()
    .with_single_cert(
        vec![rustls::pki_types::CertificateDer::from_pem_slice(cert.as_bytes()).unwrap()],
        rustls::pki_types::PrivateKeyDer::from_pem_slice(key.as_bytes()).unwrap(),
    )
    .unwrap();
    let tls = tokio_rustls::TlsAcceptor::from(Arc::new(config));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        while let Ok((sock, _)) = listener.accept().await {
            let (tls, answers) = (tls.clone(), answers.clone());
            tokio::spawn(async move {
                let Ok(mut s) = tls.accept(sock).await else {
                    return;
                };
                if let Some((method, path, sent)) = read_request(&mut s).await {
                    let (status, body) = answers(&method, &path, &sent);
                    // A job's log is text, not JSON.
                    let text = match &body {
                        Value::String(log) if path.ends_with("/logs") => log.clone().into_bytes(),
                        Value::String(packed) if path.contains("/tarball/") => unpacked(packed),
                        v => v.to_string().into_bytes(),
                    };
                    answer(&mut s, status, "application/json", &text).await;
                }
            });
        }
    });
    reqwest::Client::builder()
        .add_root_certificate(reqwest::Certificate::from_pem(cert.as_bytes()).unwrap())
        .resolve("api.github.com", addr)
        .resolve("registry.npmjs.org", addr)
        .user_agent("coderhelm-worker/test")
        .build()
        .unwrap()
}

/// The bytes of a repository's source, or the text that stands for it.
fn unpacked(source: &str) -> Vec<u8> {
    use base64::Engine;
    let b64 = base64::engine::general_purpose::STANDARD;
    match source {
        "source" => json!(source).to_string().into_bytes(),
        packed => b64.decode(packed).unwrap(),
    }
}

/// For a test of this file that sets something up for its whole process:
/// `true` in the one started for it, where it goes on. Else it was run there,
/// and passed.
fn alone(test: &str) -> bool {
    const FOR: &str = "REPLAY_ALONE";
    if std::env::var(FOR).is_ok_and(|t| t == test) {
        return true;
    }
    let here = module_path!().split_once("::").unwrap().1;
    let ran = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", &format!("{here}::{test}"), "--nocapture"])
        .env(FOR, test)
        .output()
        .unwrap();
    let said = String::from_utf8_lossy(&ran.stdout);
    let wrong = String::from_utf8_lossy(&ran.stderr);
    let passed = ran.status.success() && said.contains("1 passed");
    assert!(passed, "{test} in its own process:\n{said}\n{wrong}");
    false
}

/// The longest a replay takes: one that waits for good says so.
const REPLAY_MOST: std::time::Duration = std::time::Duration::from_secs(240);

/// Runs a replay on a thread with a deep stack: a whole step is one future,
/// too deep unoptimised for a test's own thread.
pub(crate) fn deep<F: std::future::Future<Output = ()>>(
    replay: impl FnOnce() -> F + Send + 'static,
) {
    // `RUST_LOG=worker=info` shows what the worker logs in a replay.
    if std::env::var_os("RUST_LOG").is_some() {
        let _ = tracing_subscriber::fmt()
            .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
            .with_test_writer()
            .try_init();
    }
    // Gone when the thread ends, however it ends.
    let (runs, ended) = std::sync::mpsc::channel::<()>();
    let ran = std::thread::Builder::new()
        .stack_size(64 << 20)
        .spawn(move || {
            let _runs = runs;
            // As the worker's own: a step's end waits on its last writes
            // (`block_in_place`), which one thread can't do.
            tokio::runtime::Builder::new_multi_thread()
                .worker_threads(2)
                .thread_stack_size(64 << 20)
                .enable_all()
                .build()
                .unwrap()
                .block_on(replay())
        })
        .unwrap();
    let waited = ended.recv_timeout(REPLAY_MOST);
    if waited == Err(std::sync::mpsc::RecvTimeoutError::Timeout) {
        panic!("the replay hangs: it hasn't ended in {REPLAY_MOST:?}");
    }
    if let Err(why) = ran.join() {
        std::panic::resume_unwind(why);
    }
}

// ── The replay ─────────────────────────────────────────────────────────

/// Ana's machine: on, idle and ready for the shop.
pub(crate) async fn ready_machine(t: &Tables) {
    ready_machine_with(t, "0.1.10").await;
}

/// The same, on a chosen runner.
pub(crate) async fn ready_machine_with(t: &Tables, runner: &str) {
    let now = chrono::Utc::now().timestamp();
    t.put_device(&Device {
        device_id: "mbp".into(),
        team_id: TEAM.into(),
        person_id: ANA.into(),
        person_name: "Ana Moreau".into(),
        machine_name: "Ana's laptop".into(),
        state: "active".into(),
        refresh_until: now + 7 * 24 * 3600,
        last_seen: now,
        ..Default::default()
    })
    .await
    .unwrap();
    let beat = PollRequest {
        protocol: common::local_runs::api::PROTOCOL,
        runner_version: runner.into(),
        claude: ClaudeInfo {
            version: "2.1.345".into(),
            auth: common::local_runs::api::AuthKind::OrgPlan,
        },
        repos: vec![RepoReadiness {
            repo: "fernway/shop".into(),
            ready: true,
            code: None,
            tool: String::new(),
        }],
        free_slots: 1,
        ..Default::default()
    };
    t.beat(TEAM, "mbp", &beat, now).await.unwrap();
}

struct Replay {
    aws: crate::fake_aws::Fake,
    state: WorkerState,
    git: Arc<Mutex<Git>>,
    calls: Arc<Mutex<Vec<Call>>>,
    /// What the cloud's planner answers.
    plan: Arc<Mutex<String>>,
    /// What its coder writes.
    coder: Coder,
    run: String,
    /// Queue messages already taken.
    taken: usize,
}

impl Replay {
    async fn new() -> Replay {
        std::env::set_var("ANALYTICS_TABLE_NAME", "analytics");
        let aws = crate::fake_aws::start().await;
        let git = Arc::new(Mutex::new(Git::new()));
        let key = format!("replay-{}", ulid::Ulid::new());
        let (calls, plan, coder) = model(&key).await;
        let state = crate::fake_aws_state::state_with(
            &aws.url,
            github({
                let git = git.clone();
                Arc::new(move |m, p, sent| git.lock().unwrap().answer(m, p, sent))
            })
            .await,
            &self_signed().0,
        );
        aws.store.put(
            "settings",
            &[
                ("pk", json!(TEAM)),
                ("sk", json!("SETTINGS#MODEL_PROVIDER")),
                ("api_key", json!(key)),
            ],
        );
        // The installation the team's messages name.
        aws.store.put(
            "teams",
            &[
                ("team_id", json!(TEAM)),
                ("sk", json!("META")),
                ("github_installation_id", json!(7)),
            ],
        );
        aws.store.put(
            "users",
            &[
                ("pk", json!(TEAM)),
                ("sk", json!(ANA)),
                ("role", json!("member")),
                ("status", json!("active")),
                ("email", json!("ana@fernway.example")),
                ("name", json!("Ana Moreau")),
                ("github_login", json!("ana-moreau")),
            ],
        );
        aws.store.put(
            "repos",
            &[
                ("pk", json!(TEAM)),
                ("sk", json!("REPO#fernway/shop")),
                ("repo_name", json!("fernway/shop")),
                ("enabled", json!(true)),
            ],
        );
        Replay {
            aws,
            state,
            git,
            calls,
            plan,
            coder,
            run: ulid::Ulid::new().to_string(),
            taken: 0,
        }
    }

    async fn ready_machine(&self) {
        self.ready_with(common::local_runs::api::run::CONFLICT_RUNNER)
            .await;
    }

    async fn ready_with(&self, runner: &str) {
        let t = self.tables();
        let now = chrono::Utc::now().timestamp();
        // Connected once; an updated or older runner is only its next beat.
        let _ = t
            .put_device(&Device {
                device_id: "mbp".into(),
                team_id: TEAM.into(),
                person_id: ANA.into(),
                person_name: "Ana Moreau".into(),
                machine_name: "Ana's laptop".into(),
                state: "active".into(),
                refresh_until: now + 7 * 24 * 3600,
                last_seen: now,
                ..Default::default()
            })
            .await;
        let beat = PollRequest {
            protocol: common::local_runs::api::PROTOCOL,
            runner_version: runner.into(),
            claude: ClaudeInfo {
                version: "2.1.345".into(),
                auth: common::local_runs::api::AuthKind::OrgPlan,
            },
            repos: ["fernway/shop", "fernway/mail"]
                .into_iter()
                .map(|repo| RepoReadiness {
                    repo: repo.into(),
                    ready: true,
                    code: None,
                    tool: String::new(),
                })
                .collect(),
            free_slots: 1,
            ..Default::default()
        };
        t.beat(TEAM, "mbp", &beat, now).await.unwrap();
    }

    fn tables(&self) -> Tables {
        crate::passes::local_run::tables(&self.state)
    }

    fn ticket(&self, assignee: Option<&str>) -> TicketMessage {
        TicketMessage {
            team_id: TEAM.into(),
            ticket_id: "SHOP-42".into(),
            title: "Add the gift note to the cart summary".into(),
            body: "Shoppers can write a gift note. Show it under the item's name in the cart \
                   summary.\n\nAcceptance criteria\n- The cart summary shows the gift note under \
                   the item's name."
                .into(),
            source: TicketSource::Jira,
            installation_id: 7,
            repo_owner: "fernway".into(),
            repo_name: "shop".into(),
            base_branch: "main".into(),
            assignee_id: assignee.map(str::to_string),
            new_run_id: Some(self.run.clone()),
            ..Default::default()
        }
    }

    async fn step(&self, msg: TicketMessage) {
        let r = Box::pin(crate::passes::orchestrate_ticket(&self.state, msg)).await;
        if let Err(e) = r {
            panic!("the step failed: {e}\n{}", self.story());
        }
    }

    /// The next step the run queued for itself.
    fn next(&mut self) -> TicketMessage {
        let sent = self.aws.store.sent();
        while self.taken < sent.len() {
            let body = &sent[self.taken];
            self.taken += 1;
            let v: Value = serde_json::from_str(body).unwrap_or(Value::Null);
            if v["continuation_run_id"] == json!(self.run) {
                return serde_json::from_value(v).expect("the step's message reads");
            }
        }
        panic!("the run queued no step\n{}", self.story());
    }

    fn row(&self) -> Value {
        self.aws
            .store
            .rows("runs")
            .into_iter()
            .find(|r| r["run_id"] == json!(self.run))
            .unwrap_or(Value::Null)
    }

    /// What the run's record says, for a failed assertion.
    fn story(&self) -> String {
        let r = self.row();
        format!(
            "status {} error {} notes {:#}\ncalls {:?}",
            r["status"],
            r["error_message"],
            r["progress_notes"],
            self.calls.lock().unwrap()
        )
    }

    fn steps(&self) -> Vec<&'static str> {
        self.calls.lock().unwrap().iter().map(|c| c.step).collect()
    }

    /// Sandbox jobs the cloud started.
    fn sandbox_jobs(&self) -> usize {
        self.aws.store.builds().len()
    }

    async fn brief(&self, round: u32) -> Option<Brief> {
        brief_of(&self.tables(), TEAM, &self.run, round).await
    }

    /// The machine sends `text` as its plan (or none) and its round ends.
    async fn machine_ends_plan(&mut self, text: &str, why: RouteReason) -> TicketMessage {
        self.machine_ends_plan_reviewed(text, Vec::new(), why).await
    }

    /// The same, with what the team's plan reviewers said of it there.
    async fn machine_ends_plan_reviewed(
        &mut self,
        text: &str,
        reviews: Vec<PlanReview>,
        why: RouteReason,
    ) -> TicketMessage {
        let t = self.tables();
        if !text.is_empty() {
            let key = Tables::blob_key(TEAM, &self.run, PLAN_ROUND, "plan");
            let d = Draft {
                text: text.into(),
                reviews,
                ..Default::default()
            };
            t.put_blob(&key, &d).await.unwrap();
        }
        let rec = t.run_local(TEAM, &self.run).await.unwrap().unwrap();
        after_round(&self.state, &t, TEAM, &self.run, &rec, why)
            .await
            .unwrap();
        self.next()
    }
}

const NOTED: &str = "export function summary(cart: Cart): string[] {\n  return cart.lines.flatMap((l) => (l.note ? [l.name, l.note] : [l.name]));\n}\n";

/// The brief a machine was given for a round. With every one the run's saved
/// ticket names the same repository: the machine's work lands by it.
pub(crate) async fn brief_of(t: &Tables, team: &str, run: &str, round: u32) -> Option<Brief> {
    let key = |of: u32, what: &str| Tables::blob_key(team, run, of, what);
    let brief: Brief = t.blob(&key(round, "brief")).await.ok().flatten()?;
    let ticket: Option<TicketMessage> = t.blob(&key(0, "ticket")).await.unwrap();
    let ticket = ticket.expect("a machine has the round and the run's ticket wasn't saved");
    let saved = format!("{}/{}", ticket.repo_owner, ticket.repo_name);
    assert_eq!(saved, brief.repo, "the saved ticket's repository");
    Some(brief)
}

/// What Ana's machine found in its fresh copy: everything passed.
pub(crate) fn all_passed() -> Recheck {
    Recheck {
        steps: vec![StepResult {
            label: "tests".into(),
            command: "npm test".into(),
            in_ci: true,
            result: Some(RunResult::default()),
            ..Default::default()
        }],
        without: Without::Failed,
        reviewed: true,
        description: "## Summary\nThe cart summary shows an item's gift note under its name."
            .into(),
        ..Default::default()
    }
}

impl Replay {
    /// The machine plans, and the run offers it the code round.
    async fn reach_the_code(&mut self) {
        self.ready_machine().await;
        self.step(self.ticket(Some(ANA))).await;
        let next = self
            .machine_ends_plan(&good_plan(), RouteReason::AssigneeRunner)
            .await;
        self.step(next).await;
        // A first plan with nothing missing stands: the machine isn't asked
        // again.
        let asked = self.brief(PLAN_ROUND).await.and_then(|b| b.plan_prompt);
        let asked = asked.map(|p| p.ask).unwrap_or_default();
        let gaps = asked.split_once("## Your plan, sent back").map(|x| x.1);
        assert!(gaps.is_none(), "{}", gaps.unwrap_or_default());
        assert!(self.brief(1).await.is_some(), "{}", self.story());
    }

    /// The machine sends the finished work of `round`; it lands.
    async fn machine_sends(&self, round: u32, text: &str, recheck: Option<Recheck>) {
        self.machine_sends_with(round, text, recheck, None).await;
    }

    /// The same, with a changed `package.json` and the lockfile the machine
    /// wrote for it.
    async fn machine_sends_with(
        &self,
        round: u32,
        text: &str,
        recheck: Option<Recheck>,
        package: Option<(&str, String)>,
    ) {
        let landing = self.machine_uploads(round, text, recheck, package).await;
        crate::passes::local_run::land::run(&self.state, landing)
            .await
            .unwrap();
    }

    /// The same upload taken by the gate, its landing not started.
    async fn machine_uploads(
        &self,
        round: u32,
        text: &str,
        recheck: Option<Recheck>,
        package: Option<(&str, String)>,
    ) -> LandMessage {
        use base64::Engine;
        let t = self.tables();
        let brief = self.brief(round).await.unwrap();
        let now = chrono::Utc::now().timestamp();
        let lease = t
            .claim_lease(TEAM, &self.run, "device:mbp", round, brief.kind, now, &[])
            .await
            .unwrap()
            .expect("the machine takes the round");
        // As the gateway's claim records it.
        t.set_origin(
            TEAM,
            &self.run,
            common::local_runs::api::machines::Executor::Local,
            "mbp",
        )
        .await
        .unwrap();
        let file = |path: &str, text: &str| FileChange {
            path: path.into(),
            mode: crate::clients::git_mode::FILE.into(),
            content_b64: Some(base64::engine::general_purpose::STANDARD.encode(text)),
        };
        let key = Tables::blob_key(TEAM, &self.run, round, "upload-1");
        let mut lockfiles = std::collections::BTreeMap::new();
        let mut manifest = Vec::new();
        if let Some((package, lock)) = package {
            manifest.push(file("package.json", package));
            lockfiles.insert("package-lock.json".to_string(), lock);
        }
        let regenerate = match manifest.is_empty() {
            true => vec![],
            false => vec![String::new()],
        };
        let work = Accepted {
            base_sha: brief.base_sha.clone(),
            repo: "fernway/shop".into(),
            installation_id: 7,
            person_id: ANA.into(),
            commits: vec![AcceptedCommit {
                message: "Show the gift note in the cart summary".into(),
                files: [
                    file("src/cart/summary.ts", text),
                    file(
                        "src/cart/summary.test.ts",
                        "import { summary } from \"./summary\";\ntest(\"names\", () => {});\ntest(\"shows the note\", () => {});\n",
                    ),
                ]
                .into_iter()
                .chain(manifest)
                .collect(),
            }],
            recheck,
            lockfiles,
        };
        t.put_blob(&key, &work).await.unwrap();
        let landing = LandMessage {
            team_id: TEAM.into(),
            run_id: self.run.clone(),
            round,
            epoch: lease.epoch,
            upload_key: key,
            regenerate,
            flags: vec![],
            cloud: String::new(),
            tries: 0,
        };
        self.keep_landing(&landing).await;
        landing
    }

    /// Works through what the run queued for itself, as the worker does,
    /// until it queues nothing more.
    async fn go_on(&mut self) {
        for _ in 0..40 {
            let sent = self.aws.store.sent();
            let Some(body) = sent.get(self.taken) else {
                return;
            };
            self.taken += 1;
            match serde_json::from_str::<WorkerMessage>(body) {
                Ok(WorkerMessage::Ticket(m)) => self.step(m).await,
                Ok(WorkerMessage::Resume(m)) => {
                    if let Err(e) = Box::pin(crate::passes::resume::run(&self.state, m)).await {
                        panic!("the resume failed: {e}\n{}", self.story());
                    }
                }
                _ => {}
            }
        }
    }

    /// The team merges approved pull requests by itself and its Reviewer
    /// approved the head; the merge gate reads it.
    async fn merge_gate(&self) {
        // Even turned off, CoderHelm's own pull request waits for a person.
        self.merge_gate_with(false).await;
    }

    /// `approval`: the team's setting that a person approves every merge.
    async fn merge_gate_with(&self, approval: bool) {
        self.merge_gate_looks(approval, true, 0).await;
    }

    /// `again`: how often in a row it couldn't be read before.
    async fn merge_gate_looks(&self, approval: bool, auto_merge: bool, again: u32) {
        self.aws.store.put(
            "settings",
            &[
                ("pk", json!(TEAM)),
                ("sk", json!("REVIEW_CONFIG#REPO#fernway/shop")),
                ("auto_merge", json!(auto_merge)),
                ("require_human_approval", json!(approval)),
                // Off counts only when somebody chose it.
                ("defaults", json!(common::review_config::DEFAULTS_VERSION)),
                (
                    "chosen",
                    json!(json!({
                        "auto_merge": {"by": "dana", "at": "", "how": "person"},
                        "require_human_approval": {"by": "dana", "at": "", "how": "person"},
                    })
                    .to_string()),
                ),
            ],
        );
        let head = self.git.lock().unwrap().head();
        self.aws.store.put(
            "settings",
            &[
                ("pk", json!(TEAM)),
                ("sk", json!("REVIEW#fernway/shop#000001#1")),
                ("verdict", json!("APPROVE")),
                ("head_sha", json!(head)),
            ],
        );
        let msg = AwaitMergeMessage {
            team_id: TEAM.into(),
            installation_id: 7,
            repo_owner: "fernway".into(),
            repo_name: "shop".into(),
            pr_number: 1,
            head_sha: head,
            base_branch: "main".into(),
            self_authored: self.git.lock().unwrap().opened_by.is_none(),
            error_retries: again,
            ..Default::default()
        };
        crate::passes::await_merge::run(&self.state, msg)
            .await
            .unwrap();
    }

    fn merged(&self) -> bool {
        self.git
            .lock()
            .unwrap()
            .pull
            .as_ref()
            .is_some_and(|p| p.merged)
    }

    /// The story with what GitHub was asked and doesn't know.
    fn whole_story(&self) -> String {
        let g = self.git.lock().unwrap();
        format!(
            "{}\npull {:#?}\nunknown {:#?}",
            self.story(),
            g.pull,
            g.unknown
        )
    }
}

/// A plan the rules find nothing missing in.
pub(crate) fn good_plan() -> String {
    r#"```proposal.md
# Show the gift note in the cart summary

## Problem
The summary lists item names only.

## Proposed approach
Add the note's line in `summary`.

## Scope
- In: the cart summary.
```

```design.md
## Reuse
- `src/cart/summary.ts` `summary`: the function that lists a cart's lines.

## Closest sibling
`summary` itself: it already renders one line per item.

## Smallest change
Change `summary` in `src/cart/summary.ts` to add the note's line after the name.

## Consumers
`summary` has no other caller.

## Must not change
Items without a note render as they do today.

## Measure first
None

## Proof
`src/cart/summary.test.ts` covers an item with a note and one without.

## Out of scope
None

## Criteria map
- The cart summary shows the gift note under the item's name | page: /cart | e2e: none: the shop has no end-to-end suite | asserts: the note under the name
```

```tasks.md
- [ ] `src/cart/summary.ts`: [modify] Add the gift note under the item's name in `summary`
- [ ] `src/cart/summary.test.ts`: [modify] Cover an item with a gift note and one without
```

```spec.md
Given an item with a gift note, when the summary shows, then the note is under its name.
```

```fix_location.json
{"fix_location": "code", "cause": "The summary never read the note.", "evidence": {"basis": "feature"}}
```"#
    .to_string()
}

#[test]
fn a_ready_machine_plans_and_the_cloud_calls_no_model() {
    deep(|| async {
        let mut r = Replay::new().await;
        r.ready_machine().await;
        r.step(r.ticket(Some(ANA))).await;
        assert_eq!(r.row()["plan_on"], "mac", "{}", r.story());
        assert_eq!(r.steps(), Vec::<&str>::new(), "{}", r.story());
        // What the cloud would have read is asked of the machine, with the
        // ticket and the planner's own instructions.
        let p = r.brief(PLAN_ROUND).await.unwrap().plan_prompt.unwrap();
        assert!(p
            .system
            .contains("You are the planning engineer for the fernway/shop"));
        assert!(p.system.contains(common::steer::STAYS_HERE));
        assert!(p.ask.contains("Add the gift note to the cart summary"));
        assert!(p.ask.contains("shows the gift note under"));
        assert!(p.ask.contains(BEFORE_PLANNING));

        // A plan without its tasks goes back to the machine, not to a model here.
        let whole = good_plan();
        let cut = whole.replace("```tasks.md", "```notes.md");
        let next = r.machine_ends_plan(&cut, RouteReason::AssigneeRunner).await;
        r.step(next).await;
        let again = r.brief(PLAN_ROUND).await.unwrap().plan_prompt.unwrap().ask;
        assert!(again.contains("## Your plan, sent back"), "{}", r.story());
        assert!(again.contains("`tasks.md` is missing"), "{again}");
        assert!(again.contains("answer with only the files they change"));
        assert!(!again.contains(BEFORE_PLANNING), "it plans only once");
        assert!(again.contains("The summary never read the note."));
        assert!(r.story().contains("`tasks.md` is missing"), "{}", r.story());
        assert_eq!(r.steps(), Vec::<&str>::new(), "{}", r.story());

        // The one file it lacked makes the plan whole, and the code goes to
        // the machine too.
        let at = whole.find("```tasks.md").unwrap();
        let end = at + whole[at..].find("\n```\n").unwrap() + 4;
        let next = r
            .machine_ends_plan(&whole[at..end], RouteReason::AssigneeRunner)
            .await;
        r.step(next).await;
        let code = r.brief(1).await.unwrap_or_else(|| panic!("{}", r.story()));
        assert_eq!(code.kind, RoundKind::Initial);
        assert_eq!(code.plan.len(), 2);
        assert_eq!(r.steps(), Vec::<&str>::new(), "{}", r.story());
        assert_eq!(r.sandbox_jobs(), 0);
        assert_eq!(r.row()["cost_usd"].as_f64().unwrap_or(0.0), 0.0);
    });
}

/// A plan that shows the work is done already ends the run with its reason:
/// it owes no tasks, no checklist and no test, and nobody is asked again.
#[test]
fn a_plan_that_shows_nothing_needs_changing_ends_the_run() {
    deep(|| async {
        let mut r = Replay::new().await;
        r.ready_machine().await;
        let mut t = r.ticket(Some(ANA));
        // Words a plan of work would owe answers for.
        t.title = "Fix slow cart page: cache the summary".into();
        t.body = "The cart page times out under load. Cache the summary for a minute and \
                  stream the page."
            .into();
        r.step(t).await;
        let next = r
            .machine_ends_plan(NOTHING_TO_CHANGE, RouteReason::AssigneeRunner)
            .await;
        r.step(next).await;
        let row = r.row();
        assert_eq!(row["status"], "no_change", "{}", r.story());
        assert!(row["plan_asked_again"].is_null(), "{}", r.story());
        assert!(row.to_string().contains("since 4be1c07"), "{row:#}");
        assert!(r.brief(1).await.is_none(), "{}", r.story());
        assert_eq!(r.steps(), Vec::<&str>::new(), "{}", r.story());
        assert_eq!(r.sandbox_jobs(), 0);
    });
}

/// The team's plan reviewers run where the plan is written: they go out with
/// it, their notes go back to the planner, and one that gave no answer stays
/// open on the plan. The cloud asks no model for any of it.
#[test]
fn the_teams_plan_reviewers_run_on_the_machine() {
    deep(|| async {
        let mut r = Replay::new().await;
        r.ready_machine().await;
        r.aws.store.put(
            "settings",
            &[
                ("pk", json!(TEAM)),
                ("sk", json!("SKILLREPO#fernway/playbook")),
            ],
        );
        for name in ["data", "gifts"] {
            r.aws.store.put(
                "settings",
                &[
                    ("pk", json!(TEAM)),
                    (
                        "sk",
                        json!(format!("SKILL#fernway/playbook#agents/{name}.md")),
                    ),
                    ("repo", json!("fernway/playbook")),
                    ("path", json!(format!("agents/{name}.md"))),
                    ("kind", json!("agent")),
                    ("name", json!(name)),
                    ("body", json!(format!("You know the shop's {name}."))),
                    ("rv_set", json!(true)),
                    ("rv_steps", json!(["plan"])),
                ],
            );
        }
        r.step(r.ticket(Some(ANA))).await;
        let sent = r.brief(PLAN_ROUND).await.unwrap().plan_prompt.unwrap();
        let names: Vec<&str> = sent.reviewers.iter().map(|x| x.name.as_str()).collect();
        assert_eq!(names, ["data", "gifts"], "{}", r.story());
        assert!(sent.reviewers[1]
            .instructions
            .contains("You know the shop's gifts."));
        assert!(sent.reviewers[1].question.contains("answer exactly 'none'"));

        let review = |name: &str, outcome, answer: &str| PlanReview {
            name: name.into(),
            outcome,
            answer: answer.into(),
            ..Default::default()
        };
        let reviews = vec![
            review("data", PlanReviewOutcome::Failed, ""),
            review(
                "gifts",
                PlanReviewOutcome::Answered,
                "- An empty note isn't handled",
            ),
        ];
        let next = r
            .machine_ends_plan_reviewed(&good_plan(), reviews, RouteReason::AssigneeRunner)
            .await;
        r.step(next).await;
        let again = r.brief(PLAN_ROUND).await.unwrap().plan_prompt.unwrap();
        assert!(again.ask.contains("An empty note isn't handled"));
        assert!(!again.ask.contains("reviewer data"), "not the planner's");
        assert!(again.reviewers.is_empty(), "they read it once");

        let next = r
            .machine_ends_plan(&good_plan(), RouteReason::AssigneeRunner)
            .await;
        r.step(next).await;
        assert!(r.brief(1).await.is_some(), "{}", r.story());
        assert!(
            r.story().contains("reviewer data didn't run on this plan"),
            "{}",
            r.story()
        );
        assert_eq!(r.steps(), Vec::<&str>::new(), "{}", r.story());
    });
}

/// Without anything that shows it, only that is asked for.
#[test]
fn a_plan_that_only_claims_nothing_needs_changing_is_asked_what_shows_it() {
    deep(|| async {
        let mut r = Replay::new().await;
        r.ready_machine().await;
        r.step(r.ticket(Some(ANA))).await;
        let bare = "```tasks.md\nNO_CHANGES_NEEDED: this works already\n```";
        let next = r.machine_ends_plan(bare, RouteReason::AssigneeRunner).await;
        r.step(next).await;
        let again = r.brief(PLAN_ROUND).await.unwrap().plan_prompt.unwrap().ask;
        let asked = again.split_once("found only this missing:").unwrap().1;
        let asked = asked.split_once("Don't plan again").unwrap().0;
        assert_eq!(asked.matches("\n- ").count(), 1, "{asked}");
        assert!(asked.contains("without what shows it"), "{asked}");
        let shown = "```tasks.md\nNO_CHANGES_NEEDED: done in `src/cart/summary.ts:2`\n```";
        let next = r
            .machine_ends_plan(shown, RouteReason::AssigneeRunner)
            .await;
        r.step(next).await;
        assert_eq!(r.row()["status"], "no_change", "{}", r.story());
        assert_eq!(r.steps(), Vec::<&str>::new(), "{}", r.story());
    });
}

const NOTHING_TO_CHANGE: &str = r#"```proposal.md
# Slow cart page

## Finding
Both requested changes are already on `main`, so no pull request is needed.
```

```design.md
## Current behaviour
| Request | Where it is |
|---|---|
| Cache the summary | `src/cart/summary.ts:1-3` |

## Smallest change
No change.

## Non-functional checks
### Performance
- hot_path: yes, about 9,000 requests a day (source: the page's metrics)
```

```tasks.md
NO_CHANGES_NEEDED: The summary is cached for a minute and the page streams since 4be1c07: `src/cart/summary.ts:1-3`. No request took over 2s this week.
```

```fix_location.json
{"fix_location": "code", "cause": "The page the ticket describes was changed already.", "evidence": {"basis": "code", "looked_up": ["[production metrics, 7 days] slowest cart request 1.9s"], "producer": {"kind": "code", "where": "fernway/shop:src/cart/summary.ts:1 summary"}, "environments": [{"env": "production", "proof": "", "proven": true}]}}
```"#;

/// A first plan with nothing missing stands: the machine isn't asked again.
#[test]
fn a_whole_first_plan_stands() {
    deep(|| async {
        let mut r = Replay::new().await;
        r.ready_machine().await;
        r.step(r.ticket(Some(ANA))).await;
        let next = r
            .machine_ends_plan(&good_plan(), RouteReason::AssigneeRunner)
            .await;
        r.step(next).await;
        let asked = r.brief(PLAN_ROUND).await.unwrap().plan_prompt.unwrap().ask;
        let gaps = asked.split_once("## Your plan, sent back");
        assert!(gaps.is_none(), "{}", gaps.unwrap().1);
        assert!(r.brief(1).await.is_some(), "{}", r.story());
        assert_eq!(r.steps(), Vec::<&str>::new(), "{}", r.story());
    });
}

#[test]
fn a_second_plan_that_still_lacks_something_stands_with_its_gaps() {
    deep(|| async {
        let mut r = Replay::new().await;
        r.ready_machine().await;
        r.step(r.ticket(Some(ANA))).await;
        let thin = good_plan().replace("## Smallest change", "## Change");
        let next = r
            .machine_ends_plan(&thin, RouteReason::AssigneeRunner)
            .await;
        r.step(next).await;
        assert_eq!(r.row()["plan_asked_again"], "1", "{}", r.story());
        let next = r
            .machine_ends_plan(&thin, RouteReason::AssigneeRunner)
            .await;
        r.step(next).await;
        assert!(r.brief(1).await.is_some(), "{}", r.story());
        assert_eq!(r.steps(), Vec::<&str>::new(), "{}", r.story());
    });
}

#[test]
fn a_machine_that_goes_away_before_planning_leaves_the_reading_to_the_cloud() {
    deep(|| async {
        let mut r = Replay::new().await;
        r.ready_machine().await;
        r.step(r.ticket(Some(ANA))).await;
        assert!(r.steps().is_empty());
        let next = r
            .machine_ends_plan("", RouteReason::AssigneeOfflineWaited)
            .await;
        assert_eq!(next.plan_on.as_deref(), Some("cloud:mac_busy"));
        r.step(next).await;
        let steps = r.steps();
        // The ticket is read properly before the cloud plans it.
        let at = |s: &str| steps.iter().position(|x| *x == s);
        assert!(at("triage").is_some(), "{}", r.story());
        assert!(at("triage") < at("plan"), "{}", r.story());
    });
}

#[test]
fn a_machine_asked_again_that_goes_away_keeps_its_first_plan() {
    deep(|| async {
        let mut r = Replay::new().await;
        r.ready_machine().await;
        r.step(r.ticket(Some(ANA))).await;
        let thin = good_plan().replace("## Smallest change", "## Change");
        let next = r
            .machine_ends_plan(&thin, RouteReason::AssigneeRunner)
            .await;
        r.step(next).await;
        let next = r
            .machine_ends_plan("", RouteReason::AssigneeOfflineWaited)
            .await;
        assert_eq!(next.plan_on.as_deref(), Some("draft"));
        r.step(next).await;
        assert_eq!(r.steps(), Vec::<&str>::new(), "{}", r.story());
    });
}

#[test]
fn a_cloud_run_reads_and_plans_as_before() {
    deep(|| async {
        let r = Replay::new().await;
        r.step(r.ticket(None)).await;
        let steps = r.steps();
        assert_eq!(steps.first(), Some(&"triage"), "{}", r.story());
        assert!(steps.contains(&"plan"), "{}", r.story());
    });
}

#[test]
fn planning_in_the_cloud_and_coding_on_the_machine_is_as_before() {
    deep(|| async {
        let r = Replay::new().await;
        r.ready_machine().await;
        r.aws.store.put(
            "settings",
            &[
                ("pk", json!(TEAM)),
                ("sk", json!(format!("LOCAL_PERSON#{ANA}"))),
                ("data", json!("{\"plan_here\":false}")),
            ],
        );
        r.step(r.ticket(Some(ANA))).await;
        let steps = r.steps();
        assert_eq!(steps.first(), Some(&"triage"), "{}", r.story());
        assert!(steps.contains(&"plan"), "{}", r.story());
        assert_eq!(r.row()["plan_reason"], "setting_off", "{}", r.story());
        assert_eq!(
            r.brief(1).await.map(|b| b.kind),
            Some(RoundKind::Initial),
            "{}",
            r.story()
        );
    });
}

/// The whole way, from the ticket to the merged pull request: the machine
/// plans, codes, checks and reviews. The cloud asks no model and starts no
/// sandbox; the repository's CI and a person's approval decide the merge.
#[test]
fn a_whole_run_on_a_machine_uses_no_model_and_no_sandbox_in_the_cloud() {
    deep(|| async {
        let mut r = Replay::new().await;
        r.reach_the_code().await;
        assert!(r.brief(1).await.unwrap().recheck.is_some());
        r.machine_sends(1, NOTED, Some(all_passed())).await;
        r.go_on().await;
        let (head, pull) = {
            let g = r.git.lock().unwrap();
            (g.head(), g.pull.clone())
        };
        let pull = pull.unwrap_or_else(|| panic!("no pull request\n{}", r.whole_story()));
        assert_eq!(r.git.lock().unwrap().author(&head), "Ana Moreau");
        assert!(
            pull.body.contains("shows an item's gift note"),
            "{}",
            pull.body
        );
        assert!(
            pull.body
                .contains("`npm test` (Ana Moreau's machine) | Passed"),
            "{}",
            pull.body
        );
        assert!(
            !pull.body.contains("checked again by CoderHelm"),
            "{}",
            pull.body
        );

        // CI passes, someone else approves: it merges, and not before.
        r.git.lock().unwrap().approved_by = vec!["devon-li"];
        r.merge_gate().await;
        assert!(!r.merged(), "CI is still running\n{}", r.whole_story());
        r.git.lock().unwrap().approved_by = vec![];
        r.git.lock().unwrap().ci = Some("success");
        r.go_on().await;
        r.git.lock().unwrap().pull.as_mut().unwrap().draft = false;
        r.merge_gate().await;
        assert!(!r.merged(), "no person approved\n{}", r.whole_story());
        // Another app's approval is no person's.
        r.git.lock().unwrap().approved_by = vec!["lint-helper[bot]"];
        r.merge_gate().await;
        assert!(!r.merged(), "only an app approved\n{}", r.whole_story());
        // Nor does the merge call itself trust whoever makes it.
        r.git.lock().unwrap().approved_by = vec![];
        let head = r.git.lock().unwrap().head();
        let gh = r.github();
        let direct = gh
            .merge_pull_request("fernway", "shop", 1, &head, "squash", None, &[])
            .await
            .unwrap();
        assert!(matches!(direct, MergeOutcome::NeedsPerson), "{direct:?}");
        let queued = gh
            .enqueue_pull_request("fernway", "shop", 1, &head, &[])
            .await
            .unwrap();
        assert!(matches!(queued, MergeOutcome::NeedsPerson), "{queued:?}");
        assert!(!r.merged(), "{}", r.whole_story());
        r.git.lock().unwrap().approved_by = vec!["devon-li"];
        r.merge_gate().await;
        assert!(r.merged(), "{}", r.whole_story());
        assert_eq!(
            r.git
                .lock()
                .unwrap()
                .read("main", "src/cart/summary.ts")
                .as_deref(),
            Some(NOTED),
            "main holds what the machine wrote"
        );

        assert_eq!(r.steps(), Vec::<&str>::new(), "{}", r.whole_story());
        assert_eq!(r.sandbox_jobs(), 0, "{}", r.whole_story());
        assert_eq!(r.row()["cost_usd"].as_f64().unwrap_or(0.0), 0.0);
    });
}

/// A runner from before the fresh copy sends no re-check: the cloud's
/// sandbox checks the work, as it did.
#[test]
fn an_older_runners_work_is_checked_in_the_cloud() {
    deep(|| async {
        let mut r = Replay::new().await;
        r.reach_the_code().await;
        r.machine_sends(1, NOTED, None).await;
        assert!(r.sandbox_jobs() > 0, "{}", r.whole_story());
        assert!(r.row()["progress_notes"]
            .to_string()
            .contains("an update does it on the machine"));
    });
}

impl Replay {
    /// The landing of the first code round's upload, as the gate made it.
    fn landing(&self) -> LandMessage {
        LandMessage {
            team_id: TEAM.into(),
            run_id: self.run.clone(),
            round: 1,
            epoch: 1,
            upload_key: Tables::blob_key(TEAM, &self.run, 1, "upload-1"),
            regenerate: vec![],
            flags: vec![],
            cloud: String::new(),
            tries: 0,
        }
    }

    /// Somebody commits on the run's branch, or makes it with their commit.
    fn somebody_writes(&self, path: &str, text: &str) {
        let branch = self.row()["local_branch"].as_str().unwrap().to_string();
        let mut git = self.git.lock().unwrap();
        git.somebody_writes(&branch, path, text);
    }

    fn branch_file(&self, path: &str) -> Option<String> {
        let branch = self.row()["local_branch"].as_str().unwrap().to_string();
        self.git.lock().unwrap().read(&branch, path)
    }
}

/// Somebody committed while the machine worked: nobody checked the two
/// together, so the machine's check doesn't stand for the branch.
#[test]
fn work_merged_with_somebodys_commit_is_checked_again() {
    deep(|| async {
        let mut r = Replay::new().await;
        r.reach_the_code().await;
        r.somebody_writes("notes.md", "Mind the gift note.\n");
        r.machine_sends(1, NOTED, Some(all_passed())).await;
        assert_eq!(r.branch_file("src/cart/summary.ts").as_deref(), Some(NOTED));
        assert!(r.branch_file("notes.md").is_some(), "{}", r.whole_story());
        assert!(r.sandbox_jobs() > 0, "{}", r.whole_story());
        let kept = crate::passes::local_run::machine_checks::load(&r.state, TEAM, &r.run).await;
        assert!(kept.is_none(), "{}", r.whole_story());
    });
}

/// CoderHelm checks the work, merges it with somebody's commit, and checks the
/// two together. Its worker is gone before the second check: the landing goes
/// on with that one, and the first isn't run again.
#[test]
fn a_landing_with_two_checks_goes_on_with_the_second() {
    deep(|| async {
        let mut r = Replay::new().await;
        r.reach_the_code().await;
        r.somebody_writes("notes.md", "Mind the gift note.\n");
        let landing = r.machine_uploads(1, NOTED, None, None).await;
        let branch = r.row()["local_branch"].as_str().unwrap().to_string();
        let together = format!("`{branch}` has other commits beside the machine's work, so CoderHelm checks them together.");
        r.landing_stops_at(&landing, &together).await;
        let (first, head) = (r.sandbox_jobs(), r.git.lock().unwrap().refs.clone());
        assert!(first > 0, "nothing was checked\n{}", r.whole_story());
        assert!(r.branch_file("notes.md").is_some(), "{}", r.whole_story());
        assert_eq!(r.branch_file("src/cart/summary.ts").as_deref(), Some(NOTED));

        crate::passes::local_run::land::run(&r.state, landing)
            .await
            .unwrap();
        assert_eq!(r.sandbox_jobs(), 2 * first, "{}", r.whole_story());
        assert_eq!(r.git.lock().unwrap().refs, head, "{}", r.whole_story());
        assert_eq!(r.row()["local_state"], json!("pushed"));
        assert_eq!(r.row()["local_landing"], json!(""));
    });
}

/// The landing failed after its branch moved, and the run goes on in the
/// cloud: the branch keeps the lockfile written for the work, and what
/// somebody took back since stays out.
#[test]
fn a_move_to_the_cloud_after_the_push_changes_nothing_on_the_branch() {
    use crate::passes::local_run::tick;
    deep(|| async {
        let mut r = Replay::new().await;
        let zod = ("zod/3.0.0", "sha512-real==");
        r.git.lock().unwrap().published.insert(zod.0, zod.1);
        r.reach_the_code().await;
        let lock = zod_lock("sha512-real==");
        let package = Some((WITH_ZOD, lock.clone()));
        let landing = r
            .machine_uploads(1, NOTED, Some(all_passed()), package)
            .await;
        r.landing_stops_at(&landing, "pushed").await;
        assert_eq!(r.branch_file("package-lock.json"), Some(lock.clone()));

        r.somebody_writes("src/cart/summary.ts", "export const summary = 1;\n");
        let why = RouteReason::RunnerNotReady;
        tick::to_cloud(&r.state, TEAM, &r.run, why, Some(&landing)).await;
        let text = r.branch_file("src/cart/summary.ts");
        assert_eq!(text.as_deref(), Some("export const summary = 1;\n"));
        assert_eq!(r.branch_file("package-lock.json"), Some(lock));
    });
}

/// "Check again in the cloud": the team's switch brings the sandbox back.
#[test]
fn the_teams_switch_checks_again_in_the_cloud() {
    deep(|| async {
        let mut r = Replay::new().await;
        r.reach_the_code().await;
        let store = common::agent_policy::store::DynamoStore::new(
            r.state.dynamo.clone(),
            r.state.config.settings_table_name.clone(),
        );
        let mut p = common::agent_policy::TeamPolicy::starting();
        p.local_runs.cloud_recheck = true;
        common::agent_policy::store::PolicyStore::save(&store, TEAM, &p, 0)
            .await
            .unwrap();
        r.machine_sends(1, NOTED, Some(all_passed())).await;
        assert!(r.sandbox_jobs() > 0, "{}", r.whole_story());
    });
}

const WITH_ZOD: &str =
    "{\"name\":\"shop\",\"scripts\":{\"test\":\"vitest run\"},\"dependencies\":{\"zod\":\"3.0.0\"}}\n";

fn zod_lock(hash: &str) -> String {
    json!({"name": "shop", "lockfileVersion": 3, "packages": {
        "": {"name": "shop", "dependencies": {"zod": "3.0.0"}},
        "node_modules/zod": {
            "version": "3.0.0",
            "resolved": "https://registry.npmjs.org/zod/-/zod-3.0.0.tgz",
            "integrity": hash,
        },
    }})
    .to_string()
}

/// A new dependency: the machine writes the lockfile, code finds each new
/// package in the public registry, and no sandbox runs.
#[test]
fn a_machines_lockfile_is_checked_against_the_registry_and_taken() {
    deep(|| async {
        let mut r = Replay::new().await;
        r.git
            .lock()
            .unwrap()
            .published
            .insert("zod/3.0.0", "sha512-real==");
        r.reach_the_code().await;
        let lock = zod_lock("sha512-real==");
        r.machine_sends_with(1, NOTED, Some(all_passed()), Some((WITH_ZOD, lock.clone())))
            .await;
        assert_eq!(r.sandbox_jobs(), 0, "{}", r.whole_story());
        r.go_on().await;
        let g = r.git.lock().unwrap();
        let branch = g.pull.as_ref().expect("a pull request").branch.clone();
        assert_eq!(g.read(&branch, "package-lock.json"), Some(lock));
        drop(g);
        assert_eq!(r.sandbox_jobs(), 0, "{}", r.whole_story());
        assert_eq!(r.steps(), Vec::<&str>::new(), "{}", r.whole_story());
    });
}

/// A hash the registry doesn't publish is never taken: the lockfile is
/// written again in the sandbox, and the log says why.
#[test]
fn a_lockfile_the_registry_doesnt_publish_is_never_taken() {
    deep(|| async {
        let mut r = Replay::new().await;
        r.git
            .lock()
            .unwrap()
            .published
            .insert("zod/3.0.0", "sha512-real==");
        r.reach_the_code().await;
        let lock = zod_lock("sha512-forged==");
        r.machine_sends_with(1, NOTED, Some(all_passed()), Some((WITH_ZOD, lock.clone())))
            .await;
        assert!(r.sandbox_jobs() > 0, "{}", r.whole_story());
        assert!(
            r.row()["progress_notes"]
                .to_string()
                .contains("isn't what the public registry publishes"),
            "{}",
            r.whole_story()
        );
        let g = r.git.lock().unwrap();
        assert!(g.every_text("package-lock.json").iter().all(|t| *t != lock));
    });
}

/// The base's change of the line the run's change is on.
const TRIMMED: &str = "export function summary(cart: Cart): string[] {\n  return cart.lines.map((l) => l.name.trim());\n}\n";
/// Both, as the machine settles it.
const BOTH: &str = "export function summary(cart: Cart): string[] {\n  return cart.lines.flatMap((l) => (l.note ? [l.name.trim(), l.note] : [l.name.trim()]));\n}\n";

impl Replay {
    /// A run whose pull request is open and conflicts with the base: the
    /// base's new commit.
    async fn conflicting(&mut self) -> String {
        self.reach_the_code().await;
        self.machine_sends(1, NOTED, Some(all_passed())).await;
        self.go_on().await;
        self.git.lock().unwrap().ci = Some("success");
        self.go_on().await;
        let base = self
            .git
            .lock()
            .unwrap()
            .main_moves("src/cart/summary.ts", TRIMMED);
        assert!(
            crate::passes::resume::start_conflict_round(&self.state, TEAM, 7, "fernway", "shop", 1)
                .await,
            "{}",
            self.whole_story()
        );
        base
    }

    /// The machine settles the conflict round and sends its files.
    async fn machine_settles(&self, round: u32, text: &str) -> Result<(), String> {
        let landing = self.machine_uploads_merge(round, text).await;
        crate::passes::local_run::land::run(&self.state, landing)
            .await
            .map_err(|e| e.to_string())
    }

    /// The same files taken by the gate, their landing not started.
    async fn machine_uploads_merge(&self, round: u32, text: &str) -> LandMessage {
        use base64::Engine;
        let t = self.tables();
        let brief = self.brief(round).await.unwrap();
        let now = chrono::Utc::now().timestamp();
        let lease = t
            .claim_lease(TEAM, &self.run, "device:mbp", round, brief.kind, now, &[])
            .await
            .unwrap()
            .expect("the machine takes the conflict");
        let key = Tables::blob_key(TEAM, &self.run, round, "upload-1");
        let work = Accepted {
            base_sha: brief.base_sha.clone(),
            repo: "fernway/shop".into(),
            installation_id: 7,
            person_id: ANA.into(),
            commits: vec![AcceptedCommit {
                message: "Merge the base branch".into(),
                files: vec![FileChange {
                    path: "src/cart/summary.ts".into(),
                    mode: crate::clients::git_mode::FILE.into(),
                    content_b64: Some(base64::engine::general_purpose::STANDARD.encode(text)),
                }],
            }],
            recheck: Some(all_passed()),
            lockfiles: Default::default(),
        };
        t.put_blob(&key, &work).await.unwrap();
        let landing = LandMessage {
            team_id: TEAM.into(),
            run_id: self.run.clone(),
            round,
            epoch: lease.epoch,
            upload_key: key,
            regenerate: vec![],
            flags: vec![],
            cloud: String::new(),
            tries: 0,
        };
        self.keep_landing(&landing).await;
        landing
    }

    /// The landing kept on the run, as the gate keeps it.
    async fn keep_landing(&self, m: &LandMessage) {
        use aws_sdk_dynamodb::types::AttributeValue;
        let text = AttributeValue::S(serde_json::to_string(m).unwrap());
        let t = self.tables();
        let epoch = AttributeValue::N(m.epoch.to_string());
        let mut sets = vec![("local_landing", text), ("local_landing_epoch", epoch)];
        let kind = self.brief(m.round).await.unwrap().kind;
        if common::local_runs::sent::goes_on(kind) {
            // And what the round sent before, as after a failed write.
            let so_far = Tables::blob_key(TEAM, &self.run, m.round, "checkpoint-1");
            let work: Option<Value> = t.blob(&m.upload_key).await.unwrap();
            t.put_blob(&so_far, &work.unwrap()).await.unwrap();
            let open = [m.upload_key.as_str(), so_far.as_str()];
            sets.push(common::local_runs::sent::opened(&open));
        }
        t.set_run(TEAM, &self.run, &sets).await.unwrap();
    }

    /// Its worker stops at the write of `step` and is gone; its lease ran out.
    async fn landing_stops_at(&self, m: &LandMessage, step: &str) {
        use aws_sdk_dynamodb::types::AttributeValue;
        let held = self.aws.store.stop_update(step);
        tokio::select! {
            _ = crate::passes::local_run::land::run(&self.state, m.clone()) => {
                panic!("never wrote {step}\n{}", self.whole_story())
            }
            _ = held.came.notified() => {}
        }
        let past = AttributeValue::N((chrono::Utc::now().timestamp() - 1).to_string());
        let t = self.tables();
        t.set_run(TEAM, &self.run, &[("lease_until", past)])
            .await
            .unwrap();
    }
}

/// The worker stopped after it pushed the merge: picked up again, the merge
/// is recognised and nothing is pushed twice.
#[test]
fn a_merge_whose_landing_stopped_is_landed_once() {
    deep(|| async {
        let mut r = Replay::new().await;
        r.conflicting().await;
        let before = r.git.lock().unwrap().head();
        r.go_on().await;
        assert!(r.brief(2).await.is_some(), "{}", r.whole_story());
        let landing = r.machine_uploads_merge(2, BOTH).await;
        r.landing_stops_at(&landing, "pushed").await;
        let head = r.git.lock().unwrap().head();
        assert_ne!(head, before, "nothing was pushed\n{}", r.whole_story());
        crate::passes::local_run::land::run(&r.state, landing)
            .await
            .unwrap();
        assert_eq!(r.git.lock().unwrap().head(), head, "{}", r.whole_story());
        assert_eq!(r.row()["local_state"], json!("pushed"));
        assert_eq!(r.row()["local_landing"], json!(""));
    });
}

/// Both sides changed one line: the machine settles it, CoderHelm makes the
/// merge commit from both sides, and no model or sandbox runs in the cloud.
#[test]
fn a_conflict_with_the_base_is_settled_on_the_machine() {
    deep(|| async {
        let mut r = Replay::new().await;
        let base = r.conflicting().await;
        let before = r.git.lock().unwrap().head();
        r.go_on().await;
        let brief = r
            .brief(2)
            .await
            .unwrap_or_else(|| panic!("no conflict round\n{}", r.whole_story()));
        assert_eq!(
            brief.kind,
            common::local_runs::api::run::RoundKind::Conflict
        );
        let ask = brief.fix.unwrap().merge.unwrap();
        assert_eq!(ask.base_sha, base);
        assert_eq!(ask.files, vec!["src/cart/summary.ts"]);
        assert_eq!(
            r.git.lock().unwrap().head(),
            before,
            "nothing is pushed before the machine settles it"
        );

        r.a_machine_began(2, RoundKind::Conflict).await;
        r.machine_settles(2, BOTH)
            .await
            .unwrap_or_else(|e| panic!("{e}\n{}", r.whole_story()));
        assert_eq!(r.rounds()[0].state, "done", "{}", r.whole_story());
        {
            let g = r.git.lock().unwrap();
            let branch = g.pull.as_ref().unwrap().branch.clone();
            assert_eq!(
                g.read(&branch, "src/cart/summary.ts").as_deref(),
                Some(BOTH)
            );
            assert_eq!(g.parents(&g.head()), vec![before, base]);
        }
        assert_eq!(r.steps(), Vec::<&str>::new(), "{}", r.whole_story());
        assert_eq!(r.sandbox_jobs(), 0, "{}", r.whole_story());
    });
}

/// Text that still has a conflict marker is never merged.
#[test]
fn a_merge_the_machine_left_open_is_never_pushed() {
    deep(|| async {
        let mut r = Replay::new().await;
        r.conflicting().await;
        r.go_on().await;
        let before = r.git.lock().unwrap().head();
        let open = format!("<<<<<<< HEAD\n{NOTED}=======\n{TRIMMED}>>>>>>> base\n");
        let _ = r.machine_settles(2, &open).await;
        let head = r.git.lock().unwrap().head();
        assert_eq!(head, before, "{}", r.whole_story());
    });
}

/// A runner from before these rounds is never offered one: the cloud
/// settles the conflict, and the log says so.
#[test]
fn an_older_runners_conflict_is_settled_in_the_cloud() {
    deep(|| async {
        let mut r = Replay::new().await;
        r.conflicting().await;
        r.ready_with("0.1.12").await;
        r.go_on().await;
        assert!(r.brief(2).await.is_none(), "{}", r.whole_story());
        assert!(
            r.row()["progress_notes"]
                .to_string()
                .contains("settling the conflict with the base branch"),
            "{}",
            r.whole_story()
        );
    });
}

/// A ticket that names no repository, in a team with two of them.
async fn two_repositories() -> (Replay, TicketMessage) {
    let r = Replay::new().await;
    r.git.lock().unwrap().mail = Some(Box::new(Git::named("mail")));
    r.aws.store.put(
        "repos",
        &[
            ("pk", json!(TEAM)),
            ("sk", json!("REPO#fernway/mail")),
            ("repo_name", json!("fernway/mail")),
            ("enabled", json!(true)),
        ],
    );
    let mut t = r.ticket(Some(ANA));
    t.repo_owner = String::new();
    t.repo_name = String::new();
    (r, t)
}

/// The other of the team's two repositories.
fn other(repo: &str) -> &'static str {
    match repo {
        "fernway/shop" => "fernway/mail",
        _ => "fernway/shop",
    }
}

/// The plan, by a planner that knows the team has a second repository.
fn plan_beside_another() -> String {
    good_plan().replace(
        "\"evidence\": {\"basis\": \"feature\"}}",
        "\"evidence\": {\"basis\": \"feature\"}, \"habits\": {\"no_outside_use\": \"`summary` is called only inside its own repository.\"}}",
    )
}

/// Which repository a ticket belongs in is settled by the planner on the
/// machine: the cloud asks no model, and the code goes where it said.
#[test]
fn the_planner_on_the_machine_settles_which_repository() {
    deep(|| async {
        let (mut r, t) = two_repositories().await;
        r.ready_machine().await;
        r.step(t).await;
        let first = r
            .brief(PLAN_ROUND)
            .await
            .unwrap_or_else(|| panic!("no plan round\n{}", r.whole_story()));
        let ask = first.plan_prompt.unwrap().ask;
        assert!(ask.contains("## Which repository"), "{ask}");
        for repo in ["- fernway/shop", "- fernway/mail"] {
            assert!(ask.contains(repo), "{repo}\n{ask}");
        }
        assert_eq!(r.steps(), Vec::<&str>::new(), "{}", r.story());

        let there = other(&first.repo);
        let plan = format!("WORK_REPO: {there}\n\n{}", plan_beside_another());
        let next = r
            .machine_ends_plan(&plan, RouteReason::AssigneeRunner)
            .await;
        r.step(next).await;
        assert_eq!(r.row()["repo"], json!(there), "{}", r.story());
        let code = r
            .brief(1)
            .await
            .unwrap_or_else(|| panic!("no code round\n{}", r.whole_story()));
        assert_eq!(code.repo, there);
        assert_eq!(r.steps(), Vec::<&str>::new(), "{}", r.story());
        assert_eq!(r.sandbox_jobs(), 0);
    });
}

/// The planner only names the repository, because it couldn't read it: the
/// machine plans it there, and isn't asked which one again.
#[test]
fn a_named_repository_is_planned_from_the_start_there() {
    deep(|| async {
        let (mut r, t) = two_repositories().await;
        r.ready_machine().await;
        r.step(t).await;
        let there = other(&r.brief(PLAN_ROUND).await.unwrap().repo);
        let next = r
            .machine_ends_plan(&format!("WORK_REPO: {there}"), RouteReason::AssigneeRunner)
            .await;
        r.step(next).await;
        let again = r.brief(PLAN_ROUND).await.unwrap();
        assert_eq!(again.repo, there, "{}", r.story());
        let ask = again.plan_prompt.unwrap().ask;
        assert!(!ask.contains("## Which repository"), "{ask}");
        assert_eq!(r.steps(), Vec::<&str>::new(), "{}", r.story());
    });
}

/// The machine went away before it planned: the cloud plans, so the cloud
/// chooses the repository too, once, before it reads anything.
#[test]
fn without_the_machine_the_cloud_chooses_the_repository() {
    deep(|| async {
        let (mut r, t) = two_repositories().await;
        r.ready_machine().await;
        r.step(t).await;
        assert_eq!(r.steps(), Vec::<&str>::new(), "{}", r.story());
        let next = r
            .machine_ends_plan("", RouteReason::AssigneeOfflineWaited)
            .await;
        r.step(next).await;
        let steps = r.steps();
        assert_eq!(steps.first(), Some(&"repository"), "{}", r.story());
        let chosen = steps.iter().filter(|s| **s == "repository").count();
        assert_eq!(chosen, 1, "{}", r.story());
        assert!(steps.contains(&"plan"), "{}", r.story());
    });
}

/// The same plan, its tasks in two repositories.
fn plan_of_two() -> String {
    let both = "```tasks.md\n## fernway/shop\n- [ ] `src/cart/summary.ts`: [modify] Add the gift note under the item's name in `summary`\n- [ ] `src/cart/summary.test.ts`: [modify] Cover an item with a gift note and one without\n\n## fernway/mail\n- [ ] `src/cart/summary.ts`: [modify] Add the gift note under the item's name in `summary`\n- [ ] `src/cart/summary.test.ts`: [modify] Cover an item with a gift note and one without\n```";
    let p = good_plan();
    let from = p.find("```tasks.md").unwrap();
    let to = from + p[from + 3..].find("```").unwrap() + 6;
    // The team has other repositories: the plan says who else uses the change.
    format!("{}{both}{}", &p[..from], &p[to..]).replace(
        "\"evidence\": {\"basis\": \"feature\"}}",
        "\"evidence\": {\"basis\": \"feature\"}, \"habits\": {\"no_outside_use\": \"`summary` is called only inside its own repository.\"}}",
    )
}

/// A ticket across two repositories, its work done and checked on the
/// machine; its landing hasn't started.
async fn two_repositories_done() -> (Replay, LandMessage) {
    use base64::Engine;
    use common::local_runs::store::PartUpload;
    let mut r = Replay::new().await;
    r.git.lock().unwrap().mail = Some(Box::new(Git::named("mail")));
    r.aws.store.put(
        "repos",
        &[
            ("pk", json!(TEAM)),
            ("sk", json!("REPO#fernway/mail")),
            ("repo_name", json!("fernway/mail")),
            ("enabled", json!(true)),
        ],
    );
    r.ready_machine().await;
    r.step(r.ticket(Some(ANA))).await;
    let next = r
        .machine_ends_plan(&plan_of_two(), RouteReason::AssigneeRunner)
        .await;
    r.step(next).await;
    let asked = r.brief(PLAN_ROUND).await.unwrap().plan_prompt.unwrap().ask;
    let gaps = asked.split_once("## Your plan, sent back");
    assert!(gaps.is_none(), "{}", gaps.unwrap().1);
    let brief = r
        .brief(1)
        .await
        .unwrap_or_else(|| panic!("no code round\n{}", r.whole_story()));
    assert_eq!(brief.repo, "fernway/shop");
    assert_eq!(brief.parts.len(), 1);
    assert!(brief.recheck.is_some() && brief.parts[0].recheck.is_some());

    let t = r.tables();
    let now = chrono::Utc::now().timestamp();
    let lease = t
        .claim_lease(TEAM, &r.run, "device:mbp", 1, brief.kind, now, &[])
        .await
        .unwrap()
        .expect("the machine takes the round");
    let work = |repo: &str, base: &str| {
        Accepted {
        base_sha: base.into(),
        repo: repo.into(),
        installation_id: 7,
        person_id: ANA.into(),
        commits: vec![AcceptedCommit {
            message: "Show the gift note".into(),
            files: [
                ("src/cart/summary.ts", NOTED),
                (
                    "src/cart/summary.test.ts",
                    "import { summary } from \"./summary\";\ntest(\"names\", () => {});\ntest(\"shows the note\", () => {});\n",
                ),
            ]
            .into_iter()
            .map(|(path, text)| FileChange {
                path: path.into(),
                mode: crate::clients::git_mode::FILE.into(),
                content_b64: Some(base64::engine::general_purpose::STANDARD.encode(text)),
            })
            .collect(),
        }],
        recheck: Some(all_passed()),
        lockfiles: Default::default(),
    }
    };
    let part = &brief.parts[0];
    t.put_blob(
        &Tables::part_key(TEAM, &r.run, 1, &part.repo),
        &PartUpload {
            accepted: work(&part.repo, &part.base_sha),
            regenerate: vec![],
            flags: vec![],
        },
    )
    .await
    .unwrap();
    let key = Tables::blob_key(TEAM, &r.run, 1, "upload-1");
    t.put_blob(&key, &work("fernway/shop", &brief.base_sha))
        .await
        .unwrap();
    let landing = LandMessage {
        team_id: TEAM.into(),
        run_id: r.run.clone(),
        round: 1,
        epoch: lease.epoch,
        upload_key: key,
        regenerate: vec![],
        flags: vec![],
        cloud: String::new(),
        tries: 0,
    };
    r.keep_landing(&landing).await;
    (r, landing)
}

/// Somebody commits on the run's branch in the other repository before the
/// work gets there. The branch, and their commit.
async fn somebody_writes_in_mail(r: &Replay, path: &str, text: &str) -> (String, String) {
    let key = crate::passes::local_run::multi::landings_key(TEAM, &r.run, 1);
    let on: Vec<crate::passes::local_run::multi::Landing> =
        r.tables().blob(&key).await.unwrap().unwrap();
    let branch = &on.iter().find(|l| l.repo == "fernway/mail").unwrap().branch;
    let mut g = r.git.lock().unwrap();
    let theirs = g.mail.as_mut().unwrap().somebody_writes(branch, path, text);
    (branch.clone(), theirs)
}

/// What the machine found in one repository, as the run's later steps read it.
async fn checked_there(r: &Replay, repo: &str) -> bool {
    use crate::passes::local_run::machine_checks::load_in;
    load_in(&r.state, TEAM, &r.run, repo).await.is_some()
}

/// The work clashes with a commit in one of two repositories: the cloud goes
/// on with the run, so what the machine found stands for neither.
#[test]
fn a_clash_in_one_of_two_repositories_ends_the_machines_checks() {
    deep(|| async {
        let (r, landing) = two_repositories_done().await;
        let path = "src/cart/summary.ts";
        let (branch, theirs) =
            somebody_writes_in_mail(&r, path, "export const summary = 1;\n").await;
        crate::passes::local_run::land::run(&r.state, landing)
            .await
            .unwrap();
        {
            let g = r.git.lock().unwrap();
            let mail = g.mail.as_ref().unwrap();
            assert_eq!(mail.refs[&format!("heads/{branch}")], theirs);
        }
        for repo in ["fernway/mail", "fernway/shop"] {
            assert!(
                !checked_there(&r, repo).await,
                "{repo}\n{}",
                r.whole_story()
            );
        }
    });
}

/// The work went on one repository's branch with somebody's commit, and what
/// comes after may end in anything, a red check too: the branch is the run's
/// already, so the cloud goes on there and not on a second one.
#[test]
fn a_branch_that_got_the_work_is_the_runs_before_its_checks_end() {
    deep(|| async {
        let (r, landing) = two_repositories_done().await;
        let (branch, _) = somebody_writes_in_mail(&r, "notes.md", "A note.\n").await;
        let said = format!("`{branch}` has other commits beside the machine's work, so CoderHelm checks them together.");
        let held = r.aws.store.stop_update(&said);
        tokio::select! {
            _ = crate::passes::local_run::land::run(&r.state, landing) => {
                panic!("never checked the two together\n{}", r.whole_story())
            }
            _ = held.came.notified() => {}
        }
        let at = crate::passes::load_repo_checkpoint(&r.state, TEAM, &r.run, "fernway", "mail");
        let at = at.await.map(|(pass, on, _)| (pass, on));
        assert_eq!(at, Some(("implement_started".into(), branch)));
    });
}

/// Somebody committed on one repository's branch while the machine worked:
/// their commit stays, with the work on top.
#[test]
fn a_commit_in_one_of_two_repositories_stays() {
    deep(|| async {
        let (r, landing) = two_repositories_done().await;
        let (branch, theirs) = somebody_writes_in_mail(&r, "notes.md", "A note.\n").await;
        crate::passes::local_run::land::run(&r.state, landing)
            .await
            .unwrap();
        {
            let mut g = r.git.lock().unwrap();
            let at = format!("/repos/fernway/mail/compare/{theirs}...{branch}");
            assert_eq!(g.answer("GET", &at, b"").1["status"], json!("ahead"));
            let mail = g.mail.as_ref().unwrap();
            let text = mail.read(&branch, "src/cart/summary.ts");
            assert_eq!(text.as_deref(), Some(NOTED));
        }
        // Nobody checked the two together there, so the machine's check
        // stands only for the other repository.
        assert!(!checked_there(&r, "fernway/mail").await);
        assert!(checked_there(&r, "fernway/shop").await);
        assert!(r.sandbox_jobs() > 0, "{}", r.whole_story());
    });
}

/// A ticket across two repositories: each was checked in its own fresh copy
/// on the machine, so the cloud opens both pull requests with no model and
/// no sandbox.
#[test]
fn a_ticket_across_two_repositories_is_checked_on_the_machine_in_each() {
    deep(|| async {
        let (mut r, landing) = two_repositories_done().await;
        r.a_machine_began(1, RoundKind::Initial).await;
        crate::passes::local_run::land::run(&r.state, landing)
            .await
            .unwrap();
        assert_eq!(r.rounds()[0].state, "done", "{}", r.whole_story());
        r.go_on().await;
        let story = r.whole_story();
        {
            let g = r.git.lock().unwrap();
            let mail = g.mail.as_ref().unwrap();
            for (name, of) in [("shop", &*g), ("mail", &**mail)] {
                let pull = of
                    .pull
                    .as_ref()
                    .unwrap_or_else(|| panic!("no pull request in {name}\n{story}"));
                assert_eq!(
                    of.read(&pull.branch, "src/cart/summary.ts").as_deref(),
                    Some(NOTED)
                );
            }
        }
        assert_eq!(r.sandbox_jobs(), 0, "{}", r.whole_story());
        assert_eq!(r.steps(), Vec::<&str>::new(), "{}", r.whole_story());
    });
}

/// The machine had the message and built one of the two repositories: the
/// other's coder still gets it, and it is followed after that.
#[test]
fn a_message_is_followed_only_where_the_machine_built() {
    deep(|| async {
        let (mut r, landing) = two_repositories_done().await;
        let runs = r.state.config.runs_table_name.clone();
        let db = (&r.state.dynamo, runs.as_str());
        let word = [wrote("Show it in italics")];
        let kept = common::steer::keep_carried(db.0, db.1, TEAM, &r.run, &word).await;
        assert_eq!(kept.unwrap().len(), 1);
        r.machine_reads_the_brief().await;
        let key = Tables::part_key(TEAM, &r.run, 1, "fernway/mail");
        let t = r.tables();
        let mut part: common::local_runs::store::PartUpload = t.blob(&key).await.unwrap().unwrap();
        part.accepted.commits.clear();
        t.put_blob(&key, &part).await.unwrap();
        crate::passes::local_run::land::run(&r.state, landing)
            .await
            .unwrap();
        let word = r.messages().remove(0);
        assert!(word.unread(), "{word:?}");
        assert_eq!(word.had_in, ["fernway/shop"]);
        r.codes_the_plan(NOTED, "Show the gift note");
        r.go_on().await;
        let word = r.messages().remove(0);
        assert_eq!(word.had_in, ["fernway/shop", "fernway/mail"]);
        assert!(!word.done_at.is_empty(), "{word:?}\n{}", r.whole_story());
    });
}

/// The worker stopped once the first repository's branch had moved: picked up
/// again, that branch stays as it is, the second lands, and both pull requests
/// open.
#[test]
fn two_repositories_whose_landing_stopped_between_them_both_land() {
    deep(|| async {
        let (mut r, landing) = two_repositories_done().await;
        let key = crate::passes::local_run::multi::landings_key(TEAM, &r.run, 1);
        let on: Vec<crate::passes::local_run::multi::Landing> =
            r.tables().blob(&key).await.unwrap().unwrap();
        let at = |r: &Replay, repo: &str| {
            let l = on.iter().find(|l| l.repo == repo).unwrap();
            let path = format!("/repos/{repo}/git/ref/heads/{}", l.branch);
            let mut g = r.git.lock().unwrap();
            g.answer("GET", &path, b"").1["object"]["sha"].clone()
        };
        let mail = at(&r, "fernway/mail");
        r.landing_stops_at(&landing, "implement").await;
        let shop = at(&r, "fernway/shop");
        assert!(shop.is_string(), "{}", r.whole_story());
        assert_eq!(at(&r, "fernway/mail"), mail, "the second had moved");
        crate::passes::local_run::land::run(&r.state, landing)
            .await
            .unwrap();
        assert_eq!(at(&r, "fernway/shop"), shop, "{}", r.whole_story());
        assert_ne!(at(&r, "fernway/mail"), mail, "{}", r.whole_story());
        assert_eq!(r.row()["local_landing"], json!(""));
        r.go_on().await;
        let story = r.whole_story();
        {
            let g = r.git.lock().unwrap();
            let mail = g.mail.as_ref().unwrap();
            for (name, of) in [("shop", &*g), ("mail", &**mail)] {
                let pull = of
                    .pull
                    .as_ref()
                    .unwrap_or_else(|| panic!("no pull request in {name}\n{story}"));
                assert_eq!(
                    of.read(&pull.branch, "src/cart/summary.ts").as_deref(),
                    Some(NOTED)
                );
            }
        }
        assert_eq!(r.sandbox_jobs(), 0, "{}", r.whole_story());
        assert_eq!(r.steps(), Vec::<&str>::new(), "{}", r.whole_story());
    });
}

impl Replay {
    /// Ana took the first code round over, pushed `text` to the run's branch
    /// and gave the run back; the run's branch.
    async fn given_back_by_branch(&mut self, text: &str) -> String {
        self.reach_the_code().await;
        self.gives_the_code_back(text).await
    }

    /// The same, once the round waits for the machine.
    async fn gives_the_code_back(&mut self, text: &str) -> String {
        let branch = self.row()["local_branch"].as_str().unwrap().to_string();
        assert!(!branch.is_empty(), "{}", self.story());
        let summary = "src/cart/summary.ts";
        self.git
            .lock()
            .unwrap()
            .somebody_writes(&branch, summary, text);
        let text = |v: &str| aws_sdk_dynamodb::types::AttributeValue::S(v.into());
        let given = common::local_runs::given::BRANCH;
        // The step before the machine's round was queued well before.
        let earlier = (chrono::Utc::now() - chrono::Duration::hours(1)).to_rfc3339();
        // The takeover says which round it was, and takes it off the queue.
        let round = aws_sdk_dynamodb::types::AttributeValue::N("1".into());
        let sets = [
            ("local_state", text("running")),
            (given, text(&branch)),
            ("step_queued_at", text(&earlier)),
            ("local_round", round),
            ("local_round_kind", text("initial")),
        ];
        let t = self.tables();
        t.set_run(TEAM, &self.run, &sets).await.unwrap();
        t.delete_work(TEAM, ANA, &self.run).await.unwrap();
        self.taken = self.aws.store.sent().len();
        branch
    }

    fn given(&self) -> common::local_runs::TickMessage {
        common::local_runs::TickMessage {
            team_id: TEAM.into(),
            run_id: self.run.clone(),
            round: 1,
            tick: common::local_runs::Tick::GivenBack,
        }
    }

    /// The steps queued since the run was given back.
    fn steps_queued(&self) -> usize {
        let sent = self.aws.store.sent();
        sent[self.taken..]
            .iter()
            .filter(|b| matches!(serde_json::from_str(b), Ok(WorkerMessage::Ticket(_))))
            .count()
    }

    /// The looks at a given-back run queued since the queue held `from`.
    fn looks_queued(&self, from: usize) -> usize {
        let look = |b: &String| {
            let v: Value = serde_json::from_str(b).unwrap_or(Value::Null);
            v["type"] == json!("LocalTick") && v["tick"]["what"] == json!("given_back")
        };
        self.aws.store.sent()[from..]
            .iter()
            .filter(|b| look(b))
            .count()
    }

    /// `m` as the queue delivers it: whether it is done with (an event that
    /// fails is delivered again), and the AWS stand-in after it.
    async fn delivered(self, m: &WorkerMessage) -> (bool, crate::fake_aws::Fake) {
        let event = json!({"Records": [{"body": serde_json::to_string(m).unwrap()}]});
        let event = serde_json::from_value(event).unwrap();
        let event = lambda_runtime::LambdaEvent::new(event, lambda_runtime::Context::default());
        let Replay { state, aws, .. } = self;
        let done = crate::handle_sqs(Arc::new(state), event).await.is_ok();
        (done, aws)
    }

    /// The run's own branches: the base isn't one.
    fn branches(&self) -> Vec<String> {
        let g = self.git.lock().unwrap();
        let heads = g.refs.keys().filter_map(|r| r.strip_prefix("heads/"));
        heads.filter(|b| *b != "main").map(String::from).collect()
    }
}

/// A first code round given back with the person's commits on its branch:
/// the run goes on there, once, and on no second branch.
#[test]
fn a_run_given_back_by_branch_goes_on_from_the_persons_commits() {
    use crate::passes::local_run::tick;
    deep(|| async {
        let mut r = Replay::new().await;
        let branch = r.given_back_by_branch(NOTED).await;
        // The message came twice, at the same moment and once more later.
        let (a, b) = tokio::join!(
            tick::run(&r.state, r.given()),
            tick::run(&r.state, r.given())
        );
        assert!(a.is_ok() && b.is_ok(), "{a:?} {b:?}\n{}", r.whole_story());
        tick::run(&r.state, r.given()).await.unwrap();
        assert_eq!(r.steps_queued(), 1, "{}", r.whole_story());
        let row = r.row();
        assert_eq!(row["executor"], json!("cloud"), "{}", r.whole_story());
        assert_eq!(row[common::local_runs::given::BRANCH], json!(""));

        let next = r.next();
        r.step(next).await;
        assert_eq!(
            r.branches(),
            std::slice::from_ref(&branch),
            "{}",
            r.whole_story()
        );
        let row = r.row();
        assert_eq!(row["executor"], json!("cloud"), "never the machine's again");
        let text = r.git.lock().unwrap().read(&branch, "src/cart/summary.ts");
        assert_eq!(text.as_deref(), Some(NOTED), "{}", r.whole_story());
    });
}

/// The start queued the run's step and its worker stopped before it said
/// so: the next message only says it. One that queued nothing starts again.
#[test]
fn a_start_that_stopped_halfway_is_finished_once() {
    use crate::passes::local_run::tick;
    use common::local_runs::given;
    deep(|| async {
        let mut r = Replay::new().await;
        let branch = r.given_back_by_branch(NOTED).await;
        let (t, now) = (r.tables(), chrono::Utc::now().timestamp());
        let num = |v: i64| aws_sdk_dynamodb::types::AttributeValue::N(v.to_string());
        let begun = now - given::START_SECS - 60;
        let cloud = aws_sdk_dynamodb::types::AttributeValue::S("cloud".into());
        let sets = [(given::START_AT, num(begun)), ("executor", cloud)];
        t.set_run(TEAM, &r.run, &sets).await.unwrap();
        tick::run(&r.state, r.given()).await.unwrap();
        assert_eq!(r.steps_queued(), 1, "{}", r.whole_story());

        let kept = aws_sdk_dynamodb::types::AttributeValue::S(branch);
        let sets = [(given::START_AT, num(begun)), (given::BRANCH, kept)];
        t.set_run(TEAM, &r.run, &sets).await.unwrap();
        tick::run(&r.state, r.given()).await.unwrap();
        assert_eq!(r.steps_queued(), 1, "{}", r.whole_story());
        assert_eq!(r.row()[given::BRANCH], json!(""), "{}", r.whole_story());
    });
}

/// Kept work of a taken-over run, as a round of `kind` saved it: `path` with
/// `text`, started from its branch, or from main without one. Answers the branch and the work's key.
async fn keeps(r: &Replay, kind: &str, path: &str, text: &str) -> (String, String) {
    use base64::Engine;
    let branch = r.row()["local_branch"].as_str().unwrap().to_string();
    let key = Tables::blob_key(TEAM, &r.run, 1, "checkpoint");
    let base = {
        let refs = &r.git.lock().unwrap().refs;
        let of = refs.get(&format!("heads/{branch}"));
        of.unwrap_or(&refs["heads/main"]).clone()
    };
    let work = Accepted {
        base_sha: base,
        repo: "fernway/shop".into(),
        installation_id: 7,
        person_id: ANA.into(),
        commits: vec![AcceptedCommit {
            message: "SHOP-42: work so far".into(),
            files: vec![FileChange {
                path: path.into(),
                mode: crate::clients::git_mode::FILE.into(),
                content_b64: Some(base64::engine::general_purpose::STANDARD.encode(text)),
            }],
        }],
        ..Default::default()
    };
    r.tables().put_blob(&key, &work).await.unwrap();
    let text = |v: &str| aws_sdk_dynamodb::types::AttributeValue::S(v.into());
    let sets = [
        ("local_state", text("taken_over")),
        ("local_round_kind", text(kind)),
        ("local_checkpoint", text(&key)),
    ];
    r.tables().set_run(TEAM, &r.run, &sets).await.unwrap();
    (branch, key)
}

fn put_own(r: &Replay, branch: &str, key: &str) -> common::local_runs::given::PutKept {
    common::local_runs::given::PutKept {
        team_id: TEAM.into(),
        run_id: r.run.clone(),
        key: key.into(),
        branch: branch.into(),
        own: true,
    }
}

/// A fix round's kept work goes beside what CoderHelm committed on the pull
/// request's branch since, never in its place.
#[test]
fn kept_work_of_a_fix_round_takes_nothing_off_the_pull_request() {
    use crate::passes::local_run::{hand_off::OFFERED_HEAD, tick};
    deep(|| async {
        let mut r = Replay::new().await;
        r.reach_the_code().await;
        let (branch, key) = keeps(&r, "ci_fix", "src/cart/summary.ts", NOTED).await;
        let newer = ("src/cart/newer.ts", "export const newer = 1;\n");
        let head = {
            let mut g = r.git.lock().unwrap();
            g.coderhelm_writes(&branch, newer, "SHOP-42: Answer the review");
            g.refs[&format!("heads/{branch}")].clone()
        };
        let at = aws_sdk_dynamodb::types::AttributeValue::S(head);
        let sets = [(OFFERED_HEAD, at)];
        r.tables().set_run(TEAM, &r.run, &sets).await.unwrap();
        let put = tick::put_kept(&r.state, &put_own(&r, &branch, &key)).await;
        assert_eq!(put, Ok(true), "{}", r.story());
        let read = |p: &str| r.git.lock().unwrap().read(&branch, p);
        assert_eq!(read(newer.0).as_deref(), Some(newer.1));
        assert_eq!(read("src/cart/summary.ts").as_deref(), Some(NOTED));
    });
}

/// What a person asked for in their review is theirs to decide: nothing of
/// that round's work is left out, also not where it changes a fix the checks
/// needed.
#[test]
fn kept_work_of_a_persons_review_goes_on_the_branch_whole() {
    use crate::passes::local_run::tick;
    deep(|| async {
        for (kind, whole) in [("human_review", true), ("review_fix", false)] {
            let mut r = Replay::new().await;
            r.reach_the_code().await;
            let path = "src/cart/limit.ts";
            let theirs = "export const limit = 60;\nexport const asked = true;\n";
            let branch = r.row()["local_branch"].as_str().unwrap().to_string();
            {
                let mut g = r.git.lock().unwrap();
                let fix = "SHOP-42: Fix the failing checks";
                g.coderhelm_writes(
                    &branch,
                    (path, "export const limit = 60;\n"),
                    "SHOP-42: Cart",
                );
                g.coderhelm_writes(&branch, (path, "export const limit = 80;\n"), fix);
                g.pull = Some(crate::replay_git::Pull {
                    title: "Cart".into(),
                    body: String::new(),
                    branch: branch.clone(),
                    draft: false,
                    merged: false,
                });
                g.ci = Some("success");
            }
            let (_, key) = keeps(&r, kind, path, theirs).await;
            let put = tick::put_kept(&r.state, &put_own(&r, &branch, &key)).await;
            assert_eq!(put, Ok(true), "{kind}: {}", r.story());
            let there = r.git.lock().unwrap().read(&branch, path);
            let fixed = "export const limit = 80;\n";
            assert_eq!(there.as_deref(), Some(if whole { theirs } else { fixed }));
            let said = r.row()["local_carry_left_out"].clone();
            let said = said.as_str().unwrap_or("");
            assert_eq!(said.is_empty(), whole, "{kind}: {said}");
        }
    });
}

/// A worker that comes late: the run went back to CoderHelm, or its kept work
/// was let go of, while that was made ready. Nothing is written on its branch
/// any more.
#[test]
fn kept_work_that_comes_late_is_not_written() {
    use crate::passes::local_run::tick;
    deep(|| async {
        for (field, value) in [("local_state", "running"), ("local_checkpoint", "")] {
            let mut r = Replay::new().await;
            r.reach_the_code().await;
            let path = "src/cart/summary.ts";
            let (branch, key) = keeps(&r, "initial", path, NOTED).await;
            let (store, row) = (r.aws.store.clone(), r.row());
            r.git.lock().unwrap().at_commit = Some(Box::new(move || {
                let mut row = row.as_object().unwrap().clone();
                row.insert(field.into(), json!(value));
                let row: Vec<_> = row.iter().map(|(k, v)| (k.as_str(), v.clone())).collect();
                store.put("runs", &row);
            }));
            let put = tick::put_kept(&r.state, &put_own(&r, &branch, &key)).await;
            assert_eq!(r.row()[field], json!(value), "it changed on the way");
            assert_eq!(put, Ok(false), "{field}");
            let there = r.git.lock().unwrap().read(&branch, path);
            assert_ne!(there.as_deref(), Some(NOTED), "{field}");
        }
    });
}

/// A run its person took over, with the round's last save kept and not on
/// the branch: put there for their copy, or on a branch beside it.
#[test]
fn kept_work_goes_on_the_branch_a_copy_is_made_from() {
    use crate::passes::local_run::tick;
    use base64::Engine;
    use common::local_runs::given::PutKept;
    deep(|| async {
        let mut r = Replay::new().await;
        r.reach_the_code().await;
        let branch = r.row()["local_branch"].as_str().unwrap().to_string();
        let t = r.tables();
        let key = Tables::blob_key(TEAM, &r.run, 1, "checkpoint");
        let summary = "src/cart/summary.ts";
        let work = Accepted {
            base_sha: r.git.lock().unwrap().refs["heads/main"].clone(),
            repo: "fernway/shop".into(),
            installation_id: 7,
            person_id: ANA.into(),
            commits: vec![AcceptedCommit {
                message: "SHOP-42: work so far".into(),
                files: vec![FileChange {
                    path: summary.into(),
                    mode: crate::clients::git_mode::FILE.into(),
                    content_b64: Some(base64::engine::general_purpose::STANDARD.encode(NOTED)),
                }],
            }],
            ..Default::default()
        };
        t.put_blob(&key, &work).await.unwrap();
        let text = |v: &str| aws_sdk_dynamodb::types::AttributeValue::S(v.into());
        let sets = [
            ("local_state", text("taken_over")),
            ("local_checkpoint", text(&key)),
        ];
        t.set_run(TEAM, &r.run, &sets).await.unwrap();
        let ask = |branch: String, own: bool| PutKept {
            team_id: TEAM.into(),
            run_id: r.run.clone(),
            key: key.clone(),
            branch,
            own,
        };
        let aside = format!("{branch}-half-done");
        let read = |b: &str| r.git.lock().unwrap().read(b, summary);
        // A teammate pushed another change of the same lines meanwhile: theirs
        // stays, the work is still kept, and it can go beside it.
        let clean = r
            .git
            .lock()
            .unwrap()
            .refs
            .get(&format!("heads/{branch}"))
            .cloned();
        let theirs = "export const summary = () => \"theirs\";\n";
        r.git
            .lock()
            .unwrap()
            .somebody_writes(&branch, summary, theirs);
        let clash = tick::put_kept(&r.state, &ask(branch.clone(), true)).await;
        assert_ne!(clash, Ok(true), "{}", r.story());
        assert_eq!(read(&branch).as_deref(), Some(theirs));
        assert_eq!(r.row()["local_checkpoint"], json!(key), "still kept");
        assert_eq!(
            tick::put_kept(&r.state, &ask(aside.clone(), false)).await,
            Ok(true)
        );
        assert_eq!(read(&aside).as_deref(), Some(NOTED));
        assert_eq!(r.row()["local_checkpoint"], json!(key), "still kept");
        // Without that change it goes on the run's own.
        {
            let mut g = r.git.lock().unwrap();
            let name = format!("heads/{branch}");
            match clean {
                Some(at) => g.refs.insert(name, at),
                None => g.refs.remove(&name),
            };
        }
        assert_eq!(
            tick::put_kept(&r.state, &ask(branch.clone(), true)).await,
            Ok(true)
        );
        assert_eq!(read(&branch).as_deref(), Some(NOTED));
        assert_eq!(r.row()["local_checkpoint"], json!(""), "{}", r.story());
        assert_eq!(r.row()["local_state"], json!("taken_over"));

        // Nothing is kept any more, or the run went on: nothing is written.
        assert_eq!(
            tick::put_kept(&r.state, &ask(branch.clone(), true)).await,
            Ok(false)
        );
        let sets = [
            ("local_state", text("running")),
            ("local_checkpoint", text(&key)),
        ];
        t.set_run(TEAM, &r.run, &sets).await.unwrap();
        assert_eq!(
            tick::put_kept(&r.state, &ask(branch.clone(), true)).await,
            Ok(false)
        );
    });
}

impl Replay {
    /// The run as if its person had started it from their tickets, given
    /// back by its branch: nothing was planned, here or on a machine.
    async fn persons_own_given_back(&mut self) -> String {
        let branch = self.given_back_by_branch(NOTED).await;
        let text = |v: &str| aws_sdk_dynamodb::types::AttributeValue::S(v.into());
        let started = common::local_runs::route::FIELD_PERSON_STARTED;
        let sets = [(started, text("USER#ana")), ("plan_on", text(""))];
        self.tables().set_run(TEAM, &self.run, &sets).await.unwrap();
        branch
    }

    /// When the run its person started counted, if it did.
    fn counted(&self) -> Option<String> {
        self.row()[common::local_runs::route::FIELD_PERSON_COUNTED]
            .as_str()
            .map(str::to_string)
    }
}

/// A run its person started counts for the team's plan when CoderHelm goes
/// on with it, once; one CoderHelm started counted then already.
#[test]
fn a_persons_own_run_counts_once_when_it_is_given_back() {
    use crate::passes::{local_run::tick, plan_wake};
    deep(|| async {
        let mut r = Replay::new().await;
        r.persons_own_given_back().await;
        tick::run(&r.state, r.given()).await.unwrap();
        assert_eq!(r.counted(), None, "nothing of CoderHelm's ran yet");
        let next = r.next();
        assert!(plan_wake::uncounted(&r.state, TEAM, &r.run).await);
        r.step(next).await;
        let at = r.counted();
        assert!(at.is_some(), "{}", r.whole_story());
        // No step after it asks for a place in the plan again.
        assert!(!plan_wake::uncounted(&r.state, TEAM, &r.run).await);
        r.go_on().await;
        assert_eq!(r.counted(), at, "{}", r.whole_story());
    });
    deep(|| async {
        let mut r = Replay::new().await;
        r.given_back_by_branch(NOTED).await;
        tick::run(&r.state, r.given()).await.unwrap();
        let next = r.next();
        r.step(next).await;
        assert_eq!(r.counted(), None, "it counted when it started");
    });
}

impl Replay {
    /// The hosted deployment with billing enforced, as the worker's start
    /// sets it up, for the rest of this process ([`alone`]).
    async fn hosted(&self) {
        use aws_sdk_secretsmanager::config::{retry::RetryConfig, Builder};
        use aws_sdk_secretsmanager::config::{BehaviorVersion, Region};
        std::env::set_var("DEPLOYMENT_KIND", "hosted");
        std::env::set_var("BILLING_TABLE_NAME", "billing");
        // Nothing answers there: no Stripe config, which no gate reads.
        let secrets = Builder::new()
            .behavior_version(BehaviorVersion::latest())
            .region(Region::new("us-east-1"))
            .endpoint_url("http://127.0.0.1:9")
            .retry_config(RetryConfig::disabled())
            .build();
        common::billing::init(
            self.state.dynamo.clone(),
            self.state.sqs.clone(),
            &aws_sdk_secretsmanager::Client::from_conf(secrets),
            "none",
            &self.state.config.analytics_table_name,
            &self.state.config.ticket_queue_url,
            reqwest::Client::new(),
        )
        .await;
        common::billing::counter::install(
            self.state.dynamo.clone(),
            &self.state.config.analytics_table_name,
        );
        assert!(common::billing::gate::hosted());
    }

    /// How many runs a month the Free plan allows.
    fn free_runs(&self, n: u64) {
        use common::billing::types::{FLAGS_PK, FLAGS_SK};
        self.aws.store.put(
            "billing",
            &[
                ("pk", json!(FLAGS_PK)),
                ("sk", json!(FLAGS_SK)),
                ("enforced", json!(true)),
                ("free_runs", json!(n)),
            ],
        );
    }

    /// The runs counted for the team this month.
    fn runs_counted(&self) -> Value {
        let month = chrono::Utc::now().format("%Y-%m").to_string();
        let rows = self.aws.store.rows("analytics");
        let row = rows
            .iter()
            .find(|r| r["team_id"] == json!(TEAM) && r["period"] == json!(month));
        row.map(|r| r[common::billing::usage::RUNS_FIELD].clone())
            .unwrap_or(Value::Null)
    }
}

/// Given back when the plan has no runs left: it waits, uncounted, with the
/// person's work on its branch. Once the plan has room it is woken, goes on
/// and has counted once.
#[test]
fn a_run_given_back_waits_for_the_plan_and_counts_once() {
    use crate::passes::{local_run::tick, plan_wake};
    let name = "a_run_given_back_waits_for_the_plan_and_counts_once";
    if !alone(name) {
        return;
    }
    deep(|| async {
        let mut r = Replay::new().await;
        let branch = r.persons_own_given_back().await;
        r.free_runs(1);
        let month = chrono::Utc::now().format("%Y-%m").to_string();
        r.aws.store.put(
            "analytics",
            &[
                ("team_id", json!(TEAM)),
                ("period", json!(month)),
                (common::billing::usage::RUNS_FIELD, json!(1)),
            ],
        );
        r.hosted().await;
        let asked = r.steps().len();
        tick::run(&r.state, r.given()).await.unwrap();
        r.go_on().await;
        let row = r.row();
        assert_eq!(row["status"], json!("needs_input"), "{}", r.whole_story());
        let waits = row["waiting_on"].to_string();
        assert!(waits.contains("plan_limit"), "{waits}");
        assert_eq!(r.steps().len(), asked, "{}", r.whole_story());
        assert_eq!((r.runs_counted(), r.counted()), (json!(1), None));
        // Still no room: a wake leaves it as it is.
        assert_eq!(plan_wake::wake_team(&r.state, TEAM, None).await, 0);
        assert_eq!(r.runs_counted(), json!(1));

        r.free_runs(5);
        assert_eq!(plan_wake::wake_team(&r.state, TEAM, None).await, 1);
        let next = r.next();
        r.step(next).await;
        assert!(r.steps().len() > asked, "{}", r.whole_story());
        assert!(r.counted().is_some(), "{}", r.whole_story());
        assert_eq!(r.runs_counted(), json!(2), "{}", r.whole_story());
        let text = r.git.lock().unwrap().read(&branch, "src/cart/summary.ts");
        assert_eq!(text.as_deref(), Some(NOTED), "{}", r.whole_story());
    });
}

/// Taken over again before the message came: the run stays with its person.
#[test]
fn a_run_taken_over_again_is_not_started() {
    use crate::passes::local_run::tick;
    deep(|| async {
        let mut r = Replay::new().await;
        r.given_back_by_branch(NOTED).await;
        let taken = aws_sdk_dynamodb::types::AttributeValue::S("taken_over".into());
        let sets = [("local_state", taken)];
        r.tables().set_run(TEAM, &r.run, &sets).await.unwrap();
        tick::run(&r.state, r.given()).await.unwrap();
        assert_eq!(r.steps_queued(), 0, "{}", r.whole_story());
        assert_eq!(r.row()["local_state"], json!("taken_over"));
    });
}

/// A machine's work so far moves to the cloud, on a branch that has a
/// person's commit too: the cloud goes on there, not on a second branch.
#[test]
fn a_move_with_the_work_so_far_goes_on_on_the_same_branch() {
    use crate::passes::local_run::tick;
    deep(|| async {
        let mut r = Replay::new().await;
        r.reach_the_code().await;
        r.machine_sends(1, NOTED, Some(all_passed())).await;
        let branch = r.row()["local_branch"].as_str().unwrap().to_string();
        r.somebody_writes("notes.md", "Mind the gift note.\n");
        r.taken = r.aws.store.sent().len();
        let why = RouteReason::RunnerNotReady;
        tick::to_cloud(&r.state, TEAM, &r.run, why, Some(&r.landing())).await;
        let next = r.next();
        r.step(next).await;
        assert_eq!(r.branches(), [branch], "{}", r.whole_story());
        assert_eq!(r.branch_file("src/cart/summary.ts").as_deref(), Some(NOTED));
        assert!(r.branch_file("notes.md").is_some(), "{}", r.whole_story());
    });
}

/// The machine's checks are set aside with the write that moves the run: when
/// they can't be, the run hasn't moved, and it moves whole the next time.
#[test]
fn a_run_never_moves_with_the_machines_checks() {
    use crate::passes::local_run::tick;
    deep(|| async {
        let mut r = Replay::new().await;
        r.reach_the_code().await;
        let checked = [("local_trust", text("machine"))];
        r.tables().set_run(TEAM, &r.run, &checked).await.unwrap();
        r.taken = r.aws.store.sent().len();
        let moves = || common::local_runs::TickMessage {
            tick: common::local_runs::Tick::ToCloud {
                reason: RouteReason::RunnerNotReady.as_str().into(),
                epoch: None,
            },
            ..r.given()
        };
        r.aws.store.fail_updates_of("runs", "local_trust");
        tick::run(&r.state, moves()).await.unwrap();
        assert_ne!(r.row()["executor"], json!("cloud"), "{}", r.whole_story());
        assert_eq!(r.steps_queued(), 0, "{}", r.whole_story());
        r.aws.store.works_again();
        tick::run(&r.state, moves()).await.unwrap();
        assert_eq!(r.row()["executor"], json!("cloud"), "{}", r.whole_story());
        assert_eq!(r.row()["local_trust"], json!(""), "{}", r.whole_story());
        assert_eq!(r.steps_queued(), 1, "{}", r.whole_story());
    });
}

/// A run handed back as it is, with nothing on its branch to go on from,
/// moves with one write: no later one can stop it halfway.
#[test]
fn a_run_handed_back_as_it_is_moves_in_one_write() {
    use crate::passes::local_run::tick;
    deep(|| async {
        let mut r = Replay::new().await;
        r.reach_the_code().await;
        let checked = [("local_trust", text("machine"))];
        r.tables().set_run(TEAM, &r.run, &checked).await.unwrap();
        r.taken = r.aws.store.sent().len();
        r.aws.store.fail_updates_of_only("runs", "local_trust");
        let moves = common::local_runs::TickMessage {
            tick: common::local_runs::Tick::ToCloud {
                reason: RouteReason::HandedBack.as_str().into(),
                epoch: None,
            },
            ..r.given()
        };
        tick::run(&r.state, moves).await.unwrap();
        assert_eq!(r.row()["executor"], json!("cloud"), "{}", r.whole_story());
        assert_eq!(r.row()["local_trust"], json!(""), "{}", r.whole_story());
        assert_eq!(r.steps_queued(), 1, "{}", r.whole_story());
    });
}

/// A CI fix round given back: it waits for CI again, or its resume would
/// leave it, and the resume that takes it is the only one.
#[test]
fn a_ci_round_given_back_is_taken_by_one_resume() {
    use crate::passes::{local_run::tick, resume};
    use common::local_runs::given;
    deep(|| async {
        let mut r = Replay::new().await;
        r.given_back_by_branch(NOTED).await;
        let text = |v: &str| aws_sdk_dynamodb::types::AttributeValue::S(v.into());
        let kind = [("local_round_kind", text("ci_fix"))];
        r.tables().set_run(TEAM, &r.run, &kind).await.unwrap();
        let msg = WorkerMessage::Resume(common::messages::ResumeMessage {
            team_id: TEAM.into(),
            run_id: r.run.clone(),
            installation_id: 7,
            ..Default::default()
        });
        let key = Tables::blob_key(TEAM, &r.run, 1, "message");
        r.tables().put_blob(&key, &msg).await.unwrap();
        assert_eq!(r.row()["status"], json!("running"), "{}", r.story());

        tick::run(&r.state, r.given()).await.unwrap();
        let sent = r.aws.store.sent();
        let resumes = sent[r.taken..]
            .iter()
            .filter(|b| matches!(serde_json::from_str(b), Ok(WorkerMessage::Resume(_))));
        assert_eq!(resumes.count(), 1, "{}", r.whole_story());
        assert_eq!(r.row()["status"], json!("awaiting_ci"), "{}", r.story());

        // The worker stopped before it cleared the branch: the round does.
        let kept = [(given::BRANCH, text("shop-42"))];
        r.tables().set_run(TEAM, &r.run, &kept).await.unwrap();
        assert!(resume::claim_waiting(&r.state, TEAM, &r.run).await);
        assert!(!resume::claim_waiting(&r.state, TEAM, &r.run).await);
        assert!(r.row()[given::BRANCH].is_null(), "{}", r.story());
        let before = r.aws.store.sent().len();
        tick::run(&r.state, r.given()).await.unwrap();
        assert_eq!(r.aws.store.sent().len(), before, "sent once only");
    });
}

/// A fix round no machine claimed goes to the cloud when its wait ends: the
/// cloud gets what started that round, once.
#[test]
fn a_fix_round_that_waited_goes_to_the_cloud_with_its_message() {
    use crate::passes::local_run::tick;
    deep(|| async {
        for kind in ["ci_fix", "human_review"] {
            let mut r = Replay::new().await;
            r.reach_the_code().await;
            r.machine_sends(1, NOTED, Some(all_passed())).await;
            let sets = [("executor", text("local")), ("status", text("awaiting_ci"))];
            r.tables().set_run(TEAM, &r.run, &sets).await.unwrap();
            let work = common::local_runs::store::Work {
                team_id: TEAM.into(),
                person_id: ANA.into(),
                run_id: r.run.clone(),
                round: 2,
                kind: serde_json::from_value(json!(kind)).unwrap(),
                state: "queued".into(),
                ..Default::default()
            };
            r.tables().put_work(&work).await.unwrap();
            let message = match kind {
                "ci_fix" => WorkerMessage::Resume(common::messages::ResumeMessage {
                    team_id: TEAM.into(),
                    run_id: r.run.clone(),
                    installation_id: 7,
                    ..Default::default()
                }),
                _ => WorkerMessage::Feedback(comment_on(&r, 9)),
            };
            let key = Tables::blob_key(TEAM, &r.run, 2, "message");
            r.tables().put_blob(&key, &message).await.unwrap();
            r.taken = r.aws.store.sent().len();
            let moves = || common::local_runs::TickMessage {
                tick: common::local_runs::Tick::ToCloud {
                    reason: RouteReason::RunnerNotReady.as_str().into(),
                    epoch: None,
                },
                ..r.given()
            };
            // The round can't be read: nothing moves, and it is tried again.
            r.aws.store.fail_reads("settings", TEAM);
            tick::run(&r.state, moves()).await.unwrap();
            r.aws.store.works_again();
            let queued = r.aws.store.sent()[r.taken..].to_vec();
            let again: Vec<Value> = queued
                .iter()
                .filter_map(|b| serde_json::from_str(b).ok())
                .collect();
            assert_eq!(again.len(), 1, "{kind}: {again:?}");
            assert_eq!(again[0]["tick"]["what"], json!("to_cloud"), "{kind}");
            assert_eq!(r.row()["executor"], json!("local"), "{kind}");
            let work = r.tables().work(TEAM, ANA, &r.run).await.unwrap();
            assert_eq!(work.map(|w| w.round), Some(2), "{kind}");

            tick::run(&r.state, moves()).await.unwrap();
            let sent = r.aws.store.sent()[r.taken..]
                .iter()
                .filter(|b| match serde_json::from_str(b) {
                    Ok(WorkerMessage::Resume(_)) => kind == "ci_fix",
                    Ok(WorkerMessage::Feedback(m)) => m.review_id == 9,
                    _ => false,
                })
                .count();
            assert_eq!(sent, 1, "{kind}: {}", r.whole_story());
            assert_eq!(r.steps_queued(), 0, "{kind}: {}", r.whole_story());
            assert_eq!(r.row()["local_round"], json!(2), "{kind}");
        }
    });
}

impl Replay {
    /// The first round landed and its pull request is open: a reviewer's
    /// comment `id` is routed as a round of its own.
    async fn a_comment_is_routed(&self, id: u64) -> crate::passes::local_run::fix_route::Routed {
        self.is_routed(id, RoundKind::HumanReview).await
    }

    /// The same for a round of `kind`.
    async fn is_routed(
        &self,
        id: u64,
        kind: RoundKind,
    ) -> crate::passes::local_run::fix_route::Routed {
        let again = WorkerMessage::Feedback(comment_on(self, id));
        self.is_routed_by(id, kind, &again).await
    }

    /// The same, for the message `again`.
    async fn is_routed_by(
        &self,
        id: u64,
        kind: RoundKind,
        again: &WorkerMessage,
    ) -> crate::passes::local_run::fix_route::Routed {
        use crate::passes::local_run::{fix_brief::FixSource, fix_route};
        let secrets = &self.state.secrets;
        let github = crate::clients::github::GitHubClient::new(
            &secrets.github_app_id,
            &secrets.github_private_key,
            7,
            &self.state.http,
        )
        .unwrap();
        let src = FixSource {
            text: "Say it shorter.".into(),
            review_id: id,
            ..Default::default()
        };
        fix_route::route_round(
            &self.state,
            &github,
            &self.ticket(Some(ANA)),
            &self.run,
            self.row()["local_branch"].as_str().unwrap(),
            kind,
            src,
            Vec::new(),
            "bo-lindqvist",
            again,
        )
        .await
    }

    async fn first_round_landed() -> Replay {
        let mut r = Replay::new().await;
        r.reach_the_code().await;
        r.machine_sends(1, NOTED, Some(all_passed())).await;
        r.tables().delete_work(TEAM, ANA, &r.run).await.unwrap();
        let sets = [
            ("status", text("awaiting_ci")),
            ("local_state", text("pushed")),
        ];
        r.tables().set_run(TEAM, &r.run, &sets).await.unwrap();
        r.taken = r.aws.store.sent().len();
        r
    }
}

impl Replay {
    fn moves(&self) -> common::local_runs::TickMessage {
        common::local_runs::TickMessage {
            tick: common::local_runs::Tick::ToCloud {
                reason: RouteReason::RunnerNotReady.as_str().into(),
                epoch: None,
            },
            ..self.given()
        }
    }

    /// The move as somebody asked for it who read the run at `epoch`.
    fn moves_at(&self, epoch: u64) -> common::local_runs::TickMessage {
        common::local_runs::TickMessage {
            round: 2,
            tick: common::local_runs::Tick::ToCloud {
                reason: RouteReason::AssigneeOfflineWaited.as_str().into(),
                epoch: Some(epoch),
            },
            ..self.given()
        }
    }

    /// The first round's work is finished but not landed: Ana's machine has
    /// the round that checks it again, and went to sleep long ago. The look
    /// that finds that out.
    async fn sleeps_over_the_checks(&mut self) -> common::local_runs::TickMessage {
        self.sleeps_over_the_checks_of(RoundKind::Initial).await
    }

    async fn sleeps_over_the_checks_of(
        &mut self,
        kind: RoundKind,
    ) -> common::local_runs::TickMessage {
        use base64::Engine;
        self.reach_the_code().await;
        let t = self.tables();
        let brief = self.brief(1).await.unwrap();
        let first = self.landing();
        let work = Accepted {
            base_sha: brief.base_sha.clone(),
            repo: "fernway/shop".into(),
            installation_id: 7,
            person_id: ANA.into(),
            commits: vec![AcceptedCommit {
                message: "Show the gift note in the cart summary".into(),
                files: vec![FileChange {
                    path: "src/cart/summary.ts".into(),
                    mode: crate::clients::git_mode::FILE.into(),
                    content_b64: Some(base64::engine::general_purpose::STANDARD.encode(NOTED)),
                }],
            }],
            recheck: None,
            lockfiles: Default::default(),
        };
        t.put_blob(&first.upload_key, &work).await.unwrap();
        let key = Tables::blob_key(TEAM, &self.run, 2, "first-landing");
        t.put_blob(&key, &first).await.unwrap();
        let mut waits = t.work(TEAM, ANA, &self.run).await.unwrap().unwrap();
        (waits.round, waits.kind, waits.state) = (2, Some(kind), "claimed".into());
        t.put_work(&waits).await.unwrap();
        let long_ago = chrono::Utc::now().timestamp() - 7200;
        let lease = t
            .claim_lease(TEAM, &self.run, "device:mbp", 2, kind, long_ago, &[])
            .await
            .unwrap()
            .expect("the machine takes the round");
        self.taken = self.aws.store.sent().len();
        common::local_runs::TickMessage {
            round: 2,
            tick: common::local_runs::Tick::Check { epoch: lease.epoch },
            ..self.given()
        }
    }

    /// The landings queued since `taken`.
    fn landings_queued(&self) -> Vec<LandMessage> {
        self.aws.store.sent()[self.taken..]
            .iter()
            .filter_map(|b| match serde_json::from_str(b) {
                Ok(WorkerMessage::LocalLand(m)) => Some(m),
                _ => None,
            })
            .collect()
    }

    /// The finished work lands once, and the run never went to the cloud.
    async fn only_lands(&self, kind: RoundKind) {
        let what = format!("{kind:?}: {}", self.whole_story());
        let lands = self.landings_queued();
        let sent = self.aws.store.sent().len() - self.taken;
        assert_eq!((lands.len(), sent), (1, 1), "{what}");
        assert_eq!(self.row()["executor"], json!("local"), "{what}");
        let rec = self.tables().run_local(TEAM, &self.run).await.unwrap();
        let rec = rec.unwrap();
        let now = chrono::Utc::now().timestamp();
        let pickup = common::local_runs::landing::pickup(&rec, &lands[0], now);
        let first = common::local_runs::landing::Pickup::First;
        assert_eq!(pickup, first, "{what}: the landing isn't refused");
    }

    /// The ticks queued since `taken`.
    fn ticks_queued(&self) -> Vec<common::local_runs::TickMessage> {
        self.aws.store.sent()[self.taken..]
            .iter()
            .filter_map(|b| match serde_json::from_str(b) {
                Ok(WorkerMessage::LocalTick(m)) => Some(m),
                _ => None,
            })
            .collect()
    }
}

/// The machine slept over the checks of finished work, and that work can't
/// be sent to land: it stays on the run and lands once it is sent again. When
/// even that wasn't written, the cloud goes on from it.
#[test]
fn finished_work_that_could_not_be_sent_to_land_is_never_lost() {
    use crate::passes::local_run::{land, tick};
    deep(|| async {
        for fails in ["the send", "the answer", "the move"] {
            let mut r = Replay::new().await;
            let look = r.sleeps_over_the_checks().await;
            r.aws.store.refuse_sends("\"LocalLand\"");
            match fails {
                "the answer" => r.aws.store.lose_answer("checking"),
                "the move" => r.aws.store.fail_updates_of("runs", "local_trust"),
                _ => {}
            }
            tick::run(&r.state, look).await.unwrap();
            if fails != "the answer" {
                r.aws.store.works_again();
                let what = format!("{fails}: {}", r.whole_story());
                assert_eq!(r.row()["executor"], json!("local"), "{what}");
                assert!(r.branch_file("src/cart/summary.ts").as_deref() != Some(NOTED));
                // Sent again as the sweep does, twice.
                let kept = r.tables().run_local(TEAM, &r.run).await.unwrap();
                let kept = kept.unwrap().landing.expect("its work is kept");
                for _ in 0..2 {
                    land::run(&r.state, kept.clone()).await.unwrap();
                }
                assert_eq!(r.row()["local_landing"], json!(""), "{what}");
            }
            let what = format!("{fails}: {}", r.whole_story());
            let on = match fails {
                "the answer" => "cloud",
                _ => "local",
            };
            assert_eq!(r.row()["executor"], json!(on), "{what}");
            let landed = r.branch_file("src/cart/summary.ts");
            assert_eq!(landed.as_deref(), Some(NOTED), "{what}");
            assert_eq!(r.steps_queued(), 1, "{what}");
        }
    });
}

/// Two moves of one run at the same moment, both from what they read before
/// either wrote: the finished work lands, and the other move stops.
#[test]
fn two_moves_at_once_land_finished_work_once() {
    use crate::passes::local_run::tick;
    deep(|| async {
        for kind in [RoundKind::Initial, RoundKind::CiFix] {
            let mut r = Replay::new().await;
            let look = r.sleeps_over_the_checks_of(kind).await;
            let stop = r.aws.store.stop_update("checking");
            let second = async {
                stop.came.notified().await;
                tick::run(&r.state, r.moves()).await.unwrap();
                stop.go.notify_one();
            };
            let (first, ()) = tokio::join!(tick::run(&r.state, look), second);
            first.unwrap();
            r.only_lands(kind).await;
        }
    });
}

/// The same move asked for twice, by two presses of one button: the finished
/// work lands once, and nothing is coded in the cloud.
#[test]
fn a_move_asked_for_twice_lands_finished_work_once() {
    use crate::passes::local_run::tick;
    use common::local_runs::Tick;
    deep(|| async {
        for kind in [RoundKind::Initial, RoundKind::CiFix] {
            let mut r = Replay::new().await;
            let look = r.sleeps_over_the_checks_of(kind).await;
            let Tick::Check { epoch } = look.tick else {
                panic!("{look:?}")
            };
            let asked = r.moves_at(epoch);
            for _ in 0..2 {
                tick::run(&r.state, asked.clone()).await.unwrap();
                r.only_lands(kind).await;
            }
            // The run's own look comes after them.
            tick::run(&r.state, look).await.unwrap();
            r.only_lands(kind).await;
        }
    });
}

/// A machine took the round after the move was asked for: it goes on there.
#[test]
fn a_move_asked_for_before_a_machine_took_the_round_leaves_it_there() {
    use crate::passes::local_run::tick;
    use common::local_runs::Tick;
    deep(|| async {
        let mut r = Replay::new().await;
        let look = r.sleeps_over_the_checks().await;
        let Tick::Check { epoch } = look.tick else {
            panic!("{look:?}")
        };
        let before = r.row();
        tick::run(&r.state, r.moves_at(epoch - 1)).await.unwrap();
        assert_eq!(r.row(), before);
        assert_eq!(r.aws.store.sent().len(), r.taken, "{}", r.whole_story());
        let key = Tables::blob_key(TEAM, &r.run, 2, "first-landing");
        let first: Option<LandMessage> = r.tables().blob(&key).await.unwrap();
        assert!(first.is_some(), "the finished work still waits");
    });
}

/// The worker went away right after it took finished work back: the same look
/// comes again and finishes the move, and once more it finds nothing to do.
#[test]
fn a_look_that_comes_again_lands_the_work_it_took_back() {
    use crate::passes::local_run::tick;
    use common::local_runs::{store::Write, Tick};
    deep(|| async {
        for kind in [RoundKind::Initial, RoundKind::CiFix] {
            let mut r = Replay::new().await;
            let look = r.sleeps_over_the_checks_of(kind).await;
            let Tick::Check { epoch } = look.tick else {
                panic!("{look:?}")
            };
            let now = chrono::Utc::now().timestamp();
            let sets = [("local_state", text("checking"))];
            let t = r.tables();
            // Twice: the first one that came again went away there too.
            for (n, holder) in ["cloud:check-there:one", "cloud:check-there:two"]
                .into_iter()
                .enumerate()
            {
                let seen = epoch + n as u64;
                let took = t.take_over(TEAM, &r.run, seen, holder, now, &sets).await;
                assert_eq!(took.unwrap(), Write::Done);
            }
            t.delete_work(TEAM, ANA, &r.run).await.unwrap();
            for _ in 0..2 {
                tick::run(&r.state, look.clone()).await.unwrap();
                r.only_lands(kind).await;
            }
        }
    });
}

/// A machine's work didn't land and the move after it fails: when the move
/// is tried again, the cloud still goes on from that work.
#[test]
fn work_that_did_not_land_is_there_when_the_move_is_tried_again() {
    use crate::passes::local_run::{land, tick};
    deep(|| async {
        let mut r = Replay::new().await;
        let look = r.sleeps_over_the_checks().await;
        let common::local_runs::Tick::Check { epoch } = look.tick else {
            panic!("{look:?}")
        };
        // Its round's brief is gone, so it is refused.
        let sent = LandMessage {
            round: look.round,
            epoch,
            ..r.landing()
        };
        r.aws.store.fail_updates_of("runs", "route_reason");
        land::run(&r.state, sent).await.unwrap();
        r.aws.store.works_again();
        assert_eq!(r.row()["executor"], json!("local"), "{}", r.whole_story());
        let again = r.ticks_queued();
        assert_eq!(again.len(), 1, "{again:?} {}", r.whole_story());
        tick::run(&r.state, again[0].clone()).await.unwrap();
        assert_eq!(r.row()["executor"], json!("cloud"), "{}", r.whole_story());
        let landed = r.branch_file("src/cart/summary.ts");
        assert_eq!(landed.as_deref(), Some(NOTED), "{}", r.whole_story());
        assert_eq!(r.steps_queued(), 1, "{}", r.whole_story());
    });
}

/// Somebody sends the run to the cloud, and a machine takes it before the
/// move: the page says who has it. A move nobody asked for says nothing.
#[test]
fn a_move_to_the_cloud_that_came_too_late_says_who_has_the_run() {
    use crate::passes::local_run::tick;
    deep(|| async {
        let mut r = Replay::new().await;
        let look = r.sleeps_over_the_checks().await;
        let common::local_runs::Tick::Check { epoch } = look.tick else {
            panic!("{look:?}")
        };
        let until = chrono::Utc::now().timestamp() + 120;
        let on = [
            ("lease_until", num(until)),
            ("runner_machine", text("Ana's MacBook")),
        ];
        r.tables().set_run(TEAM, &r.run, &on).await.unwrap();
        let said = |r: &Replay| r.row()["progress_notes"].to_string();
        let before = said(&r);
        tick::run(&r.state, r.moves_at(epoch - 1)).await.unwrap();
        assert_eq!(said(&r), before);
        let asked = common::local_runs::TickMessage {
            tick: common::local_runs::Tick::ToCloud {
                reason: RouteReason::OverrideCloud.as_str().into(),
                epoch: Some(epoch - 1),
            },
            ..look.clone()
        };
        tick::run(&r.state, asked).await.unwrap();
        assert_eq!(r.row()["executor"], json!("local"), "{}", r.whole_story());
        let now = said(&r);
        assert!(
            now.contains("Ana's MacBook had just started on it"),
            "{now}"
        );
        assert!(now.contains("Send it to the cloud again"), "{now}");
    });
}

/// A machine that went quiet: the run says when the cloud takes it, and
/// counts as alive until then.
#[test]
fn a_quiet_machines_run_says_when_the_cloud_takes_it() {
    use crate::passes::local_run::tick;
    deep(|| async {
        let mut r = Replay::new().await;
        let look = r.sleeps_over_the_checks().await;
        let lease = chrono::Utc::now().timestamp() - 5;
        let on = [("lease_until", num(lease)), ("local_fallback_at", num(0))];
        r.tables().set_run(TEAM, &r.run, &on).await.unwrap();
        tick::run(&r.state, look).await.unwrap();
        let at = r.row()["local_fallback_at"].as_i64().unwrap();
        assert!(at > lease, "{at} {}", r.whole_story());
    });
}

/// A look at a run that can't be read now comes again as it was, by the
/// queue it came from when no other takes it.
#[test]
fn a_move_that_cannot_read_the_run_comes_again() {
    use crate::passes::{comes_back, local_run::tick};
    deep(|| async {
        for (table, queue) in [("runs", true), ("settings", true), ("runs", false)] {
            let mut r = Replay::new().await;
            let check = r.sleeps_over_the_checks().await;
            for m in [check, r.moves()] {
                let what = format!("{table}, {queue}: {m:?}");
                r.taken = r.aws.store.sent().len();
                r.aws.store.fail_reads(table, TEAM);
                let url = r.state.config.ticket_queue_url.clone();
                if !queue {
                    r.state.config.ticket_queue_url = String::new();
                }
                let (done, again) = comes_back::watched(tick::run(&r.state, m.clone())).await;
                r.state.config.ticket_queue_url = url;
                r.aws.store.works_again();
                assert!(done.is_ok(), "{what}");
                assert_eq!(again, !queue, "{what}");
                let queued = r.ticks_queued();
                let once = if queue { vec![m] } else { vec![] };
                assert_eq!(queued, once, "{what}");
                assert_eq!(r.row()["executor"], json!("local"), "{what}");
            }
        }
    });
}

/// Ana took the round over that only checks her machine's work: a move
/// decided before that leaves it with her.
#[test]
fn a_late_move_leaves_the_checks_their_person_took_over() {
    use crate::passes::local_run::tick;
    deep(|| async {
        let mut r = Replay::new().await;
        r.sleeps_over_the_checks().await;
        let taken = [("local_state", text("taken_over"))];
        r.tables().set_run(TEAM, &r.run, &taken).await.unwrap();
        let before = r.row();
        tick::run(&r.state, r.moves()).await.unwrap();
        assert_eq!(r.row(), before);
        assert_eq!(r.aws.store.sent().len(), r.taken, "{}", r.whole_story());
        let key = Tables::blob_key(TEAM, &r.run, 2, "first-landing");
        let first: Option<LandMessage> = r.tables().blob(&key).await.unwrap();
        assert!(first.is_some(), "the finished work still waits");
    });
}

/// A comment that comes while the machine works on another round waits for
/// the next one. When it can't be kept there it comes again, by the queue it
/// came from when no other takes it.
#[test]
fn a_comment_that_could_not_wait_for_the_next_round_comes_again() {
    use crate::passes::{comes_back, local_run::fix_route::Routed};
    deep(|| async {
        for (fails, refused) in [(false, false), (true, false), (true, true)] {
            let mut r = Replay::first_round_landed().await;
            let work = common::local_runs::store::Work {
                team_id: TEAM.into(),
                person_id: ANA.into(),
                run_id: r.run.clone(),
                round: 2,
                state: "claimed".into(),
                follow_up: true,
                triggers: vec!["review:1".into()],
                ..Default::default()
            };
            r.tables().put_work(&work).await.unwrap();
            if fails {
                r.aws.store.fail_updates_of("runs", "local_follow_next");
            }
            if refused {
                r.state.config.feedback_queue_url = String::new();
            }
            let (routed, again) = comes_back::watched(r.a_comment_is_routed(9)).await;
            let what = format!("fails {fails}, refused {refused}: {}", r.whole_story());
            assert_eq!(routed, Routed::Busy, "{what}");
            let kept = r.row()["local_follow_next"].to_string();
            assert_eq!(kept.contains("Say it shorter."), !fails, "{what}");
            let sent = reviews_sent(&r, r.taken);
            let once: &[u64] = if fails && !refused { &[9] } else { &[] };
            assert_eq!(sent, once, "{what}");
            assert_eq!(again, refused, "{what}");
        }
    });
}

/// The run is taken over with a fix round that is only just being offered:
/// it has the pull request's branch to be given back by, and the comment
/// isn't kept a second time.
#[test]
fn a_run_taken_over_while_its_round_is_offered_has_its_branch() {
    use crate::passes::local_run::fix_route::Routed;
    deep(|| async {
        let r = Replay::first_round_landed().await;
        r.ready_machine().await;
        let branch = r.row()["local_branch"].clone();
        // The round is in the queue, and the run doesn't say so yet.
        let stop = r.aws.store.stop_update("queued");
        let person = async {
            stop.came.notified().await;
            let work = r.tables().work(TEAM, ANA, &r.run).await.unwrap().unwrap();
            assert_eq!(work.round, 2);
            r.tables().delete_work(TEAM, ANA, &r.run).await.unwrap();
            let round = aws_sdk_dynamodb::types::AttributeValue::N("2".into());
            let sets = [
                ("local_state", text("taken_over")),
                ("status", text("needs_input")),
                ("local_round", round),
                ("local_round_kind", text("human_review")),
            ];
            r.tables().set_run(TEAM, &r.run, &sets).await.unwrap();
            stop.go.notify_one();
        };
        let (routed, ()) = tokio::join!(r.a_comment_is_routed(9), person);
        assert_eq!(routed, Routed::Busy, "{}", r.whole_story());
        let row = r.row();
        assert_eq!(row["local_pr_branch"], branch, "{}", r.whole_story());
        let kept = row["local_follow_next"].as_str().unwrap_or("");
        assert!(!kept.contains("Say it shorter."), "{kept}");
        assert_eq!(reviews_sent(&r, r.taken), Vec::<u64>::new());
    });
}

fn num(v: i64) -> aws_sdk_dynamodb::types::AttributeValue {
    aws_sdk_dynamodb::types::AttributeValue::N(v.to_string())
}

fn text(v: &str) -> aws_sdk_dynamodb::types::AttributeValue {
    aws_sdk_dynamodb::types::AttributeValue::S(v.into())
}

/// The queue didn't take a fix round that was given back: the run says so
/// once, and the next message sends it.
#[test]
fn a_given_back_round_the_queue_refused_is_sent_later() {
    use crate::passes::local_run::tick;
    use common::local_runs::given;
    deep(|| async {
        let resume =
            json!({"type": "resume", "team_id": TEAM, "run_id": "R", "installation_id": 7});
        let feedback = json!({"type": "feedback", "team_id": TEAM, "run_id": "R",
            "installation_id": 7, "repo_owner": "fernway", "repo_name": "shop", "pr_number": 1,
            "review_id": 0, "review_body": "Say it shorter.", "comments": []});
        for (kind, mut message) in [("ci_fix", resume), ("human_review", feedback)] {
            let mut r = Replay::new().await;
            let branch = r.given_back_by_branch(NOTED).await;
            let sets = [("local_round_kind", text(kind))];
            r.tables().set_run(TEAM, &r.run, &sets).await.unwrap();
            message["run_id"] = json!(r.run);
            let key = Tables::blob_key(TEAM, &r.run, 1, "message");
            r.tables().put_blob(&key, &message).await.unwrap();
            let queues = (
                std::mem::take(&mut r.state.config.ci_fix_queue_url),
                std::mem::take(&mut r.state.config.feedback_queue_url),
            );
            let old = chrono::Utc::now().timestamp() - given::START_SECS - 60;
            let old = [(
                given::START_AT,
                aws_sdk_dynamodb::types::AttributeValue::N(old.to_string()),
            )];
            for _ in 0..2 {
                assert!(tick::run(&r.state, r.given()).await.is_err(), "{kind}");
                assert_eq!(r.row()[given::BRANCH], json!(branch), "{kind}");
                r.tables().set_run(TEAM, &r.run, &old).await.unwrap();
            }
            let notes = r.row()["progress_notes"].to_string();
            assert_eq!(notes.matches("tries again by itself").count(), 1, "{notes}");

            r.state.config.ci_fix_queue_url = queues.0;
            r.state.config.feedback_queue_url = queues.1;
            let before = r.aws.store.sent().len();
            tick::run(&r.state, r.given()).await.unwrap();
            assert_eq!(r.aws.store.sent().len(), before + 1, "{kind}");
            assert_eq!(r.row()[given::BRANCH], json!(""), "{kind}");
        }
    });
}

/// Another reviewer comments between the give-back and its start: the run
/// still goes on. Once the cloud has it, the round that begins is it.
#[test]
fn another_comment_does_not_stand_for_a_given_back_run() {
    use crate::passes::{feedback, local_run::tick};
    use common::local_runs::given;
    deep(|| async {
        let mut r = Replay::new().await;
        let branch = r.given_back_by_branch(NOTED).await;
        let item = |r: &Replay| {
            ["executor", given::BRANCH]
                .map(|k| (k.to_string(), text(r.row()[k].as_str().unwrap_or(""))))
                .into_iter()
                .collect()
        };
        let local = [("executor", text("local"))];
        r.tables().set_run(TEAM, &r.run, &local).await.unwrap();
        feedback::given_back_goes_on(&r.state, TEAM, &r.run, &item(&r)).await;
        assert_eq!(r.row()[given::BRANCH], json!(branch));
        tick::run(&r.state, r.given()).await.unwrap();
        assert_eq!(r.steps_queued(), 1, "{}", r.whole_story());

        let kept = [(given::BRANCH, text(&branch))];
        r.tables().set_run(TEAM, &r.run, &kept).await.unwrap();
        feedback::given_back_goes_on(&r.state, TEAM, &r.run, &item(&r)).await;
        assert_eq!(r.row()[given::BRANCH], json!(""));
    });
}

/// A given-back run failed while it coded, and somebody presses Retry: the
/// new run goes on from the person's commits, on the same branch.
#[test]
fn a_retry_goes_on_from_the_commits_that_were_given_back() {
    use crate::passes::local_run::tick;
    deep(|| async {
        let mut r = Replay::new().await;
        let branch = r.given_back_by_branch(NOTED).await;
        tick::run(&r.state, r.given()).await.unwrap();
        let failed = [
            ("status", text("failed")),
            ("current_pass", text("implement")),
        ];
        r.tables().set_run(TEAM, &r.run, &failed).await.unwrap();
        let earlier = std::mem::replace(&mut r.run, ulid::Ulid::new().to_string());
        let mut again = r.ticket(None);
        again.resume_from = Some(earlier);
        r.step(again).await;
        assert_eq!(
            r.branches(),
            std::slice::from_ref(&branch),
            "{}",
            r.whole_story()
        );
        assert!(r.story().contains(&branch), "{}", r.whole_story());
        let kept = r.git.lock().unwrap().read(&branch, "src/cart/summary.ts");
        assert_eq!(kept.as_deref(), Some(NOTED), "{}", r.whole_story());
    });
}

/// A comment of `id` on the run's pull request, as the webhook sends it.
fn comment_on(r: &Replay, id: u64) -> common::messages::FeedbackMessage {
    serde_json::from_value(json!({"team_id": TEAM, "run_id": r.run,
        "installation_id": 7, "repo_owner": "fernway", "repo_name": "shop",
        "pr_number": 1, "review_id": id, "review_body": "Say it shorter.",
        "comments": [], "trigger_author": "bo-lindqvist"}))
    .unwrap()
}

/// The last step of a comment's round: its coder is done and `said` what it
/// did.
fn last_step(r: &Replay, said: &str) -> common::messages::FeedbackMessage {
    let mut step = serde_json::to_value(comment_on(r, 2)).unwrap();
    step["round_attempt"] = json!(1);
    step["checks_only"] = json!(said);
    serde_json::from_value(step).unwrap()
}

/// The comments sent on since the queue held `from` messages.
fn reviews_sent(r: &Replay, from: usize) -> Vec<u64> {
    r.aws.store.sent()[from..]
        .iter()
        .filter_map(|b| match serde_json::from_str(b) {
            Ok(WorkerMessage::Feedback(m)) => Some(m.review_id),
            _ => None,
        })
        .collect()
}

/// A comment on the pull request while a person has the run, and another
/// between their give-back and its start: neither takes the run from them,
/// nothing is written on the branch, and both come after the given-back
/// round.
#[test]
fn comments_wait_while_a_person_has_the_run() {
    use crate::passes::{feedback, local_run::tick};
    use common::local_runs::given;
    deep(|| async {
        let mut r = Replay::new().await;
        let branch = r.given_back_by_branch(NOTED).await;
        let comment = |id: u64| comment_on(&r, id);
        let round = WorkerMessage::Feedback(comment(1));
        let key = Tables::blob_key(TEAM, &r.run, 1, "message");
        r.tables().put_blob(&key, &round).await.unwrap();
        let sets = [
            ("local_round_kind", text("human_review")),
            ("local_state", text("taken_over")),
            ("local_taken_over_at", text("2030-01-02T00:00:00Z")),
            ("status", text("needs_input")),
            (given::BRANCH, text("")),
        ];
        r.tables().set_run(TEAM, &r.run, &sets).await.unwrap();
        let (sent, asked) = (r.aws.store.sent().len(), r.steps().len());
        let at = r.git.lock().unwrap().refs[&format!("heads/{branch}")].clone();
        for id in [2, 2] {
            feedback::run(&r.state, comment(id)).await.unwrap();
        }
        let row = r.row();
        assert_eq!(row["local_state"], json!("taken_over"), "{}", r.story());
        assert_eq!(row["executor"], json!("local"), "{}", r.story());
        assert_eq!(r.story().matches("waits until the run goes on").count(), 1);
        // Who wrote it is answered once for this takeover.
        assert_eq!(row["local_told_waiting"], row["local_taken_over_at"]);

        // Given back, and its start hasn't come yet.
        let sets = [
            ("local_state", text("running")),
            ("status", text("running")),
            (given::BRANCH, text(&branch)),
        ];
        r.tables().set_run(TEAM, &r.run, &sets).await.unwrap();
        feedback::run(&r.state, comment(3)).await.unwrap();
        assert_eq!(r.row()[given::BRANCH], json!(branch), "{}", r.story());
        assert_eq!(r.aws.store.sent().len(), sent, "{}", r.story());
        assert_eq!(r.steps().len(), asked, "no model was asked");
        let now = r.git.lock().unwrap().refs[&format!("heads/{branch}")].clone();
        assert_eq!(now, at, "nothing was written on the branch");

        tick::run(&r.state, r.given()).await.unwrap();
        assert_eq!(reviews_sent(&r, sent), [1, 2, 3], "{}", r.whole_story());
        assert_eq!(r.row()["executor"], json!("cloud"), "{}", r.whole_story());
        assert_eq!(r.row()[given::BRANCH], json!(""), "{}", r.whole_story());
    });
}

/// A run that was coding goes on with a step of its own: what was said
/// meanwhile comes once that step is over, or once the run ended without
/// it, and stays on the run while the queue refuses it.
#[test]
fn comments_come_after_the_given_back_step() {
    use crate::passes::{feedback, local_run::tick};
    use common::local_runs::given;
    deep(|| async {
        for (starts, ends) in [(true, "awaiting_ci"), (false, "failed")] {
            let mut r = Replay::new().await;
            r.given_back_by_branch(NOTED).await;
            let sent = r.aws.store.sent().len();
            for id in [2, 3] {
                let m = comment_on(&r, id);
                feedback::run(&r.state, m).await.unwrap();
            }
            if starts {
                tick::run(&r.state, r.given()).await.unwrap();
                assert_eq!(r.steps_queued(), 1, "{}", r.whole_story());
                assert_eq!(r.row()[given::BRANCH], json!(""), "{}", r.whole_story());
                // The next look finds the step still at it.
                tick::run(&r.state, r.given()).await.unwrap();
                assert_eq!(reviews_sent(&r, sent), Vec::<u64>::new());
            }
            let sets = [("status", text(ends))];
            r.tables().set_run(TEAM, &r.run, &sets).await.unwrap();
            let queue = std::mem::take(&mut r.state.config.feedback_queue_url);
            // Refused by the queue: it stays, and is looked at again.
            let looks = r.looks_queued(sent);
            tick::run(&r.state, r.given()).await.unwrap();
            assert_eq!(r.looks_queued(sent), looks + 1, "{ends}");
            assert_eq!(reviews_sent(&r, sent), Vec::<u64>::new(), "{ends}");
            r.state.config.feedback_queue_url = queue;
            tick::run(&r.state, r.given()).await.unwrap();
            assert_eq!(reviews_sent(&r, sent), [2, 3], "{ends}");
            tick::run(&r.state, r.given()).await.unwrap();
            assert_eq!(reviews_sent(&r, sent), [2, 3], "{ends}: once");
        }
    });
}

/// Two looks at what waits at the same moment send it once, and one that
/// died while it was sending is made up for.
#[test]
fn two_looks_at_once_send_what_waited_once() {
    use crate::passes::local_run::tick;
    deep(|| async {
        let mut r = Replay::new().await;
        r.reach_the_code().await;
        let wait = |r: &Replay, sending: i64| {
            let m = |id| serde_json::to_value(WorkerMessage::Feedback(comment_on(r, id))).unwrap();
            let one = |id: u64| json!({"ids": [], "message": m(id), "sending": sending});
            let list = json!([one(4), one(5)]).to_string();
            [
                ("local_follow_next", text(&list)),
                ("status", text("awaiting_ci")),
            ]
        };
        let from = r.aws.store.sent().len();
        let sets = wait(&r, 0);
        r.tables().set_run(TEAM, &r.run, &sets).await.unwrap();
        let look = || tick::run(&r.state, r.given());
        let (a, b, c) = tokio::join!(look(), look(), look());
        a.and(b).and(c).unwrap();
        assert_eq!(reviews_sent(&r, from), [4, 5], "{}", r.whole_story());
        look().await.unwrap();
        assert_eq!(reviews_sent(&r, from), [4, 5], "{}", r.whole_story());

        // Another look is at it: nothing is sent, and it is looked at again.
        let from = r.aws.store.sent().len();
        let now = chrono::Utc::now().timestamp();
        let sets = wait(&r, now - 10);
        r.tables().set_run(TEAM, &r.run, &sets).await.unwrap();
        look().await.unwrap();
        assert_eq!(reviews_sent(&r, from), [0u64; 0], "{}", r.whole_story());
        assert_eq!(r.looks_queued(from), 1, "{}", r.whole_story());
        // It never ended.
        let sets = wait(&r, now - 1000);
        r.tables().set_run(TEAM, &r.run, &sets).await.unwrap();
        look().await.unwrap();
        assert_eq!(reviews_sent(&r, from), [4, 5], "{}", r.whole_story());
        assert_eq!(r.row()["local_follow_next"], json!(""));
    });
}

/// The run can't be read while its person has it, or what is said there
/// can't be kept on it. Whatever comes for it is
/// sent again, and when the queue refuses that too, the event fails, so the
/// message is delivered again. Nothing about it is written on the run.
#[test]
fn a_message_for_a_run_nobody_can_read_comes_again() {
    fn message(r: &Replay, kind: &str) -> WorkerMessage {
        match kind {
            "ticket" => {
                let mut m = r.ticket(Some(ANA));
                m.continuation_run_id = Some(r.run.clone());
                m.continuation = 1;
                WorkerMessage::Ticket(m)
            }
            "feedback" => WorkerMessage::Feedback(comment_on(r, 2)),
            _ => WorkerMessage::LocalTick(r.given()),
        }
    }
    deep(|| async {
        let faults = [
            ("ticket", "read"),
            ("feedback", "read"),
            ("LocalTick", "read"),
            ("feedback", "keep"),
        ];
        for (kind, fault) in faults {
            for refused in [false, true] {
                let mut r = Replay::new().await;
                r.given_back_by_branch(NOTED).await;
                let sets = [
                    ("local_state", text("taken_over")),
                    ("status", text("needs_input")),
                ];
                r.tables().set_run(TEAM, &r.run, &sets).await.unwrap();
                let m = message(&r, kind);
                let (run, before) = (r.run.clone(), r.row());
                let sent = r.aws.store.sent().len();
                match fault {
                    "keep" => r.aws.store.fail_updates_of("runs", "local_follow_next"),
                    _ => r.aws.store.fail_reads("runs", TEAM),
                }
                if refused {
                    r.state.config.ticket_queue_url = String::new();
                    r.state.config.feedback_queue_url = String::new();
                }
                let (done, aws) = r.delivered(&m).await;
                assert_eq!(done, !refused, "{kind} {fault}");
                let again = aws.store.sent()[sent..]
                    .iter()
                    .filter_map(|b| serde_json::from_str::<Value>(b).ok())
                    .filter(|v| v["type"] == json!(kind))
                    .count();
                assert_eq!(again, usize::from(!refused), "{kind} {fault}");
                let rows = aws.store.rows("runs");
                let after = rows.iter().find(|r| r["run_id"] == json!(run)).unwrap();
                for k in ["status", "local_state", "error_message", "error"] {
                    assert_eq!(after[k], before[k], "{kind} {fault}: {k}");
                }
            }
        }
    });
}

/// A comment that comes while a machine works on a round, and can't be kept
/// on the run for the next one, is sent again.
#[test]
fn a_comment_that_cannot_wait_for_the_next_round_comes_again() {
    use crate::passes::local_run::fix_route::{route_round, Routed};
    use common::local_runs::store::Work;
    deep(|| async {
        let mut r = Replay::new().await;
        let branch = r.given_back_by_branch(NOTED).await;
        let gone_on = [(common::local_runs::given::BRANCH, text(""))];
        r.tables().set_run(TEAM, &r.run, &gone_on).await.unwrap();
        let works = Work {
            team_id: TEAM.into(),
            person_id: ANA.into(),
            run_id: r.run.clone(),
            round: 2,
            kind: Some(RoundKind::HumanReview),
            repo: "fernway/shop".into(),
            state: "claimed".into(),
            follow_up: true,
            triggers: vec!["review:1".into()],
            ..Default::default()
        };
        r.tables().put_work(&works).await.unwrap();
        let sent = r.aws.store.sent().len();
        r.aws.store.fail_updates_of("runs", "local_follow_next");
        let github = crate::clients::github::GitHubClient::new(
            &r.state.secrets.github_app_id,
            &r.state.secrets.github_private_key,
            7,
            &r.state.http,
        )
        .unwrap();
        let src = crate::passes::local_run::fix_brief::FixSource {
            review_id: 2,
            ..Default::default()
        };
        let (ticket, again) = (
            r.ticket(Some(ANA)),
            WorkerMessage::Feedback(comment_on(&r, 2)),
        );
        let routed = route_round(
            &r.state,
            &github,
            &ticket,
            &r.run,
            &branch,
            RoundKind::HumanReview,
            src,
            Vec::new(),
            "bo-lindqvist",
            &again,
        )
        .await;
        assert!(matches!(routed, Routed::Busy), "{}", r.whole_story());
        assert_eq!(reviews_sent(&r, sent), [2], "{}", r.whole_story());
    });
}

/// A look at what waits for a person that can't read the run is queued
/// again: nobody else would look.
#[test]
fn a_look_that_cannot_read_the_run_is_queued_again() {
    use crate::passes::local_run::tick;
    deep(|| async {
        let mut r = Replay::new().await;
        r.given_back_by_branch(NOTED).await;
        let sent = r.aws.store.sent().len();
        r.aws.store.fail_reads("runs", TEAM);
        tick::run(&r.state, r.given()).await.unwrap();
        assert_eq!(r.looks_queued(sent), 1);
    });
}

/// The machine's finished work landed, checked there. Its person took the
/// run over, pushed one more commit and gave it back: the cloud checks what
/// is on the branch now.
#[test]
fn a_commit_after_finished_work_is_checked_in_the_cloud() {
    use crate::passes::local_run::{machine_checks, tick};
    use common::local_runs::given;
    deep(|| async {
        let mut r = Replay::new().await;
        r.reach_the_code().await;
        r.machine_sends(1, NOTED, Some(all_passed())).await;
        assert_eq!(r.sandbox_jobs(), 0, "{}", r.whole_story());
        assert!(machine_checks::load(&r.state, TEAM, &r.run).await.is_some());
        let branch = r.row()["local_branch"].as_str().unwrap().to_string();
        let more = "export const more = 1;\n";
        let _ = r
            .git
            .lock()
            .unwrap()
            .somebody_writes(&branch, "src/cart/more.ts", more);
        let sets = [
            ("local_state", text("running")),
            ("status", text("running")),
            (given::BRANCH, text(&branch)),
        ];
        r.tables().set_run(TEAM, &r.run, &sets).await.unwrap();
        r.taken = r.aws.store.sent().len();
        tick::run(&r.state, r.given()).await.unwrap();
        assert!(machine_checks::load(&r.state, TEAM, &r.run).await.is_none());
        let step = r.next();
        r.step(step).await;
        assert!(r.sandbox_jobs() > 0, "{}", r.whole_story());
        let kept = r.git.lock().unwrap().read(&branch, "src/cart/more.ts");
        assert_eq!(kept.as_deref(), Some(more), "{}", r.whole_story());
    });
}

/// Whatever would send a taken-over run elsewhere is refused at the write,
/// and a step of it that was on its way doesn't start.
#[test]
fn nothing_routes_a_run_its_person_has() {
    use common::local_runs::api::machines::{Executor, LocalState};
    use common::local_runs::given;
    deep(|| async {
        let mut r = Replay::new().await;
        let branch = r.given_back_by_branch(NOTED).await;
        let why = RouteReason::AssigneeRunner;
        let queued = Some(LocalState::Queued);
        for (state, on) in [("taken_over", ""), ("running", branch.as_str())] {
            let sets = [("local_state", text(state)), (given::BRANCH, text(on))];
            r.tables().set_run(TEAM, &r.run, &sets).await.unwrap();
            let t = r.tables();
            let to = t.set_route(TEAM, &r.run, Executor::Local, why, queued);
            assert!(to.await.is_err(), "{state}");
            assert_eq!(r.row()["local_state"], json!(state), "{}", r.story());
        }
        let sets = [("local_state", text("taken_over"))];
        r.tables().set_run(TEAM, &r.run, &sets).await.unwrap();
        let (asked, before) = (r.steps().len(), r.row());
        let mut step = r.ticket(Some(ANA));
        step.new_run_id = None;
        step.continuation_run_id = Some(r.run.clone());
        r.step(step).await;
        assert_eq!(r.steps().len(), asked, "{}", r.whole_story());
        assert_eq!(r.row()["local_state"], before["local_state"]);
    });
}

/// Finished work that was taken over and given back as it is goes on to its
/// checks: it isn't coded again.
#[test]
fn finished_work_given_back_unchanged_is_not_coded_again() {
    use crate::passes::local_run::tick;
    use common::local_runs::given;
    deep(|| async {
        let mut r = Replay::new().await;
        r.reach_the_code().await;
        r.machine_sends(1, NOTED, Some(all_passed())).await;
        let kept = crate::passes::load_checkpoint(&r.state, TEAM, &r.run).await;
        let (pass, branch, _) = kept.expect("the landed work is kept");
        assert_ne!(pass, "implement_started", "{}", r.whole_story());
        let sets = [
            ("local_state", text("running")),
            ("status", text("running")),
            (given::BRANCH, text(&branch)),
        ];
        r.tables().set_run(TEAM, &r.run, &sets).await.unwrap();
        r.taken = r.aws.store.sent().len();
        tick::run(&r.state, r.given()).await.unwrap();
        assert_eq!(r.steps_queued(), 1, "{}", r.whole_story());
        let after = crate::passes::load_checkpoint(&r.state, TEAM, &r.run).await;
        let done = Some(("implement".to_string(), branch, 0));
        assert_eq!(after, done, "{}", r.whole_story());
    });
}

/// A run across two repositories waited too long, and its person pressed
/// Retry: the cloud goes on from the work the machine had sent, in both.
#[test]
fn a_run_that_waited_too_long_goes_on_in_both_repositories() {
    use crate::passes::local_run::tick;
    deep(|| async {
        let (r, landing) = two_repositories_done().await;
        let t = r.tables();
        t.release(TEAM, &r.run, "device:mbp", landing.epoch, &[])
            .await
            .unwrap();
        t.delete_work(TEAM, ANA, &r.run).await.unwrap();
        let sets = [
            ("local_checkpoint", text(&landing.upload_key)),
            ("local_landing", text("")),
            ("local_state", text("awaiting_start")),
        ];
        t.set_run(TEAM, &r.run, &sets).await.unwrap();
        let asked = common::local_runs::TickMessage {
            team_id: TEAM.into(),
            run_id: r.run.clone(),
            round: 1,
            tick: common::local_runs::Tick::ToCloud {
                reason: RouteReason::OverrideCloud.as_str().into(),
                epoch: Some(landing.epoch),
            },
        };
        tick::run(&r.state, asked).await.unwrap();
        let story = r.whole_story();
        let branch = mail_branch(&r).await;
        assert_eq!(mail_file(&r, &branch).as_deref(), Some(NOTED), "{story}");
        for repo in ["shop", "mail"] {
            let pass = at_in(&r, repo).await.map(|(pass, _)| pass);
            assert_eq!(pass.as_deref(), Some("implement_started"), "{repo} {story}");
        }
        assert_eq!(r.row()["executor"], json!("cloud"), "{story}");
    });
}

/// The branch of the run in the other of its two repositories, and the file
/// both rounds change there.
async fn mail_branch(r: &Replay) -> String {
    let key = crate::passes::local_run::multi::landings_key(TEAM, &r.run, 1);
    let on: Vec<crate::passes::local_run::multi::Landing> =
        r.tables().blob(&key).await.unwrap().unwrap();
    let mail = on.into_iter().find(|l| l.repo == "fernway/mail");
    mail.unwrap().branch
}

fn mail_file(r: &Replay, branch: &str) -> Option<String> {
    let g = r.git.lock().unwrap();
    g.mail.as_ref().unwrap().read(branch, "src/cart/summary.ts")
}

/// How far the run is in one of its two repositories.
async fn at_in(r: &Replay, repo: &str) -> Option<(String, String)> {
    crate::passes::load_repo_checkpoint(&r.state, TEAM, &r.run, "fernway", repo)
        .await
        .map(|(pass, on, _)| (pass, on))
}

/// The first repository's work is on its branch and the second's clashes with
/// somebody's commit: the second's is on a branch beside it, the run says
/// where, and only then nothing is kept.
#[test]
fn a_clash_in_the_second_repository_keeps_its_work_beside_the_branch() {
    deep(|| async {
        let (r, landing) = two_repositories_done().await;
        let path = "src/cart/summary.ts";
        let theirs = "export const summary = 1;\n";
        let (branch, _) = somebody_writes_in_mail(&r, path, theirs).await;
        crate::passes::local_run::land::run(&r.state, landing)
            .await
            .unwrap();
        let story = r.whole_story();
        assert_eq!(mail_file(&r, &branch).as_deref(), Some(theirs), "{story}");
        let aside = format!("{branch}-machine-1");
        assert_eq!(mail_file(&r, &aside).as_deref(), Some(NOTED), "{story}");
        let said = format!("The machine's work in fernway/mail is on `{aside}`.");
        assert!(story.contains(&said), "{story}");
        // What landed in the first keeps how far it came.
        let shop = at_in(&r, "shop").await.map(|(pass, _)| pass);
        assert_eq!(shop.as_deref(), Some("implement"), "{story}");
        assert_eq!(r.row()["local_landing"], json!(""), "{story}");
    });
}

/// GitHub fails once at the second repository's branch: its work still gets
/// there with the move.
#[test]
fn a_moment_of_githubs_loses_nothing_in_the_second_repository() {
    deep(|| async {
        let (r, landing) = two_repositories_done().await;
        let branch = mail_branch(&r).await;
        let fails: &'static str = format!("git/ref/heads/{branch}").leak();
        r.git.lock().unwrap().mail.as_mut().unwrap().refuses_once = Some(fails);
        crate::passes::local_run::land::run(&r.state, landing)
            .await
            .unwrap();
        let story = r.whole_story();
        assert_eq!(mail_file(&r, &branch).as_deref(), Some(NOTED), "{story}");
        let at = Some(("implement_started".to_string(), branch));
        assert_eq!(at_in(&r, "mail").await, at, "{story}");
        assert_eq!(r.row()["local_landing"], json!(""), "{story}");
    });
}

/// GitHub stays away from the second repository: its work is kept on the run,
/// and the next try puts it on its branch.
#[test]
fn work_of_the_second_repository_is_kept_until_it_is_on_its_branch() {
    deep(|| async {
        let (r, landing) = two_repositories_done().await;
        let branch = mail_branch(&r).await;
        let fails: &'static str = format!("git/ref/heads/{branch}").leak();
        let refuse = |v| r.git.lock().unwrap().mail.as_mut().unwrap().refuses = v;
        refuse(Some(fails));
        let from = r.aws.store.sent().len();
        crate::passes::local_run::land::run(&r.state, landing.clone())
            .await
            .unwrap();
        let story = r.whole_story();
        assert_ne!(r.row()["local_landing"], json!(""), "{story}");
        assert_ne!(mail_file(&r, &branch).as_deref(), Some(NOTED), "{story}");
        let steps = |r: &Replay| {
            let sent = r.aws.store.sent();
            let step =
                |b: &&String| matches!(serde_json::from_str(b), Ok(WorkerMessage::Ticket(_)));
            sent[from..].iter().filter(step).count()
        };
        assert_eq!(steps(&r), 0, "it went on without the work\n{story}");

        refuse(None);
        crate::passes::local_run::land::run(&r.state, landing)
            .await
            .unwrap();
        let story = r.whole_story();
        assert_eq!(mail_file(&r, &branch).as_deref(), Some(NOTED), "{story}");
        assert_eq!(r.row()["local_landing"], json!(""), "{story}");
        assert_eq!(steps(&r), 1, "{story}");
    });
}

/// A new round is offered: neither the branch an earlier give-back left nor an
/// earlier round's landing stays with it.
#[test]
fn an_offered_round_starts_with_nothing_of_an_earlier_one() {
    use common::local_runs::api::machines::{Executor, LocalState};
    use common::local_runs::given;
    deep(|| async {
        for queued in [LocalState::Queued, LocalState::WaitingForMachine] {
            let mut r = Replay::new().await;
            r.reach_the_code().await;
            let sets = [
                ("status", text("needs_input")),
                ("local_state", text("running")),
                ("local_landing", text("{}")),
                (given::BRANCH, text("shop-42")),
            ];
            r.tables().set_run(TEAM, &r.run, &sets).await.unwrap();
            let why = RouteReason::AssigneeRunner;
            let t = r.tables();
            t.set_route(TEAM, &r.run, Executor::Local, why, Some(queued))
                .await
                .unwrap();
            assert!(r.row()[given::BRANCH].is_null(), "{}", r.story());
            assert_eq!(r.row()["local_landing"], json!(""), "{}", r.story());
        }
    });
}

/// A person has the run: a move decided before they took it says so, also
/// while finished work waits for its machine.
#[test]
fn a_move_of_a_run_its_person_has_says_who_has_it() {
    use crate::passes::local_run::tick;
    deep(|| async {
        let mut r = Replay::new().await;
        r.reach_the_code().await;
        let sets = [("local_state", text("taken_over"))];
        r.tables().set_run(TEAM, &r.run, &sets).await.unwrap();
        let why = RouteReason::RunnerNotReady;
        let went = tick::to_cloud(&r.state, TEAM, &r.run, why, None).await;
        let stays = matches!(&went, tick::Went::Stopped(w) if w == "a person has the run");
        assert!(stays, "{}", r.whole_story());
        assert_eq!(r.row()["executor"], json!("local"), "{}", r.whole_story());
    });
}

/// The queue refuses a fix round that moves to the cloud: its finished work
/// stays on the run, where it goes is said once however often it is tried,
/// and what waited behind it comes when it has gone on.
#[test]
fn a_fix_round_the_queue_refused_keeps_its_work_and_is_said_once() {
    use crate::passes::local_run::{land, tick};
    deep(|| async {
        let mut r = Replay::new().await;
        r.reach_the_code().await;
        let landing = r.machine_uploads(1, NOTED, Some(all_passed()), None).await;
        let t = r.tables();
        t.delete_work(TEAM, ANA, &r.run).await.unwrap();
        let sets = [("local_round_kind", text("ci_fix"))];
        t.set_run(TEAM, &r.run, &sets).await.unwrap();
        let round =
            json!({"type": "resume", "team_id": TEAM, "run_id": r.run, "installation_id": 7});
        t.put_blob(&Tables::blob_key(TEAM, &r.run, 1, "message"), &round)
            .await
            .unwrap();
        let queue = std::mem::take(&mut r.state.config.ci_fix_queue_url);
        let why = RouteReason::RunnerNotReady;
        let notes = |r: &Replay| r.row()["progress_notes"].to_string();
        let went = tick::to_cloud(&r.state, TEAM, &r.run, why, Some(&landing)).await;
        assert!(
            matches!(went, tick::Went::Stopped(_)),
            "{}",
            r.whole_story()
        );
        assert_ne!(r.row()["local_landing"], json!(""), "{}", r.whole_story());
        let said = notes(&r);
        for _ in 0..2 {
            land::run(&r.state, landing.clone()).await.unwrap();
            assert_ne!(r.row()["local_landing"], json!(""), "{}", r.whole_story());
        }
        assert_eq!(notes(&r), said, "said again");

        r.state.config.ci_fix_queue_url = queue;
        let from = r.aws.store.sent().len();
        land::run(&r.state, landing).await.unwrap();
        let sent = r.aws.store.sent();
        let resumes = sent[from..]
            .iter()
            .filter(|b| matches!(serde_json::from_str(b), Ok(WorkerMessage::Resume(_))));
        assert_eq!(resumes.count(), 1, "{}", r.whole_story());
        assert_eq!(r.row()["local_landing"], json!(""), "{}", r.whole_story());
        assert_eq!(notes(&r), said, "said again");
    });
}

/// A comment while a machine's finished work is on its way to its branch: no
/// new round takes the work's place, and the comment is looked at once it
/// landed. When the work doesn't get there, who wrote it hears that once, and
/// the next comment sends it again by itself.
#[test]
fn a_comment_waits_for_finished_work_to_land() {
    use crate::passes::local_run::{fix_route::Routed, land, tick};
    use aws_sdk_dynamodb::types::AttributeValue;
    deep(|| async {
        let mut r = Replay::new().await;
        r.reach_the_code().await;
        let landing = r.machine_uploads(1, NOTED, Some(all_passed()), None).await;
        let from = r.aws.store.sent().len();
        let routed = r.a_comment_is_routed(2).await;
        assert!(matches!(routed, Routed::Busy), "{}", r.whole_story());
        assert_ne!(r.row()["local_landing"], json!(""), "{}", r.whole_story());
        let waits = r.row()["local_follow_next"].to_string();
        assert!(waits.contains("Say it shorter."), "{waits}");
        assert_eq!(r.aws.store.sent().len(), from, "{}", r.whole_story());

        // Sent as often as the sweep does, and it never landed.
        let told = |r: &Replay| r.row()["local_told_landing"].clone();
        tick::run(&r.state, r.given()).await.unwrap();
        assert_eq!(told(&r), Value::Null, "told while it is on its way");
        let sends = [
            ("local_landing_sends", AttributeValue::N("5".into())),
            ("local_landing_sent_at", AttributeValue::N("1".into())),
        ];
        r.tables().set_run(TEAM, &r.run, &sends).await.unwrap();
        tick::run(&r.state, r.given()).await.unwrap();
        assert_eq!(told(&r), json!(landing.upload_key), "{}", r.whole_story());
        assert_eq!(reviews_sent(&r, from), [0u64; 0], "{}", r.whole_story());
        let lands = |r: &Replay| {
            let sent = r.aws.store.sent();
            let all = sent[from..].iter().map(|m| m.to_string());
            all.filter(|m| m.contains("LocalLand")).count()
        };
        // The same comment again is no new reason, and another one is, once.
        r.a_comment_is_routed(2).await;
        assert_eq!(lands(&r), 0, "{}", r.whole_story());
        for _ in 0..2 {
            r.a_comment_is_routed(3).await;
            assert_eq!(lands(&r), 1, "{}", r.whole_story());
        }
        assert_eq!(r.row()["local_landing_sends"], json!(0));
        // Later tries are over too: said once more.
        let over = [
            ("local_landing_sends", AttributeValue::N("9".into())),
            ("local_landing_sent_at", AttributeValue::N("1".into())),
            ("round_incomplete", text("left to Retry")),
        ];
        r.tables().set_run(TEAM, &r.run, &over).await.unwrap();
        tick::run(&r.state, r.given()).await.unwrap();
        let ended = format!("{}#over", landing.upload_key);
        assert_eq!(told(&r), json!(ended), "{}", r.whole_story());

        // It lands, and what waited comes when the run's step is over.
        land::run(&r.state, landing).await.unwrap();
        assert_eq!(r.row()["local_landing"], json!(""), "{}", r.whole_story());
        assert_eq!(r.row().get("round_incomplete"), None);
        assert_eq!(r.looks_queued(from), 1, "{}", r.whole_story());
        let over = [("status", text("awaiting_ci"))];
        r.tables().set_run(TEAM, &r.run, &over).await.unwrap();
        tick::run(&r.state, r.given()).await.unwrap();
        assert_eq!(reviews_sent(&r, from), [2, 3], "{}", r.whole_story());
    });
}

impl Replay {
    /// The run's own resume.
    fn resume(&self) -> WorkerMessage {
        WorkerMessage::Resume(common::messages::ResumeMessage {
            team_id: TEAM.into(),
            run_id: self.run.clone(),
            installation_id: 7,
            ..Default::default()
        })
    }

    /// The work is on its branch, with a pull request open.
    async fn has_a_pull_request(&self) {
        let branch = self.row()["local_branch"].as_str().unwrap().to_string();
        {
            let mut g = self.git.lock().unwrap();
            g.coderhelm_writes(&branch, ("src/cart/summary.ts", NOTED), "SHOP-42: Cart");
            g.pull = Some(pull("Cart", &branch, false));
        }
        let sets = [
            ("repo", text("fernway/shop")),
            ("branch", text(&branch)),
            ("pr_url", text("https://github.com/fernway/shop/pull/1")),
            (
                "pr_number",
                aws_sdk_dynamodb::types::AttributeValue::N("1".into()),
            ),
        ];
        let t = self.tables();
        t.set_run(TEAM, &self.run, &sets).await.unwrap();
    }

    /// A comment's round (2) waits for a machine that stays off, until the
    /// run ends with it.
    async fn ended_with_a_round(kind: RoundKind) -> Replay {
        use crate::passes::local_run::fix_route::Routed;
        let r = Replay::first_round_landed().await;
        let first = match kind {
            RoundKind::ReviewFix | RoundKind::CiFix => r.is_routed_by(2, kind, &r.resume()).await,
            _ => r.is_routed(2, kind).await,
        };
        assert!(matches!(first, Routed::Local), "{}", r.whole_story());
        let ended = [
            ("status", text("completed")),
            ("local_wait_ended", text(&chrono::Utc::now().to_rfc3339())),
        ];
        r.tables().set_run(TEAM, &r.run, &ended).await.unwrap();
        r
    }

    /// The round a machine would be offered now.
    async fn offered_round(&self) -> common::local_runs::store::Work {
        let t = self.tables();
        let w = t.work(TEAM, ANA, &self.run).await.unwrap();
        let w = w.unwrap_or_else(|| panic!("no round: {}", self.whole_story()));
        let rec = t.run_local(TEAM, &self.run).await.unwrap().unwrap();
        assert!(!rec.round_over(&w), "it is over: {}", self.whole_story());
        w
    }

    /// The reviews that wait for the round after the one working.
    fn waits_for_the_round_after(&self) -> Vec<u64> {
        let list = self.row()["local_follow_next"].clone();
        let list: Vec<Value> = serde_json::from_str(list.as_str().unwrap_or("[]")).unwrap();
        let ids = list.iter().map(|n| n["message"]["review_id"].as_u64());
        ids.flatten().collect()
    }

    /// The reviews a round is for, by what the cloud would go on from.
    async fn reviews_of(&self, round: u32) -> Vec<u64> {
        let key = Tables::blob_key(TEAM, &self.run, round, "parts");
        let parts: Value = self.tables().blob(&key).await.unwrap().unwrap();
        let all = parts["messages"].as_array().unwrap().iter();
        all.filter_map(|m| m["review_id"].as_u64()).collect()
    }
}

/// The reviews that a round answers.
fn asked(w: &common::local_runs::store::Work) -> Vec<&str> {
    let all = w.triggers.iter().map(String::as_str);
    all.filter(|t| t.starts_with("review:")).collect()
}

/// A comment on a run that ended with a round no machine took: a new round
/// begins, for what the old one was for too.
#[test]
fn a_comment_after_the_run_ended_begins_a_round_for_both() {
    use crate::passes::local_run::fix_route::Routed;
    deep(|| async {
        let r = Replay::ended_with_a_round(RoundKind::HumanReview).await;
        let t = r.tables();
        let old = t.work(TEAM, ANA, &r.run).await.unwrap().unwrap();
        let routed = r.a_comment_is_routed(3).await;
        assert!(matches!(routed, Routed::Local), "{}", r.whole_story());
        let w = r.offered_round().await;
        assert_eq!(asked(&w), ["review:2", "review:3"]);
        assert_eq!(w.what.len(), 2, "{:?}", w.what);
        assert_eq!(r.reviews_of(w.round).await, [2, 3]);
        let brief = r.brief(w.round).await.unwrap();
        let said = serde_json::to_string(&brief.fix).unwrap();
        assert_eq!(said.matches("Say it shorter.").count(), 2, "{said}");
        // A machine's poll that had read the old round leaves the new one.
        t.drop_work(&old).await.unwrap();
        assert_eq!(r.offered_round().await.triggers, w.triggers);
    });
}

/// The same comment again on such a run isn't covered by the round that is
/// over: it is offered again, once.
#[test]
fn a_round_that_is_over_covers_nothing() {
    use crate::passes::local_run::fix_route::Routed;
    deep(|| async {
        let r = Replay::ended_with_a_round(RoundKind::HumanReview).await;
        let routed = r.a_comment_is_routed(2).await;
        assert!(matches!(routed, Routed::Local), "{}", r.whole_story());
        let w = r.offered_round().await;
        assert_eq!(asked(&w), ["review:2"]);
        assert_eq!(r.reviews_of(w.round).await, [2]);
    });
}

/// A conflict's round is a merge and nothing else, so of a conflict and a
/// comment one begins and the other waits for the round after it.
#[test]
fn a_conflict_after_the_run_ended_begins_and_the_comment_comes_after() {
    use crate::passes::local_run::fix_route::Routed;
    let (review, conflict) = (RoundKind::HumanReview, RoundKind::Conflict);
    deep(move || async move {
        for (old, new) in [(review, conflict), (conflict, review)] {
            let mut r = Replay::ended_with_a_round(old).await;
            r.taken = r.aws.store.sent().len();
            let routed = r.is_routed(3, new).await;
            assert!(matches!(routed, Routed::Local), "{}", r.whole_story());
            let w = r.offered_round().await;
            assert_eq!(w.kind(), new);
            assert_eq!(r.reviews_of(w.round).await, [3], "{new:?}");
            let waits: Vec<Value> =
                serde_json::from_str(r.row()["local_follow_next"].as_str().unwrap()).unwrap();
            assert_eq!(waits.len(), 1, "{waits:?}");
            assert_eq!(waits[0]["message"]["review_id"], json!(2), "{waits:?}");
        }
    });
}

/// A machine polled after the run ended: its round is in no list and offered
/// to nobody, and what it was for is still done, by the next comment's round,
/// in the cloud, or by Retry. It is done once.
#[test]
fn a_poll_after_the_run_ended_loses_nothing() {
    use crate::passes::local_run::{fix_route::Routed, tick};
    deep(|| async {
        for how in ["comment", "cloud", "retry"] {
            let r = Replay::ended_with_a_round(RoundKind::HumanReview).await;
            let t = r.tables();
            let old = t.work(TEAM, ANA, &r.run).await.unwrap().unwrap();
            t.end_work(&old).await.unwrap();
            assert!(t.work(TEAM, ANA, &r.run).await.unwrap().is_none());
            assert!(!r.row()["local_ended_round"].is_null(), "{how}");
            let from = r.aws.store.sent().len();
            if how == "retry" {
                // What Retry writes, and the move it asks for.
                let sets = [("status", text("running")), ("local_wait_ended", text(""))];
                t.set_run(TEAM, &r.run, &sets).await.unwrap();
                let epoch = r.row()["lease_epoch"].as_u64().unwrap();
                tick::run(&r.state, r.moves_at(epoch)).await.unwrap();
                assert_eq!(reviews_sent(&r, from), [2], "{}", r.whole_story());
            } else if how == "cloud" {
                let cloud = [("local_follow_choice", text("cloud"))];
                t.set_run(TEAM, &r.run, &cloud).await.unwrap();
                let routed = r.a_comment_is_routed(3).await;
                assert!(matches!(routed, Routed::Cloud), "{}", r.whole_story());
                assert_eq!(r.waits_for_the_round_after(), [2], "{}", r.whole_story());
                assert!(r.row()["local_wait_ended"].is_null());
            } else {
                let routed = r.a_comment_is_routed(3).await;
                assert!(matches!(routed, Routed::Local), "{}", r.whole_story());
                let w = r.offered_round().await;
                assert_eq!(r.reviews_of(w.round).await, [2, 3]);
            }
            assert!(r.row()["local_ended_round"].is_null(), "{how}");
        }
    });
}

/// Two comments at once on such a run: one round for all three.
#[test]
fn two_comments_at_once_after_the_run_ended_make_one_round() {
    use crate::passes::local_run::fix_route::Routed;
    deep(|| async {
        let r = Replay::ended_with_a_round(RoundKind::HumanReview).await;
        let (a, b) = tokio::join!(r.a_comment_is_routed(3), r.a_comment_is_routed(4));
        assert!(matches!(a, Routed::Local), "{}", r.whole_story());
        assert!(matches!(b, Routed::Local), "{}", r.whole_story());
        let w = r.offered_round().await;
        let mut both = r.reviews_of(w.round).await;
        both.sort();
        assert_eq!(both, [2, 3, 4]);
        assert_eq!(asked(&w).len(), 3, "{:?}", w.triggers);
    });
}

/// A comment on such a run that the cloud takes: what the old round was for
/// goes there too, once the comment's round is over.
#[test]
fn a_comment_the_cloud_takes_brings_the_ended_round_along() {
    use crate::passes::local_run::{fix_route::Routed, tick};
    deep(|| async {
        let r = Replay::ended_with_a_round(RoundKind::HumanReview).await;
        let cloud = [("local_follow_choice", text("cloud"))];
        r.tables().set_run(TEAM, &r.run, &cloud).await.unwrap();
        let from = r.aws.store.sent().len();
        let routed = r.a_comment_is_routed(3).await;
        assert!(matches!(routed, Routed::Cloud), "{}", r.whole_story());
        assert!(reviews_sent(&r, from).is_empty(), "{}", r.whole_story());
        assert_eq!(r.waits_for_the_round_after(), [2]);
        assert_eq!(r.looks_queued(from), 1, "{}", r.whole_story());
        let left = r.tables().work(TEAM, ANA, &r.run).await.unwrap();
        assert!(left.is_none(), "{left:?}");
        // While that round works, and after it.
        for (status, sent) in [("running", &[][..]), ("completed", &[2])] {
            let now = [("status", text(status))];
            r.tables().set_run(TEAM, &r.run, &now).await.unwrap();
            tick::run(&r.state, r.given()).await.unwrap();
            assert_eq!(reviews_sent(&r, from), sent, "{status}");
        }
        assert_eq!(r.row()["local_follow_next"], json!(""));
    });
}

/// The same, when the old round was for a red check or a finding of
/// CoderHelm's reviewer. Its resume finds the run waiting for CI with that
/// fix, and works on it.
#[test]
fn a_resume_comes_after_the_comment_the_cloud_took() {
    use crate::passes::local_run::{fix_route::Routed, tick};
    use aws_sdk_dynamodb::types::AttributeValue;
    for kind in [RoundKind::ReviewFix, RoundKind::CiFix] {
        deep(move || async move {
            let mut r = Replay::ended_with_a_round(kind).await;
            let cloud = [("local_follow_choice", text("cloud"))];
            r.tables().set_run(TEAM, &r.run, &cloud).await.unwrap();
            r.has_a_pull_request().await;
            let from = r.aws.store.sent().len();
            let routed = r.a_comment_is_routed(3).await;
            assert!(matches!(routed, Routed::Cloud), "{}", r.whole_story());
            let resumes = |r: &Replay| {
                let sent = r.aws.store.sent()[from..].to_vec();
                let is =
                    |b: &&String| matches!(serde_json::from_str(b), Ok(WorkerMessage::Resume(_)));
                sent.iter().filter(is).count()
            };
            let later = chrono::Utc::now().timestamp() + 600;
            let unfinished = AttributeValue::M(Default::default());
            // The comment's round has the writer's slot, then works on in
            // another step, then stops unfinished: its person goes on first.
            for (field, value) in [
                ("writer_until", AttributeValue::N(later.to_string())),
                ("status", text("running")),
                ("round_incomplete", unfinished),
            ] {
                let t = r.tables();
                t.set_run(TEAM, &r.run, &[(field, value)]).await.unwrap();
                tick::run(&r.state, r.given()).await.unwrap();
                assert_eq!(resumes(&r), 0, "{field}: {}", r.whole_story());
                assert_ne!(r.row()["local_follow_next"], json!(""), "{field}");
                let mut row = r.row();
                row["status"] = json!("completed");
                let gone = ["writer_until", "round_incomplete"];
                let fields = row.as_object().unwrap().iter();
                let left = fields.filter(|(k, _)| !gone.contains(&k.as_str()));
                let left: Vec<_> = left.map(|(k, v)| (k.as_str(), v.clone())).collect();
                r.aws.store.put("runs", &left);
            }
            tick::run(&r.state, r.given()).await.unwrap();
            assert_eq!(resumes(&r), 1, "{}", r.whole_story());
            assert_eq!(r.row()["status"], json!("awaiting_ci"));
            assert_eq!(r.row()["local_follow_next"], json!(""));
            let asked = r.calls.lock().unwrap().len();
            r.taken = from;
            r.go_on().await;
            let calls = r.calls.lock().unwrap();
            let told = calls[asked..]
                .iter()
                .any(|c| c.asked.contains("Say it shorter."));
            drop(calls);
            assert!(told, "{kind:?}: {}", r.whole_story());
        });
    }
}

impl Replay {
    /// Round 2, a fix, waits for Ana's machine, which sent half of it before.
    async fn half_a_fix_was_sent(kind: RoundKind, path: &str, half: &str) -> Replay {
        use common::run_round::{Kind, Round};
        let r = Replay::first_round_landed().await;
        r.has_a_pull_request().await;
        let resumed = [RoundKind::ReviewFix, RoundKind::CiFix].contains(&kind);
        if resumed {
            r.is_routed_by(2, kind, &r.resume()).await;
            let of = match kind {
                RoundKind::CiFix => Kind::CiFix,
                _ => Kind::ReviewFix,
            };
            let now = chrono::Utc::now();
            let parked = Round::start(of, 1, "", "Say it shorter.", true, now).parked(false);
            crate::passes::round::record(&r.state, TEAM, &r.run, &parked).await;
        } else {
            r.is_routed(2, kind).await;
        }
        let state = r.row()["local_state"].as_str().unwrap().to_string();
        let (_, key) = keeps(&r, kind.as_str(), path, half).await;
        let sets = [("local_state", text(&state)), ("status", text("running"))];
        r.tables().set_run(TEAM, &r.run, &sets).await.unwrap();
        r.sends(2, &key).await;
        r
    }

    /// The work at `key` is what the machine of `round` sent of it, as the
    /// gateway takes it.
    async fn sends(&self, round: u32, key: &str) -> String {
        use common::local_runs::sent;
        let t = self.tables();
        let work: Option<Value> = t.blob(key).await.unwrap();
        let key = Tables::blob_key(TEAM, &self.run, round, "checkpoint");
        t.put_blob(&key, &work.unwrap()).await.unwrap();
        let none = [("local_checkpoint", text(""))];
        if round == 2 {
            t.set_run(TEAM, &self.run, &none).await.unwrap();
        }
        let rec = t.run_local(TEAM, &self.run).await.unwrap().unwrap();
        let mut sets = sent::goes_on_from(&rec, &key);
        sets.push(sent::sent_now(1_766_600_000));
        sets.push(("local_work_went", text("")));
        t.set_run(TEAM, &self.run, &sets).await.unwrap();
        key
    }

    fn holds(&self, branch: &str, path: &str) -> Option<String> {
        let g = self.git.lock().unwrap();
        let there = g.refs.contains_key(&format!("heads/{branch}"));
        there.then(|| g.read(branch, path)).flatten()
    }
}

/// A fix round that moves to the cloud goes on from what its machine sent:
/// the work is on the branch the cloud's round writes to, once, and stays
/// kept until the round has landed.
#[test]
fn the_cloud_goes_on_from_half_a_fix_a_machine_sent() {
    use crate::passes::local_run::tick;
    let (path, half) = ("src/cart/half.ts", "export const half = 1;\n");
    for kind in [
        RoundKind::ReviewFix,
        RoundKind::CiFix,
        RoundKind::HumanReview,
    ] {
        deep(move || async move {
            let r = Replay::half_a_fix_was_sent(kind, path, half).await;
            let branch = r.row()["branch"].as_str().unwrap().to_string();
            let key = r.row()["local_checkpoint"].clone();
            let epoch = r.row()["lease_epoch"].as_u64().unwrap();
            tick::run(&r.state, r.moves_at(epoch)).await.unwrap();
            let wip = common::run_round::wip_branch(&branch);
            let there = r.holds(&wip, path);
            assert_eq!(
                there.as_deref(),
                Some(half),
                "{kind:?}: {}",
                r.whole_story()
            );
            assert_eq!(r.holds(&branch, path), None, "{kind:?}: not landed");
            let row = r.row();
            assert_eq!(row["local_checkpoint"], key, "{kind:?}: still kept");
            assert_eq!(row["local_work_went"], key, "{kind:?}");
            if kind != RoundKind::HumanReview {
                assert_eq!(row["round"]["wip_branch"], json!(wip), "{row}");
            }
        });
    }
}

impl Replay {
    /// The rounds that went to the cloud since `from`.
    fn rounds_sent(&self, from: usize) -> usize {
        let sent = self.aws.store.sent();
        let round = |b: &&String| {
            let m = serde_json::from_str(b);
            matches!(m, Ok(WorkerMessage::Resume(_) | WorkerMessage::Feedback(_)))
        };
        sent[from..].iter().filter(round).count()
    }

    /// The worker that moved round 2 to the cloud stopped before it sent it.
    async fn its_mover_stopped(&self) {
        let long_ago = aws_sdk_dynamodb::types::AttributeValue::N("1".into());
        let sets = [
            ("executor", text("cloud")),
            ("local_state", text("moved_to_cloud")),
            ("lease_holder", text(common::local_runs::landing::MOVER)),
            ("lease_until", long_ago),
        ];
        self.tables().set_run(TEAM, &self.run, &sets).await.unwrap();
    }
}

/// GitHub fails while the machine's work is put on a branch. The round goes
/// to the cloud all the same: with the work when that was for a moment, else
/// without it, and the run says so. So does a comment on a run that is done.
#[test]
fn a_fix_round_goes_to_the_cloud_also_when_github_fails() {
    use crate::passes::local_run::tick;
    let (path, half) = ("src/cart/half.ts", "export const half = 1;\n");
    for (kind, status) in [
        (RoundKind::ReviewFix, "running"),
        (RoundKind::HumanReview, "completed"),
    ] {
        for always in [false, true] {
            deep(move || async move {
                let r = Replay::half_a_fix_was_sent(kind, path, half).await;
                let sets = [("status", text(status))];
                r.tables().set_run(TEAM, &r.run, &sets).await.unwrap();
                let branch = r.row()["branch"].as_str().unwrap().to_string();
                let key = r.row()["local_checkpoint"].clone();
                let fails: &'static str = format!("git/ref/heads/{branch}").leak();
                match always {
                    true => r.git.lock().unwrap().refuses = Some(fails),
                    false => r.git.lock().unwrap().refuses_once = Some(fails),
                }
                let from = r.aws.store.sent().len();
                let epoch = r.row()["lease_epoch"].as_u64().unwrap();
                tick::run(&r.state, r.moves_at(epoch)).await.unwrap();
                let story = r.whole_story();
                assert_eq!(r.rounds_sent(from), 1, "{kind:?} {always}: {story}");
                assert_eq!(r.row()["lease_holder"], json!(""), "{story}");
                assert_eq!(r.row()["local_checkpoint"], key, "still kept");
                // What couldn't be put is the next round's to go on from.
                let went = r.row()["local_work_went"] == key;
                assert_eq!(went, !always, "{story}");
                let there = r.holds(&common::run_round::wip_branch(&branch), path);
                assert_eq!(there.is_some(), !always, "{story}");
                let said = story.contains("the cloud's round starts without it");
                assert_eq!(said, always, "{story}");
            });
        }
    }
}

/// The queue refuses the round, or the worker that moves it stops halfway:
/// the same move goes on later, once, from the same branch.
#[test]
fn a_fix_round_that_stopped_on_its_way_to_the_cloud_goes_on() {
    use crate::passes::local_run::tick;
    let (path, half) = ("src/cart/half.ts", "export const half = 1;\n");
    for clash in [false, true] {
        deep(move || async move {
            let mut r = Replay::half_a_fix_was_sent(RoundKind::ReviewFix, path, half).await;
            let branch = r.row()["branch"].as_str().unwrap().to_string();
            if clash {
                let newer = (path, "export const half = 2;\n");
                let mut g = r.git.lock().unwrap();
                g.coderhelm_writes(&branch, newer, "SHOP-42: Newer");
            }
            let from = r.aws.store.sent().len();
            let epoch = r.row()["lease_epoch"].as_u64().unwrap();
            let queue = std::mem::take(&mut r.state.config.ci_fix_queue_url);
            tick::run(&r.state, r.moves_at(epoch)).await.unwrap();
            assert_eq!(r.rounds_sent(from), 0, "{}", r.whole_story());
            r.state.config.ci_fix_queue_url = queue;
            // Somebody may still be at it.
            tick::run(&r.state, r.moves_at(epoch)).await.unwrap();
            assert_eq!(r.rounds_sent(from), 0, "{}", r.whole_story());
            // Where the work went was never written.
            r.its_mover_stopped().await;
            let sets = [("local_work_went", text("")), ("local_work_on", text(""))];
            r.tables().set_run(TEAM, &r.run, &sets).await.unwrap();
            let refs = |r: &Replay| r.git.lock().unwrap().refs.clone();
            let before = refs(&r);
            for _ in 0..2 {
                tick::run(&r.state, r.moves_at(epoch)).await.unwrap();
            }
            let story = r.whole_story();
            assert_eq!(r.rounds_sent(from), 1, "{story}");
            assert_eq!(refs(&r), before, "no second branch: {story}");
            let on = match clash {
                true => format!("{branch}-machine-2"),
                false => common::run_round::wip_branch(&branch),
            };
            assert_eq!(r.holds(&on, path).as_deref(), Some(half), "{story}");
            assert_eq!(r.row()["lease_holder"], json!(""), "{story}");
        });
    }
}

/// A run from before runs kept when work was sent: only a round's own work is
/// put for the cloud, never what an earlier round left there, and nothing the
/// cloud had before.
#[test]
fn an_older_run_gives_the_cloud_only_the_rounds_own_work() {
    use crate::passes::local_run::{sent_work, tick};
    use common::local_runs::store::SENT_AT;
    let (path, half) = ("src/cart/half.ts", "export const half = 1;\n");
    for (own, had) in [(false, false), (true, false), (true, true)] {
        deep(move || async move {
            let kind = RoundKind::HumanReview;
            let r = Replay::half_a_fix_was_sent(kind, path, half).await;
            let t = r.tables();
            let zero = aws_sdk_dynamodb::types::AttributeValue::N("0".into());
            let mut sets = vec![(SENT_AT, zero)];
            if !own {
                let key = Tables::blob_key(TEAM, &r.run, 1, "checkpoint");
                sets.push(("local_checkpoint", text(&key)));
            }
            t.set_run(TEAM, &r.run, &sets).await.unwrap();
            let from = r.aws.store.sent().len();
            if had {
                r.its_mover_stopped().await;
                let again = WorkerMessage::Feedback(comment_on(&r, 2));
                let now = (kind, "Say it shorter.");
                let on = sent_work::for_round(&r.state, (TEAM, &r.run), &again, now).await;
                assert_eq!(on, "", "{}", r.whole_story());
            } else {
                let epoch = r.row()["lease_epoch"].as_u64().unwrap();
                tick::run(&r.state, r.moves_at(epoch)).await.unwrap();
                assert_eq!(r.rounds_sent(from), 1, "{}", r.whole_story());
            }
            let branch = r.row()["branch"].as_str().unwrap().to_string();
            let there = r.holds(&common::run_round::wip_branch(&branch), path);
            assert_eq!(there.is_some(), own && !had, "{}", r.whole_story());
        });
    }
}

/// The machine's finished work can't land, because somebody changed the same
/// file, and the cloud's round takes it up on its branch. No later round goes
/// on from it a second time. When the cloud can't land it either, it stays on
/// a branch of its own.
#[test]
fn finished_work_the_cloud_took_up_is_no_later_rounds() {
    use crate::passes::local_run::land;
    let path = "src/cart/summary.ts";
    let shorter = "export const summary = () => \"\";\n";
    for lands in [false, true] {
        deep(move || async move {
            let r = Replay::first_round_landed().await;
            r.has_a_pull_request().await;
            r.is_routed(2, RoundKind::HumanReview).await;
            let up = r.machine_uploads(2, shorter, Some(all_passed()), None);
            let landing = up.await;
            let branch = r.row()["local_pr_branch"].as_str().unwrap().to_string();
            let head = format!("heads/{branch}");
            let was = r.git.lock().unwrap().refs[&head].clone();
            r.git
                .lock()
                .unwrap()
                .somebody_writes(&branch, path, "// Newer\n");
            let from = r.aws.store.sent().len();
            land::run(&r.state, landing.clone()).await.unwrap();
            let story = r.whole_story();
            assert_eq!(reviews_sent(&r, from), [2], "{story}");
            let wip = common::run_round::wip_branch(&branch);
            assert_eq!(r.holds(&wip, path).as_deref(), Some(shorter), "{story}");
            let key = json!(landing.upload_key);
            assert_eq!(r.row()["local_checkpoint"], key, "{story}");

            if lands {
                // They took it back, so the cloud's round can land it.
                r.git.lock().unwrap().refs.insert(head, was);
            }
            let again = comment_on(&r, 2);
            crate::passes::feedback::run(&r.state, again).await.unwrap();
            let story = r.whole_story();
            assert_eq!(r.row()["local_work_went"], key, "{story}");
            let there = r.holds(&branch, path);
            assert_eq!(there.as_deref() == Some(shorter), lands, "{story}");
            let aside = format!("{branch}-machine-2");
            if lands {
                assert_eq!(r.row()["local_checkpoint"], json!(""), "{story}");
            } else {
                // The cloud's round begins again without it, and says where it
                // is.
                assert_eq!(r.row()["local_checkpoint"], key, "still kept: {story}");
                assert_eq!(r.holds(&wip, path), None, "{story}");
                assert_eq!(r.holds(&aside, path).as_deref(), Some(shorter), "{story}");
                assert!(story.contains(&format!("is on `{aside}` now")), "{story}");
            }
            let next = common::local_runs::store::Work {
                round: 3,
                kind: Some(RoundKind::CiFix),
                ..Default::default()
            };
            let rec = r.tables().run_local(TEAM, &r.run).await.unwrap().unwrap();
            assert_eq!(rec.sent_for(&next), None, "{story}");
        });
    }
}

impl Replay {
    fn github(&self) -> crate::clients::github::GitHubClient {
        let secrets = &self.state.secrets;
        crate::clients::github::GitHubClient::new(
            &secrets.github_app_id,
            &secrets.github_private_key,
            7,
            &self.state.http,
        )
        .unwrap()
    }

    /// `f` on the pull request, as a round of the cloud has it.
    fn on_the_pull<'a>(
        &'a self,
        github: &'a crate::clients::github::GitHubClient,
        branch: &'a str,
    ) -> crate::passes::round::Pr<'a> {
        crate::passes::round::Pr {
            state: &self.state,
            run: (TEAM, &self.run),
            github,
            owner: "fernway",
            repo: "shop",
            branch,
        }
    }

    /// A round of the cloud with nothing of its own yet writes `text` and is
    /// on the pull request.
    async fn the_cloud_lands(&self, branch: &str, text: &str) {
        use crate::passes::round;
        let github = self.github();
        let pr = self.on_the_pull(&github, branch);
        let from = round::branch_head(&github, "fernway", "shop", branch).await;
        let wip = round::open_wip(&pr, "").await.unwrap();
        let file = ("src/cart/other.ts", text);
        {
            let mut g = self.git.lock().unwrap();
            g.coderhelm_writes(&wip, file, "SHOP-42: Other");
        }
        let landed = round::land(&pr, &wip, &from, "SHOP-42: Other").await;
        let story = self.whole_story();
        assert!(matches!(landed, round::Landed::Pushed { .. }), "{story}");
        assert_eq!(self.holds(branch, file.0).as_deref(), Some(text), "{story}");
        assert_eq!(self.holds(&wip, file.0), None, "{story}");
    }

    /// Whether a machine's next fix round goes on from what was sent.
    async fn the_next_goes_on_from(&self, key: &Value) -> bool {
        let next = common::local_runs::store::Work {
            round: 4,
            kind: Some(RoundKind::CiFix),
            ..Default::default()
        };
        let rec = self.tables().run_local(TEAM, &self.run).await;
        rec.unwrap().unwrap().sent_for(&next) == key.as_str()
    }
}

const OTHER: &str = "export const other = 1;\n";

/// The run ended while a review fix waited that a machine had half done, and
/// a red check's round goes first, in the cloud. The review fix comes after it
/// and goes on from that half.
#[test]
fn a_waiting_fixs_work_outlives_another_rounds_landing() {
    use crate::passes::local_run::{fix_route::Routed, sent_work};
    let (path, half) = ("src/cart/half.ts", "export const half = 1;\n");
    deep(move || async move {
        let r = Replay::half_a_fix_was_sent(RoundKind::ReviewFix, path, half).await;
        let key = r.row()["local_checkpoint"].clone();
        let branch = r.row()["branch"].as_str().unwrap().to_string();
        let ended = [
            ("status", text("completed")),
            ("local_wait_ended", text(&chrono::Utc::now().to_rfc3339())),
            ("local_follow_choice", text("cloud")),
            (
                "local_round",
                aws_sdk_dynamodb::types::AttributeValue::N("2".into()),
            ),
        ];
        r.tables().set_run(TEAM, &r.run, &ended).await.unwrap();
        let routed = r.is_routed_by(3, RoundKind::CiFix, &r.resume()).await;
        assert!(matches!(routed, Routed::Cloud), "{}", r.whole_story());
        let waits = r.row()["local_follow_next"].to_string();
        assert!(waits.contains("review_fix"), "{waits}");
        let run = (TEAM, r.run.as_str());
        let red = (RoundKind::CiFix, "Say it shorter.");
        let on = sent_work::for_round(&r.state, run, &r.resume(), red).await;
        assert_eq!(on, "", "{}", r.whole_story());
        r.the_cloud_lands(&branch, OTHER).await;
        assert_eq!(r.row()["local_checkpoint"], key, "{}", r.whole_story());
        assert_eq!(r.holds(&format!("{branch}-machine-2"), path), None);
        let fix = (RoundKind::ReviewFix, "Say it shorter.");
        let on = sent_work::for_round(&r.state, run, &r.resume(), fix).await;
        assert_eq!(
            r.holds(&on, path).as_deref(),
            Some(half),
            "{}",
            r.whole_story()
        );
    });
}

/// The cloud's round starts clean, or another comment's round starts first.
/// The machine's work on the branch gets one of its own, and is over once a
/// round landed. When that branch can't be made, the round's branch goes all
/// the same: CoderHelm has the work as it was sent, and it is the next round's.
#[test]
fn a_machines_work_is_never_written_over_on_the_rounds_branch() {
    use crate::passes::{local_run::tick, round};
    let (path, half) = ("src/cart/half.ts", "export const half = 1;\n");
    // The last: GitHub does not say where the branch is.
    for (clean, fails) in [
        (true, None),
        (true, Some("/git/refs")),
        (false, None),
        (false, Some("/git/refs")),
        (true, Some("/git/ref/heads/coderhelm-wip/coderhelm/shop-42")),
    ] {
        deep(move || async move {
            let r = Replay::half_a_fix_was_sent(RoundKind::ReviewFix, path, half).await;
            let key = r.row()["local_checkpoint"].clone();
            let branch = r.row()["branch"].as_str().unwrap().to_string();
            let wip = common::run_round::wip_branch(&branch);
            let epoch = r.row()["lease_epoch"].as_u64().unwrap();
            tick::run(&r.state, r.moves_at(epoch)).await.unwrap();
            assert_eq!(r.holds(&wip, path).as_deref(), Some(half));
            let github = r.github();
            let pr = r.on_the_pull(&github, &branch);
            let reads = fails == Some("/git/refs");
            let last = {
                let mut g = r.git.lock().unwrap();
                g.refuses = fails;
                g.refs[&format!("heads/{wip}")].clone()
            };
            if clean {
                let now = chrono::Utc::now();
                let kind = common::run_round::Kind::ReviewFix;
                let mut same = common::run_round::Round::start(kind, 1, "", "", true, now);
                same.wip_branch = wip.clone();
                round::start_clean(&pr, &mut same).await;
            } else {
                let on = round::open_wip(&pr, "").await;
                let on = on.map_err(|e| e.to_string());
                assert_eq!(on.is_err(), fails.is_some(), "{on:?}");
            }
            let fails = fails.is_some();
            assert_eq!(r.holds(&wip, path), None);
            r.git.lock().unwrap().refuses = None;
            let aside = format!("{branch}-machine-2");
            let story = r.whole_story();
            let there = r.holds(&aside, path);
            assert_eq!(there.as_deref(), (!fails).then_some(half), "{story}");
            // What the cloud wrote on top can be found by its commit, when
            // that could be read.
            let went = story.contains(&format!("went with the branch `{wip}`"));
            assert_eq!(went, fails, "{story}");
            let named = story.contains(&format!("`{wip}`, whose last commit was `{last}`"));
            assert_eq!(named, reads, "{story}");
            assert_eq!(story.contains(&aside), !fails, "{story}");
            let named = r.row()["local_work_on"].to_string().contains(&wip);
            assert!(!named, "{story}");
            r.the_cloud_lands(&branch, OTHER).await;
            let story = r.whole_story();
            let only_kept = fails;
            let next = r.the_next_goes_on_from(&key).await;
            assert_eq!(next, only_kept, "{story}");
            let kept = r.row()["local_checkpoint"] == key;
            assert_eq!(kept, only_kept, "{story}");
            let there = r.holds(&aside, path);
            assert_eq!(there.is_none(), only_kept, "{story}");
        });
    }
}

/// A machine's work goes with the round's branch only while CoderHelm has it as
/// it was sent, and then gets a branch at the next step, also when newer work
/// took its place in the run. A branch that somebody deleted stops no round,
/// and the work CoderHelm has of it is the next round's.
#[test]
fn a_rounds_branch_never_takes_a_machines_work_with_it() {
    use crate::passes::{local_run::tick, round};
    let (path, half) = ("src/cart/half.ts", "export const half = 1;\n");
    for (gone, stored) in [(false, true), (false, false), (true, true)] {
        deep(move || async move {
            let r = Replay::half_a_fix_was_sent(RoundKind::ReviewFix, path, half).await;
            let key = r.row()["local_checkpoint"].clone();
            let branch = r.row()["branch"].as_str().unwrap().to_string();
            let wip = common::run_round::wip_branch(&branch);
            let aside = format!("{branch}-machine-2");
            let epoch = r.row()["lease_epoch"].as_u64().unwrap();
            tick::run(&r.state, r.moves_at(epoch)).await.unwrap();
            let github = r.github();
            let pr = r.on_the_pull(&github, &branch);
            if gone {
                let refs = &mut r.git.lock().unwrap().refs;
                refs.remove(&format!("heads/{wip}")).unwrap();
            } else {
                // Newer work took its place in the run.
                let newer = [("local_checkpoint", text("newer"))];
                r.tables().set_run(TEAM, &r.run, &newer).await.unwrap();
                if !stored {
                    r.tables().delete_blob(key.as_str().unwrap()).await;
                }
                r.git.lock().unwrap().refuses = Some("/git/refs");
                round::drop_wip(&pr, &wip).await;
                r.git.lock().unwrap().refuses = None;
                let there = r.holds(&wip, path);
                assert_eq!(there.is_some(), !stored, "{}", r.whole_story());
            }
            let on = round::open_wip(&pr, "").await;
            let story = r.whole_story();
            assert_eq!(on.map_err(|e| e.to_string()), Ok(wip.clone()), "{story}");
            assert_eq!(r.holds(&wip, path), None, "{story}");
            let there = r.holds(&aside, path);
            assert_eq!(there.as_deref(), (!gone).then_some(half), "{story}");
            assert_eq!(r.the_next_goes_on_from(&key).await, gone, "{story}");
        });
    }
}

/// A machine's round lands on the branch where the cloud left the unfinished
/// work of an earlier one: that work isn't in it, and goes on a branch of its
/// own, also when GitHub makes it only at the second try. When the landing
/// fails, or somebody deleted the branch before, it gets one at the next step
/// from what CoderHelm has. While it is nowhere else, nothing lands, and the
/// run says so in words of its own.
#[test]
fn a_machines_landing_keeps_what_the_cloud_had_of_an_earlier_round() {
    use crate::passes::{
        local_run::{land, tick},
        round,
    };
    let (path, half) = ("src/cart/half.ts", "export const half = 1;\n");
    let more = format!("{NOTED}export const notes = true;\n");
    for (fails, gone, stored) in [
        (false, false, true),
        (true, false, true),
        (true, false, false),
        (false, true, true),
        (true, true, true),
    ] {
        let more = more.clone();
        deep(move || async move {
            let r = Replay::half_a_fix_was_sent(RoundKind::HumanReview, path, half).await;
            let key = r.row()["local_checkpoint"].clone();
            let branch = r.row()["branch"].as_str().unwrap().to_string();
            let wip = common::run_round::wip_branch(&branch);
            let epoch = r.row()["lease_epoch"].as_u64().unwrap();
            tick::run(&r.state, r.moves_at(epoch)).await.unwrap();
            assert_eq!(r.row()["local_work_went"], key, "{}", r.whole_story());
            // The cloud took its round and stopped, with the work still on its
            // branch.
            assert_eq!(r.row()["local_fix_pending"], json!("cloud"));
            let over = [
                ("local_fix_pending", text("")),
                ("status", text("awaiting_ci")),
                ("local_state", text("pushed")),
                ("executor", text("local")),
            ];
            r.tables().set_run(TEAM, &r.run, &over).await.unwrap();
            r.is_routed(3, RoundKind::HumanReview).await;
            let third = r.offered_round().await.round;
            let landing = r.machine_uploads(third, &more, Some(all_passed()), None);
            let landing = landing.await;
            if gone {
                let refs = &mut r.git.lock().unwrap().refs;
                refs.remove(&format!("heads/{wip}")).unwrap();
            }
            if !stored {
                r.tables().delete_blob(key.as_str().unwrap()).await;
            }
            if fails {
                r.git.lock().unwrap().refuses = Some("/git/refs");
                land::run(&r.state, landing.clone()).await.unwrap();
                r.git.lock().unwrap().refuses = None;
                let story = r.whole_story();
                assert_eq!(r.holds(&wip, path).is_some(), !stored, "{story}");
                let said = story.contains("work couldn't be moved off");
                assert_eq!(said, !stored, "{story}");
                // The finished work is the run's now.
                assert_eq!(r.row()["local_checkpoint"], landing.upload_key.as_str());
                let github = r.github();
                let pr = r.on_the_pull(&github, &branch);
                round::open_wip(&pr, "").await.unwrap();
                assert_eq!(r.holds(&wip, path), None);
                let aside = format!("{branch}-machine-2");
                let story = r.whole_story();
                assert_eq!(r.holds(&aside, path).as_deref(), Some(half), "{story}");
                return;
            }
            if !gone {
                r.git.lock().unwrap().refuses_once = Some("/git/refs");
            }
            land::run(&r.state, landing).await.unwrap();
            let story = r.whole_story();
            let summary = r.holds(&branch, "src/cart/summary.ts");
            assert_eq!(summary.as_deref(), Some(more.as_str()), "{story}");
            let g = r.git.lock().unwrap().refs.clone();
            let aside = g.keys().find(|b| b.contains("-machine-"));
            assert_eq!(aside.is_some(), !gone, "{g:?} {story}");
            if let Some(on) = aside {
                let on = on.trim_start_matches("heads/");
                assert_eq!(r.holds(on, path).as_deref(), Some(half), "{story}");
            }
            assert_eq!(r.the_next_goes_on_from(&key).await, gone, "{story}");
        });
    }
}

/// The cloud has the half of round 2 on its branch and stopped. The machine of
/// round 3 sends its half and goes away. Both halves are on branches of their
/// own once a round starts clean, or another one starts.
#[test]
fn work_of_two_rounds_outlives_the_next_one() {
    use crate::passes::{local_run::tick, round};
    let (path, half) = ("src/cart/half.ts", "export const half = 1;\n");
    let (newer_path, newer) = ("src/cart/newer.ts", "export const newer = 1;\n");
    for clean in [true, false] {
        deep(move || async move {
            let r = Replay::half_a_fix_was_sent(RoundKind::HumanReview, path, half).await;
            let branch = r.row()["branch"].as_str().unwrap().to_string();
            let wip = common::run_round::wip_branch(&branch);
            let epoch = r.row()["lease_epoch"].as_u64().unwrap();
            tick::run(&r.state, r.moves_at(epoch)).await.unwrap();
            let over = [
                ("local_fix_pending", text("")),
                ("status", text("awaiting_ci")),
                ("local_state", text("pushed")),
                ("executor", text("local")),
            ];
            r.tables().set_run(TEAM, &r.run, &over).await.unwrap();
            r.is_routed(3, RoundKind::HumanReview).await;
            let state = r.row()["local_state"].as_str().unwrap().to_string();
            let (_, key) = keeps(&r, "human_review", newer_path, newer).await;
            let earlier = Tables::blob_key(TEAM, &r.run, 2, "checkpoint");
            let sets = [
                ("local_state", text(&state)),
                ("local_checkpoint", text(&earlier)),
                (
                    "local_round",
                    aws_sdk_dynamodb::types::AttributeValue::N("3".into()),
                ),
            ];
            r.tables().set_run(TEAM, &r.run, &sets).await.unwrap();
            r.sends(3, &key).await;
            let epoch = r.row()["lease_epoch"].as_u64().unwrap();
            let moves = common::local_runs::TickMessage {
                round: 3,
                ..r.moves_at(epoch)
            };
            tick::run(&r.state, moves).await.unwrap();
            let story = r.whole_story();
            let on = |round: u32, path: &str| r.holds(&format!("{branch}-machine-{round}"), path);
            assert_eq!(on(3, newer_path).as_deref(), Some(newer), "{story}");
            assert_eq!(r.holds(&wip, path).as_deref(), Some(half), "{story}");

            let github = r.github();
            let pr = r.on_the_pull(&github, &branch);
            if clean {
                let now = chrono::Utc::now();
                let kind = common::run_round::Kind::ReviewFix;
                let mut same = common::run_round::Round::start(kind, 1, "", "", true, now);
                same.wip_branch = wip.clone();
                round::start_clean(&pr, &mut same).await;
            }
            let fresh = round::open_wip(&pr, "").await;
            let story = r.whole_story();
            assert_eq!(fresh.map_err(|e| e.to_string()), Ok(wip.clone()), "{story}");
            assert_eq!(r.holds(&wip, path), None, "{story}");
            assert_eq!(on(2, path).as_deref(), Some(half), "{story}");
            assert!(story.contains(&format!("`{branch}-machine-2`")), "{story}");
            r.the_cloud_lands(&branch, OTHER).await;
            assert_eq!(r.row()["local_checkpoint"], json!(""), "{story}");
            let rec = r.tables().run_local(TEAM, &r.run).await.unwrap().unwrap();
            assert_eq!(rec.kept.open(), [""; 0], "{story}");
        });
    }
}

/// A whole run, with work so far sent in each round and a conflict settled:
/// at its end nothing is kept open, and its own branch is the only one. So it
/// is when the fix moved to the cloud halfway.
#[test]
fn a_whole_run_leaves_one_branch_and_nothing_open() {
    use crate::passes::{
        local_run::{land, tick},
        round,
    };
    let (path, half) = ("src/cart/half.ts", "export const half = 1;\n");
    for moved in [false, true] {
        deep(move || async move {
            let r = Replay::half_a_fix_was_sent(RoundKind::HumanReview, path, half).await;
            let branch = r.row()["branch"].as_str().unwrap().to_string();
            if moved {
                let epoch = r.row()["lease_epoch"].as_u64().unwrap();
                tick::run(&r.state, r.moves_at(epoch)).await.unwrap();
                // Its round goes on from the half on the round's branch.
                let github = r.github();
                let pr = r.on_the_pull(&github, &branch);
                let from = round::branch_head(&github, "fernway", "shop", &branch).await;
                let wip = common::run_round::wip_branch(&branch);
                let file = ("src/cart/other.ts", OTHER);
                r.git
                    .lock()
                    .unwrap()
                    .coderhelm_writes(&wip, file, "SHOP-42: Other");
                let landed = round::land(&pr, &wip, &from, "SHOP-42: Other").await;
                let story = r.whole_story();
                assert!(matches!(landed, round::Landed::Pushed { .. }), "{story}");
                assert_eq!(r.holds(&branch, path).as_deref(), Some(half), "{story}");
            } else {
                let more = format!("{NOTED}export const notes = true;\n");
                let done = r.machine_uploads(2, &more, Some(all_passed()), None).await;
                land::run(&r.state, done).await.unwrap();
            }
            let story = r.whole_story();
            let rec = r.tables().run_local(TEAM, &r.run).await.unwrap().unwrap();
            assert_eq!(rec.kept.open(), [""; 0], "{story}");
            assert_eq!(rec.checkpoint, "", "{story}");
            assert_eq!(r.branches(), [branch], "{story}");
        });
    }
    deep(move || async move {
        let mut r = Replay::new().await;
        r.conflicting().await;
        r.go_on().await;
        r.machine_settles(2, BOTH).await.unwrap();
        let story = r.whole_story();
        let rec = r.tables().run_local(TEAM, &r.run).await.unwrap().unwrap();
        assert_eq!(rec.kept.open(), [""; 0], "{story}");
        assert_eq!(r.branches().len(), 1, "{:?}\n{story}", r.branches());
    });
}

/// A fix whose machine checks the code that lands once more, after it had sent
/// half of it. It lands from the round that checked, or in the cloud when the
/// machine took that round and went away: with one branch either way.
#[test]
fn a_fix_that_is_checked_again_leaves_one_branch_and_nothing_open() {
    use crate::passes::local_run::{check_there, land, tick};
    let (path, half) = ("src/cart/half.ts", "export const half = 1;\n");
    for moved in [false, true] {
        deep(move || async move {
            let r = Replay::half_a_fix_was_sent(RoundKind::HumanReview, path, half).await;
            let branch = r.row()["branch"].as_str().unwrap().to_string();
            let more = format!("{NOTED}export const notes = true;\n");
            let t = r.tables();
            // The half is of the round before, and this one went on from it.
            let second = r.row()["local_checkpoint"].as_str().unwrap().to_string();
            let work: Option<Value> = t.blob(&second).await.unwrap();
            let first = Tables::blob_key(TEAM, &r.run, 1, "checkpoint-1");
            t.put_blob(&first, &work.unwrap()).await.unwrap();
            t.work_ends(TEAM, &r.run, &[&second], "").await.unwrap();
            let from = [
                ("local_checkpoint", text(&first)),
                common::local_runs::sent::opened(&[&first]),
            ];
            t.set_run(TEAM, &r.run, &from).await.unwrap();
            let done = r.machine_uploads(2, &more, Some(all_passed()), None).await;
            let goes_on = common::local_runs::store::GOES_ON_FROM;
            t.set_run(TEAM, &r.run, &[(goes_on, text(&first))])
                .await
                .unwrap();
            t.work_ends(TEAM, &r.run, &[&first], "").await.unwrap();
            let rec = t.run_local(TEAM, &r.run).await.unwrap().unwrap();
            let ask = check_there::Ask {
                commit: r.git.lock().unwrap().refs[&format!("heads/{branch}")].clone(),
                description: "Shows the notes.".into(),
                files: vec!["src/cart/summary.ts".into()],
                device: "mbp".into(),
            };
            // As the landing asks, and ends. One that lost the run asks nobody.
            t.delete_work(TEAM, ANA, &r.run).await.unwrap();
            let holder = common::local_runs::landing::HOLDER;
            let epoch = done.epoch;
            let held = [("lease_holder", text(holder))];
            let late = check_there::offer(&r.state, &t, &done, &rec, &ask, epoch).await;
            assert!(late.is_err(), "{}", r.whole_story());
            assert!(
                r.row()["local_work_checks"].is_null(),
                "{}",
                r.whole_story()
            );
            t.set_run(TEAM, &r.run, &held).await.unwrap();
            let offered = check_there::offer(&r.state, &t, &done, &rec, &ask, epoch).await;
            assert_eq!(offered, Ok(()), "{}", r.whole_story());
            let over = common::local_runs::landing::done();
            t.release(TEAM, &r.run, holder, epoch, &over).await.unwrap();
            let landing = if moved {
                let now = chrono::Utc::now().timestamp();
                let kind = RoundKind::HumanReview;
                let starts = [(goes_on, text(""))];
                let lease = t.claim_lease(TEAM, &r.run, "device:mbp", 3, kind, now, &starts);
                let epoch = lease.await.unwrap().unwrap().epoch;
                let before = r.aws.store.sent().len();
                let moves = common::local_runs::TickMessage {
                    round: 3,
                    ..r.moves_at(epoch)
                };
                tick::run(&r.state, moves).await.unwrap();
                let sent = r.aws.store.sent();
                let first = sent.get(before).map(|b| serde_json::from_str(b));
                let Some(Ok(WorkerMessage::LocalLand(m))) = first else {
                    panic!("it wasn't landed\n{}", r.whole_story());
                };
                assert_eq!(m.upload_key, done.upload_key);
                m
            } else {
                r.machine_uploads(3, &more, Some(all_passed()), None).await
            };
            land::run(&r.state, landing).await.unwrap();
            let story = r.whole_story();
            let summary = r.holds(&branch, "src/cart/summary.ts");
            assert_eq!(summary.as_deref(), Some(more.as_str()), "{story}");
            let rec = t.run_local(TEAM, &r.run).await.unwrap().unwrap();
            assert_eq!(rec.kept.open(), [""; 0], "{story}");
            assert_eq!(rec.checkpoint, "", "{story}");
            assert_eq!(r.branches(), [branch], "{story}");
        });
    }
}

/// A person ends the run while the work of two rounds is kept: the older gets
/// its branch then, and the run says that the newer is kept. Work whose copy
/// is gone is on no branch, and the run says that too. When it is the pull
/// request that closes, the newer gets a branch as well.
#[test]
fn a_run_that_ends_says_where_its_machines_work_is() {
    let (path, half) = ("src/cart/half.ts", "export const half = 1;\n");
    for (stored, closed) in [(true, false), (false, false), (true, true)] {
        deep(move || async move {
            let r = Replay::half_a_fix_was_sent(RoundKind::HumanReview, path, half).await;
            let branch = r.row()["branch"].as_str().unwrap().to_string();
            let older = r.row()["local_checkpoint"].as_str().unwrap().to_string();
            r.sends(3, &older).await;
            if !stored {
                r.tables().delete_blob(&older).await;
            }
            let status = if closed { "merged" } else { "cancelled" };
            let ended = [("status", text(status))];
            r.tables().set_run(TEAM, &r.run, &ended).await.unwrap();
            let epoch = r.row()["lease_epoch"].as_u64().unwrap();
            for step in 0..2 {
                let mut tick = r.moves_at(epoch);
                let fails = closed && step == 0;
                if closed {
                    tick.tick = common::local_runs::Tick::PullClosed;
                }
                if fails {
                    r.git.lock().unwrap().refuses_once = Some("/git/refs");
                }
                let ran = crate::passes::local_run::tick::run(&r.state, tick).await;
                ran.unwrap();
                if fails {
                    // One piece got no branch, and the other did.
                    let all = r.branches();
                    let aside = all.iter().filter(|b| b.contains("-machine-")).count();
                    assert_eq!(aside, 1, "{all:?}\n{}", r.whole_story());
                }
            }
            let story = r.whole_story();
            let aside = format!("{branch}-machine-2");
            assert_eq!(r.holds(&aside, path).is_some(), stored, "{story}");
            let gone = story.contains("doesn't have the machine's work of round 2");
            assert_eq!(gone, !stored, "{story}");
            let said = story.matches("keeps the unfinished work").count();
            assert_eq!(said, usize::from(!closed), "{story}");
            let last = r.holds(&format!("{branch}-machine-3"), path);
            assert_eq!(last.is_some(), closed, "{story}");
            let newer = Tables::blob_key(TEAM, &r.run, 3, "checkpoint");
            let rec = r.tables().run_local(TEAM, &r.run).await.unwrap().unwrap();
            let open: Vec<String> = (!closed).then_some(newer).into_iter().collect();
            assert_eq!(rec.kept.open(), open, "{story}");
        });
    }
}

/// A conflict round whose merge can't land leaves the work that waits for the
/// next fix as it was, and its own is never that.
#[test]
fn a_conflict_that_fails_leaves_the_waiting_work() {
    let (path, half) = ("src/cart/half.ts", "export const half = 1;\n");
    deep(move || async move {
        let mut r = Replay::new().await;
        r.conflicting().await;
        r.go_on().await;
        let state = r.row()["local_state"].as_str().unwrap().to_string();
        let (_, waits) = keeps(&r, "conflict", path, half).await;
        let sets = [
            ("local_state", text(&state)),
            common::local_runs::sent::opened(&[&waits]),
        ];
        r.tables().set_run(TEAM, &r.run, &sets).await.unwrap();
        let bad = "<<<<<<< ours\none\n=======\ntwo\n>>>>>>> theirs\n";
        r.machine_settles(2, bad).await.unwrap();
        let story = r.whole_story();
        assert_eq!(r.row()["local_checkpoint"], json!(waits), "{story}");
        let rec = r.tables().run_local(TEAM, &r.run).await.unwrap().unwrap();
        assert_eq!(rec.kept.open(), [waits], "{story}");
    });
}

/// A machine's fix changes a line an earlier round of a machine wrote, which
/// has that machine's person as its author: it lands. A line somebody
/// committed themselves stays: one pushed in between, one of a copy they gave
/// back, and any line of a run that has no record of its own commits.
#[test]
fn a_machines_fix_may_change_what_a_machine_wrote() {
    use crate::passes::local_run::land;
    const SUMMARY: &str = "src/cart/summary.ts";
    let theirs = format!("{NOTED}export const byHand = true;\n");
    let fixed = "export const summary = () => 'short';\n";
    #[derive(Debug, Clone, Copy, PartialEq)]
    enum Before {
        Machine,
        Elsewhere,
        SameFile,
        GivenBack,
        NoRecord,
    }
    use Before::*;
    for before in [Machine, Elsewhere, SameFile, GivenBack, NoRecord] {
        let theirs = theirs.clone();
        deep(move || async move {
            let r = match before {
                GivenBack => Replay::a_copy_given_back_landed().await,
                _ => Replay::first_round_landed().await,
            };
            r.has_a_pull_request().await;
            let branch = r.row()["branch"].as_str().unwrap().to_string();
            let named = r.row()["local_own_commits"].to_string();
            assert_eq!(
                named.contains("fernway/shop"),
                before != GivenBack,
                "{named}"
            );
            match before {
                Elsewhere => {
                    let mut g = r.git.lock().unwrap();
                    g.somebody_writes(&branch, "notes.md", "Mind the gift note.\n");
                }
                SameFile => {
                    let mut g = r.git.lock().unwrap();
                    g.somebody_writes(&branch, SUMMARY, &theirs);
                }
                NoRecord => {
                    let none = [("local_own_commits", text(""))];
                    r.tables().set_run(TEAM, &r.run, &none).await.unwrap();
                }
                Machine | GivenBack => {}
            }
            let was = r.holds(&branch, SUMMARY);
            r.is_routed(2, RoundKind::HumanReview).await;
            let landing = r.machine_uploads(2, fixed, Some(all_passed()), None).await;
            land::run(&r.state, landing).await.unwrap();
            let now = r.holds(&branch, SUMMARY);
            let story = r.whole_story();
            match before {
                Machine | Elsewhere => {
                    assert_eq!(now.as_deref(), Some(fixed), "{before:?} {story}")
                }
                _ => assert_eq!(now, was, "{before:?} {story}"),
            }
        });
    }
}

/// The cloud goes on from what a machine sent of a round, and may change it.
#[test]
fn the_cloud_may_change_what_a_machine_sent() {
    use crate::passes::{local_run::tick, round};
    let (path, half) = ("src/cart/half.ts", "export const half = 1;\n");
    let whole = "export const whole = 2;\n";
    deep(move || async move {
        let r = Replay::half_a_fix_was_sent(RoundKind::ReviewFix, path, half).await;
        let branch = r.row()["branch"].as_str().unwrap().to_string();
        let wip = common::run_round::wip_branch(&branch);
        let epoch = r.row()["lease_epoch"].as_u64().unwrap();
        tick::run(&r.state, r.moves_at(epoch)).await.unwrap();
        assert_eq!(r.holds(&wip, path).as_deref(), Some(half));
        let github = r.github();
        let pr = r.on_the_pull(&github, &branch);
        round::open_wip(&pr, &wip).await.unwrap();
        let ops = [crate::clients::github::FileOp::Write {
            path: path.into(),
            content: whole.into(),
        }];
        let wrote = github
            .batch_write("fernway", "shop", &wip, "SHOP-42: Whole", &ops)
            .await;
        let wrote = wrote.map(|_| ()).map_err(|e| e.to_string());
        assert_eq!(wrote, Ok(()), "{}", r.whole_story());
        assert_eq!(r.holds(&wip, path).as_deref(), Some(whole));
    });
}

impl Replay {
    /// The run's first round is on its branch as the copy that Ana took over
    /// and gave back.
    async fn a_copy_given_back_landed() -> Replay {
        let mut r = Replay::new().await;
        r.reach_the_code().await;
        let mut landing = r.machine_uploads(1, NOTED, Some(all_passed()), None).await;
        let t = r.tables();
        let work: Option<Value> = t.blob(&landing.upload_key).await.unwrap();
        landing.upload_key = Tables::blob_key(TEAM, &r.run, 1, "given-back");
        let work = work.expect("the upload");
        t.put_blob(&landing.upload_key, &work).await.unwrap();
        let kept = common::local_runs::landing::keep(&landing, chrono::Utc::now().timestamp());
        t.set_run(TEAM, &r.run, &kept).await.unwrap();
        crate::passes::local_run::land::run(&r.state, landing)
            .await
            .unwrap();
        t.delete_work(TEAM, ANA, &r.run).await.unwrap();
        let sets = [
            ("status", text("awaiting_ci")),
            ("local_state", text("pushed")),
        ];
        t.set_run(TEAM, &r.run, &sets).await.unwrap();
        r.taken = r.aws.store.sent().len();
        r
    }
}

/// The cloud answers a new comment while work of an earlier one is kept that
/// nobody waits for: that work gets a branch of its own, once.
#[test]
fn work_nobody_waits_for_gets_a_branch_of_its_own() {
    use crate::passes::local_run::sent_work;
    let (path, half) = ("src/cart/half.ts", "export const half = 1;\n");
    deep(move || async move {
        let r = Replay::half_a_fix_was_sent(RoundKind::HumanReview, path, half).await;
        let branch = r.row()["branch"].as_str().unwrap().to_string();
        let two = aws_sdk_dynamodb::types::AttributeValue::N("2".into());
        r.tables()
            .set_run(TEAM, &r.run, &[("local_round", two)])
            .await
            .unwrap();
        let new = WorkerMessage::Feedback(comment_on(&r, 3));
        let now = (RoundKind::HumanReview, "Say it shorter.");
        let aside = format!("{branch}-machine-2");
        for waits in [true, false] {
            if !waits {
                r.tables().delete_work(TEAM, ANA, &r.run).await.unwrap();
            }
            let on = sent_work::for_round(&r.state, (TEAM, &r.run), &new, now).await;
            assert_eq!(on, "", "{}", r.whole_story());
            let there = r.holds(&aside, path);
            assert_eq!(there.is_some(), !waits, "{}", r.whole_story());
        }
        assert!(r.whole_story().contains(&aside), "{}", r.whole_story());
        r.the_cloud_lands(&branch, OTHER).await;
        assert_eq!(r.row()["local_checkpoint"], json!(""));
        assert_eq!(r.holds(&aside, path).as_deref(), Some(half));
    });
}

/// Work that a machine sent and that is on no branch stays the run's when a
/// round of the cloud lands. A round's work branch is deleted or written over
/// in one place, which looks for a machine's work on it first.
#[test]
fn a_landing_never_ends_work_that_is_on_no_branch() {
    let (path, half) = ("src/cart/half.ts", "export const half = 1;\n");
    deep(move || async move {
        let r = Replay::half_a_fix_was_sent(RoundKind::HumanReview, path, half).await;
        let key = r.row()["local_checkpoint"].clone();
        let branch = r.row()["branch"].as_str().unwrap().to_string();
        r.tables().delete_work(TEAM, ANA, &r.run).await.unwrap();
        r.the_cloud_lands(&branch, OTHER).await;
        assert_eq!(r.row()["local_checkpoint"], key, "{}", r.story());
        assert!(r.the_next_goes_on_from(&key).await, "{}", r.story());
    });
    for file in [
        include_str!("passes/feedback.rs"),
        include_str!("passes/resume.rs"),
        include_str!("passes/local_run/land.rs"),
    ] {
        assert!(!file.contains(".delete_branch("));
    }
    let round = include_str!("passes/round.rs");
    assert_eq!(round.matches(".delete_branch(").count(), 1);
    assert_eq!(round.matches(".create_branch(").count(), 1);
}

/// Another worker took the move over while GitHub was slow: this one sends
/// nothing any more.
#[test]
fn a_move_that_somebody_took_over_sends_no_round() {
    use crate::passes::local_run::fix_route;
    let (path, half) = ("src/cart/half.ts", "export const half = 1;\n");
    deep(move || async move {
        let r = Replay::half_a_fix_was_sent(RoundKind::HumanReview, path, half).await;
        r.its_mover_stopped().await;
        let branch = r.row()["branch"].as_str().unwrap().to_string();
        let epoch = r.row()["lease_epoch"].as_u64().unwrap();
        r.git.lock().unwrap().refuses_once = Some(format!("git/ref/heads/{branch}").leak());
        let from = r.aws.store.sent().len();
        let why = RouteReason::RunnerNotReady;
        let other = async {
            tokio::time::sleep(std::time::Duration::from_millis(500)).await;
            let now = chrono::Utc::now().timestamp();
            let mover = common::local_runs::landing::MOVER;
            let t = r.tables();
            t.take_over(TEAM, &r.run, epoch, mover, now, &[])
                .await
                .unwrap()
        };
        let (went, took) = tokio::join!(fix_route::to_cloud(&r.state, TEAM, &r.run, why), other);
        assert_eq!(took, common::local_runs::store::Write::Done);
        assert!(went.is_err(), "{}", r.whole_story());
        assert_eq!(r.rounds_sent(from), 0, "{}", r.whole_story());
    });
}

/// A given-back fix round whose first send failed is sent once: its move is
/// over then, and a look that comes late finds nothing left to do.
#[test]
fn a_given_back_round_that_was_refused_first_is_sent_once() {
    use crate::passes::local_run::tick;
    use common::local_runs::given;
    let (path, half) = ("src/cart/half.ts", "export const half = 1;\n");
    deep(move || async move {
        let mut r = Replay::half_a_fix_was_sent(RoundKind::HumanReview, path, half).await;
        let branch = r.row()["branch"].as_str().unwrap().to_string();
        r.tables().delete_work(TEAM, ANA, &r.run).await.unwrap();
        let two = aws_sdk_dynamodb::types::AttributeValue::N("2".into());
        let sets = [
            ("local_round", two),
            ("local_state", text("running")),
            ("local_checkpoint", text("")),
            (given::BRANCH, text(&branch)),
        ];
        r.tables().set_run(TEAM, &r.run, &sets).await.unwrap();
        let from = r.aws.store.sent().len();
        let queue = std::mem::take(&mut r.state.config.feedback_queue_url);
        assert!(tick::run(&r.state, r.given()).await.is_err());
        assert_eq!(r.rounds_sent(from), 0, "{}", r.whole_story());
        r.state.config.feedback_queue_url = queue;
        // Its next start, minutes later. The run's step was queued long before.
        let long_ago = aws_sdk_dynamodb::types::AttributeValue::N("1".into());
        let sets = [
            (given::START_AT, long_ago),
            ("step_queued_at", text("1969-12-31T00:00:00Z")),
        ];
        r.tables().set_run(TEAM, &r.run, &sets).await.unwrap();
        tick::run(&r.state, r.given()).await.unwrap();
        assert_eq!(reviews_sent(&r, from), [2], "{}", r.whole_story());
        assert_eq!(r.row()["lease_holder"], json!(""), "{}", r.whole_story());
        tick::run(&r.state, r.moves()).await.unwrap();
        assert_eq!(reviews_sent(&r, from), [2], "{}", r.whole_story());
    });
}

/// A move that never gets its round sent ends, and what waited for the round
/// comes then.
#[test]
fn a_move_that_never_ends_lets_the_next_round_come() {
    use crate::passes::local_run::tick;
    let (path, half) = ("src/cart/half.ts", "export const half = 1;\n");
    deep(move || async move {
        let r = Replay::half_a_fix_was_sent(RoundKind::ReviewFix, path, half).await;
        let round = r.tables().work(TEAM, ANA, &r.run).await.unwrap().unwrap();
        let key = Tables::blob_key(TEAM, &r.run, round.round, "parts");
        r.aws.store.fail_object_reads(&key);
        r.a_comment_is_routed(3).await;
        r.aws.store.works_again();
        r.tables().delete_work(TEAM, ANA, &r.run).await.unwrap();
        assert_eq!(r.waits_for_the_round_after(), [3], "{}", r.whole_story());
        r.its_mover_stopped().await;
        let sets = [("local_move_tries", text("10"))];
        r.tables().set_run(TEAM, &r.run, &sets).await.unwrap();
        let from = r.aws.store.sent().len();
        let epoch = r.row()["lease_epoch"].as_u64().unwrap();
        tick::run(&r.state, r.moves_at(epoch)).await.unwrap();
        let story = r.whole_story();
        assert!(
            story.contains("A new comment on the pull request"),
            "{story}"
        );
        assert_eq!(r.row()["lease_holder"], json!(""), "{story}");
        assert_eq!(reviews_sent(&r, from), [3], "{story}");
    });
}

/// The cloud begins a round and can't read what a machine sent, or for which
/// round: nothing is called gone to the cloud, and nothing is claimed that
/// isn't known.
#[test]
fn work_that_cannot_be_read_stays_with_its_round() {
    use crate::passes::local_run::sent_work;
    let (path, half) = ("src/cart/half.ts", "export const half = 1;\n");
    for run_read in [false, true] {
        deep(move || async move {
            let r = Replay::half_a_fix_was_sent(RoundKind::HumanReview, path, half).await;
            let two = aws_sdk_dynamodb::types::AttributeValue::N("2".into());
            let sets = [("local_round", two)];
            r.tables().set_run(TEAM, &r.run, &sets).await.unwrap();
            if run_read {
                let key = Tables::blob_key(TEAM, &r.run, 2, "parts");
                r.aws.store.fail_object_reads(&key);
            } else {
                r.aws.store.fail_reads("runs", TEAM);
            }
            let again = WorkerMessage::Feedback(comment_on(&r, 2));
            let now = (RoundKind::HumanReview, "Say it shorter.");
            let on = sent_work::for_round(&r.state, (TEAM, &r.run), &again, now).await;
            r.aws.store.works_again();
            assert_eq!(on, "", "{}", r.whole_story());
            assert_ne!(r.row()["local_checkpoint"], json!(""));
            assert_ne!(r.row()["local_work_went"], r.row()["local_checkpoint"]);
            let story = r.story();
            assert!(
                !story.contains("The machine's work of this round"),
                "{story}"
            );
            let said = story.contains("couldn't read whether a machine sent work");
            assert_eq!(said, run_read, "{story}");
        });
    }
}

/// Nothing of the machine's work can be put for the cloud: the run says why,
/// and the round goes.
#[test]
fn work_that_is_gone_or_empty_is_said_on_the_run() {
    use crate::passes::local_run::tick;
    let (path, half) = ("src/cart/half.ts", "export const half = 1;\n");
    for (what, says) in [
        ("gone", "CoderHelm doesn't have it any more"),
        ("empty", "nothing is in it"),
        ("no branch", "the pull request's branch isn't known"),
    ] {
        deep(move || async move {
            let r = Replay::half_a_fix_was_sent(RoundKind::HumanReview, path, half).await;
            let t = r.tables();
            let key = r.row()["local_checkpoint"].as_str().unwrap().to_string();
            let sets = match what {
                "gone" => ("local_checkpoint", text(&format!("{key}.gone"))),
                "empty" => {
                    let mut work: Accepted = t.blob(&key).await.unwrap().unwrap();
                    work.commits.clear();
                    t.put_blob(&key, &work).await.unwrap();
                    ("local_checkpoint", text(&key))
                }
                _ => ("local_pr_branch", text("")),
            };
            t.set_run(TEAM, &r.run, &[sets]).await.unwrap();
            let from = r.aws.store.sent().len();
            let epoch = r.row()["lease_epoch"].as_u64().unwrap();
            tick::run(&r.state, r.moves_at(epoch)).await.unwrap();
            let story = r.whole_story();
            assert!(story.contains(says), "{what}: {story}");
            assert_eq!(r.rounds_sent(from), 1, "{what}: {story}");
        });
    }
}

/// Newer commits on the pull request change the same lines, or the cloud has
/// unfinished work of its own: the machine's work goes on a branch of its
/// own, and nothing there is changed.
#[test]
fn a_machines_work_that_doesnt_fit_goes_on_a_branch_of_its_own() {
    use crate::passes::local_run::tick;
    let (path, half) = ("src/cart/summary.ts", "export const summary = 'half';\n");
    for clash in [true, false] {
        deep(move || async move {
            let r = Replay::half_a_fix_was_sent(RoundKind::ReviewFix, path, half).await;
            let branch = r.row()["branch"].as_str().unwrap().to_string();
            let wip = common::run_round::wip_branch(&branch);
            let newer = "export const summary = 'newer';\n";
            {
                let mut g = r.git.lock().unwrap();
                let on = if clash { &branch } else { &wip };
                if !clash {
                    let head = g.refs[&format!("heads/{branch}")].clone();
                    g.refs.insert(format!("heads/{wip}"), head);
                }
                g.coderhelm_writes(on, (path, newer), "SHOP-42: Newer");
            }
            let epoch = r.row()["lease_epoch"].as_u64().unwrap();
            tick::run(&r.state, r.moves_at(epoch)).await.unwrap();
            let aside = format!("{branch}-machine-2");
            let there = r.holds(&aside, path);
            assert_eq!(there.as_deref(), Some(half), "{}", r.whole_story());
            let left = r.holds(if clash { &branch } else { &wip }, path);
            assert_eq!(left.as_deref(), Some(newer), "{clash}");
            assert_eq!(r.row()["round"]["wip_branch"], json!(""));
            assert!(r.whole_story().contains(&aside), "the run says where");
        });
    }
}

/// A red check on a run that ended with a review fix: both come as the same
/// resume, and neither takes the other's place.
#[test]
fn a_red_check_after_the_run_ended_keeps_the_review_fix() {
    use crate::passes::local_run::fix_route::Routed;
    deep(|| async {
        for cloud in [false, true] {
            let r = Replay::ended_with_a_round(RoundKind::ReviewFix).await;
            let choice = [(
                "local_follow_choice",
                text(if cloud { "cloud" } else { "" }),
            )];
            r.tables().set_run(TEAM, &r.run, &choice).await.unwrap();
            let again = r.resume();
            let routed = r.is_routed_by(3, RoundKind::CiFix, &again).await;
            if cloud {
                assert!(matches!(routed, Routed::Cloud), "{}", r.whole_story());
                let waits = r.row()["local_follow_next"].to_string();
                assert!(waits.contains("review_fix"), "{waits}");
            } else {
                assert!(matches!(routed, Routed::Local), "{}", r.whole_story());
                let w = r.offered_round().await;
                let key = Tables::blob_key(TEAM, &r.run, w.round, "parts");
                let parts: Value = r.tables().blob(&key).await.unwrap().unwrap();
                let sources = parts["sources"].as_array().unwrap().iter();
                let kinds: Vec<_> = sources.map(|s| s[0].clone()).collect();
                assert_eq!(kinds, [json!("review_fix"), json!("ci_fix")]);
            }
        }
    });
}

/// The cloud takes a comment on a run that ended while it waited, with no
/// round left: Retry doesn't go back to that wait.
#[test]
fn the_ended_wait_goes_when_the_cloud_takes_a_comment() {
    use crate::passes::local_run::fix_route::Routed;
    deep(|| async {
        let r = Replay::first_round_landed().await;
        let sets = [
            ("status", text("completed")),
            ("local_wait_ended", text(&chrono::Utc::now().to_rfc3339())),
            ("local_follow_choice", text("cloud")),
        ];
        r.tables().set_run(TEAM, &r.run, &sets).await.unwrap();
        let routed = r.a_comment_is_routed(2).await;
        assert!(matches!(routed, Routed::Cloud), "{}", r.whole_story());
        assert!(r.row()["local_wait_ended"].is_null());
    });
}

/// A machine polls between what the comment's round reads of the run and of
/// its queue: the ended round is found on the run.
#[test]
fn a_poll_while_a_comment_is_placed_loses_nothing() {
    use crate::passes::local_run::fix_route::Routed;
    deep(|| async {
        let r = Replay::ended_with_a_round(RoundKind::HumanReview).await;
        let old = r.tables().work(TEAM, ANA, &r.run).await.unwrap().unwrap();
        let data = serde_json::to_string(&old).unwrap();
        let (store, run, key) = (r.aws.store.clone(), r.run.clone(), old.key());
        // What `Tables::end_work` does.
        let poll = move || {
            let mut rows = store.rows("runs").into_iter();
            let mut row = rows.find(|x| x["run_id"] == json!(run)).unwrap();
            row["local_ended_round"] = json!(data);
            let fields = row.as_object().unwrap().iter();
            let fields: Vec<_> = fields.map(|(k, v)| (k.as_str(), v.clone())).collect();
            store.put("runs", &fields);
            store.remove("settings", &key);
        };
        let branch = r.row()["local_branch"].as_str().unwrap().to_string();
        r.git.lock().unwrap().meanwhile = Some((format!("GET heads/{branch}"), Box::new(poll)));
        let routed = r.a_comment_is_routed(3).await;
        assert!(matches!(routed, Routed::Local), "{}", r.whole_story());
        assert!(r.git.lock().unwrap().meanwhile.is_none(), "no poll came");
        let w = r.offered_round().await;
        assert_eq!(r.reviews_of(w.round).await, [2, 3]);
    });
}

/// A comment on the pull request of a run that Retry started another run for
/// is offered.
#[test]
fn a_comment_after_retry_is_a_round_of_its_own() {
    use crate::passes::local_run::fix_route::Routed;
    deep(|| async {
        let r = Replay::first_round_landed().await;
        let retried = [("status", text("retried"))];
        r.tables().set_run(TEAM, &r.run, &retried).await.unwrap();
        let routed = r.a_comment_is_routed(2).await;
        assert!(matches!(routed, Routed::Local), "{}", r.whole_story());
        assert_eq!(asked(&r.offered_round().await), ["review:2"]);
    });
}

/// The machine finishes in the same moment as a comment is made a round: the
/// work stays on the run, and the comment waits for it.
#[test]
fn a_comment_as_the_machine_finishes_waits_for_its_work() {
    use crate::passes::local_run::fix_route::Routed;
    deep(|| async {
        let r = Replay::first_round_landed().await;
        let landing = LandMessage {
            epoch: r.row()["lease_epoch"].as_u64().unwrap(),
            ..r.landing()
        };
        let stop = r.aws.store.stop_update("queued");
        let finishes = async {
            stop.came.notified().await;
            r.keep_landing(&landing).await;
            stop.go.notify_one();
        };
        let (routed, ()) = tokio::join!(r.a_comment_is_routed(2), finishes);
        assert!(matches!(routed, Routed::Busy), "{}", r.whole_story());
        let kept = r.tables().run_local(TEAM, &r.run).await.unwrap().unwrap();
        assert!(kept.landing.is_some(), "{}", r.whole_story());
        assert_eq!(r.row()["local_state"], json!("pushed"));
        let open = r.tables().work(TEAM, ANA, &r.run).await.unwrap();
        assert!(open.is_none(), "a round is offered over it");
        let waits = r.row()["local_follow_next"].to_string();
        assert!(waits.contains("Say it shorter."), "{waits}");
    });
}

/// A comment while the machine is asked to check the code that lands: that
/// round stays as it is, and the comment gets a round of its own after it.
#[test]
fn a_comment_never_joins_a_round_that_only_checks() {
    use crate::passes::local_run::fix_route::Routed;
    use common::local_runs::api::run::CheckOnly;
    deep(|| async {
        let r = Replay::first_round_landed().await;
        let t = r.tables();
        let mut brief = r.brief(1).await.unwrap();
        brief.round = 2;
        brief.check_only = Some(CheckOnly {
            commit: "c0ffee".into(),
            description: "Show the gift note".into(),
        });
        let key = Tables::blob_key(TEAM, &r.run, 2, "brief");
        t.put_blob(&key, &brief).await.unwrap();
        let waits = common::local_runs::store::Work {
            team_id: TEAM.into(),
            person_id: ANA.into(),
            run_id: r.run.clone(),
            round: 2,
            kind: Some(RoundKind::Initial),
            state: "queued".into(),
            follow_up: true,
            ..Default::default()
        };
        t.put_work(&waits).await.unwrap();
        let before = serde_json::to_value(&brief).unwrap();
        let routed = r.a_comment_is_routed(2).await;
        assert!(matches!(routed, Routed::Busy), "{}", r.whole_story());
        let after = serde_json::to_value(r.brief(2).await.unwrap()).unwrap();
        assert_eq!(after, before, "the round that checks was changed");
        let waits = r.row()["local_follow_next"].to_string();
        assert!(waits.contains("Say it shorter."), "{waits}");
    });
}

/// A comment while a round waits that can't be read, or can't be added to: the
/// round stays as it is, and the comment waits for the one after it.
#[test]
fn a_comment_waits_when_the_waiting_round_cannot_be_read() {
    use crate::passes::local_run::fix_route::Routed;
    deep(|| async {
        for part in ["brief", "parts"] {
            let r = Replay::first_round_landed().await;
            let first = r.a_comment_is_routed(2).await;
            assert!(matches!(first, Routed::Local), "{}", r.whole_story());
            let round = r.tables().work(TEAM, ANA, &r.run).await.unwrap().unwrap();
            let brief = r.brief(round.round).await.unwrap();
            let before = serde_json::to_value(&brief).unwrap();
            let key = Tables::blob_key(TEAM, &r.run, round.round, part);
            r.aws.store.fail_object_reads(&key);
            let second = r.a_comment_is_routed(3).await;
            r.aws.store.works_again();
            assert!(
                matches!(second, Routed::Busy),
                "{part}: {}",
                r.whole_story()
            );
            let waits = r.row()["local_follow_next"].to_string();
            assert!(waits.contains("Say it shorter."), "{part}: {waits}");
            let after = r.tables().work(TEAM, ANA, &r.run).await.unwrap().unwrap();
            assert_eq!(after.triggers, round.triggers, "{part}");
            let after = r.brief(round.round).await.unwrap();
            assert_eq!(serde_json::to_value(&after).unwrap(), before, "{part}");
        }
    });
}

/// A move asked for while the work was on its way comes after it landed: the
/// run stays as it is. A round that waits by then still moves.
#[test]
fn a_move_that_comes_after_the_work_landed_starts_nothing() {
    use crate::passes::local_run::tick;
    deep(|| async {
        let r = Replay::first_round_landed().await;
        let epoch = r.row()["lease_epoch"].as_u64().unwrap();
        let before = r.row();
        tick::run(&r.state, r.moves_at(epoch)).await.unwrap();
        assert_eq!(r.row(), before, "{}", r.whole_story());
        assert_eq!(r.aws.store.sent().len(), r.taken, "{}", r.whole_story());

        let waits = common::local_runs::store::Work {
            team_id: TEAM.into(),
            person_id: ANA.into(),
            run_id: r.run.clone(),
            round: 2,
            kind: Some(RoundKind::HumanReview),
            state: "queued".into(),
            follow_up: true,
            ..Default::default()
        };
        r.tables().put_work(&waits).await.unwrap();
        tick::run(&r.state, r.moves_at(epoch)).await.unwrap();
        assert_eq!(r.row()["executor"], json!("cloud"), "{}", r.whole_story());
    });
}

/// The files of a finished round were all dropped, and the person's session
/// wrote for the run before the move came: the run still goes on.
#[test]
fn a_run_whose_files_were_dropped_goes_on_though_its_epoch_moved() {
    use crate::passes::local_run::tick;
    use common::local_runs::Tick;
    deep(|| async {
        let mut r = Replay::new().await;
        r.reach_the_code().await;
        let read = r.row()["lease_epoch"].as_u64().unwrap_or(0);
        let text = |v: &str| aws_sdk_dynamodb::types::AttributeValue::S(v.into());
        let raised = aws_sdk_dynamodb::types::AttributeValue::N((read + 1).to_string());
        let sets = [
            ("local_state", text("held_files")),
            ("local_held_upload", text("")),
            ("lease_holder", text("")),
            ("lease_epoch", raised),
        ];
        r.tables().set_run(TEAM, &r.run, &sets).await.unwrap();
        let reason = "failed".into();
        let tick = Tick::ToCloud {
            reason,
            epoch: None,
        };
        let asked = common::local_runs::TickMessage {
            tick,
            ..r.moves_at(read)
        };
        tick::run(&r.state, asked).await.unwrap();
        assert_eq!(r.row()["executor"], json!("cloud"), "{}", r.whole_story());
    });
}

/// A person takes the run over just before its finished work is pushed:
/// their branch gets nothing.
#[test]
fn a_landing_pushes_nothing_once_a_person_has_the_run() {
    deep(|| async {
        let mut r = Replay::new().await;
        r.reach_the_code().await;
        let landing = r.machine_uploads(1, NOTED, Some(all_passed()), None).await;
        let (store, run) = (r.aws.store.clone(), r.run.clone());
        let taken = move || {
            let rows = store.rows("runs");
            let mut row = rows.into_iter().find(|x| x["run_id"] == json!(run));
            let row = row.as_mut().unwrap();
            row["local_state"] = json!("taken_over");
            row["lease_holder"] = json!("person:ana");
            row["lease_epoch"] = json!(row["lease_epoch"].as_u64().unwrap() + 1);
            let fields: Vec<(&str, Value)> = row
                .as_object()
                .unwrap()
                .iter()
                .map(|(k, v)| (k.as_str(), v.clone()))
                .collect();
            store.put("runs", &fields);
        };
        // The commit is written and kept; its branch hasn't moved yet.
        let before = format!("refs/coderhelm/local/{}", r.run);
        r.git.lock().unwrap().meanwhile = Some((before, Box::new(taken)));
        crate::passes::local_run::land::run(&r.state, landing)
            .await
            .unwrap();
        let what = r.whole_story();
        assert!(r.git.lock().unwrap().meanwhile.is_none(), "{what}");
        assert_ne!(
            r.branch_file("src/cart/summary.ts").as_deref(),
            Some(NOTED),
            "{what}"
        );
        assert_eq!(r.row()["local_state"], json!("taken_over"), "{what}");
    });
}

/// A move that stopped halfway goes on: a comment that waited for the run is
/// looked at after it, and the machine's checks don't count for the cloud's
/// code.
#[test]
fn a_move_that_goes_on_brings_what_waited() {
    use crate::passes::local_run::{land, tick};
    deep(|| async {
        let mut r = Replay::new().await;
        r.reach_the_code().await;
        let landing = r.machine_uploads(1, NOTED, Some(all_passed()), None).await;
        let waits = serde_json::to_value(WorkerMessage::Feedback(comment_on(&r, 4))).unwrap();
        let waits = json!([{"ids": ["4"], "message": waits}]).to_string();
        let branch = r.row()["local_branch"].as_str().unwrap().to_string();
        let sets = [
            ("local_follow_next", text(&waits)),
            ("local_trust", text("machine")),
        ];
        r.tables().set_run(TEAM, &r.run, &sets).await.unwrap();
        let fails: &'static str = format!("git/ref/heads/{branch}").leak();
        r.git.lock().unwrap().refuses = Some(fails);
        let from = r.aws.store.sent().len();
        let why = RouteReason::RunnerNotReady;
        let went = tick::to_cloud(&r.state, TEAM, &r.run, why, Some(&landing)).await;
        assert!(
            matches!(went, tick::Went::Stopped(_)),
            "{}",
            r.whole_story()
        );
        assert_eq!(r.row()["local_trust"], json!(""), "{}", r.whole_story());
        assert_eq!(r.looks_queued(from), 0, "{}", r.whole_story());

        r.git.lock().unwrap().refuses = None;
        land::run(&r.state, landing).await.unwrap();
        assert_eq!(r.row()["local_landing"], json!(""), "{}", r.whole_story());
        assert_eq!(r.looks_queued(from), 1, "{}", r.whole_story());
    });
}

/// A run that failed on a branch with a person's commits, and its Retry.
async fn retried(before: impl FnOnce(&mut crate::replay_git::Git, &str)) -> (Replay, String) {
    use crate::passes::local_run::tick;
    let mut r = Replay::new().await;
    let branch = r.given_back_by_branch(NOTED).await;
    tick::run(&r.state, r.given()).await.unwrap();
    let failed = [
        ("status", text("failed")),
        ("current_pass", text("implement")),
    ];
    r.tables().set_run(TEAM, &r.run, &failed).await.unwrap();
    before(&mut r.git.lock().unwrap(), &branch);
    let earlier = std::mem::replace(&mut r.run, ulid::Ulid::new().to_string());
    let mut again = r.ticket(None);
    again.resume_from = Some(earlier);
    r.step(again).await;
    (r, branch)
}

/// A pull request `title` from `branch`.
fn pull(title: &str, branch: &str, merged: bool) -> crate::replay_git::Pull {
    crate::replay_git::Pull {
        title: title.into(),
        body: String::new(),
        branch: branch.into(),
        draft: false,
        merged,
    }
}

/// A teammate opened a pull request for the ticket since: Retry says so
/// before it opens another, and keeps the branch with the person's commits.
#[test]
fn a_retry_still_sees_a_teammates_open_pull_request() {
    deep(|| async {
        let theirs = "SHOP-42: the gift note, my way";
        let (r, branch) = retried(|g, _| {
            g.somebody_writes("bo/gift-note", "src/cart/note.ts", "export {};\n");
            g.pull = Some(pull(theirs, "bo/gift-note", false));
        })
        .await;
        assert!(
            r.row()["progress_notes"].to_string().contains("#1"),
            "{}",
            r.whole_story()
        );
        let git = r.git.lock().unwrap();
        assert_eq!(git.pull.as_ref().unwrap().title, theirs, "no second one");
        let kept = git.read(&branch, "src/cart/summary.ts");
        assert_eq!(kept.as_deref(), Some(NOTED));
    });
}

/// The branch's pull request was merged with a squash: its commits aren't in
/// the base, but its work is, so nothing goes on from it.
#[test]
fn a_retry_leaves_a_branch_that_was_merged() {
    deep(|| async {
        let (r, branch) = retried(|g, branch| {
            g.pull = Some(pull("Show the gift note", branch, true));
        })
        .await;
        let notes = r.row()["progress_notes"].to_string();
        let said = format!("`{branch}` was merged");
        assert!(notes.contains(&said), "{}", r.whole_story());
        let on = crate::passes::load_checkpoint(&r.state, TEAM, &r.run).await;
        assert_ne!(on.map(|(_, b, _)| b), Some(branch), "{}", r.whole_story());
    });
}

/// No cleanup takes a pull request or its branch from the person who has its
/// run: the stale sweep is told who, and the branch is kept even when the
/// run ends meanwhile.
#[test]
fn cleanups_leave_what_a_person_has() {
    use crate::passes::{pr_holder, stale_prs};
    use common::local_runs::given;
    deep(|| async {
        let mut r = Replay::new().await;
        let branch = r.given_back_by_branch(NOTED).await;
        let on = [
            ("team_repo", text(&format!("{TEAM}#fernway/shop"))),
            (
                "pr_number",
                aws_sdk_dynamodb::types::AttributeValue::N("1".into()),
            ),
            ("status", text("needs_input")),
        ];
        r.tables().set_run(TEAM, &r.run, &on).await.unwrap();
        let held = || stale_prs::held_by_coderhelm(&r.state, TEAM, "fernway", "shop", 1);
        let keeps = || pr_holder::keeps_branch(&r.state, TEAM, "fernway/shop", 1);
        // Taken over, the run waits on its person; given back, it runs.
        let theirs = [
            ("taken_over", "", "needs_input"),
            ("running", branch.as_str(), "running"),
        ];
        for (state, given_on, status) in theirs {
            let sets = [
                ("local_state", text(state)),
                ("status", text(status)),
                (given::BRANCH, text(given_on)),
            ];
            r.tables().set_run(TEAM, &r.run, &sets).await.unwrap();
            let why = held().await.expect(state);
            assert!(why.contains("has its run"), "{why}");
            assert!(keeps().await, "{state}");
            let ended = [("status", text("merged"))];
            r.tables().set_run(TEAM, &r.run, &ended).await.unwrap();
            assert!(keeps().await, "{state}, merged");
        }
        let open = [("status", text("needs_input"))];
        r.tables().set_run(TEAM, &r.run, &open).await.unwrap();
        // Also the pull request in the run's second repository.
        let list = |urls: &[&str]| {
            let urls = urls.iter().map(|u| text(u)).collect();
            aws_sdk_dynamodb::types::AttributeValue::L(urls)
        };
        let shop = "https://github.com/fernway/shop/pull/1";
        let mail = "https://github.com/fernway/mail/pull/1";
        let sets = [
            ("local_state", text("taken_over")),
            (
                "status_run_id",
                common::run_ending::working(common::run_ending::Working::AwaitingCi, &r.run)
                    .sri_attr(),
            ),
            ("pr_urls", list(&[shop, mail])),
        ];
        r.tables().set_run(TEAM, &r.run, &sets).await.unwrap();
        let second = stale_prs::held_by_coderhelm(&r.state, TEAM, "fernway", "mail", 1).await;
        assert!(second.is_some_and(|w| w.contains("has its run")));
        assert!(pr_holder::keeps_branch(&r.state, TEAM, "fernway/mail", 1).await);
        // It went on: it is cleaned up like any other.
        let sets = [("local_state", text("")), (given::BRANCH, text(""))];
        r.tables().set_run(TEAM, &r.run, &sets).await.unwrap();
        assert_eq!(held().await, None);
        assert!(!keeps().await);
        // When its runs can't be looked up, nothing is closed or deleted.
        r.aws.store.fail_index("runs", "repo-index");
        assert!(held().await.is_some_and(|w| w.contains("couldn't be read")));
        assert!(keeps().await);
    });
}

/// Work that is given up takes its branch with it, but never a person's: not
/// their commits, and not a branch of a run they took over, whose changes may
/// have landed as CoderHelm's.
#[test]
fn a_given_up_branch_stays_with_a_persons_work_on_it() {
    use crate::passes::pr_holder::drop_branch;
    deep(|| async {
        let mut r = Replay::new().await;
        let theirs = r.given_back_by_branch(NOTED).await;
        let on = [
            ("team_repo", text(&format!("{TEAM}#fernway/shop"))),
            (
                "pr_number",
                aws_sdk_dynamodb::types::AttributeValue::N("1".into()),
            ),
            ("local_state", text("")),
            (common::local_runs::given::BRANCH, text("")),
        ];
        r.tables().set_run(TEAM, &r.run, &on).await.unwrap();
        let gh = crate::clients::github::GitHubClient::new(
            &r.state.secrets.github_app_id,
            &r.state.secrets.github_private_key,
            4242,
            &r.state.http,
        )
        .unwrap();
        let drop = |branch: &'static str| {
            let (state, gh) = (&r.state, &gh);
            drop_branch(state, gh, TEAM, ("fernway", "shop", 1), (branch, "main"))
        };
        let there = |b: &str| {
            r.git
                .lock()
                .unwrap()
                .read(b, "src/cart/summary.ts")
                .is_some()
        };
        let theirs: &'static str = Box::leak(theirs.into_boxed_str());
        let why = drop(theirs).await.unwrap_err();
        assert!(why.contains("commits CoderHelm didn't make"), "{why}");
        assert!(there(theirs));
        // One with nothing past its base.
        const OWN: &str = "coderhelm/gift-note-old";
        gh.create_branch("fernway", "shop", OWN, "main")
            .await
            .unwrap();
        let taken = |by: &str| [("local_taken_over_by", text(by))];
        r.tables()
            .set_run(TEAM, &r.run, &taken("USER#ana"))
            .await
            .unwrap();
        let why = drop(OWN).await.unwrap_err();
        assert!(why.contains("took a run of it over"), "{why}");
        assert!(there(OWN));
        r.tables().set_run(TEAM, &r.run, &taken("")).await.unwrap();
        drop(OWN).await.unwrap();
        assert!(!there(OWN));
    });
}

/// A run whose person left commits on its branch ended, and the ticket
/// starts again without naming that run: after an answer, or a Retry of a
/// run whose plan failed. `before` changes what the new run finds.
async fn starts_again(before: impl FnOnce(&Replay, &str)) -> (Replay, String) {
    let mut r = Replay::new().await;
    let branch = r.given_back_by_branch(NOTED).await;
    let ended = [("status", text("retried")), ("local_state", text(""))];
    r.tables().set_run(TEAM, &r.run, &ended).await.unwrap();
    before(&r, &branch);
    r.taken = r.aws.store.sent().len();
    r.run = ulid::Ulid::new().to_string();
    (r, branch)
}

/// What the run did with the person's commits: it works in the cloud, on
/// their branch and no other, and their commit is still there. A step that
/// leaves tasks open also keeps its work beside that branch (`wip_branch`).
fn went_on_from(r: &Replay, branch: &str, commit: &str) {
    let story = r.whole_story();
    assert_eq!(r.row()["executor"], json!("cloud"), "{story}");
    let unfinished = common::run_round::wip_branch(branch);
    let mut on = r.branches();
    on.retain(|b| *b != unfinished);
    assert_eq!(on, [branch], "{story}");
    let kept = r.git.lock().unwrap().read(branch, "src/cart/summary.ts");
    assert_eq!(kept.as_deref(), Some(NOTED), "{story}");
    still_on(r, branch, commit);
}

/// `commit` is on `branch`, itself or under what came later.
fn still_on(r: &Replay, branch: &str, commit: &str) {
    let found = {
        let g = r.git.lock().unwrap();
        let mut before = vec![g.refs[&format!("heads/{branch}")].clone()];
        loop {
            match before.pop() {
                Some(at) if at == commit => break true,
                Some(at) => before.extend(g.parents(&at)),
                None => break false,
            }
        }
    };
    let story = r.whole_story();
    assert!(found, "{commit} isn't on `{branch}` any more\n{story}");
}

/// The commit `branch` is at.
fn at(r: &Replay, branch: &str) -> String {
    r.git.lock().unwrap().refs[&format!("heads/{branch}")].clone()
}

/// The new run plans with the person's commits in front of it. A machine
/// starts from the base, so the code goes on in the cloud, on top of them.
#[test]
fn a_new_plan_builds_on_the_commits_a_person_left() {
    deep(|| async {
        let (mut r, branch) = starts_again(|_, _| {}).await;
        let commit = at(&r, &branch);
        r.step(r.ticket(Some(ANA))).await;
        assert_eq!(r.row()["kept_branch"], json!(branch), "{}", r.whole_story());
        let ask = r.brief(PLAN_ROUND).await.unwrap().plan_prompt.unwrap().ask;
        assert!(
            ask.contains("## Work already on this run's branch"),
            "{ask}"
        );
        assert!(ask.contains("src/cart/summary.ts"), "{ask}");
        let next = r
            .machine_ends_plan(&good_plan(), RouteReason::AssigneeRunner)
            .await;
        r.step(next).await;
        assert!(r.brief(1).await.is_none(), "{}", r.whole_story());
        went_on_from(&r, &branch, &commit);
    });
}

/// The same when the new plan has work in a second repository: no machine
/// round is offered on another branch than the one with the commits.
#[test]
fn a_plan_across_two_repositories_builds_on_the_commits_too() {
    deep(|| async {
        let (mut r, branch) = starts_again(|r, _| {
            r.git.lock().unwrap().mail = Some(Box::new(Git::named("mail")));
            r.aws.store.put(
                "repos",
                &[
                    ("pk", json!(TEAM)),
                    ("sk", json!("REPO#fernway/mail")),
                    ("repo_name", json!("fernway/mail")),
                    ("enabled", json!(true)),
                ],
            );
        })
        .await;
        let commit = at(&r, &branch);
        r.step(r.ticket(Some(ANA))).await;
        let next = r
            .machine_ends_plan(&plan_of_two(), RouteReason::AssigneeRunner)
            .await;
        r.step(next).await;
        assert!(r.brief(1).await.is_none(), "{}", r.whole_story());
        went_on_from(&r, &branch, &commit);
    });
}

/// The person still has the earlier run: a new one of the ticket doesn't
/// start, whatever sent it, and theirs is as it was. It starts once their
/// run is closed.
#[test]
fn a_ticket_whose_run_a_person_has_starts_no_other() {
    deep(|| async {
        let (r, branch) = starts_again(|_, _| {}).await;
        let earlier = r.aws.store.rows("runs")[0]["run_id"].clone();
        let earlier = earlier.as_str().unwrap();
        let theirs = [
            ("status", text("needs_input")),
            ("local_state", text("taken_over")),
        ];
        r.tables().set_run(TEAM, earlier, &theirs).await.unwrap();
        r.step(r.ticket(Some(ANA))).await;
        assert_eq!(r.row(), Value::Null, "a run started beside them");
        let row = |id: &str| {
            let rows = r.aws.store.rows("runs");
            rows.into_iter().find(|x| x["run_id"] == json!(id)).unwrap()
        };
        assert_eq!(row(earlier)["status"], json!("needs_input"));
        assert_eq!(row(earlier)["local_state"], json!("taken_over"));
        let notes = row(earlier)["progress_notes"].to_string();
        assert!(notes.contains("no second run was started"), "{notes}");

        let closed = [("status", text("closed"))];
        r.tables().set_run(TEAM, earlier, &closed).await.unwrap();
        r.step(r.ticket(Some(ANA))).await;
        assert_eq!(r.row()["kept_branch"], json!(branch), "{}", r.whole_story());
    });
}

/// Somebody takes the earlier run over while a new one is starting: it is
/// theirs, and so is the ticket.
#[test]
fn a_run_taken_over_while_another_starts_keeps_the_ticket() {
    deep(|| async {
        let (r, _) = starts_again(|_, _| {}).await;
        let earlier = r.aws.store.rows("runs")[0]["run_id"].clone();
        let earlier = earlier.as_str().unwrap();
        let waits = [("status", text("needs_input"))];
        r.tables().set_run(TEAM, earlier, &waits).await.unwrap();
        let held = r.aws.store.stop_update(&r.run);
        let taken = async {
            held.came.notified().await;
            let taken = [("local_state", text("taken_over"))];
            r.tables().set_run(TEAM, earlier, &taken).await.unwrap();
            held.go.notify_one();
        };
        tokio::join!(r.step(r.ticket(Some(ANA))), taken);
        assert_eq!(r.row(), Value::Null, "a run started beside them");
        let rows = r.aws.store.rows("runs");
        assert_eq!(rows[0]["status"], json!("needs_input"), "{:#}", rows[0]);
        let holds = r.aws.store.rows("teams");
        let holds = holds.iter().find(|t| t["run_id"] == json!(earlier));
        assert!(holds.is_some(), "the ticket isn't theirs");
    });
}

/// The same at every moment before that: they take it over just before each
/// thing the new run writes, until it has ended the earlier run's wait. One
/// of those moments is after it looked who has the ticket and before it has
/// written that the ticket is its own.
#[test]
fn a_run_taken_over_just_before_another_holds_the_ticket_keeps_it() {
    deep(|| async {
        for n in 0.. {
            let (r, _) = starts_again(|_, _| {}).await;
            let earlier = r.aws.store.rows("runs")[0]["run_id"].clone();
            let earlier = earlier.as_str().unwrap();
            let row = || {
                let rows = r.aws.store.rows("runs");
                rows.into_iter().find(|x| x["run_id"] == *earlier).unwrap()
            };
            let waits = [("status", text("needs_input"))];
            r.tables().set_run(TEAM, earlier, &waits).await.unwrap();
            let mut held = r.aws.store.stop_put(&r.run);
            let taken = async {
                for _ in 0..n {
                    held.came.notified().await;
                    let next = r.aws.store.stop_put(&r.run);
                    held.go.notify_one();
                    held = next;
                }
                held.came.notified().await;
                let waits = row()["status"] == "needs_input";
                if waits {
                    let taken = [("local_state", text("taken_over"))];
                    r.tables().set_run(TEAM, earlier, &taken).await.unwrap();
                }
                held.go.notify_one();
                waits
            };
            let mut step = Box::pin(r.step(r.ticket(Some(ANA))));
            let theirs = tokio::select! {
                waits = taken => waits,
                _ = &mut step => false,
            };
            if !theirs {
                assert!(n >= 2, "{n}: it never wrote that it holds the ticket");
                return;
            }
            step.await;
            assert_eq!(r.row(), Value::Null, "{n}: a run started beside them");
            assert_eq!(row()["status"], json!("needs_input"), "{n}: {:#}", row());
            let holds = r.aws.store.rows("teams");
            let holds = holds.iter().find(|t| t["run_id"] == *earlier);
            assert!(holds.is_some(), "{n}: the ticket isn't theirs");
        }
    });
}

/// Whether a person has a run of the ticket can't be read: the message comes
/// again instead of starting one.
#[test]
fn a_ticket_whose_runs_cannot_be_read_starts_later() {
    deep(|| async {
        let (r, _) = starts_again(|r, _| r.aws.store.fail_index("runs", "ticket-index")).await;
        let first = r.ticket(Some(ANA));
        let mut tries = first.model_retries;
        let mut m = first.clone();
        // It is sent again while a wait is left, then the ticket is told.
        while common::model_retry::requeue_delay(tries).is_some() {
            let before = r.aws.store.sent().len();
            r.step(m.clone()).await;
            let sent = r.aws.store.sent();
            assert_eq!(sent.len(), before + 1, "the message was dropped");
            let Ok(WorkerMessage::Ticket(next)) = serde_json::from_str(&sent[before]) else {
                panic!("not the ticket: {}", sent[before]);
            };
            tries += 1;
            assert_eq!(next.model_retries, tries);
            assert_eq!(next.new_run_id, m.new_run_id);
            assert_eq!(next.resume_from, m.resume_from);
            assert_eq!(r.row(), Value::Null, "it started");
            m = next;
        }
        let before = r.aws.store.sent().len();
        r.step(m.clone()).await;
        let sent = r.aws.store.sent().split_off(before);
        let again = sent.iter().any(|s| s.contains("\"type\":\"ticket\""));
        assert!(!again, "it never ends: {sent:?}");
        assert_eq!(r.row()["status"], json!("failed"), "{}", r.whole_story());
        assert_eq!(r.row()["error_message"], json!(crate::passes::RUNS_UNREAD));
    });
}

/// The runs are read again before the last try: the same message starts the
/// run, with every try a passing model error gets.
#[test]
fn a_ticket_sent_again_starts_once_its_runs_are_read() {
    deep(|| async {
        let (r, branch) = starts_again(|r, _| r.aws.store.fail_index("runs", "ticket-index")).await;
        let before = r.aws.store.sent().len();
        r.step(r.ticket(Some(ANA))).await;
        let sent = r.aws.store.sent();
        let WorkerMessage::Ticket(m) = serde_json::from_str(&sent[before]).unwrap() else {
            panic!("not the ticket: {}", sent[before]);
        };
        r.aws.store.works_again();
        r.step(m).await;
        assert_eq!(r.row()["kept_branch"], json!(branch), "{}", r.whole_story());
        let after = r.aws.store.sent().split_off(before + 1);
        let used = after.iter().any(|s| s.contains("\"model_retries\":1"));
        assert!(!used, "{after:?}");
    });
}

/// The same, with a queue that takes nothing: the message isn't done with.
#[test]
fn a_ticket_that_cannot_be_sent_again_comes_again() {
    deep(|| async {
        let (r, _) = starts_again(|r, _| {
            r.aws.store.fail_index("runs", "ticket-index");
            r.aws.store.fail_sends();
        })
        .await;
        let m = WorkerMessage::Ticket(r.ticket(Some(ANA)));
        let run = r.run.clone();
        let (done, aws) = r.delivered(&m).await;
        assert!(!done, "the message was dropped");
        let rows = aws.store.rows("runs");
        assert!(rows.iter().all(|x| x["run_id"] != json!(run)), "it started");
    });
}

/// The branch can't be read when the plan starts: the run stops there
/// instead of planning without the person's commits, and looks again when it
/// goes on.
#[test]
fn a_branch_that_cannot_be_read_stops_the_plan() {
    deep(|| async {
        let (mut r, branch) = starts_again(|r, branch| {
            let compared: &'static str =
                Box::leak(format!("...{branch}?per_page=100&page=1").into_boxed_str());
            r.git.lock().unwrap().refuses = Some(compared);
        })
        .await;
        let step = crate::passes::orchestrate_ticket(&r.state, r.ticket(Some(ANA)));
        let _ = Box::pin(step).await;
        assert!(r.brief(PLAN_ROUND).await.is_none(), "{}", r.whole_story());
        assert_eq!(r.row()["kept_branch"], Value::Null, "{}", r.whole_story());
        r.git.lock().unwrap().refuses = None;
        let next = r.next();
        r.step(next).await;
        assert_eq!(r.row()["kept_branch"], json!(branch), "{}", r.whole_story());
    });
}

/// What the gateway queues for a Retry of a run whose plan failed, and for an
/// answer (its own test keeps these files): the run it starts finds the
/// commits.
#[test]
fn what_retry_and_an_answer_send_finds_the_commits() {
    let retry = include_str!("../../common/contract/queued_ticket/retry.json");
    let answer = include_str!("../../common/contract/queued_ticket/answer.json");
    for sent in [retry, answer] {
        let WorkerMessage::Ticket(m) = serde_json::from_str(sent).unwrap() else {
            panic!("not a ticket: {sent}");
        };
        deep(move || async move {
            let (r, branch) = starts_again(|_, _| {}).await;
            let mut m = m;
            m.new_run_id = Some(r.run.clone());
            r.step(m).await;
            assert_eq!(r.row()["kept_branch"], json!(branch), "{}", r.whole_story());
        });
    }
}

/// The kept branch has a copy of a commit from another open pull request:
/// the change isn't rebuilt on that one, which would replace the commits.
#[test]
fn a_kept_branch_is_not_rebuilt_on_another_pull_request() {
    deep(|| async {
        let labels = "export const labels = [\"To\", \"From\"];\n";
        let mut commit = String::new();
        let (r, branch) = retried(|g, branch| {
            g.somebody_writes("bo/labels", "src/cart/labels.ts", labels);
            g.pull = Some(pull("Print the labels", "bo/labels", false));
            commit = g.somebody_writes(branch, "src/cart/labels.ts", labels);
        })
        .await;
        let kept = r.git.lock().unwrap().read(&branch, "src/cart/summary.ts");
        assert_eq!(kept.as_deref(), Some(NOTED), "{}", r.whole_story());
        still_on(&r, &branch, &commit);
    });
}

/// Finished work gets a person's commit that another open pull request has
/// too: the run's pull request opens as a draft that says so, and nothing
/// takes the place of their commit.
#[test]
fn a_persons_commit_stays_when_the_pull_request_opens() {
    deep(|| async {
        let labels = "export const labels = [\"To\", \"From\"];\n";
        let mut r = Replay::new().await;
        r.reach_the_code().await;
        r.machine_sends(1, NOTED, Some(all_passed())).await;
        let branch = r.row()["local_branch"].as_str().unwrap().to_string();
        let commit = {
            let mut g = r.git.lock().unwrap();
            g.somebody_writes("bo/labels", "src/cart/labels.ts", labels);
            g.pull = Some(pull("Print the labels", "bo/labels", false));
            g.somebody_writes(&branch, "src/cart/labels.ts", labels)
        };
        r.go_on().await;
        let opened = r.git.lock().unwrap().pull.clone().unwrap();
        assert_eq!(opened.branch, branch, "{}", r.whole_story());
        assert!(opened.draft, "{}", opened.body);
        let why = format!("`{branch}` has commits CoderHelm didn't make");
        assert!(opened.body.contains(&why), "{}", opened.body);
        still_on(&r, &branch, &commit);
    });
}

/// A draft on the ticket's branch that repeats #42's commits, `asks` naming
/// files a person has to look at, and GitHub as CoderHelm reads it.
async fn repeats_42(asks: &[&str]) -> (Replay, crate::clients::github::GitHubClient) {
    use crate::passes::stack;
    let r = Replay::new().await;
    let gh = crate::clients::github::GitHubClient::new(
        &r.state.secrets.github_app_id,
        &r.state.secrets.github_private_key,
        7,
        &r.state.http,
    )
    .unwrap();
    let looks = stack::Dependency {
        number: 42,
        branch: "bo/labels".into(),
        unresolved: asks.iter().map(|f| f.to_string()).collect(),
        ..Default::default()
    };
    // With a lead, the description is laid out when it is saved.
    let (start, end) = (common::pr_facts::LEAD_START, common::pr_facts::LEAD_END);
    let body = format!("{start}\nThe gift note in the cart.\n{end}");
    {
        let mut g = r.git.lock().unwrap();
        g.somebody_writes("coderhelm/shop-42", "src/cart/summary.ts", NOTED);
        g.pull = Some(crate::replay_git::Pull {
            body: stack::put_section(&body, &looks.section()),
            draft: true,
            ..pull("Show the gift note", "coderhelm/shop-42", false)
        });
    }
    // #42 was pushed over and this one couldn't be rebuilt on it.
    let repeated = stack::Dependency {
        not_stacked: true,
        unresolved: vec![],
        ..looks
    };
    stack::note_pr(&gh, "fernway", "shop", 1, &repeated).await;
    (r, gh)
}

/// The ready decision on that draft; its description afterwards.
async fn decided(r: &Replay, gh: &crate::clients::github::GitHubClient) -> String {
    use crate::passes::{ready, stack};
    let ctx = ready::Ctx::new(&r.state, gh, TEAM, "fernway", "shop", 1);
    Box::pin(ready::settle(&ctx)).await;
    let now = r.git.lock().unwrap().pull.clone().unwrap();
    let held = stack::hold(&now.body).is_some();
    assert!(now.draft || !held, "held and marked ready: {}", now.body);
    now.body
}

/// #42 as GitHub answers it.
fn pull_42(state: &str, merged: bool, branch: &str) -> Option<Value> {
    Some(json!({"number": 42, "state": state, "merged": merged, "head": {"ref": branch}}))
}

/// A pull request that repeats another one's commits is held while that one
/// is open, can't be read, or has the branch this one is based on. Then the
/// hold goes: with no word when the other merged, and with a line when it
/// was closed, as its commits are then only here.
#[test]
fn a_hold_ends_with_the_pull_request_it_waits_for() {
    use crate::passes::stack;
    deep(|| async {
        let line =
            "Pull request #42 was closed without merging; its commits are still in this one.";
        for merged in [true, false] {
            let (r, gh) = repeats_42(&[]).await;
            for waits in [
                None,
                pull_42("open", false, "bo/labels"),
                pull_42("closed", merged, "main"),
            ] {
                r.git.lock().unwrap().other = waits.clone();
                let body = decided(&r, &gh).await;
                assert!(stack::hold(&body).is_some(), "{waits:?}: {body}");
            }
            r.git.lock().unwrap().other = pull_42("closed", merged, "bo/labels");
            let body = decided(&r, &gh).await;
            assert_eq!(stack::hold(&body), None, "{merged}: {body}");
            assert!(body.contains("The gift note in the cart."), "{body}");
            assert_eq!(body.contains(line), !merged, "{body}");
            assert!(!body.contains("## Repeats"), "{body}");
        }
    });
}

/// Files a person has to look at stay named, and hold the pull request,
/// after the other one was pushed over and after it merged.
#[test]
fn files_to_look_at_hold_whatever_the_other_becomes() {
    use crate::passes::stack;
    deep(|| async {
        let (r, gh) = repeats_42(&["src/cart/labels.ts"]).await;
        for state in ["open", "closed"] {
            r.git.lock().unwrap().other = pull_42(state, state == "closed", "bo/labels");
            let body = decided(&r, &gh).await;
            assert!(stack::hold(&body).is_some(), "{state}: {body}");
            assert!(body.contains("- `src/cart/labels.ts`"), "{state}: {body}");
        }
    });
}

/// `m` again and again while its ticket's runs can't be read, up to the last
/// try, which isn't made.
async fn waited(r: &Replay, mut m: TicketMessage) -> TicketMessage {
    r.aws.store.fail_index("runs", "ticket-index");
    while common::model_retry::requeue_delay(m.model_retries).is_some() {
        let before = r.aws.store.sent().len();
        r.step(m).await;
        assert!(r.git.lock().unwrap().said.is_empty(), "told before the end");
        let sent = r.aws.store.sent();
        let WorkerMessage::Ticket(next) = serde_json::from_str(&sent[before]).unwrap() else {
            panic!("not the ticket: {}", sent[before]);
        };
        m = next;
    }
    m
}

/// A ticket that can't start hears why once, after the last try.
#[test]
fn a_ticket_that_never_starts_is_told_once() {
    deep(|| async {
        let r = Replay::new().await;
        let last = waited(&r, issue(&r)).await;
        r.step(last).await;
        let said = r.git.lock().unwrap().said.clone();
        assert_eq!(said.len(), 1, "{said:?}");
        let why = "couldn't check whether somebody is working on this ticket's run";
        assert!(said[0].contains(why), "{said:?}");
    });
}

/// The ticket as a GitHub issue.
fn issue(r: &Replay) -> TicketMessage {
    TicketMessage {
        source: TicketSource::Github,
        ticket_id: "GH-7".into(),
        issue_number: 7,
        ..r.ticket(None)
    }
}

/// The record its start left for a run that hasn't begun.
fn queued(r: &Replay, body: &str) {
    let fields = [
        ("team_id", json!(TEAM)),
        ("run_id", json!(r.run)),
        ("status", json!("queued")),
        ("ticket_body", json!(body)),
    ];
    r.aws.store.put_new("runs", &fields);
}

/// A task in somebody's own words is written nowhere else: its text is still
/// there when it couldn't start.
#[test]
fn a_task_that_never_starts_keeps_its_text() {
    deep(|| async {
        let r = Replay::new().await;
        let m = TicketMessage {
            source: TicketSource::Task,
            ..r.ticket(None)
        };
        queued(&r, &m.body);
        let last = waited(&r, m.clone()).await;
        r.step(last).await;
        assert_eq!(r.row()["status"], json!("failed"), "{}", r.whole_story());
        assert_eq!(r.row()["ticket_body"], json!(m.body));
    });
}

/// Somebody cancelled it, or it runs already, while it waited: it stays so
/// and its ticket hears nothing.
#[test]
fn a_run_that_went_on_meanwhile_is_not_failed() {
    for status in ["cancelled", "running"] {
        deep(move || async move {
            let r = Replay::new().await;
            queued(&r, "Its text");
            let last = waited(&r, issue(&r)).await;
            let now = [("status", text(status))];
            r.tables().set_run(TEAM, &r.run, &now).await.unwrap();
            r.step(last).await;
            assert_eq!(r.row()["status"], json!(status), "{}", r.whole_story());
            assert_eq!(r.row()["ticket_body"], json!("Its text"));
            assert!(r.git.lock().unwrap().said.is_empty(), "the ticket was told");
        });
    }
}

/// Cancelled between the look at the ticket's runs and the write that starts
/// it: it stays cancelled.
#[test]
fn a_run_cancelled_while_it_starts_stays_cancelled() {
    deep(|| async {
        let (r, _) = starts_again(|_, _| {}).await;
        let earlier = r.aws.store.rows("runs")[0]["run_id"].clone();
        let waits = [("status", text("needs_input"))];
        let set = r.tables();
        set.set_run(TEAM, earlier.as_str().unwrap(), &waits)
            .await
            .unwrap();
        queued(&r, "Its text");
        let held = r.aws.store.stop_update(&r.run);
        let cancelled = async {
            held.came.notified().await;
            let now = [("status", text("cancelled"))];
            r.tables().set_run(TEAM, &r.run, &now).await.unwrap();
            held.go.notify_one();
        };
        tokio::join!(r.step(r.ticket(None)), cancelled);
        assert_eq!(r.row()["status"], json!("cancelled"), "{}", r.whole_story());
        assert_eq!(r.row()["ticket_body"], json!("Its text"));
        assert!(r.steps().is_empty(), "it worked: {}", r.whole_story());
    });
}

/// The write that starts a run is done but its answer is lost, so it is sent
/// again: the run goes on.
#[test]
fn a_start_whose_answer_was_lost_goes_on() {
    deep(|| async {
        let (r, branch) = starts_again(|_, _| {}).await;
        queued(&r, "Its text");
        r.aws.store.lose_answer("running");
        r.step(r.ticket(Some(ANA))).await;
        assert_eq!(r.row()["kept_branch"], json!(branch), "{}", r.whole_story());
    });
}

/// A run that can't start and whose end can't be kept stays as it is, and
/// its message comes again: nothing else looks at a queued run.
#[test]
fn an_end_that_cannot_be_kept_comes_again() {
    for read in [false, true] {
        deep(move || async move {
            let r = Replay::new().await;
            queued(&r, "Its text");
            let last = waited(&r, issue(&r)).await;
            let mut was = "queued";
            if read {
                // Its record isn't queued any more, and can't be read.
                was = "cancelled";
                let now = [("status", text(was))];
                r.tables().set_run(TEAM, &r.run, &now).await.unwrap();
                r.aws.store.fail_reads("runs", TEAM);
            } else {
                r.aws.store.fail_items("runs");
            }
            let (run, git) = (r.run.clone(), r.git.clone());
            let (done, aws) = r.delivered(&WorkerMessage::Ticket(last)).await;
            assert!(!done, "{was}: the message was dropped");
            let rows = aws.store.rows("runs");
            let row = rows.iter().find(|x| x["run_id"] == json!(run)).unwrap();
            assert_eq!(row["status"], json!(was));
            assert!(git.lock().unwrap().said.is_empty(), "the ticket was told");
        });
    }
}

/// A queued run whose ticket another run has ends with a sentence and a link
/// to that one, whether CoderHelm or a person works there.
#[test]
fn a_queued_run_ends_when_another_has_its_ticket() {
    for (status, local) in [("running", ""), ("needs_input", "taken_over")] {
        deep(move || async move {
            let (r, _) = starts_again(|_, _| {}).await;
            let other = r.aws.store.rows("runs")[0]["run_id"].clone();
            let other = other.as_str().unwrap();
            let at = chrono::Utc::now().to_rfc3339();
            let on = [
                ("status", text(status)),
                ("local_state", text(local)),
                ("updated_at", text(&at)),
            ];
            r.tables().set_run(TEAM, other, &on).await.unwrap();
            queued(&r, "Its text");
            let fields = [("ticket_id", text("SHOP-42"))];
            r.tables().set_run(TEAM, &r.run, &fields).await.unwrap();
            r.step(r.ticket(None)).await;
            let row = r.row();
            assert_eq!(row["status"], json!("retried"), "{}", r.whole_story());
            assert_eq!(row["retried_as"], json!(other));
            let notes = row["progress_notes"].to_string();
            assert!(notes.contains("This run didn't start"), "{notes}");
            assert!(
                notes.contains(&format!("/runs/detail?id={other}\"")),
                "{notes}"
            );
        });
    }
}

/// Another run in the runs table: `status`, changed just now.
fn beside(r: &Replay, id: &str, ticket: &str, repo: &str, status: &str) {
    let at = chrono::Utc::now().to_rfc3339();
    let row = [
        ("team_id", json!(TEAM)),
        ("run_id", json!(id)),
        ("ticket_id", json!(ticket)),
        ("ticket_source", json!("github")),
        ("repo", json!(repo)),
        ("status", json!(status)),
        ("updated_at", json!(at)),
    ];
    r.aws.store.put_new("runs", &row);
}

/// The same number in another repository is another issue: its run doesn't
/// end this one.
#[test]
fn an_issue_of_another_repository_is_another_ticket() {
    for (repo, ends) in [("fernway/mail", false), ("Fernway/Shop", true)] {
        deep(move || async move {
            let r = Replay::new().await;
            beside(&r, "01HZX3M5Q8R2T4V6W7Y9A1B2C3", "GH-7", repo, "running");
            queued(&r, "Its text");
            r.step(issue(&r)).await;
            let ended = r.row()["status"] == json!("retried");
            assert_eq!(ended, ends, "{repo}: {}", r.whole_story());
        });
    }
}

/// Of two runs of a ticket that haven't started, only the later one gives
/// way.
#[test]
fn two_queued_runs_never_end_each_other() {
    let (earlier, later) = ("01HZX3M5Q8R2T4V6W7Y9A1B2C3", "7ZZZZZZZZZZZZZZZZZZZZZZZZZ");
    for (other, ends) in [(earlier, true), (later, false)] {
        deep(move || async move {
            let r = Replay::new().await;
            beside(&r, other, "GH-7", "fernway/shop", "queued");
            queued(&r, "Its text");
            r.step(issue(&r)).await;
            let ended = r.row()["status"] == json!("retried");
            assert_eq!(ended, ends, "{other}: {}", r.whole_story());
        });
    }
}

/// The message of a run whose sender writes its record arrived before that
/// record: it comes again, and then the record ends. One without a record is
/// done with.
#[test]
fn a_message_before_its_record_comes_again() {
    for recorded in [true, false] {
        deep(move || async move {
            let r = Replay::new().await;
            let other = "01HZX3M5Q8R2T4V6W7Y9A1B2C3";
            beside(&r, other, "GH-7", "fernway/shop", "running");
            let m = TicketMessage {
                recorded,
                ..issue(&r)
            };
            let (done, _) = r.delivered(&WorkerMessage::Ticket(m)).await;
            assert_eq!(done, !recorded);
        });
    }
}

/// Its record is there a moment after the message: it ends at once.
#[test]
fn a_record_that_comes_a_moment_later_ends_at_once() {
    deep(|| async {
        let r = Replay::new().await;
        let other = "01HZX3M5Q8R2T4V6W7Y9A1B2C3";
        beside(&r, other, "GH-7", "fernway/shop", "running");
        let m = TicketMessage {
            recorded: true,
            ..issue(&r)
        };
        let run = r.run.clone();
        let held = r.aws.store.stop_update("retried");
        let store = r.aws.store.clone();
        let written = async {
            // The first try finds no record; it is written right after.
            held.came.notified().await;
            held.go.notify_one();
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
            let row = [
                ("team_id", json!(TEAM)),
                ("run_id", json!(run)),
                ("status", json!("queued")),
            ];
            store.put_new("runs", &row);
        };
        let m = WorkerMessage::Ticket(m);
        let ((done, aws), ()) = tokio::join!(r.delivered(&m), written);
        assert!(done, "it waits for the queue");
        let rows = aws.store.rows("runs");
        let row = rows.iter().find(|x| x["run_id"] == json!(run)).unwrap();
        assert_eq!(row["status"], json!("retried"), "{row}");
    });
}

/// The person's run is under another id of the same ticket, so only the
/// ticket's claim names it: no other run starts.
#[test]
fn a_run_under_another_id_of_the_ticket_holds_it_too() {
    deep(|| async {
        let (r, _) = starts_again(|_, _| {}).await;
        let earlier = r.aws.store.rows("runs")[0]["run_id"].clone();
        let earlier = earlier.as_str().unwrap();
        let theirs = [
            ("ticket_id", text("GH-7")),
            ("status", text("needs_input")),
            ("local_state", text("taken_over")),
        ];
        r.tables().set_run(TEAM, earlier, &theirs).await.unwrap();
        r.step(r.ticket(Some(ANA))).await;
        assert_eq!(r.row(), Value::Null, "a run started beside them");
        let row = r.aws.store.rows("runs").remove(0);
        assert_eq!(row["status"], json!("needs_input"));
        let notes = row["progress_notes"].to_string();
        assert!(notes.contains("no second run was started"), "{notes}");
    });
}

/// A run that can't start after it took the ticket gives it back.
#[test]
fn a_run_that_starts_later_keeps_no_claim() {
    deep(|| async {
        let (r, _) = starts_again(|_, _| {}).await;
        let earlier = r.aws.store.rows("runs")[0]["run_id"].clone();
        let earlier = earlier.as_str().unwrap().to_string();
        let waits = [("status", text("needs_input"))];
        r.tables().set_run(TEAM, &earlier, &waits).await.unwrap();
        let held = r.aws.store.stop_update(&r.run);
        let (tables, store) = (r.tables(), r.aws.store.clone());
        let run = r.run.clone();
        let taken = async {
            held.came.notified().await;
            let taken = [("local_state", text("taken_over"))];
            tables.set_run(TEAM, &earlier, &taken).await.unwrap();
            store.fail_reads("runs", TEAM);
            held.go.notify_one();
        };
        let m = WorkerMessage::Ticket(r.ticket(Some(ANA)));
        let ((done, aws), ()) = tokio::join!(r.delivered(&m), taken);
        let again = format!("\"new_run_id\":\"{run}\"");
        let sent = aws.store.sent();
        assert!(done && sent.iter().any(|m| m.contains(&again)), "{sent:?}");
        let holds = aws.store.rows("teams");
        assert!(holds.iter().all(|t| t["run_id"] != json!(run)), "{holds:?}");
    });
}

impl Replay {
    /// The offer of the plan round names this branch for Ana's work.
    fn plan_branch(&self) -> String {
        let named = &self.row()[common::local_runs::given::PLAN_BRANCH];
        named.as_str().unwrap_or("").to_string()
    }

    /// Ana took the run over while her machine planned it and committed
    /// `text` in `path` on the branch the offer named.
    async fn worked_while_planning(&mut self, path: &str, text: &str) -> (String, String) {
        self.ready_machine().await;
        self.step(self.ticket(Some(ANA))).await;
        assert!(self.brief(PLAN_ROUND).await.is_some(), "{}", self.story());
        let branch = self.plan_branch();
        assert!(!branch.is_empty(), "{}", self.story());
        assert_eq!(self.branches(), Vec::<String>::new(), "only named");
        let mut g = self.git.lock().unwrap();
        let commit = g.somebody_writes(&branch, path, text);
        drop(g);
        (branch, commit)
    }

    /// She gives it back, as the gateway leaves the run: her takeover took
    /// the waiting round off her queue and named it on the run.
    async fn gives_the_plan_back(&mut self, branch: &str) {
        use common::local_runs::given::BRANCH;
        let sets = [
            ("local_state", text("running")),
            ("local_round_kind", text("plan")),
            (BRANCH, text(branch)),
        ];
        let t = self.tables();
        t.delete_work(TEAM, ANA, &self.run).await.unwrap();
        t.set_run(TEAM, &self.run, &sets).await.unwrap();
        self.taken = self.aws.store.sent().len();
    }

    async fn given_back_while_planning(&mut self) -> (String, String) {
        let done = self
            .worked_while_planning("src/cart/summary.ts", NOTED)
            .await;
        self.gives_the_plan_back(&done.0).await;
        done
    }

    async fn plan_goes_on(&self) {
        let m = common::local_runs::TickMessage {
            round: PLAN_ROUND,
            ..self.given()
        };
        crate::passes::local_run::tick::run(&self.state, m)
            .await
            .unwrap();
    }

    /// The planner ends in a question.
    fn planner_asks(&self) {
        *self.plan.lock().unwrap() = format!(
            "```proposal.md\nShow the note.\n```\n```tasks.md\n{}\n```",
            "CLARIFICATION_NEEDED: Is the note shown when it is empty?"
        );
    }

    /// What the cloud's planner was asked last.
    fn planner_asked(&self) -> String {
        let calls = self.calls.lock().unwrap();
        let plan = calls.iter().rev().find(|c| c.step == "plan");
        plan.map(|c| c.asked.clone()).unwrap_or_default()
    }
}

const ON_BRANCH: &str = "## Work already on this run's branch";

/// Given back while it was planned: the plan is made on top of the person's
/// commits and the cloud codes on their branch. Said twice, it starts once.
#[test]
fn a_run_given_back_while_planning_plans_on_the_persons_commits() {
    deep(|| async {
        let mut r = Replay::new().await;
        let (branch, commit) = r.given_back_while_planning().await;
        r.plan_goes_on().await;
        r.plan_goes_on().await;
        assert_eq!(r.steps_queued(), 1, "{}", r.whole_story());
        let notes = r.row()["progress_notes"].to_string();
        assert!(notes.contains("Ana Moreau gave the run back"), "{notes}");
        let next = r.next();
        r.step(next).await;
        let asked = r.planner_asked();
        assert!(asked.contains(ON_BRANCH), "{asked}\n{}", r.whole_story());
        assert!(asked.contains(&branch), "{asked}");
        assert!(r.brief(1).await.is_none(), "{}", r.whole_story());
        went_on_from(&r, &branch, &commit);
    });
}

/// Only a plan of her own is on the branch: the planner has it in full, and
/// is told that it says how the work is done.
#[test]
fn a_plan_the_person_wrote_is_what_the_planner_follows() {
    deep(|| async {
        let mut r = Replay::new().await;
        let mine = "Show the note only when it isn't empty.\n";
        let (branch, commit) = r.worked_while_planning("NOTE_PLAN.md", mine).await;
        r.gives_the_plan_back(&branch).await;
        r.plan_goes_on().await;
        let next = r.next();
        r.step(next).await;
        let asked = r.planner_asked();
        assert!(asked.contains("NOTE_PLAN.md"), "{asked}");
        assert!(asked.contains(mine.trim_end()), "{asked}");
        assert!(asked.contains("person's own plan or notes"), "{asked}");
        assert_eq!(r.branches().first(), Some(&branch), "{}", r.whole_story());
        still_on(&r, &branch, &commit);
    });
}

/// The plan made on top of the commits ends in a question. The run its
/// answer starts plans on the same commits, on her machine, from a copy that
/// has them. She takes that one over too and gives it back with more: the
/// next plan has both commits and her answer.
#[test]
fn a_question_and_a_second_give_back_keep_everything() {
    deep(|| async {
        let mut r = Replay::new().await;
        let (branch, first) = r.given_back_while_planning().await;
        r.planner_asks();
        r.plan_goes_on().await;
        let next = r.next();
        r.step(next).await;
        assert_eq!(r.row()["kept_branch"], json!(branch), "{}", r.whole_story());
        let ended = [("status", text("retried")), ("local_state", text(""))];
        r.tables().set_run(TEAM, &r.run, &ended).await.unwrap();

        r.run = ulid::Ulid::new().to_string();
        let mut again = r.ticket(Some(ANA));
        let answer = json!({"question_id": "q1", "author": "Ana Moreau",
            "question": "Is the note shown when it is empty?",
            "answer": "Never show an empty note."});
        again.answers = vec![serde_json::from_value(answer).unwrap()];
        r.step(again).await;
        assert_eq!(r.row()["kept_branch"], json!(branch), "{}", r.whole_story());
        let brief = r.brief(PLAN_ROUND).await.unwrap();
        assert_eq!(brief.base_sha, first, "the copy has her commit");
        let ask = brief.plan_prompt.unwrap().ask;
        assert!(ask.contains("starts at that commit"), "{ask}");
        assert!(!ask.contains("Your tools read the base branch"), "{ask}");
        assert_eq!(r.plan_branch(), branch);

        let more = "export const more = 1;\n";
        let second = {
            let mut g = r.git.lock().unwrap();
            g.somebody_writes(&branch, "src/cart/more.ts", more)
        };
        r.gives_the_plan_back(&branch).await;
        r.plan_goes_on().await;
        *r.plan.lock().unwrap() = good_plan();
        let next = r.next();
        r.step(next).await;
        let asked = r.planner_asked();
        for part in [
            "src/cart/summary.ts",
            "src/cart/more.ts",
            "Never show an empty note.",
        ] {
            assert!(asked.contains(part), "{part}: {asked}");
        }
        went_on_from(&r, &branch, &first);
        still_on(&r, &branch, &second);
    });
}

/// The ticket was given with "Draft a plan first": the plan on top of her
/// commits waits for her yes, and the code comes on the same branch after it.
#[test]
fn an_approved_plan_is_coded_on_what_was_given_back() {
    use common::foryou;
    deep(|| async {
        let mut r = Replay::new().await;
        let (branch, commit) = r.given_back_while_planning().await;
        let given = foryou::Given {
            ticket: "SHOP-42".into(),
            owner: ANA.into(),
            owner_name: "Ana Moreau".into(),
            plan_first: true,
            ..Default::default()
        };
        let settings = &r.state.config.settings_table_name;
        foryou::put_given(&r.state.dynamo, settings, TEAM, &given)
            .await
            .unwrap();
        r.plan_goes_on().await;
        let next = r.next();
        r.step(next).await;
        assert_eq!(r.row()["status"], json!("needs_input"), "{}", r.story());
        assert_eq!(at(&r, &branch), commit, "nothing is coded before her yes");
        let ended = [("status", text("retried")), ("local_state", text(""))];
        r.tables().set_run(TEAM, &r.run, &ended).await.unwrap();

        let plans = |r: &Replay| r.steps().iter().filter(|s| **s == "plan").count();
        let planned = plans(&r);
        let earlier = std::mem::replace(&mut r.run, ulid::Ulid::new().to_string());
        // As the run page's answer sends it.
        let mut again = r.ticket(Some(ANA));
        let yes = json!({"question_id": "plan", "author": "Ana Moreau",
            "question": foryou::PLAN_QUESTION, "answer": foryou::PLAN_APPROVE});
        again.answers = vec![serde_json::from_value(yes).unwrap()];
        again.resume_from = Some(earlier);
        r.step(again).await;
        assert_eq!(r.row()["kept_branch"], json!(branch), "{}", r.whole_story());
        assert!(r.brief(PLAN_ROUND).await.is_none(), "a machine plans again");
        assert_eq!(plans(&r), planned, "the plan she approved was made again");
        assert!(r.brief(1).await.is_none(), "{}", r.whole_story());
        went_on_from(&r, &branch, &commit);
    });
}

/// The plan finds work in a second repository too: the first goes on from the
/// person's branch.
#[test]
fn a_second_repository_leaves_the_given_back_branch_as_it_is() {
    deep(|| async {
        let mut r = Replay::new().await;
        r.git.lock().unwrap().mail = Some(Box::new(Git::named("mail")));
        r.aws.store.put(
            "repos",
            &[
                ("pk", json!(TEAM)),
                ("sk", json!("REPO#fernway/mail")),
                ("repo_name", json!("fernway/mail")),
                ("enabled", json!(true)),
            ],
        );
        let (branch, commit) = r.given_back_while_planning().await;
        *r.plan.lock().unwrap() = plan_of_two();
        r.plan_goes_on().await;
        let next = r.next();
        r.step(next).await;
        let story = r.whole_story();
        let at = at_in(&r, "shop").await.map(|(_, on)| on);
        assert_eq!(at.as_deref(), Some(branch.as_str()), "{story}");
        assert!(r.brief(1).await.is_none(), "a machine was asked\n{story}");
        went_on_from(&r, &branch, &commit);
    });
}

/// The branch that was given back is gone when the plan starts: the run stops
/// and says so, and plans nothing without it.
#[test]
fn a_given_back_branch_that_is_gone_stops_the_plan() {
    deep(|| async {
        let mut r = Replay::new().await;
        let (branch, _) = r.given_back_while_planning().await;
        r.plan_goes_on().await;
        let whole = format!("heads/{branch}");
        r.git.lock().unwrap().refs.remove(&whole);
        let next = r.next();
        let _ = Box::pin(crate::passes::orchestrate_ticket(&r.state, next)).await;
        assert_eq!(r.planner_asked(), "", "{}", r.whole_story());
        assert_eq!(
            r.row()["status"],
            json!("needs_input"),
            "{}",
            r.whole_story()
        );
        let notes = r.row()["progress_notes"].to_string();
        let why = format!("`{branch}`, which has the work this run goes on from, isn't on GitHub");
        assert!(notes.contains(&why), "{notes}");
        assert!(notes.contains("Push the branch again"), "{notes}");
    });
}

/// The run ended before the worker went on from what she gave back, and the
/// ticket starts again: by itself, or by Retry. So it does when she pushed
/// and never got to give it back. The new plan has her commits.
#[test]
fn a_run_that_ended_before_it_went_on_leaves_its_commits_to_the_next() {
    deep(|| async {
        for (how, ends_as) in [
            ("closed", "closed"),
            ("retry", "failed"),
            ("pushed", "closed"),
        ] {
            let mut r = Replay::new().await;
            let (branch, commit) = match how {
                "pushed" => r.worked_while_planning("src/cart/summary.ts", NOTED).await,
                _ => r.given_back_while_planning().await,
            };
            let ended = [
                ("status", text(ends_as)),
                ("local_state", text("")),
                ("local_taken_over_by", text(ANA)),
            ];
            let t = r.tables();
            t.delete_work(TEAM, ANA, &r.run).await.unwrap();
            t.set_run(TEAM, &r.run, &ended).await.unwrap();
            // Its plan looked before she had it, and found nothing.
            assert_eq!(r.row()["kept_branch"], json!("-"), "{how}");
            r.taken = r.aws.store.sent().len();
            let earlier = std::mem::replace(&mut r.run, ulid::Ulid::new().to_string());
            let mut again = r.ticket(None);
            again.resume_from = (how == "retry").then_some(earlier);
            r.step(again).await;
            let story = r.whole_story();
            assert_eq!(r.row()["kept_branch"], json!(branch), "{how}: {story}");
            // Her machine or the cloud plans it.
            let there = r.brief(PLAN_ROUND).await.and_then(|b| b.plan_prompt);
            let asked = there.map_or_else(|| r.planner_asked(), |p| p.ask);
            assert!(asked.contains(ON_BRANCH), "{how}: {asked}\n{story}");
            assert!(asked.contains(&commit), "{how}: {asked}");
            still_on(&r, &branch, &commit);
        }
    });
}

/// A plan that was offered named a branch, and nobody took it over. What a
/// teammate puts on a branch of that name later is theirs.
#[test]
fn a_branch_that_was_only_named_is_not_the_runs() {
    deep(|| async {
        let mut r = Replay::new().await;
        let (branch, commit) = r.worked_while_planning("src/cart/summary.ts", NOTED).await;
        let ended = [("status", text("closed")), ("local_state", text(""))];
        let t = r.tables();
        t.delete_work(TEAM, ANA, &r.run).await.unwrap();
        t.set_run(TEAM, &r.run, &ended).await.unwrap();
        r.taken = r.aws.store.sent().len();
        r.run = ulid::Ulid::new().to_string();
        r.step(r.ticket(None)).await;
        let story = r.whole_story();
        assert_eq!(r.row()["kept_branch"], json!("-"), "{story}");
        assert_eq!(at(&r, &branch), commit, "{story}");
    });
}

/// The branch it goes on from was merged and deleted while the run works in
/// another repository: it goes on. The merge has to be of the commit it had,
/// into the run's base; else the work is gone, and it stops.
#[test]
fn a_run_goes_on_once_the_branch_it_builds_on_was_merged() {
    deep(|| async {
        use crate::passes::kept_work;
        let mut r = Replay::new().await;
        let (branch, commit) = r.given_back_while_planning().await;
        r.plan_goes_on().await;
        let next = r.next();
        let gh = crate::clients::github::GitHubClient::new(
            &r.state.secrets.github_app_id,
            &r.state.secrets.github_private_key,
            4242,
            &r.state.http,
        )
        .unwrap();
        let mut release = next.clone();
        release.base_branch = "release".into();
        let whole = format!("heads/{branch}");
        let none = Default::default();
        let find = |m| kept_work::find(&r.state, m, &r.run, &gh, &none);
        let merged_at = |sha: &str| {
            let mut g = r.git.lock().unwrap();
            g.refs.remove(&whole);
            g.refs.insert("pull/1/head".into(), sha.into());
            g.pull = Some(pull("SHOP-42: the note", &branch, true));
        };
        let gone = |e: Result<Option<kept_work::KeptWork>, _>| {
            let e: Box<dyn std::error::Error + Send + Sync> = e.unwrap_err();
            assert!(e.to_string().contains("isn't on GitHub"), "{e}");
        };
        // Not read before it was gone: whose merge it was isn't known.
        merged_at(&commit);
        gone(find(&next).await);
        {
            let mut g = r.git.lock().unwrap();
            g.pull = None;
            g.refs.insert(whole.clone(), commit.clone());
        }
        let kept = find(&next).await.unwrap().unwrap();
        assert_eq!(kept.head, commit);
        r.git.lock().unwrap().refs.remove(&whole);
        gone(find(&next).await);
        // An older pull request from a branch of the same name.
        let older = r.git.lock().unwrap().refs["heads/main"].clone();
        merged_at(&older);
        gone(find(&next).await);
        merged_at(&commit);
        gone(find(&release).await);
        assert_eq!(find(&next).await.unwrap(), None);
        assert_eq!(r.row()["kept_branch"], json!("-"));
        let notes = r.row()["progress_notes"].to_string();
        assert!(notes.contains("was merged into `main`"), "{notes}");
    });
}

/// Whether the run builds on somebody's commits can't be read: no machine is
/// offered a plan that starts without them.
#[test]
fn a_plan_isnt_offered_when_the_run_cant_be_read() {
    deep(|| async {
        for field in ["kept_branch", "run_repos"] {
            let r = Replay::new().await;
            r.ready_machine().await;
            r.aws.store.fail_field_reads("runs", TEAM, field);
            let m = r.ticket(Some(ANA));
            let _ = Box::pin(crate::passes::orchestrate_ticket(&r.state, m)).await;
            let brief = r.brief(PLAN_ROUND).await;
            assert!(brief.is_none(), "{field}: {}", r.whole_story());
        }
    });
}

/// Given back with nothing changed: it is planned as if nobody had taken it
/// over, and the run says why it moved.
#[test]
fn a_plan_given_back_unchanged_goes_on() {
    deep(|| async {
        let mut r = Replay::new().await;
        r.ready_machine().await;
        r.step(r.ticket(Some(ANA))).await;
        r.gives_the_plan_back("").await;
        let rec = r.tables().run_local(TEAM, &r.run).await.unwrap().unwrap();
        let why = RouteReason::HandedBack;
        after_round(&r.state, &r.tables(), TEAM, &r.run, &rec, why)
            .await
            .unwrap();
        let notes = r.row()["progress_notes"].to_string();
        assert!(notes.contains("Ana Moreau gave the run back"), "{notes}");
        assert!(!notes.contains("couldn't finish"), "{notes}");
        let next = r.next();
        r.step(next).await;
        let asked = r.planner_asked();
        assert!(!asked.is_empty() && !asked.contains(ON_BRANCH), "{asked}");
    });
}

/// The ticket was closed after she gave the run back: nothing starts, and her
/// commits stay on the branch.
#[test]
fn a_run_closed_after_the_give_back_starts_nothing() {
    deep(|| async {
        let mut r = Replay::new().await;
        let (branch, commit) = r.given_back_while_planning().await;
        let closed = [("status", text("closed"))];
        r.tables().set_run(TEAM, &r.run, &closed).await.unwrap();
        r.plan_goes_on().await;
        assert_eq!(r.steps_queued(), 0, "{}", r.whole_story());
        assert_eq!(at(&r, &branch), commit);
    });
}

/// The offer names a branch only when the run would go on from it: a new
/// name beside one that has earlier work of CoderHelm's, none for one of two
/// attempts, whose plan doesn't look for a person's commits.
#[test]
fn the_branch_for_a_person_who_takes_the_plan_over() {
    deep(|| async {
        let r = Replay::new().await;
        r.ready_machine().await;
        r.step(r.ticket(Some(ANA))).await;
        let first = r.plan_branch();
        assert!(!first.is_empty(), "{}", r.story());

        let mut r = Replay::new().await;
        r.ready_machine().await;
        r.git.lock().unwrap().coderhelm_writes(
            &first,
            ("src/cart/summary.ts", NOTED),
            "An earlier try",
        );
        r.step(r.ticket(Some(ANA))).await;
        assert_eq!(r.plan_branch(), format!("{first}-2"), "{}", r.story());

        r.run = ulid::Ulid::new().to_string();
        let mut one = r.ticket(Some(ANA));
        one.attempt = Some(Default::default());
        let gh = crate::clients::github::GitHubClient::new(
            &r.state.secrets.github_app_id,
            &r.state.secrets.github_private_key,
            4242,
            &r.state.http,
        )
        .unwrap();
        let named = crate::passes::unused_branch(&r.state, &one, &r.run, &gh).await;
        assert_eq!(named, None);
    });
}

impl Replay {
    /// A ticket given with "Draft a plan first": its plan waits for a yes.
    async fn waits_for_a_yes() -> Replay {
        Replay::new().await.plan_waits().await
    }

    /// This run's ticket asks to see the plan first, and it does.
    async fn plan_waits(self) -> Replay {
        let start = self.ticket(None);
        self.plan_waits_on(start).await
    }

    /// [`Replay::plan_waits`], for a run started by `start`.
    async fn plan_waits_on(self, start: TicketMessage) -> Replay {
        let r = self;
        let given = common::foryou::Given {
            ticket: "SHOP-42".into(),
            owner: ANA.into(),
            owner_name: "Ana Moreau".into(),
            plan_first: true,
            ..Default::default()
        };
        let settings = &r.state.config.settings_table_name;
        let put = common::foryou::put_given(&r.state.dynamo, settings, TEAM, &given);
        put.await.unwrap();
        r.step(start).await;
        r.asks_for_a_yes();
        r
    }

    /// The ticket as issue 7 on GitHub.
    fn issue(&self) -> TicketMessage {
        TicketMessage {
            source: TicketSource::Github,
            issue_number: 7,
            ..self.ticket(None)
        }
    }

    fn asks_for_a_yes(&self) -> Value {
        let row = self.row();
        assert_eq!(row["status"], json!("needs_input"), "{}", self.story());
        let asked = row["questions"].as_str().expect("it asks").to_string();
        assert_eq!(self.branches(), Vec::<String>::new(), "{}", self.story());
        serde_json::from_str::<Value>(&asked).unwrap()["questions"][0].clone()
    }

    /// The yes, as the run page's answer sends it.
    async fn says_yes(&mut self) {
        self.says_yes_in(|_| {}).await;
    }

    /// The same, in a message changed by `with`.
    async fn says_yes_in(&mut self, with: impl FnOnce(&mut TicketMessage)) {
        use common::foryou::{PLAN_APPROVE, PLAN_QUESTION};
        let ended = [("status", text("retried"))];
        self.tables()
            .set_run(TEAM, &self.run, &ended)
            .await
            .unwrap();
        let earlier = std::mem::replace(&mut self.run, ulid::Ulid::new().to_string());
        let mut m = self.ticket(None);
        let yes = json!({"question_id": "plan", "author": "Ana Moreau",
            "question": PLAN_QUESTION, "answer": PLAN_APPROVE});
        m.answers = vec![serde_json::from_value(yes).unwrap()];
        m.resume_from = Some(earlier);
        with(&mut m);
        self.step(m).await;
    }

    /// Retry, on a run that ended as `status`.
    async fn retries(&mut self, status: &str) {
        self.retries_in(status, |_| {}).await;
    }

    /// The same, in a message changed by `with`.
    async fn retries_in(&mut self, status: &str, with: impl FnOnce(&mut TicketMessage)) {
        let ended = [("status", text(status))];
        let t = self.tables();
        t.set_run(TEAM, &self.run, &ended).await.unwrap();
        let earlier = std::mem::replace(&mut self.run, ulid::Ulid::new().to_string());
        let mut again = self.ticket(None);
        again.resume_from = Some(earlier);
        with(&mut again);
        self.step(again).await;
    }

    /// Another run of the ticket planned since: the plan shown is gone.
    async fn plan_is_replaced(&self) {
        let ticket = self.ticket(None);
        crate::passes::plan::mark_plan_run(&self.state, &ticket, "01ANOTHERRUN").await;
    }

    fn plans(&self) -> usize {
        self.steps().iter().filter(|s| **s == "plan").count()
    }
}

/// The first step of the run a yes started ended before it took the plan up:
/// the next one takes it, or asks about the new one when it is gone.
#[test]
fn a_later_step_takes_up_the_approved_plan_or_asks_again() {
    deep(|| async {
        for gone in [true, false] {
            let mut r = Replay::waits_for_a_yes().await;
            if gone {
                r.plan_is_replaced().await;
            }
            let (plans, store) = (r.plans(), r.aws.store.clone());
            r.says_yes_in(|m| {
                let run = m.new_run_id.clone().unwrap();
                store.put(
                    "runs",
                    &[
                        ("team_id", json!(TEAM)),
                        ("run_id", json!(run)),
                        ("ticket_id", json!("SHOP-42")),
                        ("status", json!("running")),
                    ],
                );
                m.continuation_run_id = Some(run);
                m.github_wait.waits = 1;
            })
            .await;
            if gone {
                let asked = r.asks_for_a_yes();
                assert_eq!(asked["why"], common::foryou::PLAN_GONE);
            } else {
                assert_eq!(r.branches().len(), 1, "it codes\n{}", r.story());
                assert_eq!(r.plans(), plans, "the approved plan is the one coded");
            }
        }
    });
}

/// The cloud goes on from the work a machine sent of an approved plan
/// without asking again, in the same run and in a Retry of it. When that plan
/// is gone, the new one is asked about, and the work stays.
#[test]
fn the_yes_to_a_plan_holds_for_the_work_sent_on_it() {
    use crate::passes::local_run::tick;
    let (path, half) = ("src/cart/half.ts", "export const half = 1;\n");
    deep(move || async move {
        for gone in [false, true] {
            let mut r = Replay::waits_for_a_yes().await;
            r.ready_machine().await;
            r.says_yes_in(|m| m.assignee_id = Some(ANA.into())).await;
            assert!(r.brief(1).await.is_some(), "{}", r.whole_story());
            assert_eq!(r.row()["plan_yes"], json!("given"));
            let (branch, _) = keeps(&r, "initial", path, half).await;
            let sets = [("local_state", text("running"))];
            r.tables().set_run(TEAM, &r.run, &sets).await.unwrap();
            if gone {
                r.plan_is_replaced().await;
            }
            let plans = r.plans();
            r.taken = r.aws.store.sent().len();
            let epoch = r.row()["lease_epoch"].as_u64().unwrap_or(0);
            let moves = common::local_runs::TickMessage {
                round: 1,
                ..r.moves_at(epoch)
            };
            tick::run(&r.state, moves).await.unwrap();
            assert_eq!(r.holds(&branch, path).as_deref(), Some(half));
            let next = r.next();
            r.step(next).await;
            assert_eq!(r.holds(&branch, path).as_deref(), Some(half));
            if gone {
                let row = r.row();
                assert_eq!(row["status"], json!("needs_input"), "{}", r.story());
                // It says why it asks a second time.
                assert_eq!(row["plan_yes"], json!("gone"), "{}", r.story());
                assert!(r.story().contains(common::foryou::PLAN_GONE));
                continue;
            }
            for again in [false, true] {
                if again {
                    r.retries("failed").await;
                }
                let row = r.row();
                assert_ne!(row["status"], json!("needs_input"), "{}", r.story());
                assert_eq!(row["plan_yes"], json!("given"), "{}", r.story());
                assert_eq!(row["questions"], Value::Null, "{}", r.story());
                assert_eq!(r.plans(), plans, "one plan all along");
            }
        }
    });
}

/// The yes of an earlier run was to its plan: a new plan is asked about,
/// and nothing is said of a plan that is gone.
#[test]
fn a_yes_in_an_earlier_run_is_not_for_the_new_plan() {
    use common::foryou::{PLAN_APPROVE, PLAN_GONE, PLAN_QUESTION};
    deep(|| async {
        let mut r = Replay::waits_for_a_yes().await;
        let yes = json!([{"question_id": "plan", "author": "Ana Moreau",
            "question": PLAN_QUESTION, "answer": PLAN_APPROVE}]);
        let ended = [
            ("status", text("closed")),
            (common::run_questions::FIELD_ANSWERS, text(&yes.to_string())),
        ];
        r.tables().set_run(TEAM, &r.run, &ended).await.unwrap();
        r.run = ulid::Ulid::new().to_string();
        r.step(r.ticket(None)).await;
        let asked = r.asks_for_a_yes();
        assert_ne!(asked["why"], PLAN_GONE, "{asked}");
        assert!(!r.story().contains(PLAN_GONE), "{}", r.story());
        assert_eq!(r.row()["plan_yes"], json!("waits"), "the yes was read");
        // Retry and a Retry after Close take that plan up. It still has no
        // yes of its own, whatever was said to the first one.
        let plans = r.plans();
        for status in ["retried", "closed"] {
            r.retries(status).await;
            r.asks_for_a_yes();
            assert_eq!(r.plans(), plans, "the plan is taken up");
        }
        r.says_yes().await;
        assert_ne!(r.row()["status"], json!("needs_input"), "{}", r.story());
        assert_eq!(r.branches().len(), 1, "it codes now\n{}", r.story());
        assert_eq!(r.plans(), plans, "the approved plan is the one coded");
    });
}

/// A Retry of a run whose plan waits for its first yes asks for it, and a
/// Retry of one whose own plan has its yes codes without asking.
#[test]
fn a_retry_keeps_what_was_said_to_its_plan() {
    deep(|| async {
        let mut r = Replay::waits_for_a_yes().await;
        // Its give no longer says that the plan comes first.
        let settings = r.state.config.settings_table_name.clone();
        let given = common::foryou::Given {
            ticket: "SHOP-42".into(),
            owner: ANA.into(),
            ..Default::default()
        };
        let put = common::foryou::put_given(&r.state.dynamo, &settings, TEAM, &given);
        put.await.unwrap();
        let plans = r.plans();
        r.retries("retried").await;
        r.asks_for_a_yes();
        // The yes came, and the run it started ended before it had the plan.
        let yes = json!([{"question_id": "plan", "author": "Ana Moreau",
            "question": common::foryou::PLAN_QUESTION,
            "answer": common::foryou::PLAN_APPROVE}]);
        let sets = [(common::run_questions::FIELD_ANSWERS, text(&yes.to_string()))];
        r.tables().set_run(TEAM, &r.run, &sets).await.unwrap();
        r.retries("retried").await;
        assert_eq!(r.row()["plan_yes"], json!("given"), "{}", r.story());
        assert_eq!(r.branches().len(), 1, "it codes\n{}", r.story());
        // And again, with nothing said on the run it takes the plan from.
        r.retries("failed").await;
        assert_eq!(r.row()["plan_yes"], json!("given"), "{}", r.story());
        assert_eq!(r.row()["questions"], Value::Null, "{}", r.story());
        assert_eq!(r.plans(), plans, "one plan all along");
    });
}

/// A comment the model couldn't read is read again later. When that keeps
/// failing its person is told, each time: it may ask for a change.
#[test]
fn a_comment_nobody_could_read_is_read_again_before_it_is_answered() {
    deep(|| async {
        let r = Replay::new().await;
        let wrote = jira_app(&r).await;
        let r = r.plan_waits().await;
        let before = wrote.lock().unwrap().len();
        let sent = r.aws.store.sent().len();
        let says = |model_retries: u32| {
            let comment = common::messages::JiraCommentMessage {
                team_id: TEAM.into(),
                installation_id: 7,
                ticket_id: "SHOP-42".into(),
                run_id: r.run.clone(),
                run_status: "needs_input".into(),
                author: "Ana Moreau".into(),
                comment: format!("Show it above the price {UNREAD}"),
                action: Some(Box::new(WorkerMessage::Ticket(r.ticket(None)))),
                resumes: Some(false),
                model_retries,
                ..Default::default()
            };
            let read = crate::passes::jira_comment::run(&r.state, comment);
            async move { Box::pin(read).await.unwrap() }
        };
        says(0).await;
        assert_eq!(wrote.lock().unwrap().len(), before, "answered too early");
        let again = r.aws.store.sent().split_off(sent);
        assert_eq!(again.len(), 1, "{again:?}");
        let m: WorkerMessage = serde_json::from_str(&again[0]).unwrap();
        let WorkerMessage::JiraComment(m) = m else {
            panic!("not the comment: {}", again[0])
        };
        assert_eq!(m.model_retries, 1);
        assert!(m.comment.contains("above the price"));
        let spent = common::model_retry::REQUEUE_DELAYS_SECS.len() as u32;
        for n in 1..=2 {
            says(spent).await;
            assert_eq!(wrote.lock().unwrap().len(), before + n);
        }
        assert_eq!(r.aws.store.sent().len(), sent + 1, "read again for ever");
    });
}

/// A comment sent again is read minutes later, when its run may have gone on:
/// it is for the ticket's newest run then, as a comment written now is.
#[test]
fn a_comment_read_again_is_for_the_run_that_goes_on() {
    use common::ticket_comments::{self as tc, Store};
    const NEXT: &str = "01ZZNEXTRUN000000000000000";
    // What the run that took up the plan is when the comment is read again;
    // empty when it hasn't started.
    for now in ["running", "completed", "needs_input", ""] {
        deep(move || async move {
            let r = Replay::new().await;
            let wrote = jira_app(&r).await;
            let r = r.plan_waits().await;
            let asked = r.row()["questions"].clone();
            let retried = [("status", text("retried"))];
            r.tables().set_run(TEAM, &r.run, &retried).await.unwrap();
            if !now.is_empty() {
                let mut next = vec![
                    ("team_id", json!(TEAM)),
                    ("run_id", json!(NEXT)),
                    ("ticket_id", json!("SHOP-42")),
                    ("repo", json!("fernway/shop")),
                    ("status", json!(now)),
                    ("updated_at", json!(chrono::Utc::now().to_rfc3339())),
                ];
                if now == "completed" {
                    next.push(("pr_number", json!(9)));
                }
                if now == "needs_input" {
                    next.push(("questions", asked));
                }
                r.aws.store.put_new("runs", &next);
            }
            let (sent, told) = (r.aws.store.sent().len(), wrote.lock().unwrap().len());
            let mark = if now == "needs_input" { UNREAD } else { CHANGE };
            let comment = common::messages::JiraCommentMessage {
                team_id: TEAM.into(),
                installation_id: 7,
                ticket_id: "SHOP-42".into(),
                run_id: r.run.clone(),
                run_status: "needs_input".into(),
                author: "Ana Moreau".into(),
                comment: format!("Show it above the price {mark}"),
                comment_id: "20001".into(),
                action: Some(Box::new(WorkerMessage::Ticket(r.ticket(None)))),
                resumes: Some(false),
                model_retries: common::model_retry::REQUEUE_DELAYS_SECS.len() as u32,
                ..Default::default()
            };
            let read = crate::passes::jira_comment::run(&r.state, comment);
            Box::pin(read).await.unwrap();
            let sent = r.aws.store.sent().split_off(sent);
            let told = wrote.lock().unwrap().split_off(told);
            let store = tc::Dynamo {
                client: &r.state.dynamo,
                table: &r.state.config.settings_table_name,
            };
            let kept = store.of_ticket(TEAM, "SHOP-42").await.unwrap();
            match now {
                "completed" => {
                    let m = serde_json::from_str(&sent[0]).unwrap();
                    let WorkerMessage::Feedback(round) = m else {
                        panic!("not a round: {sent:?}")
                    };
                    assert_eq!((round.run_id.as_str(), round.pr_number), (NEXT, 9));
                    assert!(round.review_body.contains("above the price"));
                }
                "needs_input" => {
                    let page = common::start_work::run_url(NEXT);
                    assert_eq!(told.len(), 1, "{told:?}");
                    assert!(told[0].to_string().contains(&page), "{told:?}");
                    assert!(sent.is_empty(), "{sent:?}");
                }
                _ => {
                    assert!(sent.is_empty(), "a second run: {sent:?}");
                    assert!(told.is_empty(), "told to approve: {told:?}");
                    assert_eq!(kept.len(), 1, "{kept:?}");
                    assert!(kept[0].is_open(), "{kept:?}");
                    assert_eq!(kept[0].comment_id, "20001");
                    let its = if now.is_empty() { "" } else { NEXT };
                    assert_eq!(kept[0].run_id, its);
                }
            }
        });
    }
}

/// What a comment is for can't be read, or it can't be kept: the queue
/// delivers it again, and nothing is said or started meanwhile.
#[test]
fn a_comment_that_cannot_be_handled_comes_again() {
    use crate::passes::comes_back;
    #[derive(Clone, Copy, Debug, PartialEq)]
    enum Fails {
        TheRunsOfTheTicket,
        KeepingIt,
    }
    for fails in [Fails::TheRunsOfTheTicket, Fails::KeepingIt] {
        deep(move || async move {
            let r = Replay::new().await;
            let wrote = jira_app(&r).await;
            let r = r.plan_waits().await;
            if fails == Fails::KeepingIt {
                let retried = [("status", text("retried"))];
                r.tables().set_run(TEAM, &r.run, &retried).await.unwrap();
            }
            let store = r.aws.store.clone();
            match fails {
                Fails::TheRunsOfTheTicket => store.fail_index("runs", "ticket-index"),
                Fails::KeepingIt => store.fail_items("settings"),
            }
            let (sent, told) = (store.sent().len(), wrote.lock().unwrap().len());
            let comes = || async {
                let comment = common::messages::JiraCommentMessage {
                    team_id: TEAM.into(),
                    installation_id: 7,
                    ticket_id: "SHOP-42".into(),
                    run_id: r.run.clone(),
                    run_status: "needs_input".into(),
                    author: "Ana Moreau".into(),
                    comment: format!("Show it above the price {CHANGE}"),
                    comment_id: "20001".into(),
                    action: Some(Box::new(WorkerMessage::Ticket(r.ticket(None)))),
                    resumes: Some(false),
                    model_retries: 1,
                    ..Default::default()
                };
                let read = crate::passes::jira_comment::run(&r.state, comment);
                let (done, again) = comes_back::watched(Box::pin(read)).await;
                assert_eq!(done.is_err(), again, "{fails:?}");
                again
            };
            assert!(comes().await, "{fails:?}: it was dropped");
            assert_eq!(store.sent().len(), sent, "{fails:?}");
            assert_eq!(wrote.lock().unwrap().len(), told, "{fails:?}");
            store.works_again();
            assert!(!comes().await, "{fails:?}: it comes for ever");
        });
    }
}

/// What the run asked can't be read when a comment first comes: it is sent
/// again, to be read for the run as it is then. Once its tries are used up
/// the queue keeps it.
#[test]
fn a_comment_is_sent_again_when_its_run_cannot_be_read() {
    use crate::passes::comes_back;
    deep(|| async {
        let r = Replay::waits_for_a_yes().await;
        let store = r.aws.store.clone();
        let spent = common::model_retry::REQUEUE_DELAYS_SECS.len() as u32;
        for tries in [0, spent] {
            store.fail_field_reads("runs", TEAM, "questions");
            let before = store.sent().len();
            let comment = common::messages::JiraCommentMessage {
                team_id: TEAM.into(),
                installation_id: 7,
                ticket_id: "SHOP-42".into(),
                run_id: r.run.clone(),
                run_status: "needs_input".into(),
                author: "Ana Moreau".into(),
                comment: format!("Show it above the price {CHANGE}"),
                comment_id: "20002".into(),
                action: Some(Box::new(WorkerMessage::Ticket(r.ticket(None)))),
                resumes: Some(false),
                model_retries: tries,
                ..Default::default()
            };
            let read = crate::passes::jira_comment::run(&r.state, comment);
            let (_, again) = comes_back::watched(Box::pin(read)).await;
            store.works_again();
            let sent = store.sent().split_off(before);
            assert_eq!(again, tries == spent, "{tries}: {sent:?}");
            if tries == 0 {
                let m: Value = serde_json::from_str(&sent[0]).unwrap();
                assert_eq!(m["model_retries"], json!(1), "{m}");
            } else {
                assert!(sent.is_empty(), "{sent:?}");
            }
        }
    });
}

/// Changes a person asks to the plan of a voyage's item: the new plan is made
/// with their words.
#[test]
fn changes_asked_to_a_voyages_plan_reach_the_planner() {
    use crate::passes::voyage_run::Ports;
    use common::voyage_run::replan::Effect;
    deep(|| async {
        let mut r = Replay::waits_for_a_yes().await;
        let live = crate::passes::voyage_run_live::Live::new(&r.state);
        let v = json!({
            "id": "v1", "title": "Gift notes", "state": "running",
            "owner": ANA, "owner_name": "Ana Moreau", "settings": {},
            "created_at": "2026-12-07T14:02:11Z",
            "milestones": [{"id": "m1", "n": 1, "title": "Show the note",
                "end_check": {"kind": "requests_staging"}}],
            "items": [{"id": "a", "n": "1.1", "key": "SHOP-42", "milestone_id": "m1",
                "title": "Show the gift note", "repo": "fernway/shop", "order": 1,
                "state": "ready", "run_id": r.run}],
        });
        let v: common::voyage::Voyage = serde_json::from_value(v).unwrap();
        let before = r.aws.store.sent().len();
        let asks = Effect::NewApproach {
            item_id: "a".into(),
            note: "Show it above the price".into(),
            by: ANA.into(),
            by_name: "Ana Moreau".into(),
        };
        live.effect(TEAM, &v, &asks).await.unwrap();
        drop(live);
        let sent = r.aws.store.sent().split_off(before);
        let Ok(WorkerMessage::Ticket(mut again)) = serde_json::from_str(&sent[0]) else {
            panic!("not the ticket: {sent:?}")
        };
        assert_eq!(again.resume_from, None);
        // What this replay's tickets name, as the run's record may not.
        let named = r.ticket(None);
        (again.repo_owner, again.repo_name) = (named.repo_owner, named.repo_name);
        let retried = [("status", text("retried"))];
        r.tables().set_run(TEAM, &r.run, &retried).await.unwrap();
        r.run = again.new_run_id.clone().unwrap();
        let plans = r.plans();
        r.step(again).await;
        assert!(r.plans() > plans, "it planned nothing\n{}", r.story());
        let asked = r.planner_asked();
        assert!(asked.contains("Show it above the price"), "{asked}");
        assert!(
            asked.contains("What was asked for the next plan"),
            "{asked}"
        );
        r.asks_for_a_yes();
    });
}

/// What Ana wrote to a run, as the run that goes on gets it.
fn wrote(text: &str) -> common::steer::Message {
    use common::steer::{Message, Route, Source};
    Message::new(ANA, "Ana Moreau", Source::Page, text, Route::Carried)
}

impl Replay {
    /// The cloud's coder writes `text` into the cart's summary and commits it
    /// as `message`.
    fn codes(&self, text: &str, message: &str) {
        *self.coder.lock().unwrap() = vec![("src/cart/summary.ts", text.into(), message.into())];
    }

    /// It writes the plan's test too, so that nothing of the plan is left.
    fn codes_the_plan(&self, text: &str, message: &str) {
        self.codes(text, message);
        let test = "it('shows a note', () => {});\n".to_string();
        let test = (
            "src/cart/summary.test.ts",
            test,
            "Cover the note".to_string(),
        );
        self.coder.lock().unwrap().push(test);
    }

    /// What the cloud's coder was asked in this run, its later calls last.
    fn coder_asked(&self, from: usize) -> Vec<String> {
        let calls = self.calls.lock().unwrap();
        let coder = |c: &&Call| c.step == "other" && c.asked.contains("Implement");
        let asked = calls.iter().skip(from).filter(coder);
        asked.map(|c| c.asked.clone()).collect()
    }

    fn called(&self) -> usize {
        self.calls.lock().unwrap().len()
    }

    /// The messages on this run's record.
    fn messages(&self) -> Vec<common::steer::Message> {
        let kept = self.row()["steer"].as_str().unwrap_or("[]").to_string();
        serde_json::from_str(&kept).unwrap()
    }

    /// The machine took round 1, as the gateway's claim notes it.
    async fn machine_reads_the_brief(&self) {
        let runs = self.state.config.runs_table_name.as_str();
        let db = (&self.state.dynamo, runs);
        let run = (TEAM, self.run.as_str());
        let given = common::steer::mark_given(db, run, "local:mbp").await;
        assert!(given.unwrap(), "{}", self.story());
    }
}

const FOLLOW: &str = "Written after the plan was made: follow it";

/// A message to a run that failed while it coded: the plan is kept, and the
/// coder reads the message before it. A Retry after that gives it once more
/// and says so, and two messages keep their order.
#[test]
fn a_message_reaches_the_coder_of_a_finished_plan() {
    deep(|| async {
        let mut r = Replay::new().await;
        r.step(r.ticket(None)).await;
        let (plans, from) = (r.plans(), r.called());
        assert!(plans > 0, "{}", r.story());
        r.retries_in("failed", |m| {
            m.words = vec![wrote("Use the Note component"), wrote("Keep the old label")];
        })
        .await;
        assert_eq!(r.plans(), plans, "it planned again\n{}", r.story());
        let asked = r.coder_asked(from);
        let first = asked.first().expect("the coder was asked");
        let at = |t: &str| {
            first
                .find(t)
                .unwrap_or_else(|| panic!("no {t:?} in {first}"))
        };
        assert!(at(FOLLOW) < at("Use the Note component"));
        assert!(at("Use the Note component") < at("Keep the old label"));
        assert!(at("Keep the old label") < at("## Tasks"), "{first}");
        assert!(
            !first.contains("An earlier round was given it too"),
            "{first}"
        );
        let kept = r.messages();
        assert_eq!(kept.len(), 2, "{kept:?}");
        assert!(kept
            .iter()
            .all(|m| m.picked_by == "cloud" && m.done_at.is_empty()));

        let from = r.called();
        r.retries("failed").await;
        let asked = r.coder_asked(from);
        let first = asked.first().expect("the coder was asked");
        assert!(first.contains("Use the Note component"), "{first}");
        assert!(
            first.contains("An earlier round was given it too"),
            "{first}"
        );
    });
}

/// What people answered on the ticket stays with the coder beside a message,
/// each in its own place, and the pull request's writer reads the message.
#[test]
fn a_message_stands_beside_the_answers_and_in_the_writers_words() {
    deep(|| async {
        let mut r = Replay::new().await;
        r.step(r.ticket(None)).await;
        r.codes_the_plan(NOTED, "Show the note");
        let from = r.called();
        r.retries_in("failed", |m| {
            m.words = vec![wrote("Show it in italics")];
            m.answers = vec![common::run_questions::Answer {
                question_id: "q1".into(),
                question: "Which label does the note get?".into(),
                answer: "Gift message".into(),
                author: "Bo Lindqvist".into(),
                ..Default::default()
            }];
        })
        .await;
        let asked = r.coder_asked(from);
        let first = asked.first().expect("the coder was asked");
        assert!(first.contains("Which label does the note get?"), "{first}");
        assert!(first.contains("Gift message"), "{first}");
        assert_eq!(first.matches("Show it in italics").count(), 1, "{first}");
        let writes = |c: &&Call| c.asked.contains("Write a concise pull request description");
        let writer = r.calls.lock().unwrap()[from..].iter().find(writes).cloned();
        let told = writer.unwrap_or_else(|| panic!("no writer: {}", r.whole_story()));
        let told = told.asked;
        assert!(told.contains("Show it in italics"), "{told}");
        assert!(told.contains("does differently from the plan"), "{told}");
    });
}

/// A message that was kept while a person had the run: the coder of the run
/// that goes on gets it, once.
#[test]
fn a_message_that_started_nothing_reaches_the_next_coder() {
    use common::steer::{Message, Route, Source};
    deep(|| async {
        let mut r = Replay::new().await;
        r.step(r.ticket(None)).await;
        let said = "Show it in italics";
        let m = Message::new(ANA, "Ana Moreau", Source::Page, said, Route::Retry);
        let runs = r.state.config.runs_table_name.as_str();
        let kept = common::steer::append(&r.state.dynamo, runs, TEAM, &r.run, &m);
        kept.await.unwrap();
        let from = r.called();
        r.retries("failed").await;
        let asked = r.coder_asked(from);
        let first = asked.first().expect("the coder was asked");
        assert_eq!(first.matches(said).count(), 1, "{first}");
        assert!(!first.contains("An earlier round was given it too"));
        let all = r.messages();
        assert!(all.len() == 1 && all[0].is_carried(), "{all:?}");
    });
}

/// The run's message as it is before a coder's work with it was taken.
async fn nobody_coded_it(r: &Replay) {
    let mut word = r.messages().remove(0);
    word.coded = false;
    word.done_at.clear();
    let left = serde_json::to_string(&[word]).unwrap();
    let set = [("steer", text(&left))];
    r.tables().set_run(TEAM, &r.run, &set).await.unwrap();
}

/// One of the plan's two repositories has its pull request and the limit
/// stopped the step of the other: the message isn't followed yet, and the
/// coder of what is left gets it as something to do.
#[test]
fn a_message_stays_open_while_a_repository_is_owed() {
    use crate::passes::words;
    use common::plan_repos::{Part, PlanRepos};
    deep(|| async {
        let mut r = Replay::new().await;
        r.step(r.ticket(None)).await;
        r.retries_in("failed", |m| m.words = vec![wrote("Show it in italics")])
            .await;
        let part = |repo: &str, pr: u64| Part {
            repo: repo.into(),
            pr,
            ..Default::default()
        };
        let mut plan = PlanRepos {
            plan_repo: "fernway/shop".into(),
            parts: vec![part("fernway/shop", 1), part("fernway/mail", 0)],
        };
        // As a plan across repositories leaves it: each has a coder of its own,
        // and none of them says it for the others.
        nobody_coded_it(&r).await;
        words::followed_in_all(&r.state, (TEAM, &r.run), &plan, 1, &[]).await;
        let word = r.messages().remove(0);
        assert!(word.unread() && word.done_at.is_empty(), "{word:?}");

        let from = r.called();
        r.retries("failed").await;
        let asked = r.coder_asked(from);
        let first = asked.first().expect("the coder was asked");
        assert!(first.contains("Do what it asks"), "{first}");
        assert!(!first.contains("The pull request has it already"));

        // Each has its pull request, and only one coder had the message yet.
        plan.parts[1].pr = 2;
        nobody_coded_it(&r).await;
        for (repo, open) in [("fernway/shop", true), ("fernway/mail", false)] {
            words::had_in(&r.state, TEAM, &r.run, repo).await;
            words::followed_in_all(&r.state, (TEAM, &r.run), &plan, 1, &[]).await;
            let word = r.messages().remove(0);
            assert_eq!(word.unread() && word.done_at.is_empty(), open, "{word:?}");
        }
        let word = r.messages().remove(0);
        assert!(!word.unread() && !word.done_at.is_empty(), "{word:?}");
    });
}

/// A Retry may still build a repository without a pull request, and its coder
/// has yet to follow the message: it stays open, and the page names that
/// repository with its reason, once.
#[test]
fn a_message_stays_open_for_a_repository_without_a_pull_request() {
    use crate::passes::words;
    use common::plan_repos::{Part, PlanRepos, LEFT_OUT};
    deep(|| async {
        let mut r = Replay::new().await;
        r.step(r.ticket(None)).await;
        r.retries_in("failed", |m| m.words = vec![wrote("Show it in italics")])
            .await;
        let left_out = Part {
            held: LEFT_OUT.into(),
            ..Default::default()
        };
        let not_allowed = Part {
            no_access: "Allow CoderHelm's coder to open a pull request in fernway/mail in the \
                        team's agent permissions"
                .into(),
            grantor: "team_admin".into(),
            ..Default::default()
        };
        for (other, why) in [
            (left_out, "nothing of the plan could be built there"),
            (
                not_allowed,
                "CoderHelm can't open a pull request there yet. Allow CoderHelm's coder to open",
            ),
        ] {
            let plan = PlanRepos {
                plan_repo: "fernway/shop".into(),
                parts: vec![
                    Part {
                        repo: "fernway/shop".into(),
                        pr: 1,
                        ..Default::default()
                    },
                    Part {
                        repo: "fernway/mail".into(),
                        ..other
                    },
                ],
            };
            nobody_coded_it(&r).await;
            words::had_in(&r.state, TEAM, &r.run, "fernway/shop").await;
            // The step runs again, with another note in between.
            for note in ["The step starts again", "And again"] {
                words::followed_in_all(&r.state, (TEAM, &r.run), &plan, 1, &[]).await;
                crate::passes::add_progress_note(&r.state, TEAM, &r.run, note).await;
            }
            let word = r.messages().remove(0);
            assert!(word.unread() && word.done_at.is_empty(), "{word:?}");
            let page = r.row()["progress_notes"].to_string();
            let line = format!("didn't reach a coder in fernway/mail: {why}");
            assert_eq!(page.matches(&line).count(), 1, "{page}");
        }
    });
}

/// A run from before CoderHelm noted which repository's coder had a message:
/// the page doesn't say for sure that it reached nobody there.
#[test]
fn an_earlier_coder_nobody_noted_may_have_had_it() {
    use crate::passes::words;
    use common::plan_repos::{Part, PlanRepos};
    deep(|| async {
        let mut r = Replay::new().await;
        r.step(r.ticket(None)).await;
        r.retries_in("failed", |m| {
            m.words = vec![common::steer::Message {
                given_before: true,
                ..wrote("Show it in italics")
            }]
        })
        .await;
        nobody_coded_it(&r).await;
        words::had_in(&r.state, TEAM, &r.run, "fernway/mail").await;
        let part = |repo: &str| Part {
            repo: repo.into(),
            pr: 1,
            ..Default::default()
        };
        let plan = PlanRepos {
            plan_repo: "fernway/shop".into(),
            parts: vec![part("fernway/shop"), part("fernway/mail")],
        };
        let merged = [("fernway/shop".to_string(), 1)];
        words::followed_in_all(&r.state, (TEAM, &r.run), &plan, 1, &merged).await;
        assert!(r.messages()[0].unread(), "{:?}", r.messages());
        let page = r.row().to_string();
        let says = "may not have reached a coder in fernway/shop: its pull request #1 is merged";
        assert!(page.contains(says), "{page}");
        assert!(!page.contains("didn't reach a coder"), "{page}");
    });
}

/// Finished code is taken up again when nobody coded it with the message.
#[test]
fn a_message_after_the_code_was_done_is_coded_too() {
    deep(|| async {
        let mut r = Replay::new().await;
        r.step(r.ticket(None)).await;
        let branch = r.branches().first().cloned().expect("a branch");
        r.git.lock().unwrap().coderhelm_writes(
            &branch,
            ("src/cart/summary.ts", NOTED),
            "Show the gift note",
        );
        let usage = crate::models::TokenUsage::default();
        let done =
            crate::passes::save_checkpoint(&r.state, TEAM, &r.run, "implement", &branch, 0, &usage);
        done.await;
        let (plans, from) = (r.plans(), r.called());
        r.retries_in("failed", |m| m.words = vec![wrote("Show it in italics")])
            .await;
        let asked = r.coder_asked(from).join("\n");
        assert!(asked.contains("Show it in italics"), "{}", r.story());
        assert_eq!(r.plans(), plans, "{}", r.story());
        let kept = r.git.lock().unwrap().read(&branch, "src/cart/summary.ts");
        assert_eq!(kept.as_deref(), Some(NOTED), "the code is gone");
    });
}

/// A message that only says how to build an approved plan goes to its coder:
/// nobody is asked again.
#[test]
fn a_message_on_how_keeps_the_approved_plan() {
    deep(|| async {
        let mut r = Replay::waits_for_a_yes().await;
        r.says_yes().await;
        let (plans, from) = (r.plans(), r.called());
        let text = format!("Use the Note component {HOW}");
        r.retries_in("failed", |m| m.words = vec![wrote(&text)])
            .await;
        assert_eq!(r.row()["plan_yes"], json!("given"), "{}", r.story());
        assert_eq!(r.plans(), plans, "{}", r.story());
        let asked = r.coder_asked(from).join("\n");
        assert!(asked.contains("Use the Note component"), "{}", r.story());
    });
}

/// A message that changes what an approved plan builds: a new plan is made
/// on top of the code there is, says why, and waits for its own yes. Then the
/// code goes on from what was there.
#[test]
fn a_message_that_changes_an_approved_plan_asks_again() {
    deep(|| async {
        let mut r = Replay::waits_for_a_yes().await;
        r.says_yes().await;
        let branch = r.branches().first().cloned().expect("a branch");
        r.git.lock().unwrap().coderhelm_writes(
            &branch,
            ("src/cart/summary.ts", NOTED),
            "Show the gift note",
        );
        let usage = crate::models::TokenUsage::default();
        let (at_code, started) = (at(&r, &branch), "implement_started");
        crate::passes::save_checkpoint(&r.state, TEAM, &r.run, started, &branch, 0, &usage).await;
        let (plans, from) = (r.plans(), r.called());
        r.retries_in("failed", |m| {
            m.words = vec![wrote("Show it above the price")]
        })
        .await;
        assert_eq!(r.row()["status"], json!("needs_input"), "{}", r.story());
        let asked: Value = serde_json::from_str(r.row()["questions"].as_str().unwrap()).unwrap();
        let why = &asked["questions"][0]["why"];
        assert_eq!(why, common::foryou::PLAN_CHANGED, "{asked}");
        assert!(r.plans() > plans, "{}", r.story());
        let read = r.planner_asked();
        assert!(read.contains("Show it above the price"), "{read}");
        assert!(read.contains(ON_BRANCH), "{read}");
        assert!(read.contains("src/cart/summary.ts"), "{read}");
        assert!(r.coder_asked(from).is_empty(), "coded before the yes");
        assert_eq!(at(&r, &branch), at_code, "the code moved before the yes");

        // Retry keeps the new plan and still asks for its yes.
        let plans = r.plans();
        r.retries("retried").await;
        assert_eq!(r.row()["status"], json!("needs_input"), "{}", r.story());
        assert_eq!(r.plans(), plans, "{}", r.story());
        // Ready to take the work: but it would start from the base.
        r.ready_machine().await;
        let from = r.called();
        r.says_yes_in(|m| m.assignee_id = Some(ANA.into())).await;
        assert_eq!(r.plans(), plans, "{}", r.story());
        assert!(r.brief(1).await.is_none(), "{}", r.whole_story());
        assert!(!r.coder_asked(from).is_empty(), "{}", r.story());
        still_on(&r, &branch, &at_code);
    });
}

/// The first step ended before it settled the message: the next one does.
#[test]
fn a_message_a_step_ended_before_is_settled_by_the_next() {
    deep(|| async {
        let mut r = Replay::waits_for_a_yes().await;
        r.says_yes().await;
        let (from, store) = (r.called(), r.aws.store.clone());
        let text = format!("Use the Note component {HOW}");
        r.retries_in("failed", |m| {
            m.words = vec![wrote(&text)];
            let run = m.new_run_id.clone().unwrap();
            store.put(
                "runs",
                &[
                    ("team_id", json!(TEAM)),
                    ("run_id", json!(run)),
                    ("ticket_id", json!("SHOP-42")),
                    ("status", json!("running")),
                    ("plan_yes", json!("given")),
                ],
            );
            m.continuation_run_id = Some(run);
            m.model_retries = 1;
        })
        .await;
        let asked = r.coder_asked(from).join("\n");
        assert!(asked.contains("Use the Note component"), "{}", r.story());
        assert_eq!(r.row()["plan_yes"], json!("given"), "{}", r.story());
    });
}

/// On a person's machine: the message is in the round's brief, its plan says
/// that it counts, the pull request says it was followed, and no later run
/// gets it again.
#[test]
fn a_message_reaches_a_machines_coder_and_the_pull_request() {
    deep(|| async {
        let mut r = Replay::new().await;
        r.reach_the_code_with("Show it in italics").await;
        let brief = r.brief(1).await.unwrap_or_else(|| panic!("{}", r.story()));
        let word = brief
            .answers
            .iter()
            .find(|a| a.answer == "Show it in italics");
        let word = word.unwrap_or_else(|| panic!("{:?}", brief.answers));
        assert!(word.question.contains("it counts and the plan doesn't"));
        let told = &brief.plan_summary;
        assert!(told.contains("Do what it says"), "{told}");
        assert!(told.contains("- Ana Moreau: Show it in italics"), "{told}");
        assert!(!r.messages()[0].waiting(), "a lease would give it again");

        r.machine_reads_the_brief().await;
        assert!(r.messages()[0].unread(), "taking the round is no work yet");
        // The machine's text quotes it all the same.
        let quoted = "Ana Moreau asked for \"Show it in italics\".";
        let mut found = all_passed();
        found.description = format!("{}\n\n{quoted}", found.description);
        let landing = r.machine_uploads(1, NOTED, Some(found), None).await;
        let t = r.tables();
        let work: Option<Accepted> = t.blob(&landing.upload_key).await.unwrap();
        let mut work = work.unwrap();
        work.commits[0].message = format!("Show the note\n\n{quoted}");
        t.put_blob(&landing.upload_key, &work).await.unwrap();
        crate::passes::local_run::land::run(&r.state, landing)
            .await
            .unwrap();
        assert!(!r.messages()[0].unread(), "{}", r.story());
        r.go_on().await;
        let on_github = {
            let git = r.git.lock().unwrap();
            let body = &git.pull.as_ref().expect("a pull request").body;
            assert!(body.contains("gift note under its name"), "{body}");
            [body.clone(), git.message(&git.head())]
        };
        for text in on_github {
            assert!(!text.contains("italics"), "{text}");
            assert!(!text.contains("Ana Moreau asked"), "{text}");
        }
        let m = r.messages().remove(0);
        assert!(!m.done_at.is_empty(), "{}", r.story());
        assert_eq!(m.reply, "Pull request #1 was written with it.");
        let left = common::steer::left_over_of(
            &r.state.dynamo,
            &r.state.config.runs_table_name,
            (TEAM, &r.run),
            false,
        );
        assert_eq!(left.await.unwrap(), Vec::new());
    });
}

impl Replay {
    /// A run stopped while a machine had its code: Ana wrote `words` to it,
    /// and the next run waits for her machine with the same plan.
    async fn reach_the_code_with(&mut self, words: &str) {
        self.reach_the_code().await;
        let earlier = std::mem::replace(&mut self.run, ulid::Ulid::new().to_string());
        let failed = [("status", text("failed")), ("local_state", text(""))];
        let t = self.tables();
        t.set_run(TEAM, &earlier, &failed).await.unwrap();
        self.taken = self.aws.store.sent().len();
        let mut again = self.ticket(Some(ANA));
        again.resume_from = Some(earlier);
        again.words = vec![wrote(words)];
        self.step(again).await;
        assert!(self.brief(1).await.is_some(), "{}", self.story());
    }
}

/// The machine had the message, and its person gave the run back: the cloud's
/// coder gets it too, told that an earlier round did.
#[test]
fn a_message_goes_along_when_a_run_is_given_back() {
    use crate::passes::local_run::tick;
    deep(|| async {
        let mut r = Replay::new().await;
        r.reach_the_code_with("Show it in italics").await;
        r.machine_reads_the_brief().await;
        let branch = r.gives_the_code_back(NOTED).await;
        tick::run(&r.state, r.given()).await.unwrap();
        let (next, from) = (r.next(), r.called());
        r.step(next).await;
        let asked = r.coder_asked(from).join("\n");
        assert!(asked.contains("Show it in italics"), "{}", r.whole_story());
        assert!(
            asked.contains("An earlier round was given it too"),
            "{asked}"
        );
        let kept = r.git.lock().unwrap().read(&branch, "src/cart/summary.ts");
        assert_eq!(kept.as_deref(), Some(NOTED), "{}", r.whole_story());
    });
}

/// A message to a run whose pull request is open: the fix round gets it, and
/// keeps what the pull request has already of an earlier one.
#[test]
fn a_message_on_an_open_pull_request_reaches_its_fix_round() {
    deep(|| async {
        let mut r = Replay::new().await;
        r.reach_the_code_with("Show it in italics").await;
        r.machine_reads_the_brief().await;
        r.machine_sends(1, NOTED, Some(all_passed())).await;
        r.go_on().await;
        assert!(!r.messages()[0].done_at.is_empty(), "{}", r.story());
        let t = r.tables();
        t.delete_work(TEAM, ANA, &r.run).await.unwrap();
        let sets = [
            ("status", text("awaiting_ci")),
            ("local_state", text("pushed")),
        ];
        t.set_run(TEAM, &r.run, &sets).await.unwrap();
        // As the run page's message sends it.
        let mut round = comment_on(&r, 0);
        round.review_body = "Ana Moreau wrote on the run page:\nUse the Note component".into();
        round.trigger_author = String::new();
        crate::passes::feedback::run(&r.state, round).await.unwrap();
        let brief = r.brief(2).await;
        let brief = brief.unwrap_or_else(|| panic!("{}", r.whole_story()));
        let given = serde_json::to_string(&brief.fix).unwrap();
        assert!(
            given.contains("Use the Note component"),
            "{}",
            r.whole_story()
        );
        let plan = &brief.plan_summary;
        assert!(plan.contains("Keep what the pull request has"), "{plan}");
        assert!(plan.contains("Show it in italics"), "{plan}");
        assert!(!plan.contains("Do what it says"), "{plan}");
    });
}

impl Replay {
    fn rounds(&self) -> Vec<common::local_runs::api::machines::RoundView> {
        serde_json::from_str(self.row()["local_rounds"].as_str().unwrap_or("[]")).unwrap()
    }

    /// As the gateway's claim writes it.
    async fn a_machine_began(&self, round: u32, kind: RoundKind) {
        let t = self.tables();
        let rec = t.run_local(TEAM, &self.run).await.unwrap().unwrap();
        let began = common::local_runs::rounds::began(&rec, round, kind, false, 100);
        t.set_run(TEAM, &self.run, &[began]).await.unwrap();
    }
}

/// A round that moves to the cloud is the cloud's in the run's list from
/// then on, and one that lands is done.
#[test]
fn the_runs_rounds_say_who_has_each() {
    use crate::passes::local_run::tick;
    use common::local_runs::api::machines::Executor;
    deep(|| async {
        for lands in [false, true] {
            let mut r = Replay::new().await;
            r.reach_the_code().await;
            r.a_machine_began(1, RoundKind::Initial).await;
            if lands {
                r.machine_sends(1, NOTED, Some(all_passed())).await;
            } else {
                tick::run(&r.state, r.moves()).await.unwrap();
            }
            let rounds = r.rounds();
            assert_eq!(rounds.len(), 1, "{rounds:?}\n{}", r.whole_story());
            let (kind, executor, state) = match lands {
                true => (RoundKind::Initial, Executor::Local, "done"),
                false => (RoundKind::Continue, Executor::Cloud, "working"),
            };
            assert_eq!(rounds[0].kind, kind, "{rounds:?}");
            assert_eq!(rounds[0].executor, executor, "{rounds:?}");
            assert_eq!(rounds[0].state, state, "{rounds:?}");
        }
    });
}

/// A plan that a machine finished stays the machine's, and done, when the
/// run goes on in the cloud with it.
#[test]
fn a_plan_done_on_a_machine_stays_done() {
    use crate::passes::local_run::tick;
    use common::local_runs::api::machines::Executor;
    use common::local_runs::{Tick, TickMessage};
    deep(|| async {
        let r = Replay::new().await;
        r.ready_machine().await;
        r.step(r.ticket(Some(ANA))).await;
        r.a_machine_began(PLAN_ROUND, RoundKind::Plan).await;
        let t = r.tables();
        let plan = Draft {
            text: good_plan(),
            ..Default::default()
        };
        let key = Tables::blob_key(TEAM, &r.run, PLAN_ROUND, "plan");
        t.put_blob(&key, &plan).await.unwrap();
        let rec = t.run_local(TEAM, &r.run).await.unwrap().unwrap();
        let done = common::local_runs::rounds::done(&rec, PLAN_ROUND).unwrap();
        t.set_run(TEAM, &r.run, &[done]).await.unwrap();
        let m = TickMessage {
            round: PLAN_ROUND,
            tick: Tick::ToCloud {
                reason: "plan_done".into(),
                epoch: None,
            },
            ..r.given()
        };
        assert_eq!(r.row()["executor"], json!("local"), "{}", r.whole_story());
        tick::run(&r.state, m).await.unwrap();
        // The move went through: nobody has the run until its next round.
        assert!(r.row()["executor"].is_null(), "{}", r.whole_story());
        let rounds = r.rounds();
        assert_eq!(rounds.len(), 1, "{rounds:?}");
        assert_eq!(rounds[0].executor, Executor::Local, "{rounds:?}");
        assert_eq!(rounds[0].state, "done", "{rounds:?}");
    });
}

/// A round the cloud had is written down as done after its step, and not
/// after a step that was at work when the round came to the cloud.
#[test]
fn a_round_of_the_cloud_is_done_after_its_step() {
    use crate::passes::local_run::rounds_over;
    use common::local_runs::rounds;
    deep(|| async {
        let r = Replay::new().await;
        let rec = common::local_runs::store::RunRecord::default();
        let why = RouteReason::HandedBack;
        let moved = rounds::moved(&rec, 2, RoundKind::CiFix, why, 100).unwrap();
        r.aws.store.put(
            "runs",
            &[
                ("team_id", json!(TEAM)),
                ("run_id", json!(r.run)),
                ("status", json!("awaiting_ci")),
                ("local_round", json!(2)),
                ("local_rounds", json!(moved.1.as_s().unwrap())),
            ],
        );
        for (began, state) in [(99, "working"), (100, "done")] {
            rounds_over::after_step(&r.state, TEAM, &r.run, began).await;
            assert_eq!(r.rounds()[0].state, state, "a step from {began}");
        }
    });
}

impl Replay {
    /// A run whose pull request was made with `first`, and a round on it that
    /// did `then`, which Ana wrote on the run's page.
    async fn asked_twice(first: &str, then: &str) -> Replay {
        use common::steer::{Message, Route, Source};
        let mut r = Replay::new().await;
        r.reach_the_code_with(first).await;
        r.machine_reads_the_brief().await;
        r.machine_sends(1, NOTED, Some(all_passed())).await;
        r.go_on().await;
        r.waits_for_ci().await;
        let mut m = Message::new(ANA, "Ana Moreau", Source::Page, then, Route::FixRound);
        m.picked_at.clone_from(&m.at);
        m.picked_by = "fix_round".into();
        let runs = r.state.config.runs_table_name.as_str();
        let kept = common::steer::append(&r.state.dynamo, runs, TEAM, &r.run, &m);
        kept.await.unwrap();
        let mut round = comment_on(&r, 0);
        round.review_body = format!("Ana Moreau wrote on the run page:\n{then}");
        round.trigger_author = String::new();
        round.asked = vec![m.id];
        crate::passes::feedback::run(&r.state, round).await.unwrap();
        assert!(r.messages()[1].done_at.is_empty(), "{}", r.story());
        // The first round is Ana's own commit: the second adds to it.
        let more = format!("{NOTED}export const NO_NOTE = \"\";\n");
        r.machine_sends(2, &more, Some(all_passed())).await;
        assert!(!r.messages()[1].done_at.is_empty(), "{}", r.whole_story());
        r.waits_for_ci().await;
        r
    }

    /// CI ended on the pull request's head, and GitHub said so.
    async fn ci_ended(&self, conclusion: &'static str) {
        use aws_sdk_dynamodb::types::AttributeValue;
        let head = {
            let mut g = self.git.lock().unwrap();
            g.ci = Some(conclusion);
            g.head()
        };
        let kind = match conclusion {
            "success" => "ci_passed",
            _ => "ci_failed",
        };
        let said = json!({"head_sha": head, "workflow_name": "tests",
            "conclusion": conclusion, "check_names": ["tests"]});
        let events = &self.state.config.events_table_name;
        let sk = format!("EVENT#20300101T000100.000Z#{kind}");
        common::run_events::put(&self.state.dynamo, events, TEAM, &self.run, &sk)
            .item("event_type", text(kind))
            .item("payload", text(&said.to_string()))
            .item("processed", AttributeValue::Bool(false))
            .send()
            .await
            .unwrap();
    }

    /// Nothing of its last round is left, and its pull request is checked.
    async fn waits_for_ci(&self) {
        let t = self.tables();
        t.delete_work(TEAM, ANA, &self.run).await.unwrap();
        let sets = [
            ("status", text("awaiting_ci")),
            ("local_state", text("pushed")),
        ];
        t.set_run(TEAM, &self.run, &sets).await.unwrap();
    }
}

/// The planned task the check once found not done.
fn not_built() -> crate::passes::proof::Finding {
    crate::passes::proof::Finding {
        point: "planned_work".into(),
        detail: "The gift note under the item's name is not built.".into(),
        ..Default::default()
    }
}

impl Replay {
    /// The machine's work is on its pull request, and its checks run.
    async fn on_its_pull_request() -> Replay {
        let mut r = Replay::new().await;
        r.reach_the_code().await;
        r.machine_sends(1, NOTED, Some(all_passed())).await;
        r.go_on().await;
        r.waits_for_ci().await;
        r
    }

    /// The pull request lists [`not_built`], as judged on `head`.
    async fn lists_planned_work(&self, head: &str) {
        use crate::passes::{completeness, proof};
        {
            let mut g = self.git.lock().unwrap();
            let pull = g.pull.as_mut().unwrap();
            let list = proof::unfinished_section(&[not_built()]);
            let section = completeness::Section::Unfinished;
            pull.body = completeness::with_section(&pull.body, section, list);
            pull.draft = true;
        }
        let verdict = proof::PlannedVerdict {
            head: head.into(),
            left: vec![not_built()],
            ..Default::default()
        };
        proof::save_planned(&self.state, TEAM, &self.run, &verdict).await;
        assert!(self.still_lists(), "{}", self.whole_story());
    }

    fn still_lists(&self) -> bool {
        let g = self.git.lock().unwrap();
        crate::passes::proof::holds_unfinished(&g.pull.as_ref().unwrap().body)
    }

    /// The run looks at its pull request once.
    async fn looks_again(&self) {
        self.waits_for_ci().await;
        let WorkerMessage::Resume(m) = self.resume() else {
            unreachable!()
        };
        Box::pin(crate::passes::resume::run(&self.state, m))
            .await
            .unwrap();
    }
}

/// GitHub shows no file of a branch it can't show yet.
#[test]
fn a_comparison_without_files_is_not_judged() {
    use crate::passes::proof;
    deep(|| async {
        let r = Replay::on_its_pull_request().await;
        let (github, msg) = (r.github(), r.ticket(None));
        let branch = r.git.lock().unwrap().pull.as_ref().unwrap().branch.clone();
        let provider = crate::agent::provider::ModelProvider::load_for_team(
            &r.state.dynamo,
            &r.state.config.settings_table_name,
            TEAM,
        );
        let provider = provider.await.unwrap();
        let plan = crate::passes::run_plan_files(&r.state, &msg).await;
        let plan = plan.expect("the run's plan");
        let judge = |hidden: u32| {
            r.git.lock().unwrap().shows_no_files = hidden;
            let (r, github, msg, branch) = (&r, &github, &msg, &branch);
            let (provider, plan) = (&provider, &plan);
            async move {
                let (mut evidence, mut usage) = Default::default();
                proof::judge(
                    &r.state,
                    msg,
                    github,
                    branch,
                    plan,
                    &[],
                    &mut evidence,
                    provider,
                    &mut usage,
                    &r.run,
                )
                .await
            }
        };
        let from = r.called();
        assert_eq!(judge(u32::MAX).await, None);
        assert_eq!(r.called(), from, "a model was asked about nothing");
        // Shown at the next look, it is judged.
        assert_eq!(judge(1).await, Some(vec![]));
        assert_eq!(r.called(), from + 1);
    });
}

/// A round of any kind moved the head: what the pull request lists as not
/// done is judged on it, and only once GitHub shows it.
#[test]
fn listed_planned_work_is_checked_on_the_head_a_round_pushed() {
    deep(|| async {
        let r = Replay::on_its_pull_request().await;
        let (head, branch) = {
            let g = r.git.lock().unwrap();
            (g.head(), g.pull.as_ref().unwrap().branch.clone())
        };
        r.lists_planned_work(&head).await;
        // The head it was judged on: that verdict stands.
        r.looks_again().await;
        assert!(r.still_lists(), "judged twice: {}", r.whole_story());
        let more = format!("{NOTED}export const NO_NOTE = \"\";\n");
        r.the_cloud_lands(&branch, &more).await;
        r.lists_planned_work(&head).await;
        r.git.lock().unwrap().shows_no_files = u32::MAX;
        r.looks_again().await;
        assert!(r.still_lists(), "an empty comparison took it off");
        r.git.lock().unwrap().shows_no_files = 0;
        r.looks_again().await;
        assert!(!r.still_lists(), "{}", r.whole_story());
        let now = r.git.lock().unwrap().head();
        let verdict = json!({"head": now, "repo": "fernway/shop", "left": []});
        assert_eq!(r.kept("planned_verdict"), verdict);
        assert_eq!(r.kept("planned_unjudged"), Value::Null);
    });
}

impl Replay {
    fn kept(&self, field: &str) -> Value {
        let row = self.row();
        let kept = row[field].as_str();
        kept.map_or(Value::Null, |k| serde_json::from_str(k).unwrap())
    }

    /// How often the judge of a change was asked.
    fn judged(&self) -> usize {
        let calls = self.calls.lock().unwrap();
        calls.iter().filter(|c| c.step == "proof").count()
    }

    fn branch_of_its_pull(&self) -> String {
        let g = self.git.lock().unwrap();
        g.pull.as_ref().unwrap().branch.clone()
    }

    fn description(&self) -> String {
        self.git.lock().unwrap().pull.as_ref().unwrap().body.clone()
    }

    /// The check of the change, with no fix round left; what it finds goes on
    /// the pull request.
    async fn proves(&self) -> Vec<crate::passes::proof::Finding> {
        use crate::passes::{pr, proof, run_guard};
        let (github, msg) = (self.github(), self.ticket(None));
        let branch = self.branch_of_its_pull();
        let provider = crate::agent::provider::ModelProvider::load_for_team(
            &self.state.dynamo,
            &self.state.config.settings_table_name,
            TEAM,
        );
        let provider = provider.await.unwrap();
        let plan = crate::passes::run_plan_files(&self.state, &msg).await;
        let mut plan = plan.expect("the run's plan");
        // Production needs nothing beyond this pull request, and the plan
        // says so.
        let whole = crate::passes::fix_location::EndToEndStep {
            step: "The cart summary shows the gift note".into(),
            by: "this_pr".into(),
            ..Default::default()
        };
        plan.fix.as_mut().expect("its decision").end_to_end = vec![whole];
        let ledger = run_guard::LedgerCell::new("fernway/shop", Default::default());
        ledger.update(|l| l.proof.rounds = proof::MAX_FIX_ROUNDS);
        let files = crate::passes::FileCache::default();
        let work = proof::Work {
            state: &self.state,
            msg: &msg,
            github: &github,
            plan: &plan,
            branch: &branch,
            rules: &[],
            repo_instructions: "",
            provider: &provider,
            file_cache: &files,
            run_id: &self.run,
            deadline: None,
            generated: &[],
            ledger: &ledger,
        };
        let (mut evidence, mut usage) = Default::default();
        let found = proof::prove(&work, &mut evidence, &mut usage, || true).await;
        let body = self.description();
        pr::put_open_items(&github, "fernway", "shop", 1, &body, &found).await;
        found
    }
}

/// A gap was found, a round pushed for it, and GitHub doesn't show the new
/// head yet: the gap stays listed until the new head is judged.
#[test]
fn a_known_gap_stays_listed_while_the_new_head_isnt_shown() {
    use crate::passes::proof;
    deep(|| async {
        let r = Replay::on_its_pull_request().await;
        let head = r.git.lock().unwrap().head();
        let verdict = proof::PlannedVerdict {
            head,
            repo: "fernway/shop".into(),
            left: vec![not_built()],
        };
        proof::save_planned(&r.state, TEAM, &r.run, &verdict).await;
        let more = format!("{NOTED}export const NO_NOTE = \"\";\n");
        r.the_cloud_lands(&r.branch_of_its_pull(), &more).await;
        {
            let mut g = r.git.lock().unwrap();
            g.shows_no_files = u32::MAX;
            g.pull.as_mut().unwrap().draft = true;
        }
        assert_eq!(r.proves().await, [not_built()]);
        assert!(r.still_lists(), "{}", r.description());
        let kept = serde_json::to_value(&verdict).unwrap();
        assert_eq!(r.kept("planned_verdict"), kept);
        r.looks_again().await;
        assert!(r.still_lists(), "{}", r.description());
        let draft = || r.git.lock().unwrap().pull.as_ref().unwrap().draft;
        assert!(draft(), "{}", r.whole_story());
        r.git.lock().unwrap().shows_no_files = 0;
        r.looks_again().await;
        assert!(!r.still_lists(), "{}", r.description());
    });
}

/// No check could judge the change before its pull request opened: it is
/// judged there, twice at most, and says so when neither could.
#[test]
fn a_change_never_judged_is_judged_on_its_pull_request() {
    deep(|| async {
        for shown in [true, false] {
            let r = Replay::on_its_pull_request().await;
            {
                let mut g = r.git.lock().unwrap();
                g.shows_no_files = u32::MAX;
                g.pull.as_mut().unwrap().draft = true;
            }
            assert!(r.proves().await.is_empty());
            let head = r.git.lock().unwrap().head();
            let tries = |n: u32| json!({"head": head, "tries": n});
            assert_eq!(r.kept("planned_unjudged"), tries(0));
            r.looks_again().await;
            assert_eq!(r.kept("planned_unjudged"), tries(1));
            let g = |r: &Replay| r.git.lock().unwrap().pull.as_ref().unwrap().draft;
            assert!(g(&r), "offered before the last look: {}", r.whole_story());
            assert!(!r.description().contains("Not checked"));
            if shown {
                r.git.lock().unwrap().shows_no_files = 0;
            }
            let from = r.judged();
            r.looks_again().await;
            assert_eq!(r.judged(), from + usize::from(shown));
            assert_eq!(r.description().contains("**Not checked:**"), !shown);
            if shown {
                assert_eq!(r.kept("planned_unjudged"), Value::Null);
                assert_eq!(r.kept("planned_verdict")["head"], json!(head));
            } else {
                assert_eq!(r.kept("planned_unjudged"), tries(2));
            }
        }
    });
}

/// Planned work that a late look finds missing is built, as at the opening:
/// the list goes once it is there.
#[test]
fn planned_work_a_late_look_finds_missing_is_built() {
    deep(|| async {
        for theirs in [false, true] {
            let r = Replay::on_its_pull_request().await;
            let branch = r.branch_of_its_pull();
            let path = "src/cart/summary.ts";
            {
                let mut g = r.git.lock().unwrap();
                let lacks = format!("// {LACKS}\n{NOTED}");
                g.coderhelm_writes(&branch, (path, &lacks), "SHOP-42: Half of it");
                g.shows_no_files = u32::MAX;
                g.pull.as_mut().unwrap().draft = true;
            }
            assert!(r.proves().await.is_empty());
            r.looks_again().await;
            assert!(!r.still_lists(), "{}", r.description());
            r.git.lock().unwrap().shows_no_files = 0;
            r.codes(NOTED, "Show the note");
            let from = r.called();
            if theirs {
                // Ana takes the run over while the change is judged.
                let t = r.tables();
                let taken = async {
                    while r.judged() == 0 {
                        tokio::task::yield_now().await;
                    }
                    let sets = [
                        ("status", text("needs_input")),
                        ("local_state", text("taken_over")),
                    ];
                    t.set_run(TEAM, &r.run, &sets).await.unwrap();
                };
                tokio::join!(r.looks_again(), taken);
                assert_eq!(r.row()["status"], json!("needs_input"));
                assert!(r.row()["round"].is_null(), "{}", r.whole_story());
                continue;
            }
            r.looks_again().await;
            assert!(r.still_lists(), "{}", r.whole_story());
            let row = r.row();
            assert_eq!(row["round"]["kind"], json!("planned_work"), "{row:#}");
            assert_eq!(row["round"]["state"], json!("pending"), "{row:#}");
            assert_eq!(row["status"], json!("awaiting_ci"));
            // Its next step builds it.
            r.looks_again().await;
            assert!(!r.coder_asked(from).is_empty(), "{}", r.whole_story());
            assert_eq!(r.holds(&branch, path).as_deref(), Some(NOTED));
            assert!(!r.still_lists(), "{}", r.description());
        }
    });
}

/// A comment's round between two of its steps keeps its place on the run: a
/// late look builds what it finds missing after it, whether the round was there
/// first or came while the change was judged.
#[test]
fn a_late_look_leaves_a_comments_round_its_place() {
    use common::messages::ReviewComment;
    use common::run_round::{wip_branch, Kind, Round};
    deep(|| async {
        for (while_judged, changes) in [(false, true), (true, true), (true, false)] {
            let r = Replay::on_its_pull_request().await;
            let cloud = [("local_follow_choice", text("cloud"))];
            r.tables().set_run(TEAM, &r.run, &cloud).await.unwrap();
            let (branch, path) = (r.branch_of_its_pull(), "src/cart/summary.ts");
            let shorter = format!("// {LACKS}\n{SHORTER}");
            {
                let mut g = r.git.lock().unwrap();
                let lacks = format!("// {LACKS}\n{NOTED}");
                g.coderhelm_writes(&branch, (path, &lacks), "SHOP-42: Half of it");
                g.shows_no_files = u32::MAX;
                g.pull.as_mut().unwrap().draft = true;
            }
            assert!(r.proves().await.is_empty());
            r.looks_again().await;
            let (head, wip) = (at(&r, &branch), wip_branch(&branch));
            {
                let mut g = r.git.lock().unwrap();
                g.shows_no_files = 0;
                g.refs.insert(format!("heads/{wip}"), head.clone());
                g.coderhelm_writes(&wip, (path, &shorter), "SHOP-42: Shorter");
            }
            let now = chrono::Utc::now();
            let mut half = Round::start(Kind::Feedback, 1, &head, "Say it shorter.", false, now);
            half.wip_branch = wip;
            half.comments = Some(vec!["31".into()]);
            let begins = || crate::passes::round::record(&r.state, TEAM, &r.run, &half);
            if while_judged {
                let comes = async {
                    while r.judged() == 0 {
                        tokio::task::yield_now().await;
                    }
                    begins().await
                };
                tokio::join!(r.looks_again(), comes);
                assert!(r.still_lists(), "{}", r.whole_story());
                assert_eq!(r.row()["planned_owed"], json!("listed"));
            } else {
                assert!(begins().await);
                r.looks_again().await;
                assert_eq!(r.judged(), 0, "{}", r.whole_story());
            }
            let row = r.row();
            assert_eq!(row["round"]["kind"], json!("feedback"), "{row:#}");
            assert_eq!(row["status"], json!("awaiting_ci"), "{row:#}");
            let judged = r.judged();
            if changes {
                // Its last step lands what it wrote.
                let mut last = last_step(&r, "Said it shorter.");
                last.comments = vec![ReviewComment {
                    path: path.into(),
                    body: "Say it shorter".into(),
                    comment_id: Some(31),
                    at: "2030-01-01T00:00:00Z".into(),
                    author_type: "User".into(),
                    ..Default::default()
                }];
                crate::passes::feedback::run(&r.state, last).await.unwrap();
                let landed = r.holds(&branch, path);
                assert_eq!(landed, Some(shorter), "{}", r.whole_story());
            } else {
                // Its last step has nothing to change: it only answers.
                {
                    let mut g = r.git.lock().unwrap();
                    let now = g.refs[&format!("heads/{branch}")].clone();
                    g.refs.insert(format!("heads/{}", half.wip_branch), now);
                }
                let sent = r.aws.store.sent().len();
                let last = last_step(&r, "It is as short as it can be.");
                crate::passes::feedback::run(&r.state, last).await.unwrap();
                let row = r.row();
                assert!(row["round"].is_null(), "{row:#}");
                assert_eq!(row["planned_owed"], json!("listed"), "{row:#}");
                assert_eq!(row["status"], json!("awaiting_ci"), "{row:#}");
                let resumes = r.aws.store.sent()[sent..].iter().any(|b| {
                    matches!(serde_json::from_str(b), Ok(WorkerMessage::Resume(m)) if m.run_id == r.run)
                });
                assert!(resumes, "{}", r.whole_story());
            }
            // Then the round for the planned work, on the head there is now.
            r.looks_again().await;
            let row = r.row();
            assert_eq!(row["round"]["kind"], json!("planned_work"), "{row:#}");
            assert!(row["planned_owed"].is_null(), "{row:#}");
            assert_eq!(r.judged(), judged + usize::from(changes));
            r.codes(NOTED, "Show the note");
            r.looks_again().await;
            assert_eq!(r.holds(&branch, path).as_deref(), Some(NOTED));
            assert!(!r.still_lists(), "{}", r.description());
        }
    });
}

/// An answered comment lets the run go on to the planned work it owes. One
/// whose round didn't finish, or left work on its branch, leaves the run with
/// its person.
#[test]
fn an_answered_comment_goes_on_to_the_planned_work_it_owes() {
    use crate::passes::{proof, resume::goes_on_to_planned_work};
    use common::run_round::wip_branch;
    deep(|| async {
        for (owed, left, unfinished) in [
            (true, false, false),
            (true, true, false),
            (true, false, true),
            (false, false, false),
        ] {
            let goes_on = owed && !left && !unfinished;
            let r = Replay::on_its_pull_request().await;
            let (branch, path) = (r.branch_of_its_pull(), "src/cart/summary.ts");
            let (head, wip) = (at(&r, &branch), wip_branch(&branch));
            {
                let mut g = r.git.lock().unwrap();
                g.refs.insert(format!("heads/{wip}"), head);
                if left {
                    g.coderhelm_writes(&wip, (path, SHORTER), "SHOP-42: Shorter");
                }
            }
            let ended = [("status", text("completed"))];
            r.tables().set_run(TEAM, &r.run, &ended).await.unwrap();
            if unfinished {
                let round = comments_round("", chrono::Utc::now());
                let inc = common::run_round::Incomplete::of(&round, "its time was over", "");
                let sets = [("round_incomplete", inc.to_attr())];
                r.tables().set_run(TEAM, &r.run, &sets).await.unwrap();
            }
            let mark = owed.then_some(proof::OWED_LISTED);
            proof::save_owed(&r.state, TEAM, &r.run, mark).await;
            let went = goes_on_to_planned_work(&r.state, TEAM, &r.run, 7).await;
            let story = r.whole_story();
            assert_eq!(went, goes_on, "{story}");
            let says = story.contains("It waits for what an earlier round left");
            assert_eq!(says, left, "{story}");
            let row = r.row();
            let status = if goes_on { "awaiting_ci" } else { "completed" };
            assert_eq!(row["status"], json!(status), "{row:#}");
            assert_eq!(row["planned_owed"].is_null(), !owed, "{row:#}");
            assert_eq!(row["round_incomplete"].is_null(), !unfinished, "{row:#}");
        }
    });
}

/// Work that landed, with only its branch left, holds no planned work up.
/// Neither does a branch without work whose compare GitHub refuses. Work that
/// compare would show does, also when GitHub refuses it.
#[test]
fn only_work_that_isnt_there_holds_planned_work_up() {
    use crate::passes::{proof, resume::goes_on_to_planned_work};
    deep(|| async {
        for (left, landed, refused) in [
            (true, true, false),
            (true, true, true),
            (false, false, true),
            (true, false, true),
        ] {
            let r = Replay::on_its_pull_request().await;
            let branch = r.branch_of_its_pull();
            let (head, wip) = (at(&r, &branch), common::run_round::wip_branch(&branch));
            {
                let mut g = r.git.lock().unwrap();
                g.refs.insert(format!("heads/{wip}"), head);
                if left {
                    let file = ("src/cart/summary.ts", SHORTER);
                    g.coderhelm_writes(&wip, file, "SHOP-42: Shorter");
                }
                if landed {
                    g.lands(&wip, &branch);
                }
                if refused {
                    g.refuses = Some(format!("{branch}...{wip}").leak());
                }
            }
            let ended = [("status", text("completed"))];
            r.tables().set_run(TEAM, &r.run, &ended).await.unwrap();
            proof::save_owed(&r.state, TEAM, &r.run, Some(proof::OWED_LISTED)).await;
            let went = goes_on_to_planned_work(&r.state, TEAM, &r.run, 7).await;
            let story = r.whole_story();
            assert_eq!(went, !left || landed, "{left} {landed} {refused}: {story}");
        }
    });
}

/// The next comment takes up what an earlier round left on its branch, also
/// when GitHub refuses the compare that shows it.
#[test]
fn work_left_on_a_branch_is_taken_up_without_its_compare() {
    deep(|| async {
        let r = Replay::on_its_pull_request().await;
        let file = ("src/cart/half.ts", "export const half = 1;\n");
        r.a_step_after(file).await;
        let branch = r.branch_of_its_pull();
        let wip = common::run_round::wip_branch(&branch);
        // The run doesn't say that a round left it.
        crate::passes::round::clear(&r.state, TEAM, &r.run).await;
        r.git.lock().unwrap().refuses = Some(format!("{branch}...{wip}").leak());
        let comment = comment_on(&r, 2);
        Box::pin(crate::passes::feedback::run(&r.state, comment))
            .await
            .unwrap();
        let story = r.whole_story();
        assert_eq!(r.holds(&branch, file.0).as_deref(), Some(file.1), "{story}");
    });
}

/// A comment whose run can't be looked at for half an hour is kept on the run,
/// which says what couldn't be read, and Resume answers it.
#[test]
fn a_comment_that_came_back_too_often_waits_on_the_run() {
    use crate::passes::{comes_back, feedback};
    deep(|| async {
        let r = Replay::on_its_pull_request().await;
        let sets = [
            ("local_follow_choice", text("cloud")),
            ("status", text("completed")),
        ];
        r.tables().set_run(TEAM, &r.run, &sets).await.unwrap();
        let wip = common::run_round::wip_branch(&r.branch_of_its_pull());
        let unread: &'static str = format!("/git/ref/heads/{wip}").leak();
        r.git.lock().unwrap().refuses = Some(unread);
        let mut next = comment_on(&r, 2);
        let mut came_back = 0;
        loop {
            let from = r.aws.store.sent().len();
            let round = Box::pin(feedback::run(&r.state, next));
            let (done, again) = comes_back::watched(round).await;
            let story = r.whole_story();
            assert!(done.is_ok() && !again, "{story}");
            let Some(again) = r.comes_back_since(from) else {
                break;
            };
            came_back += 1;
            assert!(came_back < 20, "{story}");
            next = again;
        }
        assert!(came_back > 0);
        let (row, story) = (r.row(), r.whole_story());
        let kept = row["round_incomplete"]["feedback"].to_string();
        assert!(kept.contains("Say it shorter."), "{row:#}");
        assert!(story.contains("couldn't be read"), "{story}");
        assert!(story.contains("Press Resume"), "{story}");
        r.git.lock().unwrap().refuses = None;
        let from = r.called();
        press_resume(&r, "feedback").await.unwrap();
        assert!(r.was_asked(from, "Say it shorter."), "{}", r.whole_story());
    });
}

/// The round of a comment that asks to say it shorter, on `base`.
fn comments_round(base: &str, at: chrono::DateTime<chrono::Utc>) -> common::run_round::Round {
    use common::run_round::{Kind, Round};
    Round::start(Kind::Feedback, 1, base, "Say it shorter.", false, at)
}

impl Replay {
    /// Whether a model was asked for `words` since call number `from`.
    fn was_asked(&self, from: usize, words: &str) -> bool {
        let calls = self.calls.lock().unwrap();
        calls[from..].iter().any(|c| c.asked.contains(words))
    }
}

/// Resume on a comment's unfinished round, as the run's page sends it. `pass`
/// is what the run says it works on.
async fn press_resume(
    r: &Replay,
    pass: &str,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let running = [("status", text("running")), ("current_pass", text(pass))];
    r.tables().set_run(TEAM, &r.run, &running).await.unwrap();
    let mut resume = comment_on(r, 0);
    resume.review_body.clear();
    resume.trigger_author.clear();
    Box::pin(crate::passes::feedback::run(&r.state, resume)).await
}

/// A comment whose round couldn't begin stays on the run, and Resume answers
/// it.
#[test]
fn a_comment_whose_round_couldnt_begin_is_answered_by_resume() {
    use crate::passes::{feedback, round};
    use common::run_round::Kind::Feedback;
    deep(|| async {
        let r = Replay::on_its_pull_request().await;
        let sets = [
            ("local_follow_choice", text("cloud")),
            ("status", text("completed")),
        ];
        r.tables().set_run(TEAM, &r.run, &sets).await.unwrap();
        r.git.lock().unwrap().refuses = Some("/git/refs");
        let comment = comment_on(&r, 2);
        let began = Box::pin(feedback::run(&r.state, comment.clone())).await;
        let why = began.expect_err("no branch for its work").to_string();
        // As `handle_message_inner` ends it.
        let left = Some(&comment);
        assert!(round::end_unfinished(&r.state, TEAM, &r.run, Feedback, &why, left).await);
        let inc = r.row()["round_incomplete"].clone();
        assert!(inc["feedback"].to_string().contains("Say it shorter."));
        // Resume that fails the same way still has it.
        let again = press_resume(&r, "feedback").await;
        let why = again.expect_err("no branch for its work").to_string();
        let resume = common::messages::FeedbackMessage::default();
        let left = Some(&resume);
        assert!(round::end_unfinished(&r.state, TEAM, &r.run, Feedback, &why, left).await);
        assert_eq!(r.row()["round_incomplete"]["feedback"], inc["feedback"]);
        r.git.lock().unwrap().refuses = None;
        let from = r.called();
        press_resume(&r, "feedback").await.unwrap();
        let story = r.whole_story();
        assert!(r.was_asked(from, "Say it shorter."), "{story}");
        let row = r.row();
        assert_eq!(row["status"], json!("completed"), "{row:#}");
        assert!(row["round_incomplete"].is_null(), "{row:#}");
    });
}

/// Resume with nothing left to do puts the run back and says why; a run that
/// something else works on is left to it.
#[test]
fn a_resume_with_nothing_to_do_puts_the_run_back() {
    deep(|| async {
        for (pass, unfinished) in [("feedback", true), ("feedback", false), ("implement", true)] {
            let r = Replay::on_its_pull_request().await;
            if unfinished {
                let mut round = comments_round("", chrono::Utc::now());
                round.feedback.clear();
                let inc = common::run_round::Incomplete::of(&round, "its time was over", "");
                let sets = [("round_incomplete", inc.to_attr())];
                r.tables().set_run(TEAM, &r.run, &sets).await.unwrap();
            }
            press_resume(&r, pass).await.unwrap();
            let (row, story) = (r.row(), r.whole_story());
            let back = pass == "feedback";
            let status = if back { "completed" } else { "running" };
            assert_eq!(row["status"], json!(status), "{story}");
            assert_eq!(row["round_incomplete"].is_null(), !unfinished, "{row:#}");
            let says = story.contains("No comment on the pull request waits for an answer");
            assert_eq!(says, back, "{story}");
        }
    });
}

/// A machine has a round of the run, or is to get one, or its person has it:
/// a second Resume with nothing to do leaves it there.
#[test]
fn a_second_resume_leaves_a_machines_round_alone() {
    use crate::passes::{feedback, proof, resume::goes_on_to_planned_work};
    deep(|| async {
        for has_it in ["queued", "running", "interrupted", "taken_over"] {
            let r = Replay::on_its_pull_request().await;
            let sets = [("executor", text("local")), ("local_state", text(has_it))];
            r.tables().set_run(TEAM, &r.run, &sets).await.unwrap();
            press_resume(&r, "feedback").await.unwrap();
            let left = |r: &Replay| {
                let (row, story) = (r.row(), r.whole_story());
                assert_eq!(row["status"], json!("running"), "{has_it}: {story}");
                assert_eq!(row["local_state"], json!(has_it), "{story}");
                assert!(!story.contains("waits for an answer"), "{has_it}: {story}");
            };
            left(&r);
            // The same when the machine came after the run was read.
            assert!(!feedback::finish_without_change(&r.state, &comment_on(&r, 0)).await);
            left(&r);
            proof::save_owed(&r.state, TEAM, &r.run, Some(proof::OWED_LISTED)).await;
            assert!(!goes_on_to_planned_work(&r.state, TEAM, &r.run, 7).await);
            left(&r);
        }
    });
}

/// A round that stopped before its first commit goes on with the next comment,
/// also when that comment's own round stops. One for red checks doesn't, and
/// nobody is told that it is picked up.
#[test]
fn a_comment_takes_up_a_round_that_wrote_nothing() {
    use crate::passes::{feedback, proof, round};
    use common::run_round::{wip_branch, Incomplete, Kind, Round};
    const FIRST: &str = "Escape the note before it is shown.";
    deep(|| async {
        for kind in [
            Kind::SecurityFix,
            Kind::PlannedWork,
            Kind::ReviewFix,
            Kind::Conflict,
            Kind::CiFix,
        ] {
            let r = Replay::on_its_pull_request().await;
            let (branch, yesterday) = (
                r.branch_of_its_pull(),
                chrono::Utc::now() - chrono::Duration::days(1),
            );
            let (head, wip) = (at(&r, &branch), wip_branch(&branch));
            let refs = format!("heads/{wip}");
            r.git.lock().unwrap().refs.insert(refs, head.clone());
            let mut first = Round::start(kind, 1, &head, FIRST, true, yesterday);
            first.wip_branch = wip;
            let inc = Incomplete::of(&first, "its time was over", "2030-01-02T00:00:00Z");
            let sets = [
                ("local_follow_choice", text("cloud")),
                ("status", text("completed")),
                ("round_incomplete", inc.to_attr()),
            ];
            r.tables().set_run(TEAM, &r.run, &sets).await.unwrap();
            if kind == Kind::PlannedWork {
                proof::save_owed(&r.state, TEAM, &r.run, Some(proof::OWED_LISTED)).await;
            }
            let from = r.called();
            if kind == Kind::CiFix {
                let mut bare = comment_on(&r, 0);
                bare.review_body = "@coderhelm".into();
                Box::pin(feedback::run(&r.state, bare)).await.unwrap();
                let story = r.whole_story();
                assert!(!r.was_asked(from, FIRST), "{story}");
                assert!(!story.contains("Picking up"), "{story}");
                continue;
            }
            let comment = comment_on(&r, 2);
            r.git.lock().unwrap().refuses = Some("/git/refs");
            let failed = Box::pin(feedback::run(&r.state, comment.clone())).await;
            let why = failed.expect_err("no branch for its work").to_string();
            let (run, left) = (&r.run, Some(&comment));
            assert!(round::end_unfinished(&r.state, TEAM, run, Kind::Feedback, &why, left).await);
            r.git.lock().unwrap().refuses = None;
            let kept = r.row()["round_incomplete"]["feedback"].to_string();
            assert!(
                kept.contains(FIRST) && kept.contains("Say it shorter."),
                "{kept}"
            );
            // A round with both that stopped while it worked, and never came again.
            let left = r.row()["round_incomplete"].clone();
            let both = left["feedback"].as_str().unwrap();
            let stopped = Round::start(Kind::Feedback, 0, &head, both, false, yesterday);
            assert!(round::record(&r.state, TEAM, run, &stopped).await);
            assert!(r.row()["round_incomplete"].is_null());
            let from = r.called();
            let mut next = comment_on(&r, 3);
            next.review_body = "Name the constant after the cart.".into();
            Box::pin(feedback::run(&r.state, next)).await.unwrap();
            let story = r.whole_story();
            let calls = r.calls.lock().unwrap();
            let asks = [
                FIRST,
                "Say it shorter.",
                "Name the constant after the cart.",
            ];
            let all = calls[from..]
                .iter()
                .any(|c| asks.iter().all(|a| c.asked.contains(a)));
            assert!(all, "{kind:?}: {story}");
        }
    });
}

impl Replay {
    /// The run ended with `first` unfinished and nothing written; the cloud
    /// has its rounds.
    async fn left_unfinished(&self, first: &common::run_round::Round) {
        let inc = common::run_round::Incomplete::of(first, "its time was over", "");
        let sets = [
            ("local_follow_choice", text("cloud")),
            ("status", text("completed")),
            ("round_incomplete", inc.to_attr()),
        ];
        let t = self.tables();
        t.set_run(TEAM, &self.run, &sets).await.unwrap();
    }
}

/// A comment's round that took a security fix up ends with the security
/// check, and the security items go once it passes.
#[test]
fn a_security_fix_a_comment_took_up_is_checked() {
    use crate::passes::{feedback, proof, security};
    use common::run_round::{Kind, Round};
    deep(|| async {
        for kind in [Kind::SecurityFix, Kind::ReviewFix] {
            let r = Replay::on_its_pull_request().await;
            let found = security::Verdict::Findings("### HIGH: The note isn't escaped".into());
            {
                let mut g = r.git.lock().unwrap();
                let pull = g.pull.as_mut().unwrap();
                let items = security::open_items(&found, true);
                pull.body = proof::with_security_items(&pull.body, &items).unwrap();
                pull.draft = true;
            }
            assert!(proof::holds_security_items(&r.description()));
            let ask = format!("Escape the note {MENDED}.");
            r.left_unfinished(&Round::start(kind, 1, "", &ask, true, chrono::Utc::now()))
                .await;
            let from = r.called();
            let comment = comment_on(&r, 2);
            Box::pin(feedback::run(&r.state, comment)).await.unwrap();
            let story = r.whole_story();
            assert!(r.was_asked(from, MENDED), "{story}");
            let checked = kind == Kind::SecurityFix;
            let asked = r.was_asked(from, "Review the diff for security vulnerabilities");
            assert_eq!(asked, checked, "{kind:?}: {story}");
            let open = proof::holds_security_items(&r.description());
            assert_eq!(open, !checked, "{kind:?}: {}", r.description());
        }
    });
}

/// Planned work that a comment's round took up without a push gets its round
/// again, which counts on from the last one: one more that writes nothing
/// stops the work.
#[test]
fn planned_work_a_comment_took_up_is_owed_again() {
    use crate::passes::{feedback, finish_planned, proof};
    use common::run_round::{Kind, Round};
    deep(|| async {
        let r = Replay::on_its_pull_request().await;
        let head = r.git.lock().unwrap().head();
        r.lists_planned_work(&head).await;
        let verdict = proof::PlannedVerdict {
            head: head.clone(),
            repo: "fernway/shop".into(),
            left: vec![not_built()],
        };
        proof::save_planned(&r.state, TEAM, &r.run, &verdict).await;
        let items = vec![not_built().detail];
        let ask = finish_planned::round_feedback(&items);
        let mut first = Round::start(Kind::PlannedWork, 2, "", &ask, false, chrono::Utc::now());
        first.stalled = 1;
        r.left_unfinished(&first).await;
        let from = r.called();
        let comment = comment_on(&r, 2);
        Box::pin(feedback::run(&r.state, comment)).await.unwrap();
        let (row, story) = (r.row(), r.whole_story());
        assert!(r.was_asked(from, "is not built."), "{story}");
        assert_eq!(row["status"], json!("awaiting_ci"), "{story}");
        assert_eq!(row["planned_owed"], json!("listed"), "{row:#}");
        r.looks_again().await;
        let row = r.row();
        let round = &row["round"];
        assert_eq!(round["kind"], json!("planned_work"), "{row:#}");
        assert_eq!(round["number"], json!(3), "{row:#}");
        assert_eq!(round["stalled"], json!(1), "{row:#}");
        assert!(row["planned_owed"].is_null(), "{row:#}");
        assert!(row["planned_tried"].is_null(), "{row:#}");
        (first.number, first.stalled) = (3, 1);
        let ran = finish_planned::Ran::Finished { files: 0 };
        let next = finish_planned::next(&items, None, &ran, &[], &first);
        assert!(matches!(next, finish_planned::Next::Stop(_)), "{next:?}");
    });
}

/// Comments that can't be read aren't taken for answered ones, also when the
/// round has something else to answer.
#[test]
fn a_resume_that_cant_read_the_comments_says_so() {
    deep(|| async {
        let r = Replay::on_its_pull_request().await;
        let sets = [
            ("local_follow_choice", text("cloud")),
            (
                "round_incomplete",
                common::run_round::Incomplete::of(
                    &comments_round("", chrono::Utc::now()),
                    "its time was over",
                    "",
                )
                .to_attr(),
            ),
        ];
        r.tables().set_run(TEAM, &r.run, &sets).await.unwrap();
        r.git.lock().unwrap().refuses = Some("/pulls/1/comments?per_page=100&page=1");
        let from = r.called();
        press_resume(&r, "feedback").await.unwrap();
        let story = r.whole_story();
        assert!(r.was_asked(from, "Say it shorter."), "{story}");
        assert!(story.contains("pull request couldn't be read"), "{story}");
    });
    deep(|| async {
        let r = Replay::on_its_pull_request().await;
        r.git.lock().unwrap().refuses = Some("/pulls/1/comments?per_page=100&page=1");
        assert!(press_resume(&r, "feedback").await.is_err());
        let story = r.whole_story();
        assert!(!story.contains("waits for an answer"), "{story}");
    });
}

/// A comment's round that ended before it wrote anything, or whose next step
/// never came: what was asked stays on the run for Resume, and the owed round
/// for planned work comes once that is answered.
#[test]
fn an_unfinished_comment_is_resumed_before_the_owed_round() {
    use crate::passes::{completeness, proof, round};
    use common::run_round::wip_branch;
    deep(|| async {
        for never_came in [false, true] {
            let r = Replay::on_its_pull_request().await;
            let cloud = [("local_follow_choice", text("cloud"))];
            r.tables().set_run(TEAM, &r.run, &cloud).await.unwrap();
            let (branch, head) = (r.branch_of_its_pull(), r.git.lock().unwrap().head());
            let verdict = proof::PlannedVerdict {
                head: head.clone(),
                repo: "fernway/shop".into(),
                left: vec![not_built()],
            };
            proof::save_planned(&r.state, TEAM, &r.run, &verdict).await;
            proof::save_owed(&r.state, TEAM, &r.run, Some(proof::OWED_LISTED)).await;
            let wip = wip_branch(&branch);
            {
                let mut g = r.git.lock().unwrap();
                g.refs.insert(format!("heads/{wip}"), head.clone());
                let pull = g.pull.as_mut().unwrap();
                let list = proof::unfinished_section(&[not_built()]);
                let section = completeness::Section::Unfinished;
                pull.body = completeness::with_section(&pull.body, section, list);
            }
            let now = chrono::Utc::now();
            let mut asked = comments_round(&head, now - chrono::Duration::days(1));
            asked.wip_branch = wip.clone();
            assert!(round::record(&r.state, TEAM, &r.run, &asked).await);
            if never_came {
                r.looks_again().await;
            } else {
                let github = r.github();
                let pr = round::Pr {
                    state: &r.state,
                    run: (TEAM, &r.run),
                    github: &github,
                    owner: "fernway",
                    repo: "shop",
                    branch: &branch,
                };
                let why = "its time was over";
                round::finish_incomplete(&r.state, TEAM, &r.run, &pr, &asked, why).await;
            }
            let on = crate::passes::resume::goes_on_to_planned_work(&r.state, TEAM, &r.run, 7);
            assert!(!on.await, "{}", r.whole_story());
            let row = r.row();
            assert_eq!(row["status"], json!("completed"), "{row:#}");
            assert!(row["round"].is_null(), "{row:#}");
            assert_eq!(row["planned_owed"], json!("listed"), "{row:#}");
            let left = &row["round_incomplete"];
            assert_eq!(left["kind"], json!("feedback"), "{row:#}");
            assert_eq!(left["feedback"], json!("Say it shorter."), "{row:#}");
            // Resumed, the comment is answered, and then the owed round begins.
            let from = r.called();
            press_resume(&r, "feedback").await.unwrap();
            assert!(r.was_asked(from, "Say it shorter."), "{}", r.whole_story());
            let row = r.row();
            assert_eq!(row["status"], json!("awaiting_ci"), "{row:#}");
            assert!(row["round_incomplete"].is_null(), "{row:#}");
            r.looks_again().await;
            let row = r.row();
            assert_eq!(row["round"]["kind"], json!("planned_work"), "{row:#}");
            assert!(row["planned_owed"].is_null(), "{row:#}");
        }
    });
}

/// A look that was cut off before it listed what it found, or before the
/// round began, is taken up where it was. The judge isn't asked again.
#[test]
fn a_look_that_was_cut_off_still_builds_what_it_found() {
    use crate::passes::{completeness, proof};
    deep(|| async {
        for owed in [proof::OWED_LOOK, proof::OWED_LISTED] {
            let r = Replay::on_its_pull_request().await;
            let verdict = proof::PlannedVerdict {
                head: r.git.lock().unwrap().head(),
                repo: "fernway/shop".into(),
                left: vec![not_built()],
            };
            proof::save_planned(&r.state, TEAM, &r.run, &verdict).await;
            proof::save_owed(&r.state, TEAM, &r.run, Some(owed)).await;
            if owed == proof::OWED_LISTED {
                let mut g = r.git.lock().unwrap();
                let pull = g.pull.as_mut().unwrap();
                let list = proof::unfinished_section(&[not_built()]);
                let section = completeness::Section::Unfinished;
                pull.body = completeness::with_section(&pull.body, section, list);
            }
            let from = r.judged();
            r.looks_again().await;
            assert_eq!(r.judged(), from);
            assert!(r.still_lists(), "{}", r.description());
            let row = r.row();
            assert_eq!(row["round"]["kind"], json!("planned_work"), "{row:#}");
            assert!(row["planned_owed"].is_null(), "{row:#}");
        }
    });
}

/// A pull request that can't be read at the first look is looked at again
/// before it is offered.
#[test]
fn an_unread_pull_request_isnt_offered_unjudged() {
    deep(|| async {
        let r = Replay::on_its_pull_request().await;
        {
            let mut g = r.git.lock().unwrap();
            g.shows_no_files = u32::MAX;
            g.pull.as_mut().unwrap().draft = true;
        }
        assert!(r.proves().await.is_empty());
        r.git.lock().unwrap().refuses = Some("/pulls/1");
        r.looks_again().await;
        r.git.lock().unwrap().refuses = None;
        assert_eq!(r.kept("planned_unjudged")["tries"], json!(0));
        let draft = r.git.lock().unwrap().pull.as_ref().unwrap().draft;
        assert!(draft, "{}", r.whole_story());
    });
}

/// A judge that gives no answer isn't asked about a head for ever.
#[test]
fn a_judge_without_an_answer_is_asked_twice_about_a_head() {
    deep(|| async {
        let r = Replay::on_its_pull_request().await;
        let head = r.git.lock().unwrap().head();
        let branch = r.branch_of_its_pull();
        let more = format!("// {UNREAD}\nexport const NO_NOTE = \"\";\n");
        r.the_cloud_lands(&branch, &more).await;
        r.lists_planned_work(&head).await;
        let from = r.judged();
        for asked in [1, 2, 2] {
            r.looks_again().await;
            assert_eq!(r.judged(), from + asked, "{}", r.whole_story());
            assert!(r.still_lists(), "{}", r.description());
        }
    });
}

/// A pull request that is over isn't looked at again.
#[test]
fn a_merged_pull_requests_list_is_left_alone() {
    deep(|| async {
        let r = Replay::on_its_pull_request().await;
        let head = r.git.lock().unwrap().head();
        let more = "export const NO_NOTE = \"\";\n";
        r.the_cloud_lands(&r.branch_of_its_pull(), more).await;
        r.lists_planned_work(&head).await;
        r.git.lock().unwrap().pull.as_mut().unwrap().merged = true;
        let from = r.judged();
        r.looks_again().await;
        assert_eq!(r.judged(), from, "{}", r.whole_story());
        assert!(r.still_lists(), "{}", r.description());
    });
}

const SHORTER: &str = "export function summary(cart: Cart): string[] {\n  return cart.lines.flatMap((l) => [l.name, l.note].filter(Boolean));\n}\n";

/// Blue, and then red: every later round and review reads both in the order
/// they were asked for, and that the later one counts.
fn blue_then_red(text: &str) {
    let at = |t: &str| text.find(t).unwrap_or_else(|| panic!("no {t:?} in {text}"));
    assert!(at("Make it blue") < at("Make it red after all"), "{text}");
    assert!(text.contains("the later one counts"), "{text}");
}

#[test]
fn a_message_on_the_pull_request_counts_over_an_earlier_one() {
    use crate::passes::local_run::fix_route::Routed;
    deep(|| async {
        // CI's round on her machine.
        let r = Replay::asked_twice("Make it blue", "Make it red after all").await;
        let routed = r.is_routed_by(3, RoundKind::CiFix, &r.resume()).await;
        assert!(matches!(routed, Routed::Local), "{}", r.whole_story());
        let round = r.offered_round().await.round;
        let brief = r.brief(round).await.unwrap();
        blue_then_red(&brief.plan_summary);
        // The Reviewer of its pull request.
        let item = r.state.dynamo.get_item();
        let item = item.table_name(&r.state.config.runs_table_name);
        let item = item.key("team_id", text(TEAM)).key("run_id", text(&r.run));
        let item = item.send().await.unwrap().item.unwrap();
        let ledger = crate::passes::own_review_ledger::ticket_text(&r.state, TEAM, &item);
        blue_then_red(&crate::passes::review_pr::own_ticket_section(&ledger.await));
    });
}

/// An app's review after a person's message is its own round's alone: no later
/// round reads it as something asked for. So are the words somebody quotes.
#[test]
fn a_bots_review_never_counts_over_a_persons_message() {
    use common::messages::ReviewComment;
    deep(|| async {
        let r = Replay::asked_twice("Make it blue", "Make it red after all").await;
        let comment = |id: u64, by: &str, body: &str| ReviewComment {
            path: "src/cart/summary.ts".into(),
            body: body.into(),
            comment_id: Some(id),
            at: "2030-01-01T00:00:00Z".into(),
            author_type: by.into(),
            ..Default::default()
        };
        let comments = [
            comment(31, "Bot", "Make it green"),
            comment(32, "", "Make it grey"),
            comment(33, "User", "> Make it pink\n\nKeep it short"),
        ];
        let round = comment_on(&r, 9);
        let kept = crate::passes::words::keep_asked(&r.state, &round, &comments).await;
        assert_eq!(kept, ["review-comment-33"]);
        let asked = crate::passes::words::asked_since(&r.state, TEAM, &r.run).await;
        let told = common::steer::asked_section(&asked);
        blue_then_red(&told);
        assert!(told.contains("Keep it short"), "{told}");
        for other in ["green", "grey", "pink"] {
            assert!(!told.contains(other), "{told}");
        }
    });
}

/// A machine's work that is put on a branch before it is done says what it
/// does there, never what somebody wrote to the run.
#[test]
fn a_message_isnt_quoted_where_a_machines_work_is_kept() {
    use crate::passes::local_run::tick;
    let said = SAID;
    deep(move || async move {
        let (path, half) = ("src/cart/half.ts", "export const half = 1;\n");
        let r = Replay::half_a_fix_was_sent(RoundKind::HumanReview, path, half).await;
        let runs = r.state.config.runs_table_name.as_str();
        let word = wrote(said);
        let kept = common::steer::append(&r.state.dynamo, runs, TEAM, &r.run, &word);
        kept.await.unwrap();
        let t = r.tables();
        let key = r.row()["local_checkpoint"].as_str().unwrap().to_string();
        let mut work: Accepted = t.blob(&key).await.unwrap().expect("the work");
        work.commits[0].message = format!("SHOP-42: Notes\n\n{said}");
        t.put_blob(&key, &work).await.unwrap();
        let epoch = r.row()["lease_epoch"].as_u64().unwrap();
        tick::run(&r.state, r.moves_at(epoch)).await.unwrap();
        let branch = r.row()["branch"].as_str().unwrap().to_string();
        let wip = common::run_round::wip_branch(&branch);
        assert_eq!(
            r.holds(&wip, path).as_deref(),
            Some(half),
            "{}",
            r.whole_story()
        );
        let git = r.git.lock().unwrap();
        let message = git.message(&git.refs[&format!("heads/{wip}")]);
        assert!(message.starts_with("SHOP-42: Notes"), "{message}");
        assert!(!message.contains(said), "{message}");
    });
}

/// More than a change's name: no text for GitHub repeats it.
const SAID: &str = "Show the gift note in italics on the cart. Leave the printed receipt as it is.";

impl Replay {
    /// Ana wrote `said` to the run, and the machine's work at `key` quotes it.
    async fn quotes_in(&self, key: &str, said: &str) {
        let runs = self.state.config.runs_table_name.as_str();
        let word = wrote(said);
        let kept = common::steer::append(&self.state.dynamo, runs, TEAM, &self.run, &word);
        kept.await.unwrap();
        let t = self.tables();
        let mut work: Accepted = t.blob(key).await.unwrap().expect("the work");
        work.commits[0].message = format!("SHOP-42: Notes\n\n{said}");
        t.put_blob(key, &work).await.unwrap();
    }

    /// The newest commit on `branch` says what it does, and not `said`.
    fn doesnt_quote_on(&self, branch: &str, said: &str) {
        let git = self.git.lock().unwrap();
        let message = git.message(&git.refs[&format!("heads/{branch}")]);
        assert!(message.starts_with("SHOP-42: Notes"), "{message}");
        assert!(!message.contains(said), "{message}");
    }
}

/// The same where a person's copy is made from it, and where the cloud goes on
/// from finished work that didn't land.
#[test]
fn a_message_isnt_quoted_where_kept_or_finished_work_goes_on() {
    use crate::passes::local_run::{land, tick};
    let said = SAID;
    let path = "src/cart/summary.ts";
    deep(move || async move {
        let mut r = Replay::new().await;
        r.reach_the_code().await;
        let (branch, key) = keeps(&r, "initial", path, NOTED).await;
        r.quotes_in(&key, said).await;
        let put = tick::put_kept(&r.state, &put_own(&r, &branch, &key)).await;
        assert_eq!(put, Ok(true), "{}", r.whole_story());
        assert_eq!(r.holds(&branch, path).as_deref(), Some(NOTED));
        r.doesnt_quote_on(&branch, said);
    });
    deep(move || async move {
        let mut r = Replay::new().await;
        let look = r.sleeps_over_the_checks().await;
        let common::local_runs::Tick::Check { epoch } = look.tick else {
            panic!("{look:?}")
        };
        // Its round's brief is gone, so it is refused and the run moves.
        let sent = LandMessage {
            round: look.round,
            epoch,
            ..r.landing()
        };
        r.quotes_in(&sent.upload_key, said).await;
        land::run(&r.state, sent).await.unwrap();
        assert_eq!(r.row()["executor"], json!("cloud"), "{}", r.whole_story());
        let branch = r.row()["local_branch"].as_str().unwrap().to_string();
        assert_eq!(r.holds(&branch, path).as_deref(), Some(NOTED));
        r.doesnt_quote_on(&branch, said);
    });
}

/// The cloud's coder repeats a message as its commit's subject: no commit of
/// the round quotes it, and neither does the pull request's description.
#[test]
fn a_message_isnt_quoted_by_a_comments_round_in_the_cloud() {
    use common::steer::{Message, Route, Source};
    deep(|| async {
        let said = SAID;
        let r = Replay::first_round_landed().await;
        r.has_a_pull_request().await;
        let cloud = [("local_follow_choice", text("cloud"))];
        r.tables().set_run(TEAM, &r.run, &cloud).await.unwrap();
        let mut m = Message::new(ANA, "Ana Moreau", Source::Page, said, Route::FixRound);
        m.picked_at.clone_from(&m.at);
        m.picked_by = "fix_round".into();
        let runs = &r.state.config.runs_table_name;
        let kept = common::steer::append(&r.state.dynamo, runs, TEAM, &r.run, &m);
        kept.await.unwrap();
        let before = r.git.lock().unwrap().messages().count();
        r.codes(SHORTER, said);
        let mut round = comment_on(&r, 2);
        round.review_body = format!("Ana Moreau wrote on the run page:\n{said}");
        round.trigger_author = String::new();
        round.asked = vec![m.id];
        crate::passes::feedback::run(&r.state, round).await.unwrap();
        let story = r.whole_story();
        let branch = r.row()["branch"].as_str().unwrap().to_string();
        let path = "src/cart/summary.ts";
        assert_eq!(r.holds(&branch, path).as_deref(), Some(SHORTER), "{story}");
        let git = r.git.lock().unwrap();
        assert!(git.messages().count() > before + 1, "{story}");
        let body = &git.pull.as_ref().expect("a pull request").body;
        assert!(!body.contains(said), "{body}");
        assert!(
            body.contains(crate::passes::words::PLAIN_COMMIT),
            "{body}\n{story}"
        );
        for message in git.messages() {
            assert!(!message.contains(said), "{message}");
        }
    });
}

/// A step that only checks a comments round's work answers what its coder had:
/// a comment written since stays for a round of its own.
#[test]
fn a_comment_written_after_the_coder_stays_open() {
    use common::messages::ReviewComment;
    use common::run_round::{wip_branch, Kind, Round};
    deep(|| async {
        let r = Replay::first_round_landed().await;
        r.has_a_pull_request().await;
        let cloud = [("local_follow_choice", text("cloud"))];
        r.tables().set_run(TEAM, &r.run, &cloud).await.unwrap();
        let branch = r.row()["branch"].as_str().unwrap().to_string();
        let wip = wip_branch(&branch);
        let head = at(&r, &branch);
        {
            let mut g = r.git.lock().unwrap();
            g.refs.insert(format!("heads/{wip}"), head.clone());
            g.coderhelm_writes(&wip, ("src/cart/summary.ts", SHORTER), "SHOP-42: Shorter");
        }
        let now = chrono::Utc::now();
        let mut done = Round::start(Kind::Feedback, 1, &head, "Say it shorter.", false, now);
        done.wip_branch = wip;
        done.comments = Some(vec!["31".into()]);
        crate::passes::round::record(&r.state, TEAM, &r.run, &done).await;
        let comment = |id: u64, body: &str| ReviewComment {
            path: "src/cart/summary.ts".into(),
            body: body.into(),
            comment_id: Some(id),
            at: "2030-01-01T00:00:00Z".into(),
            author_type: "User".into(),
            ..Default::default()
        };
        let mut last = last_step(&r, "Said it shorter.");
        last.comments = vec![
            comment(31, "Say it shorter"),
            comment(32, "Round the total"),
        ];
        crate::passes::feedback::run(&r.state, last).await.unwrap();
        let story = r.whole_story();
        let answered = |id: &str| {
            let is = |m: &common::steer::Message| m.id == id && !m.done_at.is_empty();
            r.messages().iter().any(is)
        };
        assert!(answered("review-comment-31"), "{:?} {story}", r.messages());
        assert!(!answered("review-comment-32"), "{:?} {story}", r.messages());
    });
}

impl Replay {
    /// A comment's round whose first step wrote `file` and ran out of time: its
    /// next step, whose coder writes nothing.
    async fn a_step_after(&self, file: (&str, &str)) -> common::messages::FeedbackMessage {
        use common::run_round::{wip_branch, Kind, Round};
        let cloud = [("local_follow_choice", text("cloud"))];
        self.tables()
            .set_run(TEAM, &self.run, &cloud)
            .await
            .unwrap();
        let branch = self.row()["branch"].as_str().unwrap().to_string();
        let wip = wip_branch(&branch);
        let head = at(self, &branch);
        {
            let mut g = self.git.lock().unwrap();
            g.refs.insert(format!("heads/{wip}"), head.clone());
            g.coderhelm_writes(&wip, file, "SHOP-42: The first step");
        }
        let now = chrono::Utc::now();
        let mut round = Round::start(Kind::Feedback, 1, &head, "Say it shorter.", false, now);
        round.wip_branch = wip;
        crate::passes::round::record(&self.state, TEAM, &self.run, &round).await;
        let mut next = comment_on(self, 2);
        next.round_attempt = 1;
        next
    }

    /// Whether a model read the round's hunks against its comments.
    fn judged_its_hunks(&self, from: usize) -> bool {
        let calls = self.calls.lock().unwrap();
        calls[from..].iter().any(|c| c.asked.contains("[hunk 1]"))
    }
}

/// What a comment's round wrote is checked and lands, also when its last step
/// changes no file.
#[test]
fn what_an_earlier_step_wrote_lands() {
    deep(|| async {
        let r = Replay::first_round_landed().await;
        r.has_a_pull_request().await;
        let path = "src/cart/summary.ts";
        let next = r.a_step_after((path, SHORTER)).await;
        let branch = r.row()["branch"].as_str().unwrap().to_string();
        let wip = common::run_round::wip_branch(&branch);
        let from = r.called();
        crate::passes::feedback::run(&r.state, next).await.unwrap();
        let (row, story) = (r.row(), r.whole_story());
        assert!(r.judged_its_hunks(from), "{story}");
        assert_eq!(r.holds(&branch, path).as_deref(), Some(SHORTER), "{story}");
        assert_eq!(r.holds(&wip, path), None, "{story}");
        assert_eq!(row["status"], json!("awaiting_ci"), "{story}");
    });
}

/// Checks that don't pass hold it: it stays on the round's branch, and the run
/// says so.
#[test]
fn what_an_earlier_step_wrote_is_held_by_its_checks() {
    deep(|| async {
        let r = Replay::first_round_landed().await;
        r.has_a_pull_request().await;
        let path = "src/cart/total.ts";
        // Its level changes, and no test says so.
        let (quiet, loud) = (
            "console.info(\"The total was rounded up\");\n",
            "console.error(\"The total was rounded up\");\n",
        );
        let branch = r.row()["branch"].as_str().unwrap().to_string();
        let wip = common::run_round::wip_branch(&branch);
        r.git
            .lock()
            .unwrap()
            .coderhelm_writes(&branch, (path, quiet), "SHOP-42: Total");
        let next = r.a_step_after((path, loud)).await;
        crate::passes::feedback::run(&r.state, next).await.unwrap();
        let (row, story) = (r.row(), r.whole_story());
        assert_eq!(r.holds(&branch, path).as_deref(), Some(quiet), "{story}");
        assert_eq!(r.holds(&wip, path).as_deref(), Some(loud), "{story}");
        let left = &row["round_incomplete"];
        assert_eq!(left["held"], json!(true), "{row:#}");
        assert_eq!(left["wip_branch"], json!(wip), "{row:#}");
        let why = left["reason"].to_string();
        assert!(why.contains("no test asserting"), "{why}");
    });
}

/// The same of planned work that the comment took up: it lands, and nothing of
/// it is left on a branch. Work that is still on the round's branch is the
/// person's to go on with first, and the round for the planned work waits.
#[test]
fn planned_work_waits_for_the_work_of_an_earlier_step() {
    use crate::passes::{proof, round, token_room};
    use common::run_round::{Round, TookUp, Tried};
    deep(|| async {
        for lands in [true, false] {
            let r = Replay::on_its_pull_request().await;
            let (path, half) = ("src/cart/half.ts", "export const half = 1;\n");
            let next = r.a_step_after((path, half)).await;
            let branch = r.row()["branch"].as_str().unwrap().to_string();
            let wip = common::run_round::wip_branch(&branch);
            let item = token_room::run_item(&r.state, TEAM, &r.run).await.unwrap();
            let mut first = Round::from_item(&item).unwrap();
            first.took_up = TookUp {
                planned: Some(Tried {
                    number: 2,
                    stalled: 0,
                }),
                ..Default::default()
            };
            if !lands {
                // It was there before the round began.
                first.base_sha = at(&r, &wip);
            }
            round::record(&r.state, TEAM, &r.run, &first).await;
            Box::pin(crate::passes::feedback::run(&r.state, next))
                .await
                .unwrap();
            let (row, story) = (r.row(), r.whole_story());
            let on = if lands { &branch } else { &wip };
            assert_eq!(r.holds(on, path).as_deref(), Some(half), "{story}");
            let status = if lands { "awaiting_ci" } else { "completed" };
            assert_eq!(row["status"], json!(status), "{story}");
            let owed = proof::is_owed(&r.state, TEAM, &r.run).await;
            assert_eq!(owed, !lands, "{row:#}");
            let left = r.branches().len();
            assert_eq!(left, if lands { 1 } else { 2 }, "{:?}", r.branches());
        }
    });
}

/// Another round begins on the branch an earlier one left. Its work gets a
/// branch of its own, unless it is on the pull request already; also when that
/// can't be told. What a person pushed on such a branch stays. While the branch
/// can't be made, nothing begins.
#[test]
fn work_an_earlier_round_left_gets_its_own_branch() {
    use crate::passes::round;
    deep(|| async {
        for way in ["left", "landed", "refused", "unread", "pushed"] {
            let r = Replay::on_its_pull_request().await;
            let file = ("src/cart/half.ts", "export const half = 1;\n");
            r.a_step_after(file).await;
            let branch = r.row()["branch"].as_str().unwrap().to_string();
            let wip = common::run_round::wip_branch(&branch);
            let left = at(&r, &wip);
            let aside = format!("{wip}-kept-{}", &left[..7]);
            {
                let mut g = r.git.lock().unwrap();
                match way {
                    "landed" => g.lands(&wip, &branch),
                    "refused" => g.refuses = Some("/git/refs"),
                    "unread" => g.refuses = Some(format!("{branch}...{left}").leak()),
                    // Kept before, and a person went on there.
                    "pushed" => {
                        g.refs.insert(format!("heads/{aside}"), left.clone());
                        g.somebody_writes(&aside, "src/cart/note.ts", "export {};\n");
                    }
                    _ => {}
                }
            }
            let theirs = (way == "pushed").then(|| at(&r, &aside));
            let github = r.github();
            let pr = r.on_the_pull(&github, &branch);
            let on = round::open_wip(&pr, "").await.map_err(|e| e.to_string());
            r.git.lock().unwrap().refuses = None;
            let story = r.whole_story();
            if way == "refused" {
                assert!(on.is_err(), "{story}");
                assert_eq!(at(&r, &wip), left, "{story}");
                continue;
            }
            assert_eq!(on, Ok(wip.clone()), "{story}");
            assert_eq!(at(&r, &wip), at(&r, &branch), "{way}: {story}");
            let kept = way != "landed";
            let there = r.holds(&aside, file.0);
            assert_eq!(there.as_deref(), kept.then_some(file.1), "{way}: {story}");
            // The run names it once.
            let named = ["left", "unread"].contains(&way);
            assert_eq!(story.contains(&aside), named, "{way}: {story}");
            if let Some(theirs) = theirs {
                assert_eq!(at(&r, &aside), theirs, "{story}");
            }
        }
    });
}

impl Replay {
    /// The comment the queue holds since `from`, when one was sent on.
    fn comes_back_since(&self, from: usize) -> Option<common::messages::FeedbackMessage> {
        let sent = self.aws.store.sent();
        let mut comments = sent[from..]
            .iter()
            .filter_map(|b| match serde_json::from_str(b) {
                Ok(WorkerMessage::Feedback(m)) => Some(m),
                _ => None,
            });
        comments.next_back()
    }
}

/// A round whose files can't be read is read once more, and lands when they
/// can; its coder isn't asked again. Else the run says that it is unfinished,
/// and on which branch its work is.
#[test]
fn a_round_that_cannot_be_read_goes_on() {
    deep(|| async {
        // What can't be read is the file's text before the round.
        for (mends, change) in [(true, "edits"), (true, "removes"), (false, "edits")] {
            let r = Replay::first_round_landed().await;
            r.has_a_pull_request().await;
            let path = "src/cart/summary.ts";
            let branch = r.row()["branch"].as_str().unwrap().to_string();
            let before = r.holds(&branch, path);
            assert!(before.is_some());
            let start = at(&r, &branch);
            let mut next = r.a_step_after((path, SHORTER)).await;
            let wip = common::run_round::wip_branch(&branch);
            if change == "removes" {
                let mut g = r.git.lock().unwrap();
                g.coderhelm_removes(&wip, path, "SHOP-42: Without it");
            }
            let after = r.holds(&wip, path);
            let unread: &'static str = format!("{path}?ref={start}").leak();
            r.git.lock().unwrap().refuses = Some(unread);
            let coders = || {
                let calls = r.calls.lock().unwrap();
                let coder = |c: &&Call| c.asked.contains("Keep replies SHORT");
                calls.iter().filter(coder).count()
            };
            let asked = coders();
            let mut steps = 0;
            loop {
                let from = r.aws.store.sent().len();
                crate::passes::feedback::run(&r.state, next).await.unwrap();
                let story = r.whole_story();
                assert_eq!(r.holds(&branch, path), before, "{change} {story}");
                assert_eq!(r.holds(&wip, path), after, "{change} {story}");
                let Some(again) = r.comes_back_since(from) else {
                    break;
                };
                steps += 1;
                assert_eq!(again.round_attempt, 1 + steps, "{change} {story}");
                assert_eq!(steps, 1, "{change} {story}");
                assert!(!again.checks_only.is_empty(), "{change} {story}");
                next = again;
                if mends {
                    r.git.lock().unwrap().refuses = None;
                    crate::passes::feedback::run(&r.state, next).await.unwrap();
                    break;
                }
            }
            r.git.lock().unwrap().refuses = None;
            let (row, story) = (r.row(), r.whole_story());
            assert_eq!(steps, 1, "{change} {story}");
            assert_eq!(coders(), asked + 1, "{change} {story}");
            if mends {
                assert_eq!(r.holds(&branch, path), after, "{change} {story}");
                continue;
            }
            let left = &row["round_incomplete"];
            assert_eq!(left["wip_branch"], json!(wip), "{row:#}");
            let why = left["reason"].to_string();
            assert!(why.contains("couldn't be read from GitHub"), "{why}");
            let notes = row["progress_notes"].to_string();
            assert!(!notes.contains("It saved no work"), "{notes}");
        }
    });
}

impl Replay {
    /// Its tests run when the comment names their command, and fail while
    /// `red` says so.
    fn runs_its_tests(&self, red: &Arc<std::sync::atomic::AtomicBool>) {
        let red = red.clone();
        self.aws.store.run_builds(
            move |_| match red.load(std::sync::atomic::Ordering::SeqCst) {
                true => (
                    1,
                    format!("FAIL {RED_TEST}\n Tests  1 failed | 2 passed (3)"),
                ),
                false => (0, " Tests  3 passed (3)".into()),
            },
        );
        self.git.lock().unwrap().gives_source = true;
    }

    /// How often the cloud's coder of a comment was asked.
    fn coders(&self) -> usize {
        let calls = self.calls.lock().unwrap();
        let coder = |c: &&Call| c.asked.contains("Keep replies SHORT");
        calls.iter().filter(coder).count()
    }
}

const RED_TEST: &str = "summary.test.ts names every line of the cart";

/// A step without a coder that finds its tests red lands nothing: the round's
/// next coder gets what was found, on the branch with the work. When no step is
/// left, the work is held.
#[test]
fn what_a_step_without_a_coder_finds_goes_to_the_coder() {
    use std::sync::atomic::{AtomicBool, Ordering};
    deep(|| async {
        for goes_on in [true, false] {
            let r = Replay::first_round_landed().await;
            r.has_a_pull_request().await;
            let path = "src/cart/summary.ts";
            let branch = r.row()["branch"].as_str().unwrap().to_string();
            let wip = common::run_round::wip_branch(&branch);
            let (start, before) = (at(&r, &branch), r.holds(&branch, path));
            let mut next = r.a_step_after((path, SHORTER)).await;
            next.review_body = "Say it shorter. `npm test` has to pass.".into();
            let red = Arc::new(AtomicBool::new(true));
            r.runs_its_tests(&red);
            // The step with its coder can't read what the round wrote.
            r.git.lock().unwrap().refuses = Some(format!("{path}?ref={start}").leak());
            let from = r.aws.store.sent().len();
            crate::passes::feedback::run(&r.state, next).await.unwrap();
            r.git.lock().unwrap().refuses = None;
            let next = r.comes_back_since(from).expect("it is read again");
            assert!(!next.checks_only.is_empty(), "{}", r.whole_story());
            if !goes_on {
                let record = r.row();
                let now = chrono::Utc::now();
                let kind = common::run_round::Kind::Feedback;
                let mut ends =
                    common::run_round::Round::start(kind, 1, &start, "Say it shorter.", false, now);
                ends.wip_branch = record["round"]["wip_branch"].as_str().unwrap().into();
                ends.idle = common::run_round::MAX_IDLE_STEPS;
                crate::passes::round::record(&r.state, TEAM, &r.run, &ends).await;
            }
            let (from, asked, jobs) = (r.aws.store.sent().len(), r.coders(), r.sandbox_jobs());
            crate::passes::feedback::run(&r.state, next).await.unwrap();
            let (row, story) = (r.row(), r.whole_story());
            assert!(r.sandbox_jobs() > jobs, "{story}");
            assert_eq!(r.coders(), asked, "{story}");
            assert_eq!(r.holds(&branch, path), before, "{story}");
            assert_eq!(r.holds(&wip, path).as_deref(), Some(SHORTER), "{story}");
            if !goes_on {
                assert!(r.comes_back_since(from).is_none(), "{story}");
                let left = &row["round_incomplete"];
                assert_eq!(left["held"], json!(true), "{row:#}");
                assert!(left["reason"].to_string().contains("FAILED"), "{row:#}");
                continue;
            }
            let next = r.comes_back_since(from).expect("its coder goes on");
            assert!(next.checks_only.is_empty(), "{story}");
            assert!(next.checks_found.contains(RED_TEST), "{story}");
            let mended = format!("// Every line of the cart.\n{SHORTER}");
            r.codes(&mended, "Name every line");
            red.store(false, Ordering::SeqCst);
            let from = r.called();
            crate::passes::feedback::run(&r.state, next).await.unwrap();
            let story = r.whole_story();
            assert!(r.was_asked(from, RED_TEST), "{story}");
            assert_eq!(r.holds(&branch, path), Some(mended), "{story}");
        }
    });
}

/// The coder mends what made its tests red, and they can't run again in that
/// step: a step of its own runs them, asks no coder, and lands the work. When
/// they can't run there either, the work is held. What the coder was asked to
/// change in the description is done in that step, and its reply says so.
#[test]
fn mended_work_waits_for_its_red_tests() {
    use std::sync::atomic::{AtomicBool, Ordering};
    deep(|| async {
        for runs in [true, false] {
            let r = Replay::first_round_landed().await;
            r.has_a_pull_request().await;
            let path = "src/cart/summary.ts";
            let branch = r.row()["branch"].as_str().unwrap().to_string();
            let before = r.holds(&branch, path);
            let mut next = r.a_step_after((path, SHORTER)).await;
            next.review_body = "Say it shorter. `npm test` has to pass.".into();
            let mended = format!("// Every line of the cart.\n{SHORTER}");
            r.git.lock().unwrap().gives_source = true;
            // Red once: the coder mends it, and no build gets the source after.
            let red = Arc::new(AtomicBool::new(true));
            let (git, coder, writes) = (r.git.clone(), r.coder.clone(), mended.clone());
            r.aws.store.run_builds(move |_| {
                if !red.swap(false, Ordering::SeqCst) {
                    return (0, " Tests  3 passed (3)".into());
                }
                git.lock().unwrap().gives_source = false;
                *coder.lock().unwrap() = vec![
                    (path, writes.clone(), "Name every line".into()),
                    (DESCRIPTION, format!("Say this: {MONDAY}"), String::new()),
                ];
                let said = format!("FAIL {RED_TEST}\n Tests  1 failed | 2 passed (3)");
                (1, said)
            });
            let (from, called) = (r.aws.store.sent().len(), r.called());
            crate::passes::feedback::run(&r.state, next).await.unwrap();
            let story = r.whole_story();
            assert!(r.was_asked(called, RED_TEST), "{story}");
            assert_eq!(r.holds(&branch, path), before, "{story}");
            let next = r.comes_back_since(from).expect("its tests run again");
            assert!(!next.checks_only.is_empty(), "{story}");
            assert!(next.checks_found.is_empty(), "{story}");
            assert!(!next.checks_open.red.is_empty(), "{story}");
            assert!(next.description_asks.changes[0].contains(MONDAY), "{story}");
            assert!(!r.description().contains(MONDAY), "{story}");

            r.git.lock().unwrap().gives_source = runs;
            let (from, asked, jobs) = (r.aws.store.sent().len(), r.coders(), r.sandbox_jobs());
            let called = r.called();
            crate::passes::feedback::run(&r.state, next).await.unwrap();
            let (row, story) = (r.row(), r.whole_story());
            assert_eq!(r.coders(), asked, "{story}");
            assert_eq!(r.sandbox_jobs() > jobs, runs, "{story}");
            // The description's writer is asked for it.
            let wanted = format!("change in the description\\n- Say this: {MONDAY}");
            assert!(r.was_asked(called, &wanted), "{story}");
            let reply = r.git.lock().unwrap().on_the_pull.clone();
            let added = format!("Updated the description:\n- Added: {MONDAY}");
            assert!(reply.contains(&added), "{reply} {story}");
            assert!(r.description().contains(MONDAY), "{}", r.description());
            if runs {
                assert_eq!(r.holds(&branch, path), Some(mended), "{story}");
                continue;
            }
            assert_eq!(r.holds(&branch, path), before, "{story}");
            assert!(r.comes_back_since(from).is_none(), "{story}");
            let left = &row["round_incomplete"];
            assert_eq!(left["held"], json!(true), "{row:#}");
            let why = left["reason"].to_string();
            assert!(why.contains("were red and couldn't run again"), "{why}");
        }
    });
}

/// A right file whose brackets a count gets wrong lands, and its coder gets no
/// turn to mend it.
#[test]
fn a_right_file_that_looks_off_lands() {
    deep(|| async {
        let r = Replay::first_round_landed().await;
        r.has_a_pull_request().await;
        let cloud = [("local_follow_choice", text("cloud"))];
        r.tables().set_run(TEAM, &r.run, &cloud).await.unwrap();
        let path = "src/cart/Note.tsx";
        let branch = r.row()["branch"].as_str().unwrap().to_string();
        let was = "export const Note = () => <div />;\n";
        r.git
            .lock()
            .unwrap()
            .coderhelm_writes(&branch, (path, was), "SHOP-42: Note");
        let ready = "export const Note = ({ ok }: Props) => (\n  <div>{ok && <p>It's ready</p>}</div>\n);\n";
        let off = crate::passes::syntax_check::validate_change(path, Some(was), ready);
        assert!(off.is_err());
        *r.coder.lock().unwrap() = vec![(path, ready.into(), "Say when it is ready".into())];
        let from = r.called();
        let asks = comment_on(&r, 2);
        crate::passes::feedback::run(&r.state, asks).await.unwrap();
        let story = r.whole_story();
        assert_eq!(r.holds(&branch, path).as_deref(), Some(ready), "{story}");
        assert!(
            !r.was_asked(from, "Checks before the push found"),
            "{story}"
        );
    });
}

/// Somebody changes the same file before a step without a coder lands: the
/// work was written on an older head, so the coder works again from the new one,
/// and that lands.
#[test]
fn a_step_without_a_coder_that_clashes_is_coded_again() {
    deep(|| async {
        let r = Replay::first_round_landed().await;
        r.has_a_pull_request().await;
        let path = "src/cart/summary.ts";
        let branch = r.row()["branch"].as_str().unwrap().to_string();
        let start = at(&r, &branch);
        let next = r.a_step_after((path, SHORTER)).await;
        r.git.lock().unwrap().refuses = Some(format!("{path}?ref={start}").leak());
        let from = r.aws.store.sent().len();
        crate::passes::feedback::run(&r.state, next).await.unwrap();
        let next = r.comes_back_since(from).expect("it is read again");
        assert!(!next.checks_only.is_empty(), "{}", r.whole_story());
        let theirs = format!("// By hand.\n{NOTED}");
        {
            let mut g = r.git.lock().unwrap();
            g.refuses = None;
            g.somebody_writes(&branch, path, &theirs);
        }
        let (from, asked) = (r.aws.store.sent().len(), r.coders());
        crate::passes::feedback::run(&r.state, next).await.unwrap();
        let story = r.whole_story();
        assert_eq!(r.coders(), asked, "{story}");
        assert_eq!(r.holds(&branch, path), Some(theirs.clone()), "{story}");
        let next = r.comes_back_since(from).expect("it is coded again");
        assert!(next.checks_only.is_empty(), "{story}");
        let again = format!("// By hand.\n{SHORTER}");
        r.codes(&again, "Say it shorter");
        let from = r.called();
        crate::passes::feedback::run(&r.state, next).await.unwrap();
        let story = r.whole_story();
        assert!(r.coders() > asked, "{story}");
        // Nothing of the round is on the branch it begins on.
        assert!(!r.was_asked(from, "Continuing this round"), "{story}");
        assert_eq!(r.holds(&branch, path), Some(again), "{story}");
    });
}

/// What holds from one look to the next is said once on the run.
#[test]
fn a_run_says_once_what_still_holds() {
    use crate::passes::round;
    deep(|| async {
        let r = Replay::first_round_landed().await;
        r.has_a_pull_request().await;
        let file = ("src/cart/half.ts", "export const half = 1;\n");
        let asked = r.a_step_after(file).await;
        let branch = r.row()["branch"].as_str().unwrap().to_string();
        let wip = common::run_round::wip_branch(&branch);
        let github = r.github();
        let pr = r.on_the_pull(&github, &branch);
        let kind = common::run_round::Kind::Feedback;
        for _ in 0..3 {
            assert!(round::planned_work_waits(&pr, &wip).await);
            let why = "what is there couldn't be read";
            let left =
                round::leaves_unfinished(&r.state, TEAM, &r.run, kind, why, Some(&asked)).await;
            assert_eq!(left, Some(true), "{}", r.whole_story());
        }
        let notes = r.row()["progress_notes"].to_string();
        for line in [
            "It waits for what an earlier round left",
            "round didn't finish",
        ] {
            assert_eq!(notes.matches(line).count(), 1, "{line}: {notes}");
        }
    });
}

/// A file that isn't text is named to the check of the comments, and lands
/// with the round.
#[test]
fn a_picture_taken_out_is_named_to_the_check() {
    deep(|| async {
        let r = Replay::first_round_landed().await;
        r.has_a_pull_request().await;
        let branch = r.row()["branch"].as_str().unwrap().to_string();
        let wip = common::run_round::wip_branch(&branch);
        let picture = "public/logo.png";
        let bytes: &[u8] = &[0x89, 0x50, 0x4e, 0x47, 0xff, 0xfe];
        {
            let mut g = r.git.lock().unwrap();
            g.coderhelm_puts(&branch, (picture, bytes), "SHOP-42: A picture");
        }
        let next = r.a_step_after(("src/cart/summary.ts", SHORTER)).await;
        {
            let mut g = r.git.lock().unwrap();
            g.coderhelm_removes(&wip, picture, "SHOP-42: Without it");
        }
        let from = r.called();
        crate::passes::feedback::run(&r.state, next).await.unwrap();
        let story = r.whole_story();
        let named = format!("`{picture}` is removed");
        assert!(r.was_asked(from, &named), "{story}");
        assert_eq!(r.holds(&branch, picture), None, "{story}");
    });
}

/// The checks read every file that lands: also when GitHub refuses the compare,
/// or lists only some of the files.
#[test]
fn every_file_that_lands_is_checked() {
    deep(|| async {
        for many in [false, true] {
            let r = Replay::first_round_landed().await;
            r.has_a_pull_request().await;
            // Its level changes, and no test says so.
            let path = "zz/total.ts";
            let (quiet, loud) = (
                "console.info(\"The total was rounded up\");\n",
                "console.error(\"The total was rounded up\");\n",
            );
            let branch = r.row()["branch"].as_str().unwrap().to_string();
            let wip = common::run_round::wip_branch(&branch);
            r.git
                .lock()
                .unwrap()
                .coderhelm_writes(&branch, (path, quiet), "SHOP-42: Total");
            let start = at(&r, &branch);
            let next = r.a_step_after((path, loud)).await;
            {
                let mut g = r.git.lock().unwrap();
                if many {
                    for n in 0..crate::clients::github::COMPARE_FILES_PAGE {
                        let file = format!("src/notes/{n:03}.ts");
                        let text = format!("export const note{n} = {n};\n");
                        g.coderhelm_writes(&wip, (&file, &text), "SHOP-42: A note");
                    }
                } else {
                    let compared: &'static str = format!("{start}...{wip}").leak();
                    g.refuses = Some(compared);
                }
            }
            crate::passes::feedback::run(&r.state, next).await.unwrap();
            r.git.lock().unwrap().refuses = None;
            let (row, story) = (r.row(), r.whole_story());
            assert_eq!(r.holds(&branch, path).as_deref(), Some(quiet), "{story}");
            assert_eq!(r.holds(&wip, path).as_deref(), Some(loud), "{story}");
            let left = &row["round_incomplete"];
            assert_eq!(left["held"], json!(true), "{row:#}");
            let why = left["reason"].to_string();
            assert!(why.contains("no test asserting"), "{why}");
        }
    });
}

/// A later step whose run can't be read comes again, and the round's branch
/// stays as it is. When it can't be sent on, the queue keeps it.
#[test]
fn a_step_that_cannot_read_its_round_comes_again() {
    use crate::passes::{comes_back, feedback};
    deep(|| async {
        for queue in [true, false] {
            let mut r = Replay::first_round_landed().await;
            r.has_a_pull_request().await;
            let path = "src/cart/summary.ts";
            let next = r.a_step_after((path, SHORTER)).await;
            let branch = r.row()["branch"].as_str().unwrap().to_string();
            let wip = common::run_round::wip_branch(&branch);
            let (was, head) = (r.holds(&branch, path), at(&r, &wip));
            let from = r.aws.store.sent().len();
            let url = r.state.config.feedback_queue_url.clone();
            if !queue {
                r.state.config.feedback_queue_url = String::new();
            }
            // The step begins, and then its run can't be read.
            let store = r.aws.store.clone();
            let unread = move || store.fail_reads("runs", TEAM);
            r.git.lock().unwrap().meanwhile = Some(("GET pulls/1".into(), Box::new(unread)));
            let (done, again) = comes_back::watched(feedback::run(&r.state, next.clone())).await;
            r.aws.store.reads_work_again();
            r.state.config.feedback_queue_url = url;
            let story = r.whole_story();
            assert!(r.git.lock().unwrap().meanwhile.is_none(), "{story}");
            assert_eq!(done.is_ok(), queue, "{story}");
            assert_eq!(again, !queue, "{story}");
            assert_eq!(at(&r, &wip), head, "{story}");
            assert_eq!(r.holds(&branch, path), was, "{story}");
            let sent = r.comes_back_since(from);
            assert_eq!(sent.is_some(), queue, "{story}");
            let next = sent.unwrap_or(next);
            assert_eq!(next.round_attempt, 1, "{story}");
            feedback::run(&r.state, next).await.unwrap();
            let story = r.whole_story();
            assert_eq!(r.holds(&branch, path).as_deref(), Some(SHORTER), "{story}");
        }
    });
}

/// When the run's messages can't be read, nobody can say whether a text quotes
/// one: GitHub gets CoderHelm's own sentence.
#[test]
fn a_message_that_cannot_be_read_isnt_quoted_either() {
    use crate::passes::local_run::land;
    use crate::passes::words;
    deep(|| async {
        let r = Replay::first_round_landed().await;
        let said = SAID;
        let runs = &r.state.config.runs_table_name;
        let word = wrote(said);
        let kept = common::steer::append(&r.state.dynamo, runs, TEAM, &r.run, &word);
        kept.await.unwrap();
        let commit = |message: &str| AcceptedCommit {
            message: message.into(),
            files: Vec::new(),
        };
        let mut work = Accepted {
            commits: vec![commit(said), commit("Trim the note")],
            ..Default::default()
        };
        r.aws.store.fail_reads("runs", TEAM);
        let mut unread = work.clone();
        land::in_own_words(&r.state, TEAM, &r.run, &mut unread).await;
        assert!(unread
            .commits
            .iter()
            .all(|c| c.message == words::PLAIN_COMMIT));
        r.aws.store.reads_work_again();
        land::in_own_words(&r.state, TEAM, &r.run, &mut work).await;
        assert_eq!(work.commits[0].message, words::PLAIN_COMMIT);
        assert_eq!(work.commits[1].message, "Trim the note");
    });
}

/// The first read fails and the one before the reply works: the coder's own
/// account is what the round says, and the run's page says that its coder
/// worked without the messages.
#[test]
fn a_round_says_that_it_could_not_read_the_messages() {
    use crate::passes::{feedback, words};
    deep(|| async {
        for mends in [true, false] {
            let r = Replay::first_round_landed().await;
            r.has_a_pull_request().await;
            let cloud = [("local_follow_choice", text("cloud"))];
            r.tables().set_run(TEAM, &r.run, &cloud).await.unwrap();
            r.codes(SHORTER, "Trim the note");
            let from = r.called();
            r.aws.store.fail_field_reads("runs", TEAM, "steer");
            let (calls, store) = (r.calls.clone(), r.aws.store.clone());
            let mending = tokio::spawn(async move {
                let coder = |c: &Call| c.asked.contains("Keep replies SHORT");
                while !(mends && calls.lock().unwrap()[from..].iter().any(coder)) {
                    tokio::time::sleep(std::time::Duration::from_millis(2)).await;
                }
                store.reads_work_again();
            });
            feedback::run(&r.state, comment_on(&r, 2)).await.unwrap();
            mending.abort();
            r.aws.store.reads_work_again();
            let story = r.whole_story();
            let notes = r.row()["progress_notes"].to_string();
            assert!(notes.contains(words::WITHOUT_IT), "{story}");
            let calls = r.calls.lock().unwrap()[from..].to_vec();
            let plain = calls
                .iter()
                .any(|c| c.asked.contains(feedback::PLAIN_ACCOUNT));
            assert_eq!(plain, !mends, "{story}");
        }
    });
}

/// What the run's later steps write on the pull request passes no message on
/// either: a review brought up to date, why a round changed files outside the
/// plan, and where a fix belongs instead.
#[test]
fn a_message_isnt_quoted_by_what_is_written_later() {
    use crate::passes::{feedback, habits_check, review_verdict, words};
    deep(|| async {
        let r = Replay::first_round_landed().await;
        r.has_a_pull_request().await;
        let runs = &r.state.config.runs_table_name;
        let word = wrote(SAID);
        let kept = common::steer::append(&r.state.dynamo, runs, TEAM, &r.run, &word);
        kept.await.unwrap();
        r.git.lock().unwrap().own_review = Some("What I said before.".into());
        let gh = crate::clients::github::GitHubClient::new(
            &r.state.secrets.github_app_id,
            &r.state.secrets.github_private_key,
            4242,
            &r.state.http,
        )
        .unwrap();
        let told = words::told(&r.state, TEAM, &r.run).await;
        let review: common::messages::ReviewMessage = serde_json::from_value(json!({
            "team_id": TEAM, "installation_id": 7, "repo_owner": "fernway",
            "repo_name": "shop", "pr_number": 1, "head_sha": "abcdef1234", "label": ""}))
        .unwrap();
        let body = format!("One note. {SAID}");
        let body = (body.as_str(), "Plain.");
        review_verdict::refresh_standing(&gh, &review, "abcdef1234", body, &told).await;
        let now = r.git.lock().unwrap().own_review.clone().unwrap();
        assert!(now.contains("One note. what was asked for"), "{now}");
        assert!(!now.contains(SAID), "{now}");

        let files = [("src/cart/total.ts".to_string(), format!("Asked: {SAID}"))];
        habits_check::record_outside(&gh, "fernway", "shop", 1, &files, &told).await;
        let body = r.git.lock().unwrap().pull.as_ref().unwrap().body.clone();
        assert!(body.contains("src/cart/total.ts"), "{body}");
        assert!(body.contains("Asked: what was asked for"), "{body}");
        assert!(!body.contains(SAID), "{body}");

        // The run keeps why as it was said; the pull request doesn't say it.
        let place = "the price list";
        let round = comment_on(&r, 2);
        let on_it = feedback::keep_code_with_outside(&r.state, &gh, &round, place, SAID)
            .await
            .unwrap();
        let story = r.whole_story();
        assert!(on_it, "{story}");
        let kept = r.row()["fix_decision"].to_string();
        assert!(kept.contains(SAID), "{kept}");
        // A pull request that isn't there has no code to keep.
        let mut gone = comment_on(&r, 2);
        gone.pr_number = 99;
        let on_it = feedback::keep_code_with_outside(&r.state, &gh, &gone, place, SAID).await;
        assert!(matches!(on_it, Ok(false)), "{}", r.whole_story());
        let body = r.git.lock().unwrap().pull.as_ref().unwrap().body.clone();
        assert!(body.contains(place) && !body.contains(SAID), "{body}");

        let from = r.called();
        let pr = feedback::OwnPr {
            team_id: TEAM,
            run_id: &r.run,
            owner: "fernway",
            repo: "shop",
            pr_number: 1,
        };
        let closed = feedback::close_own_pr_outside(&r.state, &gh, &pr, place, SAID).await;
        assert!(closed, "{}", r.whole_story());
        let report = r.row()["outside_change_report"].to_string();
        assert!(report.contains(SAID), "{report}");
        let calls = r.calls.lock().unwrap()[from..].to_vec();
        let note = calls
            .iter()
            .find(|c| c.asked.contains("Closing this pull request"));
        let note = &note.expect("the closing note").asked;
        assert!(!note.contains(SAID), "{note}");
    });
}

/// A team that keeps the plan's files on the branch: they pass no message on.
#[test]
fn a_message_isnt_quoted_by_the_plans_files() {
    deep(|| async {
        let r = Replay::new().await;
        let on = [
            ("pk", json!(TEAM)),
            ("sk", json!("SETTINGS#WORKFLOW")),
            ("commit_openspec", json!(true)),
        ];
        r.aws.store.put("settings", &on);
        let plan = good_plan().replace(
            "The summary lists item names only.",
            &format!("The summary lists item names only. {SAID}"),
        );
        *r.plan.lock().unwrap() = plan;
        let mut first = r.ticket(None);
        first.words = vec![wrote(SAID)];
        r.step(first).await;
        let branch = r.branches().first().cloned().expect("a branch");
        let file = "openspec/changes/shop-42/proposal.md";
        let story = r.whole_story();
        let has = r.holds(&branch, file).unwrap_or_else(|| panic!("{story}"));
        assert!(has.contains("item names only. what was asked for"), "{has}");
        assert!(!has.contains(SAID), "{has}");
    });
}

/// The same in the cloud: CI's round there, and the run's own review.
#[test]
fn a_message_on_the_pull_request_counts_in_the_clouds_rounds() {
    deep(|| async {
        for ci in ["failure", "success"] {
            let mut r = Replay::asked_twice("Make it blue", "Make it red after all").await;
            // The cloud checks and reviews its last work itself.
            let cloud = [
                ("local_follow_choice", text("cloud")),
                ("local_trust", text("")),
            ];
            r.tables().set_run(TEAM, &r.run, &cloud).await.unwrap();
            r.ci_ended(ci).await;
            let from = r.called();
            r.taken = r.aws.store.sent().len();
            let WorkerMessage::Resume(resume) = r.resume() else {
                unreachable!()
            };
            Box::pin(crate::passes::resume::run(&r.state, resume))
                .await
                .unwrap();
            r.go_on().await;
            let calls = r.calls.lock().unwrap()[from..].to_vec();
            let what = match ci {
                "failure" => "Implement",
                _ => "Review the implementation",
            };
            let asked = calls.iter().find(|c| c.asked.contains(what));
            let asked = asked.unwrap_or_else(|| panic!("{ci}: {}", r.whole_story()));
            blue_then_red(&asked.asked);
        }
    });
}

/// Finished code is taken up again in the cloud: a machine would start from
/// the base. The step that ended right after it was given them, or a machine
/// that took the round and went away, leaves them to be coded.
#[test]
fn a_message_nobody_coded_yet_is_coded_by_the_next_step() {
    for (by, left) in [("cloud", "implement"), ("local:mbp", "implement_started")] {
        deep(move || async move {
            let r = Replay::new().await;
            r.step(r.ticket(None)).await;
            let branch = r.branches().first().cloned().expect("a branch");
            let summary = "src/cart/summary.ts";
            let made = (summary, NOTED);
            let said = "Show the gift note";
            {
                let mut git = r.git.lock().unwrap();
                git.coderhelm_writes(&branch, made, said);
            }
            let usage = crate::models::TokenUsage::default();
            let run = r.run.clone();
            r.ready_machine().await;
            // The run as that step or machine left it.
            let mut word = wrote("Show it in italics");
            word.picked_at = "2026-12-27T14:00:00Z".into();
            word.picked_by = by.into();
            let words = serde_json::to_string(&[word]).unwrap();
            let one = aws_sdk_dynamodb::types::AttributeValue::N("1".into());
            let sets = [
                ("status", text("running")),
                ("steer", text(&words)),
                ("steer_v", one),
                ("plan_on_branch", text(&branch)),
            ];
            r.tables().set_run(TEAM, &run, &sets).await.unwrap();
            crate::passes::save_checkpoint(&r.state, TEAM, &run, left, &branch, 0, &usage).await;
            let from = r.called();
            let mut goes_on = r.ticket(Some(ANA));
            goes_on.continuation_run_id = Some(run);
            goes_on.model_retries = 1;
            r.step(goes_on).await;
            assert!(r.brief(1).await.is_none(), "{by}: {}", r.whole_story());
            let asked = r.coder_asked(from).join("\n");
            assert!(asked.contains("Show it in italics"), "{by}: {}", r.story());
            let on = r.row()["plan_on_branch"].clone();
            assert_eq!(on, json!(branch), "{by}: {}", r.story());
            let kept = r.git.lock().unwrap().read(&branch, summary);
            assert_eq!(kept.as_deref(), Some(NOTED), "the code is gone");
        });
    }
}

/// The fix of an open pull request that doesn't land leaves the message to
/// be followed; the one that lands follows it.
#[test]
fn a_message_counts_as_followed_once_the_fix_landed() {
    deep(|| async {
        let mut r = Replay::new().await;
        r.step(r.ticket(None)).await;
        let branch = r.branches().first().cloned().expect("a branch");
        let pulls = [
            ("branch", text(&branch)),
            ("pr_url", text("https://github.com/fernway/shop/pull/1")),
            (
                "pr_number",
                aws_sdk_dynamodb::types::AttributeValue::N("1".into()),
            ),
        ];
        r.tables().set_run(TEAM, &r.run, &pulls).await.unwrap();
        let usage = crate::models::TokenUsage::default();
        let done = crate::passes::save_checkpoint(&r.state, TEAM, &r.run, "pr", &branch, 0, &usage);
        done.await;
        let to: &'static str = format!("/git/refs/heads/{branch}").leak();
        {
            let mut g = r.git.lock().unwrap();
            let made = ("src/cart/summary.ts", NOTED);
            g.coderhelm_writes(&branch, made, "Show the gift note");
            g.pull = Some(pull("Show the gift note", &branch, false));
            g.ci = Some("failure");
            g.refuses = Some(to);
        }
        r.codes(SHORTER, "Show the note");
        let from = r.called();
        r.retries_in("failed", |m| m.words = vec![wrote("Show it in italics")])
            .await;
        let asked = r.coder_asked(from).join("\n");
        assert!(asked.contains("Show it in italics"), "{}", r.whole_story());
        let word = r.messages().remove(0);
        assert!(word.unread(), "{word:?}\n{}", r.whole_story());

        r.git.lock().unwrap().refuses = None;
        r.retries("failed").await;
        let word = r.messages().remove(0);
        assert!(word.coded, "{word:?}\n{}", r.whole_story());
        assert!(!word.done_at.is_empty(), "{word:?}");
        let kept = r.git.lock().unwrap().read(&branch, "src/cart/summary.ts");
        assert_eq!(kept.as_deref(), Some(SHORTER), "{}", r.whole_story());
    });
}

/// The new plan ended in a question before it was there: the Retry still
/// makes it on the code there is, and says why it asks.
#[test]
fn a_message_that_changes_the_plan_keeps_the_code_when_planning_stops() {
    deep(|| async {
        let mut r = Replay::waits_for_a_yes().await;
        r.says_yes().await;
        let branch = r.branches().first().cloned().expect("a branch");
        {
            let mut git = r.git.lock().unwrap();
            let made = ("src/cart/summary.ts", NOTED);
            git.coderhelm_writes(&branch, made, "Show the gift note");
        }
        let usage = crate::models::TokenUsage::default();
        let (at_code, started) = (at(&r, &branch), "implement_started");
        crate::passes::save_checkpoint(&r.state, TEAM, &r.run, started, &branch, 0, &usage).await;
        r.planner_asks();
        r.retries_in("failed", |m| {
            m.words = vec![wrote("Show it above the price")]
        })
        .await;
        assert_eq!(r.row()["plan_on_branch"], json!(branch), "{}", r.story());
        *r.plan.lock().unwrap() = good_plan();
        r.retries("failed").await;
        assert_eq!(r.row()["status"], json!("needs_input"), "{}", r.story());
        let asked: Value = serde_json::from_str(r.row()["questions"].as_str().unwrap()).unwrap();
        let why = &asked["questions"][0]["why"];
        assert_eq!(why, common::foryou::PLAN_CHANGED, "{asked}");
        let read = r.planner_asked();
        assert!(read.contains(ON_BRANCH), "{read}");
        still_on(&r, &branch, &at_code);
    });
}

/// "Mark flaky" and "Try a fix" on a voyage's item: the coder is told, beside
/// the plan there is, and CoderHelm's own instruction is nobody's message.
#[test]
fn a_voyages_fix_round_is_told_what_to_do() {
    use crate::passes::voyage_run::Ports;
    use common::voyage_run::replan::Effect;
    for flaky in [true, false] {
        deep(move || async move {
            let mut r = Replay::new().await;
            r.step(r.ticket(None)).await;
            let failed = [
                ("status", text("failed")),
                ("current_pass", text("implement")),
            ];
            r.tables().set_run(TEAM, &r.run, &failed).await.unwrap();
            let v = json!({
                "id": "v1", "title": "Gift notes", "state": "running",
                "owner": ANA, "owner_name": "Ana Moreau", "settings": {},
                "created_at": "2026-12-07T14:02:11Z",
                "milestones": [{"id": "m1", "n": 1, "title": "Show the note",
                    "end_check": {"kind": "requests_staging"}}],
                "items": [{"id": "a", "n": "1.1", "key": "SHOP-42", "milestone_id": "m1",
                    "title": "Show the gift note", "repo": "fernway/shop", "order": 1,
                    "state": "running", "run_id": r.run}],
            });
            let v: common::voyage::Voyage = serde_json::from_value(v).unwrap();
            let presses = match flaky {
                true => Effect::MarkFlaky {
                    item_id: "a".into(),
                },
                false => Effect::FixRound {
                    item_id: "a".into(),
                    note: "The currency is wrong in the snapshot".into(),
                    by: ANA.into(),
                    by_name: "Ana Moreau".into(),
                },
            };
            let before = r.aws.store.sent().len();
            let live = crate::passes::voyage_run_live::Live::new(&r.state);
            // Somebody decided something else about the item since.
            for (at, by, name, item) in [
                ("2026-12-27T10:00:00Z", ANA, "Ana Moreau", "a"),
                ("2026-12-27T11:00:00Z", "USER#bo", "Bo Lindqvist", "a"),
                ("2026-12-27T12:00:00Z", "USER#cy", "Cy Park", "b"),
            ] {
                let d = json!({"id": "", "kind": "setting", "text": "SHOP-42: pressed",
                    "by": by, "by_name": name, "at": at, "affects": [item]});
                let d = serde_json::from_value(d).unwrap();
                common::voyage_store::add_decision(&live.store, TEAM, "v1", d)
                    .await
                    .unwrap();
            }
            live.effect(TEAM, &v, &presses).await.unwrap();
            drop(live);
            let sent = r.aws.store.sent().split_off(before);
            let Ok(WorkerMessage::Ticket(mut again)) = serde_json::from_str(&sent[0]) else {
                panic!("not the ticket: {sent:?}")
            };
            let named = r.ticket(None);
            (again.repo_owner, again.repo_name) = (named.repo_owner, named.repo_name);
            let retried = [("status", text("retried"))];
            r.tables().set_run(TEAM, &r.run, &retried).await.unwrap();
            r.run = again.new_run_id.clone().unwrap();
            let (plans, from) = (r.plans(), r.called());
            r.step(again).await;
            assert_eq!(r.plans(), plans, "{}", r.story());
            let asked = r.coder_asked(from).join("\n");
            let told: &[&str] = match flaky {
                true => &[
                    "Mark that test as skipped",
                    "file a follow-up to fix the test",
                ],
                false => &["The currency is wrong in the snapshot"],
            };
            for t in told {
                assert!(asked.contains(t), "{t}: {}", r.story());
            }
            let word = r.messages().remove(0);
            assert_eq!(word.is_own(), flaky);
            let name = if flaky { "" } else { "Ana Moreau" };
            assert_eq!(word.by_name, name);
        });
    }
}

/// A run that stopped while it planned: a Retry's planner still gets what
/// was written to the run before.
#[test]
fn a_message_outlives_a_run_that_stopped_while_planning() {
    deep(|| async {
        let mut r = Replay::new().await;
        let mut first = r.ticket(None);
        first.words = vec![wrote("Show it in italics")];
        r.planner_asks();
        r.step(first).await;
        let ended = [("status", text("failed")), ("current_pass", text("plan"))];
        r.tables().set_run(TEAM, &r.run, &ended).await.unwrap();
        let item = r.row();
        assert!(
            item["steer"].as_str().unwrap_or("").contains("italics"),
            "{}",
            r.story()
        );
        let left = common::steer::left_over_of(
            &r.state.dynamo,
            &r.state.config.runs_table_name,
            (TEAM, &r.run),
            false,
        );
        let left = left.await.unwrap();
        r.run = ulid::Ulid::new().to_string();
        let mut again = r.ticket(None);
        again.words = left;
        r.step(again).await;
        let read = r.planner_asked();
        assert!(read.contains("Show it in italics"), "{read}");
    });
}

/// One read of the approved plan that fails doesn't make it gone.
#[test]
fn a_plan_that_cannot_be_read_once_is_still_the_approved_one() {
    deep(|| async {
        let mut r = Replay::waits_for_a_yes().await;
        let (plans, store) = (r.plans(), r.aws.store.clone());
        store.fail_object_reads("/tasks.md");
        let held = store.stop_object_read("/tasks.md");
        let works = async {
            held.came.notified().await;
            held.go.notify_one();
            tokio::time::sleep(std::time::Duration::from_millis(500)).await;
            store.works_again();
        };
        tokio::join!(r.says_yes(), works);
        assert_ne!(r.row()["status"], json!("needs_input"), "{}", r.story());
        assert_eq!(r.plans(), plans, "it planned anew\n{}", r.story());
        assert_eq!(r.branches().len(), 1, "it codes\n{}", r.story());
    });
}

/// A voyage keeps the yes given on its page before the run goes on: with the
/// plan gone, neither that yes nor its milestone's lets the new plan through.
#[test]
fn a_voyages_yes_is_not_for_a_plan_nobody_saw() {
    use common::voyage::{PlanApproval, Voyage};
    use common::voyage_run::gates::{PlanShape, PlanYes};
    deep(|| async {
        for milestone in [false, true] {
            let r = Replay::new().await;
            let live = crate::passes::voyage_run_live::Live::new(&r.state);
            let v = json!({
                "id": "v1", "title": "Gift notes", "state": "running",
                "owner": ANA, "owner_name": "Ana Moreau", "settings": {},
                "created_at": "2026-12-07T14:02:11Z",
                "milestones": [{"id": "m1", "n": 1, "title": "Show the note",
                    "end_check": {"kind": "requests_staging"}}],
                "items": [{"id": "a", "n": "1.1", "key": "SHOP-42", "milestone_id": "m1",
                    "title": "Show the gift note", "repo": "fernway/shop", "order": 1,
                    "state": "running"}],
            });
            let mut v: Voyage = serde_json::from_value(v).unwrap();
            v.settings.plan_approval = if milestone {
                PlanApproval::MilestoneFirst
            } else {
                PlanApproval::Every
            };
            common::voyage_store::save_new(&live.store, TEAM, &v)
                .await
                .unwrap();
            let in_voyage = |m: &mut TicketMessage| m.voyage_item = Some("v1/a".into());
            let mut first = r.ticket(None);
            in_voyage(&mut first);
            r.step(first).await;
            r.asks_for_a_yes();
            let yes = PlanYes {
                scope: if milestone { "m1" } else { "a" }.into(),
                milestone,
                item_id: "a".into(),
                shape: PlanShape::of("fernway/shop", 50, &["src/cart/summary.ts".to_string()]),
                by: ANA.into(),
                by_name: "Ana Moreau".into(),
                at: "2026-12-07T15:00:00Z".into(),
                card_id: String::new(),
            };
            common::voyage_run::rows::put_yes(&live.store, TEAM, "v1", &yes)
                .await
                .unwrap();
            drop(live);
            let mut r = r;
            r.plan_is_replaced().await;
            r.says_yes_in(in_voyage).await;
            let asked = r.asks_for_a_yes();
            assert_eq!(asked["why"], common::foryou::PLAN_GONE);
            // Its own page shows the plan as waiting too.
            let live = crate::passes::voyage_run_live::Live::new(&r.state);
            let v = common::voyage_store::load(&live.store, TEAM, "v1").await;
            let item = v.unwrap().unwrap().items.remove(0);
            assert_eq!(item.state, common::voyage::ItemState::AwaitingApproval);
            // Retry takes that plan up and still asks; its own yes codes it.
            let plans = r.plans();
            r.retries_in("retried", in_voyage).await;
            r.asks_for_a_yes();
            r.says_yes_in(in_voyage).await;
            assert_ne!(r.row()["status"], json!("needs_input"), "{}", r.story());
            assert_eq!(r.branches().len(), 1, "it codes now\n{}", r.story());
            assert_eq!(r.plans(), plans, "the approved plan is the one coded");
        }
    });
}

/// The plan that was approved can't be found any more: the new one is shown
/// and asked about, and nothing is coded before a yes to it.
#[test]
fn a_new_plan_in_place_of_the_approved_one_asks_again() {
    deep(|| async {
        // Also when the ticket's plan was approved in a run before, or its
        // record no longer says that the plan comes first.
        for (approved_at, plan_first) in [(0, true), (1, true), (0, false)] {
            let mut r = Replay::waits_for_a_yes().await;
            let settings = r.state.config.settings_table_name.clone();
            let db = r.state.dynamo.clone();
            let given = common::foryou::read_given(&db, &settings, TEAM, "SHOP-42").await;
            let given = common::foryou::Given {
                approved_at,
                plan_first,
                ..given.unwrap()
            };
            let put = common::foryou::put_given(&db, &settings, TEAM, &given);
            put.await.unwrap();
            r.plan_is_replaced().await;
            r.says_yes().await;
            let asked = r.asks_for_a_yes();
            assert_eq!(asked["question"], common::foryou::PLAN_QUESTION);
            assert_eq!(asked["why"], common::foryou::PLAN_GONE);
            let plans = r.plans();
            r.says_yes().await;
            assert_ne!(r.row()["status"], json!("needs_input"), "{}", r.story());
            assert_eq!(r.branches().len(), 1, "it codes now\n{}", r.story());
            assert_eq!(r.plans(), plans, "the approved plan is the one coded");
        }
    });
}

/// A yes written on the ticket is told once where to give it, and starts no
/// run.
#[test]
fn a_yes_on_the_ticket_is_told_where_to_approve() {
    deep(|| async {
        let r = Replay::waits_for_a_yes().await;
        let sent = r.aws.store.sent().len();
        let said = || r.git.lock().unwrap().said.clone();
        let before = said().len();
        for _ in 0..2 {
            let mut start = r.ticket(None);
            start.source = TicketSource::Github;
            start.issue_number = 7;
            let comment = common::messages::JiraCommentMessage {
                team_id: TEAM.into(),
                installation_id: 7,
                ticket_id: "SHOP-42".into(),
                run_id: r.run.clone(),
                run_status: "needs_input".into(),
                author: "ana-moreau".into(),
                comment: "Looks good, go ahead".into(),
                action: Some(Box::new(WorkerMessage::Ticket(start))),
                resumes: Some(false),
                ..Default::default()
            };
            let read = crate::passes::jira_comment::run(&r.state, comment);
            Box::pin(read).await.unwrap();
        }
        let now = said();
        assert_eq!(now.len(), before + 1, "{now:?}");
        let last = now.last().unwrap();
        assert!(last.contains("approved on the run's page"), "{last}");
        // An address with the run's id is taken out of text on GitHub.
        let find = common::start_work::find_the_issues_run();
        assert!(last.contains(&find), "{last}");
        assert_eq!(r.aws.store.sent().len(), sent, "a run was started");
        r.asks_for_a_yes();
    });
}

/// The Jira app's stand-in: the comments it was asked to write.
async fn jira_app(r: &Replay) -> Arc<Mutex<Vec<Value>>> {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/comment", listener.local_addr().unwrap());
    r.aws.store.put(
        "jira-config",
        &[
            ("pk", json!(TEAM)),
            ("sk", json!("JIRA#config")),
            ("add_comment_url", json!(url)),
        ],
    );
    let wrote = Arc::new(Mutex::new(Vec::new()));
    let kept = wrote.clone();
    tokio::spawn(async move {
        while let Ok((mut sock, _)) = listener.accept().await {
            let Some((_, _, body)) = read_request(&mut sock).await else {
                continue;
            };
            let id = {
                let mut kept = kept.lock().unwrap();
                kept.push(serde_json::from_slice(&body).unwrap());
                (10_000 + kept.len()).to_string()
            };
            let made = json!({ "id": id }).to_string();
            answer(&mut sock, 200, "application/json", &made).await;
        }
    });
    wrote
}

/// What looks like a secret in a text of a run reaches neither GitHub nor the
/// ticket, a commit's message included; the run's page says once that
/// something was left out, never what. A text without one says nothing.
#[test]
fn a_secret_in_a_runs_texts_is_left_out() {
    use common::left_out::{LEFT_OUT, PAGE_LINE};
    deep(|| async {
        // Built here, so no file holds one.
        let token = format!("{}_{}", "ghp", "R8kq2ZxV7mWb4Lt9Nc3Yf6Hd1Ps5Jg0Ae8Uo");
        for held in [false, true] {
            let r = Replay::first_round_landed().await;
            let wrote = jira_app(&r).await;
            let gh = crate::clients::github::GitHubClient::new(
                &r.state.secrets.github_app_id,
                &r.state.secrets.github_private_key,
                4242,
                &r.state.http,
            )
            .unwrap();
            let words = match held {
                true => format!("Signs in with {token} now"),
                false => "Signs in with 5140682c224b0d3a22bfd597aa11bb22cc33dd44 now".to_string(),
            };
            let base = r.git.lock().unwrap().base.clone();
            let mut commits = vec![];
            for _ in 0..2 {
                let run = Some((TEAM.to_string(), r.run.clone()));
                let writes = async {
                    let parents = [base.clone()];
                    let made = gh
                        .put_commit("fernway", "shop", &words, &base, &parents)
                        .await;
                    commits.push(made.unwrap());
                    let said = gh.create_issue_comment("fernway", "shop", 7, &words).await;
                    said.unwrap();
                    let say = common::conversation::Say::note("note", words.clone());
                    let on = crate::passes::conversation::jira(
                        &r.state, TEAM, "SHOP-42", say, "note", "Note",
                    );
                    Box::pin(on).await.unwrap();
                };
                crate::passes::run_stop::watched(&r.state, run, writes).await;
            }
            let want = words.replace(&token, LEFT_OUT);
            assert_eq!(commits.len(), 2);
            for sha in &commits {
                let at = format!("/repos/fernway/shop/git/commits/{sha}");
                let made = r.git.lock().unwrap().answer("GET", &at, b"").1;
                assert_eq!(made["message"], json!(want));
            }
            let said = r.git.lock().unwrap().said.clone();
            assert!(said.ends_with(&[want.clone(), want.clone()]), "{said:?}");
            let on_ticket = wrote.lock().unwrap().clone();
            assert!(!on_ticket.is_empty());
            for c in &on_ticket {
                // A ticket is told no commit hashes, so that text is shorter there.
                let there = c["comment"].as_str().unwrap();
                assert!(there.starts_with("Signs in with"), "{c}");
                assert_eq!(there.contains(LEFT_OUT), held, "{c}");
            }
            let page = r.row()["progress_notes"].to_string();
            assert_eq!(page.matches(PAGE_LINE).count(), usize::from(held), "{page}");
            assert!(!page.contains(&token), "{page}");
        }
    });
}

/// A status on GitHub holds its text once more in a hidden marker, as JSON.
/// A value in quotes and a private key are left out of the whole comment, and
/// the same status said again, by a step that reads the thread, writes nothing.
#[test]
fn a_secret_is_left_out_of_a_statuss_marker_too() {
    use common::conversation::{read_marker, Say};
    use common::left_out::LEFT_OUT;
    deep(|| async {
        // Built here, so no file holds one.
        let value = format!("{}{}", "q7Rk2ZxV9mWb4Lt8Nc3Y", "f6Hd1Ps5Jg0Ae7Uo2Kz4");
        let line = format!("MIIEowIBAAKCAQEA{value}{value}");
        let key = format!(
            "-----BEGIN {k}-----\n{line}\n-----END {k}-----",
            k = "PRIVATE KEY"
        );
        for (n, text, secret) in [
            (
                0,
                format!("The setup has apiKey = \"{value}\" in it."),
                value,
            ),
            (2, format!("The setup has this:\n{key}\nin it."), line),
        ] {
            let r = Replay::first_round_landed().await;
            let before = r.git.lock().unwrap().said.len();
            // Each step reads the thread anew.
            for step in [n, n + 1] {
                let gh = crate::clients::github::GitHubClient::new(
                    &r.state.secrets.github_app_id,
                    &r.state.secrets.github_private_key,
                    4300 + step,
                    &r.state.http,
                )
                .unwrap();
                let say = Say::status("setup", text.clone());
                crate::passes::conversation::github(&gh, "fernway", "shop", 7, say)
                    .await
                    .unwrap();
            }
            let said = r.git.lock().unwrap().said.clone();
            assert_eq!(said.len(), before + 1, "{said:?}");
            let raw = said.last().unwrap();
            assert!(!raw.contains(&secret), "{raw}");
            let kept = read_marker(raw).expect("the marker is whole");
            assert!(kept.parts[0].body.contains(LEFT_OUT), "{raw}");
            // Once in sight, and once more in the marker at least.
            assert!(raw.matches(LEFT_OUT).count() >= 2, "{raw}");
        }
    });
}

/// On a Jira ticket a yes is answered in a comment of its own that links the
/// run's page, once for the comments of the same hour, and starts no run.
#[test]
fn a_yes_on_a_jira_ticket_is_told_where_to_approve() {
    use aws_sdk_dynamodb::types::AttributeValue;
    use common::ticket_comments::{self as tc, Store};
    deep(|| async {
        // Whether the ticket's thread holds the person's comment.
        for kept in [false, true] {
            let r = Replay::new().await;
            let wrote = jira_app(&r).await;
            let r = r.plan_waits().await;
            let page = common::start_work::run_url(&r.run);
            let told = || wrote.lock().unwrap().clone();
            let words = |c: &Value| c["comment"].as_str().unwrap_or("").to_string();
            let before = told();
            let plan = before.last().expect("the plan is on the ticket");
            assert!(words(plan).contains(&page), "{plan}");
            if kept {
                let settings = &r.state.config.settings_table_name;
                let store = tc::Dynamo {
                    client: &r.state.dynamo,
                    table: settings,
                };
                let at = chrono::Utc::now() + chrono::Duration::seconds(5);
                let theirs = tc::Comment {
                    ticket_id: "SHOP-42".into(),
                    source: tc::Source::Jira,
                    comment_id: "20001".into(),
                    author: "Ana Moreau".into(),
                    text: "Looks good, go ahead".into(),
                    at: at.to_rfc3339(),
                    state: tc::State::Handled,
                    ..Default::default()
                };
                assert!(store.record(TEAM, &theirs).await.unwrap());
            }
            let sent = r.aws.store.sent().len();
            let says = || async {
                let comment = common::messages::JiraCommentMessage {
                    team_id: TEAM.into(),
                    installation_id: 7,
                    ticket_id: "SHOP-42".into(),
                    run_id: r.run.clone(),
                    run_status: "needs_input".into(),
                    author: "Ana Moreau".into(),
                    comment: "Looks good, go ahead".into(),
                    action: Some(Box::new(WorkerMessage::Ticket(r.ticket(None)))),
                    resumes: Some(false),
                    ..Default::default()
                };
                let read = crate::passes::jira_comment::run(&r.state, comment);
                Box::pin(read).await.unwrap();
            };
            says().await;
            says().await;
            let now = told();
            assert_eq!(now.len(), before.len() + 1, "{now:#?}");
            let last = now.last().unwrap();
            assert_eq!(last["issueKey"], json!("SHOP-42"), "{last}");
            assert_eq!(
                last["commentId"],
                Value::Null,
                "an old one rewritten: {last}"
            );
            assert!(words(last).contains("approved on the run's page"), "{last}");
            assert!(words(last).contains("say here what should be different"));
            assert!(words(last).contains(&page), "{last}");
            if kept {
                assert_eq!(last["replyTo"]["commentId"], json!("20001"), "{last}");
            }
            // A later comment is answered again.
            let long_ago = AttributeValue::N((chrono::Utc::now().timestamp() - 7200).to_string());
            let sets = [("told_where_at", long_ago)];
            r.tables().set_run(TEAM, &r.run, &sets).await.unwrap();
            // An answer is named by its second.
            tokio::time::sleep(std::time::Duration::from_millis(1100)).await;
            says().await;
            let later = told();
            assert_eq!(later.len(), now.len() + 1, "{later:#?}");
            assert_eq!(later.last().unwrap()["commentId"], Value::Null);
            assert_eq!(r.aws.store.sent().len(), sent, "a run was started");
            r.asks_for_a_yes();
        }
    });
}

/// The plan made after a change request is told in a new comment, with its
/// own run's page.
#[test]
fn a_new_plan_is_told_with_its_own_page() {
    deep(|| async {
        let r = Replay::new().await;
        let wrote = jira_app(&r).await;
        let mut r = r.plan_waits().await;
        let first = common::start_work::run_url(&r.run);
        let ended = [("status", text("retried"))];
        r.tables().set_run(TEAM, &r.run, &ended).await.unwrap();
        r.run = ulid::Ulid::new().to_string();
        let before = wrote.lock().unwrap().len();
        r.step(r.ticket(None)).await;
        r.asks_for_a_yes();
        let page = common::start_work::run_url(&r.run);
        let now = wrote.lock().unwrap()[before..].to_vec();
        let new = |c: &&Value| c["commentId"].is_null();
        let told: Vec<&Value> = now.iter().filter(new).collect();
        assert_eq!(told.len(), 1, "{now:#?}");
        assert!(told[0].to_string().contains(&page), "{now:#?}");
        // The earlier comment leads to the new plan as well.
        assert!(
            now.iter().all(|c| !c.to_string().contains(&first)),
            "{now:#?}"
        );
    });
}

/// The same on a GitHub issue, whose comments name no run: the earlier one
/// already says the same, and the new plan is told all the same.
#[test]
fn a_new_plan_is_told_on_an_issue_as_well() {
    // What the worker has read of an issue is kept for the whole process.
    if !alone("a_new_plan_is_told_on_an_issue_as_well") {
        return;
    }
    deep(|| async {
        let r = Replay::new().await;
        let start = r.issue();
        let mut r = r.plan_waits_on(start).await;
        let said = |r: &Replay| r.git.lock().unwrap().said.clone();
        let find = common::start_work::find_the_issues_run();
        let first = said(&r);
        let asked = first.last().expect("the plan is on the issue");
        assert!(asked.contains(&find), "{first:#?}");
        assert!(!asked.contains("pull request"), "{first:#?}");
        let ended = [("status", text("retried"))];
        r.tables().set_run(TEAM, &r.run, &ended).await.unwrap();
        r.run = ulid::Ulid::new().to_string();
        r.step(r.issue()).await;
        r.asks_for_a_yes();
        let now = said(&r)[first.len()..].to_vec();
        assert_eq!(now.len(), 1, "{now:#?}");
        assert!(now[0].contains("ready for your OK"), "{now:#?}");
        assert!(now[0].contains(&find), "{now:#?}");
    });
}

/// Who may approve what a person's machine wrote some of.
mod who_approves {
    use super::*;
    use crate::passes::local_run::{land, merge_rule, theirs, tick};

    const ANAS: &str = "ana-moreau";

    impl Replay {
        /// Nothing says any more that a machine wrote what the run has so far.
        async fn forgets_its_machine(&self) {
            self.git.lock().unwrap().squashed_by_coderhelm();
            let runs = &self.state.config.runs_table_name;
            let at = |v: &str| aws_sdk_dynamodb::types::AttributeValue::S(v.into());
            self.state
                .dynamo
                .update_item()
                .table_name(runs)
                .key("team_id", at(TEAM))
                .key("run_id", at(&self.run))
                .update_expression("REMOVE local_wrote")
                .send()
                .await
                .unwrap();
        }

        /// The run went on in the cloud, and only the mark is left of what a
        /// machine wrote.
        async fn is_the_clouds(&self) {
            self.git.lock().unwrap().squashed_by_coderhelm();
            let zero = || aws_sdk_dynamodb::types::AttributeValue::N("0".into());
            let sets = [
                ("executor", text("cloud")),
                ("local_state", text("moved_to_cloud")),
                ("runner_person", text("")),
                ("local_written_by", text("")),
                ("local_landed_at", zero()),
                ("local_own_commits", text("[]")),
                ("local_work_at", text("")),
                ("local_sent_at", zero()),
                ("local_work_went", text("")),
                ("local_checkpoint", text("")),
            ];
            self.tables().set_run(TEAM, &self.run, &sets).await.unwrap();
        }

        /// What the pull request says of the merge.
        fn gate_says(&self) -> String {
            self.git.lock().unwrap().on_the_pull.clone()
        }

        async fn rule_in(&self, repo: &str, approved: &str) -> Option<String> {
            let on = ("fernway", repo, 1);
            let by = [approved.to_string()];
            merge_rule::check(&self.state, &self.github(), TEAM, on, &by, true)
                .await
                .unwrap()
                .waits
        }

        /// Ana's own yes is not enough for what her machine wrote, and
        /// somebody else's is.
        async fn needs_somebody_else_in(&self, repo: &str, what: &str) {
            let own = self.rule_in(repo, ANAS).await;
            let own = own
                .unwrap_or_else(|| panic!("{what}: nobody else is asked\n{}", self.whole_story()));
            let says = "someone other than Ana Moreau before";
            assert!(own.contains(says), "{what}: {own}");
            assert_eq!(self.rule_in(repo, "devon-li").await, None, "{what}");
        }

        async fn needs_somebody_else(&self, what: &str) {
            self.is_the_clouds().await;
            self.needs_somebody_else_in("shop", what).await;
        }
    }

    /// Work of the cloud alone needs nobody but whoever approves it.
    #[test]
    fn a_run_of_the_cloud_alone_is_no_machines() {
        deep(|| async {
            let r = Replay::first_round_landed().await;
            r.has_a_pull_request().await;
            r.forgets_its_machine().await;
            r.is_the_clouds().await;
            assert_eq!(r.rule_in("shop", ANAS).await, None, "{}", r.whole_story());
        });
    }

    #[test]
    fn a_first_round_that_landed_is_its_persons() {
        deep(|| async {
            let r = Replay::first_round_landed().await;
            r.has_a_pull_request().await;
            r.needs_somebody_else("landed").await;
        });
    }

    #[test]
    fn a_settled_conflict_is_its_persons() {
        deep(|| async {
            let mut r = Replay::new().await;
            r.conflicting().await;
            r.go_on().await;
            r.forgets_its_machine().await;
            let settled = r.machine_settles(2, BOTH).await;
            settled.unwrap_or_else(|e| panic!("{e}\n{}", r.whole_story()));
            r.needs_somebody_else("a conflict").await;
        });
    }

    #[test]
    fn a_half_done_fix_that_the_cloud_goes_on_from_is_its_persons() {
        for kind in [
            RoundKind::ReviewFix,
            RoundKind::CiFix,
            RoundKind::HumanReview,
        ] {
            deep(move || async move {
                let (path, half) = ("src/cart/half.ts", "export const half = 1;\n");
                let r = Replay::half_a_fix_was_sent(kind, path, half).await;
                r.forgets_its_machine().await;
                let epoch = r.row()["lease_epoch"].as_u64().unwrap();
                tick::run(&r.state, r.moves_at(epoch)).await.unwrap();
                let branch = r.row()["branch"].as_str().unwrap().to_string();
                let wip = common::run_round::wip_branch(&branch);
                let there = r.holds(&wip, path);
                assert_eq!(there.as_deref(), Some(half), "{}", r.whole_story());
                r.needs_somebody_else(kind.as_str()).await;
            });
        }
    }

    #[test]
    fn a_first_round_that_the_cloud_finishes_is_its_persons() {
        deep(|| async {
            let mut r = Replay::new().await;
            r.reach_the_code().await;
            let (path, half) = ("src/cart/half.ts", "export const half = 1;\n");
            let (branch, _) = keeps(&r, "initial", path, half).await;
            let works = [("local_state", text("running"))];
            r.tables().set_run(TEAM, &r.run, &works).await.unwrap();
            r.forgets_its_machine().await;
            tick::run(&r.state, r.moves()).await.unwrap();
            let there = r.holds(&branch, path);
            assert_eq!(there.as_deref(), Some(half), "{}", r.whole_story());
            r.has_a_pull_request().await;
            r.needs_somebody_else("carried over").await;
        });
    }

    #[test]
    fn a_copy_that_was_given_back_is_its_persons() {
        deep(|| async {
            let r = Replay::a_copy_given_back_landed().await;
            r.has_a_pull_request().await;
            r.needs_somebody_else("given back").await;
        });
    }

    /// What CoderHelm kept of a run its person took over goes on the branch
    /// their copy is made from.
    #[test]
    fn kept_work_put_on_the_branch_is_its_persons() {
        deep(|| async {
            let mut r = Replay::new().await;
            r.reach_the_code().await;
            let (branch, key) = keeps(&r, "initial", "src/cart/half.ts", OTHER).await;
            r.forgets_its_machine().await;
            let put = tick::put_kept(&r.state, &put_own(&r, &branch, &key)).await;
            assert_eq!(put, Ok(true), "{}", r.whole_story());
            r.has_a_pull_request().await;
            r.needs_somebody_else("kept").await;
        });
    }

    #[test]
    fn each_of_several_repositories_is_its_persons() {
        deep(|| async {
            let (mut r, landing) = two_repositories_done().await;
            land::run(&r.state, landing).await.unwrap();
            r.go_on().await;
            for repo in ["shop", "mail"] {
                let own = r.rule_in(repo, ANAS).await;
                assert!(own.is_some(), "{repo}: {}", r.whole_story());
            }
            let wrote = r.tables().run_local(TEAM, &r.run).await.unwrap();
            assert_eq!(wrote.unwrap().wrote.people, [ANA], "{}", r.whole_story());
        });
    }

    /// Also once the run is done and only waits for an approval, and after
    /// its commits were made into one of CoderHelm's.
    #[test]
    fn a_finished_run_still_says_it_in_each_repository() {
        deep(|| async {
            let (mut r, landing) = two_repositories_done().await;
            land::run(&r.state, landing).await.unwrap();
            r.go_on().await;
            for status in ["completed", "success", "awaiting_ci"] {
                let is = [
                    ("status", text(status)),
                    (
                        "status_run_id",
                        common::run_ending::restored_sri(status, &r.run),
                    ),
                ];
                r.tables().set_run(TEAM, &r.run, &is).await.unwrap();
                {
                    let mut g = r.git.lock().unwrap();
                    g.squashed_by_coderhelm();
                    g.mail.as_mut().unwrap().squashed_by_coderhelm();
                }
                for repo in ["shop", "mail"] {
                    let what = format!("{status}, {repo}");
                    r.needs_somebody_else_in(repo, &what).await;
                }
            }
        });
    }

    /// A commit CoderHelm wrote from a machine's work says it too, when the
    /// run has nothing of that.
    #[test]
    fn a_machines_commit_is_its_persons_without_a_mark() {
        deep(|| async {
            let r = Replay::first_round_landed().await;
            r.has_a_pull_request().await;
            let was = r.git.lock().unwrap().authors();
            r.forgets_its_machine().await;
            r.is_the_clouds().await;
            r.git.lock().unwrap().has_authors(was);
            // Only GitHub's name for her is known here.
            let own = r.rule_in("shop", ANAS).await;
            assert!(own.as_ref().is_some_and(|l| l.contains(ANAS)), "{own:?}");
            assert_eq!(r.rule_in("shop", "devon-li").await, None);
        });
    }

    /// The cloud's round starts clean, and what a machine sent of it gets a
    /// branch of its own.
    #[test]
    fn work_put_aside_is_its_persons() {
        deep(|| async {
            let r = half_a_fix_is_put_aside(|_| vec![]).await;
            r.needs_somebody_else("put aside").await;
        });
    }

    /// The same when nothing says any more whose it is: a person merges what
    /// comes of the run.
    #[test]
    fn work_of_nobody_we_know_is_put_aside_as_well() {
        deep(|| async {
            let r = half_a_fix_is_put_aside(|key| vec![key.to_string()]).await;
            r.is_the_clouds().await;
            for who in [ANAS, "devon-li"] {
                let line = r.rule_in("shop", who).await.unwrap_or_default();
                assert!(line.contains("a person merges this one"), "{who}: {line}");
            }
        });
    }

    /// A machine sent half a fix, the cloud took it over, and its branch is
    /// about to go. `lost`: what is no longer there of the sent work.
    async fn half_a_fix_is_put_aside(lost: impl Fn(&str) -> Vec<String>) -> Replay {
        use crate::passes::local_run::sent_work;
        let (path, half) = ("src/cart/half.ts", "export const half = 1;\n");
        let r = Replay::half_a_fix_was_sent(RoundKind::ReviewFix, path, half).await;
        let epoch = r.row()["lease_epoch"].as_u64().unwrap();
        tick::run(&r.state, r.moves_at(epoch)).await.unwrap();
        r.forgets_its_machine().await;
        let branch = r.row()["branch"].as_str().unwrap().to_string();
        let wip = common::run_round::wip_branch(&branch);
        let t = r.tables();
        let rec = t.run_local(TEAM, &r.run).await.unwrap().unwrap();
        let lost = lost(rec.kept.on(&wip).unwrap());
        for key in &lost {
            let gone = t.s3.delete_object().bucket(&t.bucket).key(key);
            gone.send().await.unwrap();
        }
        if !lost.is_empty() {
            let nobody = [("runner_person", text(""))];
            t.set_run(TEAM, &r.run, &nobody).await.unwrap();
        }
        let github = r.github();
        let pr = r.on_the_pull(&github, &branch);
        let left = sent_work::before_it_goes(&pr, &wip).await;
        assert_eq!(left, Ok(None), "{}", r.whole_story());
        let aside = r.holds(&format!("{branch}-machine-2"), path);
        assert_eq!(aside.as_deref(), Some(half), "{}", r.whole_story());
        r
    }

    /// Another run of the team, with these fields.
    fn has_another_run(r: &Replay, run: &str, fields: &[(&str, Value)]) {
        let mut all = vec![("team_id", json!(TEAM)), ("run_id", json!(run))];
        all.extend(fields.iter().cloned());
        r.aws.store.put("runs", &all);
    }

    /// A run of the cloud with a pull request.
    async fn the_clouds_pull_request() -> Replay {
        let r = Replay::first_round_landed().await;
        r.has_a_pull_request().await;
        r.forgets_its_machine().await;
        r.is_the_clouds().await;
        r
    }

    async fn marks(r: &Replay, run: &str) {
        theirs::mark(&r.tables(), (TEAM, run), ANA).await.unwrap();
    }

    /// Work carried over to another pull request is one new commit of
    /// CoderHelm's there, so that one's runs say whose it is.
    #[test]
    fn work_carried_to_another_pull_request_is_its_persons() {
        deep(|| async {
            let r = the_clouds_pull_request().await;
            has_another_run(&r, "01CARRIED", &[("status", json!("running"))]);
            marks(&r, "01CARRIED").await;
            let t = r.tables();
            let to = |run| theirs::joins(&t, (TEAM, run), ("fernway/shop", 1));
            assert!(to("no-such-run").await.is_err());
            to("01CARRIED").await.unwrap();
            r.needs_somebody_else_in("shop", "carried over").await;
            // Also in a run that goes on from there, on a pull request of
            // its own.
            has_another_run(&r, "01RETRY", &[("status", json!("running"))]);
            theirs::goes_on_from(&t, (TEAM, "01RETRY"), &r.run)
                .await
                .unwrap();
            let rec = t.run_local(TEAM, "01RETRY").await.unwrap().unwrap();
            assert_eq!(rec.wrote.people, [ANA]);
        });
    }

    /// What a branch was built on comes with it, unless that merged.
    #[test]
    fn a_pull_request_built_on_a_persons_work_is_theirs_as_well() {
        deep(|| async {
            let r = the_clouds_pull_request().await;
            let nine = |merged: bool| {
                json!({"number": 9, "state": "closed", "merged": merged,
                    "head": {"ref": "coderhelm/shop-41"}, "base": {"ref": "main"}})
            };
            let on = [
                ("team_repo", json!(format!("{TEAM}#fernway/shop"))),
                ("pr_number", json!(9)),
            ];
            has_another_run(&r, "01BELOW", &on);
            marks(&r, "01BELOW").await;
            let run = (TEAM, r.run.as_str());
            theirs::builds_on(&r.tables(), run, ("fernway/shop", 9))
                .await
                .unwrap();
            r.git.lock().unwrap().other = Some(nine(false));
            r.needs_somebody_else_in("shop", "built on").await;
            r.git.lock().unwrap().other = Some(nine(true));
            assert_eq!(r.rule_in("shop", ANAS).await, None, "it merged");
        });
    }

    /// So does what a pull request lands once more on another branch.
    #[test]
    fn work_that_lands_once_more_is_still_its_persons() {
        deep(|| async {
            let r = the_clouds_pull_request().await;
            let on = [
                ("team_repo", json!(format!("{TEAM}#fernway/shop"))),
                ("pr_number", json!(9)),
            ];
            has_another_run(&r, "01BEFORE", &on);
            marks(&r, "01BEFORE").await;
            {
                let mut g = r.git.lock().unwrap();
                let head = g.head();
                g.refs.insert("heads/coderhelm/land-9".into(), head);
                g.pull.as_mut().unwrap().branch = "coderhelm/land-9".into();
                g.others.insert(9, (pull(9, "nine", "old", true), vec![]));
            }
            r.needs_somebody_else_in("shop", "landed once more").await;
        });
    }

    /// However many runs worked on the pull request since.
    #[test]
    fn a_long_list_of_runs_is_read_to_its_end() {
        deep(|| async {
            let r = Replay::first_round_landed().await;
            r.has_a_pull_request().await;
            let on = [
                ("team_repo", json!(format!("{TEAM}#fernway/shop"))),
                ("pr_number", json!(1)),
            ];
            for n in 0..30 {
                // Newer than the run of the machine.
                has_another_run(&r, &format!("7ZZZZZZZZZ{n:03}"), &on);
            }
            r.needs_somebody_else("thirty runs").await;
        });
    }

    #[test]
    fn more_commits_than_github_lists_wait_for_a_person() {
        deep(|| async {
            let r = the_clouds_pull_request().await;
            r.git.lock().unwrap().endless_commits = true;
            // Whoever isn't seen could be the one who approves, also when
            // nothing shows a machine.
            for marked in [false, true] {
                if marked {
                    marks(&r, &r.run).await;
                }
                let line = r.rule_in("shop", "devon-li").await.unwrap_or_default();
                assert!(line.contains("more commits than GitHub lists"), "{line}");
            }
        });
    }

    /// The next landing writes its own name in the place of the last one's.
    #[test]
    fn who_landed_before_there_were_marks_is_still_named() {
        deep(|| async {
            let r = the_clouds_pull_request().await;
            let landed = [("local_written_by", text("Priya Raman"))];
            r.tables().set_run(TEAM, &r.run, &landed).await.unwrap();
            marks(&r, &r.run).await;
            r.is_the_clouds().await;
            let line = r.rule_in("shop", "devon-li").await.unwrap_or_default();
            assert!(line.contains("Priya Raman"), "{line}");
        });
    }

    /// Who may only read the repository can say yes, and it is no approval,
    /// of the cloud's work as well.
    #[test]
    fn only_who_can_write_approves() {
        use crate::passes::review_actions::{fetch_approvals, lacks_person};
        deep(|| async {
            let r = the_clouds_pull_request().await;
            let head = {
                let mut g = r.git.lock().unwrap();
                g.only_read = vec!["devon-li"];
                g.approved_by = vec!["devon-li"];
                g.head()
            };
            let on = ("fernway", "shop", 1);
            let gh = r.github();
            let pr = gh.get_pull_request(on.0, on.1, on.2).await.unwrap();
            assert!(lacks_person(&gh, on.0, on.1, &pr, &head).await.unwrap());
            let a = fetch_approvals(&gh, on.0, on.1, on.2, &head).await.unwrap();
            assert!(a.approved_by.is_empty() && a.approved_on.is_empty());
            assert_eq!(a.cant_write, ["devon-li"]);
            // It is asked once for a commit.
            r.git.lock().unwrap().only_read = vec![];
            assert!(lacks_person(&gh, on.0, on.1, &pr, &head).await.unwrap());
            let gh = r.github();
            assert!(!lacks_person(&gh, on.0, on.1, &pr, &head).await.unwrap());
            // What can't be read is no yes.
            r.git.lock().unwrap().refuses = Some("devon-li/permission");
            let gh = r.github();
            assert!(lacks_person(&gh, on.0, on.1, &pr, &head).await.is_err());
        });
    }

    /// The pull request says whose approval doesn't count, and why.
    #[test]
    fn the_gate_says_why_an_approval_doesnt_count() {
        deep(|| async {
            let r = ready_to_merge().await;
            {
                let mut g = r.git.lock().unwrap();
                g.only_read = vec!["devon-li"];
                g.approved_by = vec!["devon-li"];
            }
            r.merge_gate().await;
            assert!(!r.merged(), "{}", r.whole_story());
            let says =
                "devon-li's approval doesn't count here: they can't write to this repository.";
            assert!(r.gate_says().contains(says), "{}", r.gate_says());
            r.git.lock().unwrap().approved_by = vec![ANAS];
            r.merge_gate().await;
            assert!(!r.merged(), "{}", r.whole_story());
            let says = "ana-moreau's approval doesn't count here: some of this was written on their machine.";
            assert!(r.gate_says().contains(says), "{}", r.gate_says());
        });
    }

    /// An approval that is taken back takes the pull request out of the merge
    /// queue again, and a new one puts it back in.
    #[test]
    fn a_queued_pull_request_leaves_the_queue_with_its_approval() {
        deep(|| async {
            let r = ready_to_merge().await;
            let approves = |who: &[&'static str]| {
                let mut g = r.git.lock().unwrap();
                g.queue.get_or_insert(false);
                g.approved_by = who.to_vec();
            };
            let queued = || r.git.lock().unwrap().queue;
            approves(&["devon-li"]);
            r.merge_gate().await;
            assert_eq!(queued(), Some(true), "{}", r.gate_says());
            for left in [&[][..], &[ANAS][..]] {
                approves(left);
                r.merge_gate().await;
                assert_eq!(queued(), Some(false), "{left:?}: {}", r.gate_says());
                approves(&["devon-li"]);
                r.merge_gate().await;
                assert_eq!(queued(), Some(true), "again: {}", r.gate_says());
            }
        });
    }

    /// Pull request `n` from `head` into `base`.
    fn pull(n: u64, head: &str, base: &str, merged: bool) -> Value {
        json!({"number": n, "state": "closed", "merged": merged,
            "merged_at": merged.then_some("2030-01-01T00:00:00Z"),
            "merge_commit_sha": format!("m-{n}"),
            "head": {"ref": head}, "base": {"ref": base}})
    }

    /// A commit CoderHelm made from the work of Ana's machine.
    fn anas_commit() -> Value {
        json!({"sha": "a1", "author": {"login": ANAS}, "committer": {"login": "coderhelm[bot]"},
            "commit": {"message": "Half", "author": {"name": "Ana Moreau"}}})
    }

    /// What came with it is followed to the end, by the commits as well.
    #[test]
    fn work_is_followed_through_every_pull_request_it_came_with() {
        deep(|| async {
            let r = the_clouds_pull_request().await;
            let on = |n: u64| {
                [
                    ("team_repo", json!(format!("{TEAM}#fernway/shop"))),
                    ("pr_number", json!(n)),
                ]
            };
            has_another_run(&r, "01NINE", &on(9));
            let t = r.tables();
            for (run, below) in [(r.run.as_str(), 9), ("01NINE", 8)] {
                let below = ("fernway/shop", below);
                theirs::builds_on(&t, (TEAM, run), below).await.unwrap();
            }
            {
                let mut g = r.git.lock().unwrap();
                g.others.insert(9, (pull(9, "nine", "main", false), vec![]));
                let eight = pull(8, "coderhelm/land-7", "main", false);
                g.others.insert(8, (eight, vec![]));
                let seven = pull(7, "seven", "old", true);
                g.others.insert(7, (seven, vec![]));
            }
            assert_eq!(r.rule_in("shop", ANAS).await, None, "nobody's yet");
            let has = |g: &mut crate::replay_git::Git| {
                g.others.get_mut(&7).unwrap().1.push(anas_commit());
            };
            has(&mut r.git.lock().unwrap());
            let own = r.rule_in("shop", ANAS).await.unwrap_or_default();
            assert!(own.contains("someone other than ana-moreau"), "{own}");
            assert_eq!(r.rule_in("shop", "devon-li").await, None);
        });
    }

    /// Somebody squashed another pull request into this one's branch.
    #[test]
    fn work_merged_into_the_branch_is_its_persons() {
        deep(|| async {
            let r = the_clouds_pull_request().await;
            let on = [
                ("team_repo", json!(format!("{TEAM}#fernway/shop"))),
                ("pr_number", json!(10)),
            ];
            has_another_run(&r, "01TEN", &on);
            marks(&r, "01TEN").await;
            {
                let mut g = r.git.lock().unwrap();
                let into = g.pull.as_ref().unwrap().branch.clone();
                let ten = pull(10, "coderhelm/n-10", &into, true);
                g.others.insert(10, (ten, vec![]));
            }
            r.needs_somebody_else_in("shop", "merged into it").await;
        });
    }

    /// A person's release: Ana's work went into Devon's branch, and that one
    /// into the release's, as one of a few or of very many. What reached the
    /// base before is no part of it.
    #[test]
    fn a_release_names_everybody_or_leaves_the_merge_to_a_person() {
        // How many merged into it, whether they are found among its commits,
        // and how many reached the base before.
        for (now, found, before) in [(5, false, 0), (36, true, 0), (2, true, 40)] {
            deep(move || async move {
                let r = the_clouds_pull_request().await;
                {
                    let mut g = r.git.lock().unwrap();
                    let of = |n: u64| {
                        json!({"sha": format!("m-{n}"), "author": {"login": "devon-li"},
                            "committer": {"login": "web-flow"},
                            "commit": {"message": "Merge", "author": {"name": "Devon Li"}}})
                    };
                    g.on_main = (100..100 + before).map(|n| format!("m-{n}")).collect();
                    let mut add = |n: u64, head: &str, base: &str, commits| {
                        let one = pull(n, head, base, n != 60);
                        g.others.insert(n, (one, commits));
                    };
                    let into = 10..10 + now;
                    let brings = if found { into.clone() } else { 0..0 };
                    add(60, "develop", "main", brings.map(of).collect());
                    // Its number is one the others don't have.
                    add(99, "anas", "devons", vec![anas_commit()]);
                    add(10, "devons", "develop", vec![]);
                    for n in into.skip(1).chain(100..100 + before) {
                        add(n, &format!("n-{n}"), "develop", vec![]);
                    }
                }
                let on = ("fernway", "shop", 60);
                for approved in [&[][..], &[ANAS.to_string()][..]] {
                    let gh = r.github();
                    let said = merge_rule::check(&r.state, &gh, TEAM, on, approved, true);
                    let line = said.await.unwrap().waits.unwrap_or_default();
                    let says = if now > 30 {
                        "a person merges this one"
                    } else {
                        "someone other than ana-moreau"
                    };
                    assert!(line.contains(says), "{now} {before} {approved:?}: {line}");
                }
            });
        }
    }

    /// A person's pull request with a commit from Ana's machine and no run.
    #[test]
    fn a_machines_commit_is_named_where_no_run_is() {
        deep(|| async {
            let r = the_clouds_pull_request().await;
            let one = (pull(60, "own", "main", false), vec![anas_commit()]);
            r.git.lock().unwrap().others.insert(60, one);
            let (on, by) = (("fernway", "shop", 60), [ANAS.to_string()]);
            let said = merge_rule::check(&r.state, &r.github(), TEAM, on, &by, true).await;
            let line = said.unwrap().waits.unwrap_or_default();
            assert!(line.contains("someone other than ana-moreau"), "{line}");
        });
    }

    /// Whatever a person's pull request waits for takes it out of the queue,
    /// with the team's approval setting on and off.
    #[test]
    fn a_queued_pull_request_that_waits_leaves_the_queue() {
        for (approval, objects) in [(false, true), (true, true), (false, false)] {
            deep(move || async move {
                let r = ready_to_merge().await;
                {
                    let mut g = r.git.lock().unwrap();
                    g.queue = Some(false);
                    g.opened_by = Some("devon-li");
                    g.approved_by = vec!["eli-park"];
                }
                let queued = || r.git.lock().unwrap().queue;
                let what = || format!("{approval} {objects}: {}", r.gate_says());
                r.merge_gate_with(approval).await;
                assert_eq!(queued(), Some(true), "{}", what());
                if objects {
                    r.git.lock().unwrap().objects = Some("mia-ros");
                } else {
                    a_follow_up_works(&r).await;
                }
                r.merge_gate_with(approval).await;
                assert_eq!(queued(), Some(false), "{}", what());
            });
        }
    }

    /// Ana's machine works on a follow-up of the pull request.
    async fn a_follow_up_works(r: &Replay) {
        let work = common::local_runs::store::Work {
            team_id: TEAM.into(),
            person_id: ANA.into(),
            run_id: r.run.clone(),
            round: 2,
            state: "claimed".into(),
            follow_up: true,
            ..Default::default()
        };
        r.tables().put_work(&work).await.unwrap();
    }

    /// A look that waits for a round on a machine doesn't read the team's runs
    /// for whose work it is. One that may merge reads all of them, and the
    /// machine's work still needs somebody else.
    #[test]
    fn a_look_that_waits_for_a_machine_reads_no_runs() {
        deep(|| async {
            let r = ready_to_merge().await;
            for n in 0..300 {
                let on = [("status", json!("merged")), ("pr_number", json!(9_000 + n))];
                has_another_run(&r, &format!("00CLOUD{n:03}"), &on);
            }
            let approved = |who| r.git.lock().unwrap().approved_by = vec![who];
            let reads_all = || async {
                let before = r.aws.store.rows_read();
                r.merge_gate().await;
                r.aws.store.rows_read() - before >= 300
            };
            a_follow_up_works(&r).await;
            approved("devon-li");
            assert!(!reads_all().await, "{}", r.gate_says());
            let says = r.gate_says();
            assert!(!r.merged() && says.contains("machine"), "{says}");
            let t = r.tables();
            t.delete_work(TEAM, ANA, &r.run).await.unwrap();
            approved(ANAS);
            assert!(reads_all().await, "{}", r.gate_says());
            assert!(!r.merged(), "{}", r.gate_says());
            assert!(r.gate_says().contains("someone other than Ana Moreau"));
            approved("devon-li");
            assert!(reads_all().await, "{}", r.gate_says());
            assert!(r.merged(), "{}", r.gate_says());
        });
    }

    /// A round that begins while the look reads whose work it is holds it too.
    #[test]
    fn a_round_that_begins_during_the_look_holds_the_merge() {
        deep(|| async {
            let r = ready_to_merge().await;
            r.git.lock().unwrap().approved_by = vec!["devon-li"];
            let key = Tables::blob_key(TEAM, &r.run, 0, "recheck");
            let held = r.aws.store.stop_object_read(&key);
            let begins = async {
                held.came.notified().await;
                a_follow_up_works(&r).await;
                held.go.notify_one();
            };
            tokio::join!(r.merge_gate(), begins);
            let says = r.gate_says();
            assert!(!r.merged() && says.contains("machine"), "{says}");
        });
    }

    /// The queue took it, and writing that down failed.
    #[test]
    fn a_pull_request_leaves_the_queue_also_when_adding_it_wasnt_written_down() {
        deep(|| async {
            let r = ready_to_merge().await;
            {
                let mut g = r.git.lock().unwrap();
                g.queue = Some(false);
                g.approved_by = vec!["devon-li"];
            }
            r.aws.store.fail_updates_of("settings", "queue_head");
            r.merge_gate().await;
            assert_eq!(r.git.lock().unwrap().queue, Some(true), "{}", r.gate_says());
            r.aws.store.works_again();
            r.git.lock().unwrap().approved_by = vec![];
            r.merge_gate().await;
            assert_eq!(
                r.git.lock().unwrap().queue,
                Some(false),
                "{}",
                r.gate_says()
            );
        });
    }

    /// Approved by somebody else and in the merge queue.
    async fn in_the_queue() -> Replay {
        let r = ready_to_merge().await;
        {
            let mut g = r.git.lock().unwrap();
            g.queue = Some(false);
            g.approved_by = vec!["devon-li"];
        }
        r.merge_gate().await;
        assert!(r.queued(), "{}", r.gate_says());
        r
    }

    impl Replay {
        fn queued(&self) -> bool {
            self.git.lock().unwrap().queue == Some(true)
        }

        fn gate_row(&self) -> Value {
            let sk = common::merge_gate::record_sk("fernway", "shop", 1);
            self.aws.store.get("settings", TEAM, &sk).unwrap()
        }

        /// The one comment says it left the queue, and not that it is there.
        fn says_it_left(&self) {
            let says = self.gate_says();
            assert!(says.contains("Taken out of `main`'s merge queue"), "{says}");
            assert!(!says.contains("In `main`'s merge queue"), "{says}");
        }
    }

    #[test]
    fn a_stopped_pull_request_leaves_the_queue() {
        deep(|| async {
            let r = in_the_queue().await;
            let ana = common::merge_gate::Actor {
                by: ANAS.into(),
                is_login: true,
                via: "comment",
            };
            let (db, table) = (&r.state.dynamo, &r.state.config.settings_table_name);
            common::merge_gate::stop(db, table, TEAM, "fernway", "shop", 1, &ana, 1)
                .await
                .unwrap();
            r.merge_gate().await;
            assert!(!r.queued(), "{}", r.gate_says());
            r.says_it_left();
        });
    }

    #[test]
    fn a_stop_while_it_is_added_takes_it_out_of_the_queue() {
        deep(|| async {
            let r = ready_to_merge().await;
            let store = r.aws.store.clone();
            {
                let mut g = r.git.lock().unwrap();
                g.queue = Some(false);
                g.approved_by = vec!["devon-li"];
                g.at_queue = Some(Box::new(move || {
                    let sk = common::merge_gate::record_sk("fernway", "shop", 1);
                    let mut row = store.get("settings", TEAM, &sk).unwrap();
                    row["stopped_by"] = json!(ANAS);
                    row["chain_id"] = json!("stopped-1");
                    let row = row.as_object().unwrap().iter();
                    let row: Vec<_> = row.map(|(k, v)| (k.as_str(), v.clone())).collect();
                    store.put("settings", &row);
                }));
            }
            r.merge_gate().await;
            assert_eq!(r.gate_row()["stopped_by"], json!(ANAS));
            assert!(!r.queued(), "{}", r.gate_says());
        });
    }

    /// The stop comes while the gate reads the checks of what is queued.
    #[test]
    fn a_stop_during_a_look_takes_it_out_of_the_queue() {
        deep(|| async {
            let r = in_the_queue().await;
            let store = r.aws.store.clone();
            let stop: Box<dyn FnOnce() + Send> = Box::new(move || {
                let sk = common::merge_gate::record_sk("fernway", "shop", 1);
                let mut row = store.get("settings", TEAM, &sk).unwrap();
                row["stopped_by"] = json!(ANAS);
                row["chain_id"] = json!("stopped-1");
                let row = row.as_object().unwrap().iter();
                let row: Vec<_> = row.map(|(k, v)| (k.as_str(), v.clone())).collect();
                store.put("settings", &row);
            });
            r.git.lock().unwrap().meanwhile = Some(("GET /pulls/1".into(), stop));
            r.merge_gate().await;
            assert_eq!(r.gate_row()["stopped_by"], json!(ANAS));
            assert!(!r.queued(), "{}", r.gate_says());
        });
    }

    /// A stop from a run or a duplicate that is closed: the look it sends
    /// takes the pull request out, also when no other look was to come.
    #[test]
    fn the_look_after_a_stop_takes_it_out_of_the_queue() {
        use crate::passes::await_merge;
        deep(|| async {
            let r = in_the_queue().await;
            let on = ("fernway", "shop", 1);
            let from = r.aws.store.sent().len();
            await_merge::look_after_stop(&r.state, TEAM, on).await;
            assert_eq!(r.aws.store.sent().len(), from, "it isn't stopped");
            let closed = common::merge_gate::Actor {
                by: "coderhelm".into(),
                is_login: false,
                via: common::merge_gate::VIA_DASHBOARD,
            };
            let (db, table) = (&r.state.dynamo, &r.state.config.settings_table_name);
            common::merge_gate::stop(db, table, TEAM, "fernway", "shop", 1, &closed, 1)
                .await
                .unwrap();
            await_merge::look_after_stop(&r.state, TEAM, on).await;
            let sent = r.aws.store.sent().split_off(from);
            assert_eq!(sent.len(), 1, "{sent:?}");
            let Ok(WorkerMessage::AwaitMerge(look)) = serde_json::from_str(&sent[0]) else {
                panic!("{sent:?}");
            };
            await_merge::run(&r.state, look).await.unwrap();
            assert!(!r.queued(), "{}", r.gate_says());
            r.says_it_left();
            let from = r.aws.store.sent().len();
            await_merge::look_after_stop(&r.state, TEAM, on).await;
            assert_eq!(r.aws.store.sent().len(), from, "it isn't queued");
        });
    }

    #[test]
    fn a_pull_request_leaves_the_queue_when_auto_merge_is_turned_off() {
        deep(|| async {
            let r = in_the_queue().await;
            r.merge_gate_looks(false, false, 0).await;
            assert!(!r.queued(), "{}", r.gate_says());
            r.says_it_left();
            r.merge_gate().await;
            assert!(r.queued(), "on again: {}", r.gate_says());
        });
    }

    #[test]
    fn a_pull_request_nobody_wants_merged_leaves_the_queue() {
        deep(|| async {
            let r = in_the_queue().await;
            let sk = crate::passes::review_fix::constraints::pr_sk("fernway", "shop", 1);
            let asked = json!({"no_merge": true, "quotes": ["don't merge it yet"]}).to_string();
            let row = [
                ("pk", json!(TEAM)),
                ("sk", json!(sk)),
                ("constraints", json!(asked)),
            ];
            r.aws.store.put("settings", &row);
            r.merge_gate().await;
            assert!(r.gate_says().contains("don't merge it yet"));
            assert!(!r.queued(), "{}", r.gate_says());
        });
    }

    /// What could speak against the merge and can't be read holds it, and the
    /// gate merges once it can.
    #[test]
    fn what_the_gate_cant_read_never_merges() {
        let index = "index repo-index";
        let asked = format!("{TEAM}#constraints");
        let order = format!("{TEAM}|{}", common::order_rules::SK_PREFIX);
        for (table, row) in [("settings", &asked), ("settings", &order)]
            .into_iter()
            .chain([("runs", &index.to_string())])
        {
            let row = row.clone();
            deep(move || async move {
                let r = ready_to_merge().await;
                r.git.lock().unwrap().approved_by = vec!["devon-li"];
                r.aws.store.fail_reads(table, &row);
                r.merge_gate().await;
                assert!(!r.merged(), "{row}: {}", r.gate_says());
                r.aws.store.works_again();
                r.merge_gate().await;
                assert!(r.merged(), "{row}: {}", r.gate_says());
            });
        }
    }

    /// What its machine's checks found, the run's own or this repository's.
    #[test]
    fn a_machines_checks_that_cant_be_read_never_merge() {
        for own in [true, false] {
            deep(move || async move {
                let r = ready_to_merge().await;
                r.git.lock().unwrap().approved_by = vec!["devon-li"];
                let key = match own {
                    true => Tables::blob_key(TEAM, &r.run, 0, "recheck"),
                    false => Tables::part_key(TEAM, &r.run, 0, "recheck-fernway/shop"),
                };
                r.aws.store.fail_object_reads(&key);
                r.merge_gate().await;
                assert!(!r.merged(), "{key}: {}", r.gate_says());
                r.aws.store.works_again();
                r.merge_gate().await;
                assert!(r.merged(), "{key}: {}", r.gate_says());
            });
        }
    }

    /// A pull request whose title and branch don't name its ticket is held to
    /// that ticket's order through its run, however many runs there are.
    #[test]
    fn a_run_among_many_says_which_order_holds_the_merge() {
        use crate::passes::order_gate::merge_hold;
        use common::course_model::RuleKind;
        use common::order_rules::{draft_to_rule, Draft, Source, SK_PREFIX};
        deep(|| async {
            let r = ready_to_merge().await;
            let after = Draft {
                subject_key: "SHOP-90".into(),
                kind: Some(RuleKind::DeployAfter),
                object_key: Some("SHOP-91".into()),
                ..Draft::default()
            };
            let rule = draft_to_rule(&after, Source::Person, true, "ana", 1).unwrap();
            let row = [
                ("pk", json!(TEAM)),
                ("sk", json!(format!("{SK_PREFIX}{}", rule.id))),
                ("doc", json!(serde_json::to_string(&rule).unwrap())),
            ];
            r.aws.store.put("settings", &row);
            let msg = AwaitMergeMessage {
                team_id: TEAM.into(),
                installation_id: 7,
                repo_owner: "fernway".into(),
                repo_name: "shop".into(),
                pr_number: 1,
                ..Default::default()
            };
            let hold = merge_hold(&r.state, &msg, &r.github()).await;
            assert_eq!(hold, Ok(None), "the rule is of another ticket");
            let runs_on = |run: &str, repo: &str, pr: u64| {
                let on = [
                    ("ticket_id", json!("SHOP-90")),
                    ("team_repo", json!(format!("{TEAM}#fernway/{repo}"))),
                    ("pr_number", json!(pr)),
                ];
                has_another_run(&r, run, &on);
            };
            for n in 0..300 {
                runs_on(&format!("02LATER{n:03}"), "shop", 1_000 + n);
            }
            runs_on("02MAIL", "mail", 1);
            let hold = merge_hold(&r.state, &msg, &r.github()).await;
            assert_eq!(hold, Ok(None), "its runs have other pull requests");
            runs_on("01FIRST", "shop", 1);
            let hold = merge_hold(&r.state, &msg, &r.github()).await;
            assert!(
                matches!(&hold, Ok(Some(why)) if why.contains("SHOP-90")),
                "{hold:?}"
            );
            // An issue of this repository, which its run knows as GH-12.
            let issue = Draft {
                subject_key: "fernway/shop#12".into(),
                ..after
            };
            let rule = draft_to_rule(&issue, Source::Person, true, "ana", 1).unwrap();
            let row = [
                ("pk", json!(TEAM)),
                ("sk", json!(format!("{SK_PREFIX}{}", rule.id))),
                ("doc", json!(serde_json::to_string(&rule).unwrap())),
            ];
            r.aws.store.put("settings", &row);
            let on = [
                ("ticket_id", json!("GH-12")),
                ("team_repo", json!(format!("{TEAM}#fernway/shop"))),
                ("pr_number", json!(1)),
            ];
            has_another_run(&r, "01ISSUE", &on);
            let hold = merge_hold(&r.state, &msg, &r.github()).await;
            assert!(
                matches!(&hold, Ok(Some(why)) if why.contains("shop#12")),
                "{hold:?}"
            );
        });
    }

    /// After its last try the gate says what it couldn't read.
    #[test]
    fn the_gate_says_what_it_couldnt_read() {
        deep(|| async {
            let r = ready_to_merge().await;
            r.git.lock().unwrap().approved_by = vec!["devon-li"];
            r.aws
                .store
                .fail_reads("settings", &format!("{TEAM}#constraints"));
            r.merge_gate_looks(false, true, 100).await;
            let says = r.gate_says();
            assert!(!r.merged(), "{says}");
            assert!(says.contains("asked not to merge"), "{says}");
        });
    }

    /// The change can't be read for its links right before the merge.
    #[test]
    fn links_that_cant_be_checked_never_merge() {
        deep(|| async {
            let r = ready_to_merge().await;
            let branch = r.git.lock().unwrap().pull.as_ref().unwrap().branch.clone();
            let change: &'static str = format!("/compare/main...{branch}").leak();
            {
                let mut g = r.git.lock().unwrap();
                g.approved_by = vec!["devon-li"];
                g.refuses = Some(change);
            }
            r.merge_gate().await;
            assert!(!r.merged(), "{}", r.gate_says());
            r.git.lock().unwrap().refuses = None;
            r.merge_gate().await;
            assert!(r.merged(), "{}", r.gate_says());
        });
    }

    #[test]
    fn a_failed_check_after_the_first_hundred_holds_the_merge() {
        deep(|| async {
            let r = ready_to_merge().await;
            {
                let mut g = r.git.lock().unwrap();
                g.approved_by = vec!["devon-li"];
                g.failed_late = true;
            }
            r.merge_gate().await;
            assert!(!r.merged(), "{}", r.gate_says());
            r.git.lock().unwrap().failed_late = false;
            r.merge_gate().await;
            assert!(r.merged(), "{}", r.gate_says());
        });
    }

    /// One read that fails says nothing; a second in a row does.
    #[test]
    fn a_pull_request_that_cant_be_read_twice_leaves_the_queue() {
        deep(|| async {
            let r = in_the_queue().await;
            r.git.lock().unwrap().refuses = Some("/pulls/1");
            r.merge_gate_looks(false, true, 0).await;
            assert!(r.queued(), "once: {}", r.gate_says());
            r.merge_gate_looks(false, true, 1).await;
            assert!(!r.queued(), "twice: {}", r.gate_says());
        });
    }

    /// Checks that run again or fail are the queue's to judge. An approval
    /// that is gone meanwhile is not.
    #[test]
    fn a_queued_pull_request_needs_its_approval_whatever_the_checks_say() {
        deep(|| async {
            for ci in [None, Some("failure")] {
                let r = in_the_queue().await;
                r.git.lock().unwrap().ci = ci;
                r.merge_gate().await;
                assert!(r.queued(), "{ci:?}: {}", r.gate_says());
                r.git.lock().unwrap().approved_by = vec![ANAS];
                r.merge_gate().await;
                assert!(!r.queued(), "{ci:?}: {}", r.gate_says());
                r.says_it_left();
            }
        });
    }

    #[test]
    fn the_queues_merge_is_never_said_to_be_by_hand() {
        deep(|| async {
            let r = ready_to_merge().await;
            {
                let mut g = r.git.lock().unwrap();
                g.queue = Some(false);
                g.approved_by = vec!["devon-li"];
            }
            r.aws.store.fail_updates_of("settings", "queue_head");
            r.merge_gate().await;
            r.aws.store.works_again();
            assert!(r.queued(), "{}", r.gate_says());
            r.git.lock().unwrap().pull.as_mut().unwrap().merged = true;
            r.merge_gate().await;
            let says = r.gate_says();
            assert!(says.contains("Merged into `main`"), "{says}");
        });
    }

    /// Who can write is asked again right before the merge.
    #[test]
    fn the_merge_asks_again_who_can_write() {
        use crate::passes::review_actions::fetch_approvals;
        deep(|| async {
            let r = ready_to_merge().await;
            r.git.lock().unwrap().approved_by = vec!["devon-li"];
            let (gh, head) = (r.github(), r.git.lock().unwrap().head());
            let a = fetch_approvals(&gh, "fernway", "shop", 1, &head)
                .await
                .unwrap();
            assert_eq!(a.approved_by, ["devon-li"]);
            r.git.lock().unwrap().only_read = vec!["devon-li"];
            let merge = gh.merge_pull_request("fernway", "shop", 1, &head, "squash", None, &[]);
            let said = merge.await.unwrap();
            assert!(matches!(said, MergeOutcome::NeedsPerson), "{said:?}");
            let said = gh
                .enqueue_pull_request("fernway", "shop", 1, &head, &[])
                .await;
            let said = said.unwrap();
            assert!(matches!(said, MergeOutcome::NeedsPerson), "{said:?}");
        });
    }

    /// The machine's work is on its pull request, and CI passed.
    async fn ready_to_merge() -> Replay {
        let mut r = Replay::new().await;
        r.reach_the_code().await;
        r.machine_sends(1, NOTED, Some(all_passed())).await;
        r.go_on().await;
        r.git.lock().unwrap().ci = Some("success");
        r.go_on().await;
        r.git.lock().unwrap().pull.as_mut().unwrap().draft = false;
        r
    }

    /// Each approval counts for the commit it was given on: somebody else's
    /// of an earlier one says nothing of what came since, and still counts
    /// when only the base came in.
    #[test]
    fn an_approval_is_of_what_its_person_saw() {
        for (newer_work, merges) in [(true, false), (false, true)] {
            deep(move || async move {
                let r = ready_to_merge().await;
                {
                    let mut g = r.git.lock().unwrap();
                    let seen = g.head();
                    let branch = g.pull.as_ref().unwrap().branch.clone();
                    g.approved_before = vec![("devon-li", seen)];
                    g.approved_by = vec![ANAS];
                    if newer_work {
                        let more = ("src/cart/more.ts", "export const more = 1;\n");
                        g.coderhelm_writes(&branch, more, "SHOP-42: More");
                    }
                    g.main_moves("README.md", "Moved\n");
                }
                let github = r.github();
                let branch = r.row()["branch"].as_str().unwrap().to_string();
                let brought = github.merge_branch("fernway", "shop", &branch, "main", "Merge main");
                assert!(brought.await.unwrap());
                r.merge_gate().await;
                assert_eq!(r.merged(), merges, "{}", r.whole_story());
            });
        }
    }

    /// Neither the merge nor the queue takes the yes of whose machine it was.
    #[test]
    fn the_merge_call_and_the_queue_ask_for_somebody_else() {
        deep(|| async {
            let r = ready_to_merge().await;
            r.git.lock().unwrap().approved_by = vec![ANAS];
            let head = r.git.lock().unwrap().head();
            let (gh, hers) = (r.github(), [ANAS.to_string()]);
            let merge = gh.merge_pull_request("fernway", "shop", 1, &head, "squash", None, &hers);
            let said = merge.await.unwrap();
            assert!(matches!(said, MergeOutcome::NeedsPerson), "{said:?}");
            let queue = gh.enqueue_pull_request("fernway", "shop", 1, &head, &hers);
            let said = queue.await.unwrap();
            assert!(matches!(said, MergeOutcome::NeedsPerson), "{said:?}");
        });
    }

    /// Somebody else's yes that is taken back while the gate works is gone.
    #[test]
    fn an_approval_taken_back_meanwhile_merges_nothing() {
        for reads in 1..=3 {
            deep(move || async move {
                let r = ready_to_merge().await;
                {
                    let mut g = r.git.lock().unwrap();
                    g.approved_by = vec!["devon-li"];
                    g.approvals_change = Some((reads, ANAS));
                }
                r.merge_gate().await;
                let left = r.git.lock().unwrap().approvals_change;
                assert!(left.is_some_and(|(n, _)| n == 0), "{left:?}");
                assert!(!r.merged(), "after {reads}: {}", r.whole_story());
            });
        }
    }

    /// Retry makes a new run of the ticket, which goes on from the branch.
    #[test]
    fn a_retry_keeps_whose_work_it_goes_on_from() {
        deep(|| async {
            let mut r = Replay::first_round_landed().await;
            let first = r.run.clone();
            r.retries("failed").await;
            assert_ne!(r.run, first);
            let t = r.tables();
            let rec = t.run_local(TEAM, &r.run).await.unwrap().unwrap();
            assert_eq!(rec.wrote.people, [ANA], "{}", r.whole_story());
        });
    }

    /// The mark is there before the work is on any branch, and without it the
    /// work isn't put there.
    #[test]
    fn work_that_cant_be_marked_goes_on_no_branch() {
        deep(|| async {
            let r = Replay::new().await;
            let t = r.tables();
            assert!(theirs::mark(&t, (TEAM, "no-such-run"), ANA).await.is_err());
            assert!(theirs::mark(&t, (TEAM, &r.run), " ").await.is_err());
        });
    }

    /// The rule never says yes when it couldn't read whose work it is.
    #[test]
    fn a_rule_that_cant_read_says_no() {
        deep(|| async {
            let r = Replay::first_round_landed().await;
            r.has_a_pull_request().await;
            r.git.lock().unwrap().fails_reading_the_pulls_commits = true;
            let by = ["devon-li".to_string()];
            let on = ("fernway", "shop", 1);
            let said = merge_rule::check(&r.state, &r.github(), TEAM, on, &by, true).await;
            assert!(said.is_err(), "{said:?}");
            // The team's runs as well.
            r.git.lock().unwrap().fails_reading_the_pulls_commits = false;
            r.aws.store.fail_reads("runs", TEAM);
            let said = merge_rule::check(&r.state, &r.github(), TEAM, on, &by, true).await;
            assert!(said.is_err(), "the runs: {said:?}");
        });
    }

    /// A machine's round in the list, of which nothing landed, doesn't make
    /// the run a machine's.
    #[test]
    fn a_machines_round_that_landed_nothing_asks_for_no_review() {
        deep(|| async {
            let r = Replay::first_round_landed().await;
            r.has_a_pull_request().await;
            r.forgets_its_machine().await;
            r.is_the_clouds().await;
            r.a_machine_began(2, RoundKind::CiFix).await;
            assert_eq!(r.rule_in("shop", ANAS).await, None, "{}", r.whole_story());
            let sets = [
                ("runner_person", text(ANA)),
                ("local_written_by", text("Ana Moreau")),
            ];
            r.tables().set_run(TEAM, &r.run, &sets).await.unwrap();
            r.needs_somebody_else_in("shop", "landed").await;
        });
    }
}

impl Replay {
    /// Ana's machine says it works on `works` other rounds and has `free`
    /// places left; the server knows those rounds as claimed.
    async fn works_on(&self, works: u32, free: u32) {
        use common::local_runs::api::poll::HeldRun;
        use common::local_runs::store::Work;
        let t = self.tables();
        let mut held = vec![];
        for i in 0..works {
            let run = format!("01OTHER{i}");
            let work = Work {
                team_id: TEAM.into(),
                person_id: ANA.into(),
                run_id: run.clone(),
                round: 1,
                kind: Some(RoundKind::Initial),
                repo: "fernway/shop".into(),
                state: "claimed".into(),
                device: "mbp".into(),
                ..Default::default()
            };
            t.put_work(&work).await.unwrap();
            held.push(HeldRun {
                run_id: run,
                round: 1,
                epoch: 1,
                acked_seq: 0,
                alive: true,
                interrupted: false,
            });
        }
        let devices = t.devices(TEAM).await.unwrap();
        let d = devices.into_iter().find(|d| d.device_id == "mbp");
        let beat = PollRequest {
            free_slots: free,
            held,
            ..d.unwrap().beat.unwrap()
        };
        let now = chrono::Utc::now().timestamp();
        t.beat(TEAM, "mbp", &beat, now).await.unwrap();
    }

    async fn ana_chose(
        &self,
        f: impl FnOnce(&mut common::local_runs::api::machines::PersonSettings),
    ) {
        use common::local_runs::store::Write;
        let t = self.tables();
        let mut set = t.settings_of(TEAM, ANA).await.unwrap();
        let version = set.version;
        f(&mut set);
        let saved = t.save_settings(TEAM, ANA, &set, version).await.unwrap();
        assert_eq!(saved, Write::Done);
    }
}

/// How long the open round waits before the cloud takes it, in minutes.
async fn waits_minutes(r: &Replay) -> i64 {
    let w = r.offered_round().await;
    (w.due_at() - chrono::Utc::now().timestamp() + 30) / 60
}

/// A machine with a place left takes a second round at once; one with none
/// left is busy, and the round waits for it whatever its person chose for a
/// machine that is off.
#[test]
fn a_round_goes_to_a_machine_by_its_free_places() {
    use crate::passes::local_run::fix_route::Routed;
    use common::local_runs::api::policy::Fallback;
    deep(|| async {
        for (free, minutes) in [(1, 10), (0, 30)] {
            let r = Replay::first_round_landed().await;
            r.ana_chose(|s| {
                s.slots = 2;
                s.machine_offline.insert("mbp".into(), Fallback::CloudNow);
            })
            .await;
            r.works_on(2 - free, free).await;
            let routed = r.a_comment_is_routed(9).await;
            assert!(matches!(routed, Routed::Local), "{}", r.whole_story());
            assert_eq!(waits_minutes(&r).await, minutes, "{}", r.whole_story());
        }
    });
}

/// What the place of a round depends on can't be read: it goes nowhere yet,
/// and its message comes again.
#[test]
fn a_round_waits_for_what_couldnt_be_read() {
    use crate::passes::local_run::fix_route::Routed;
    deep(|| async {
        let r = Replay::first_round_landed().await;
        let from = r.aws.store.sent().len();
        r.aws.store.fail_reads("settings", TEAM);
        let routed = r.a_comment_is_routed(9).await;
        r.aws.store.works_again();
        assert!(matches!(routed, Routed::Busy), "{}", r.whole_story());
        assert_eq!(r.aws.store.sent().len(), from + 1);
        // GitHub fails once too: the branch is read again.
        let branch = r.row()["local_branch"].as_str().unwrap().to_string();
        let read = format!("git/ref/heads/{branch}").leak();
        r.git.lock().unwrap().refuses_once = Some(read);
        let routed = r.a_comment_is_routed(9).await;
        assert!(matches!(routed, Routed::Local), "{}", r.whole_story());
    });
}

/// "Run the next round on my machine" is this one round's: it goes before
/// what its person chose for all fixes. What they switched off, or didn't
/// pick, stays so: the cloud runs the round at once and the run says why.
#[test]
fn the_next_round_on_my_machine_goes_there() {
    use crate::passes::local_run::fix_route::Routed;
    use common::local_runs::api::machines::FixChoice;
    deep(|| async {
        for cloud in [false, true] {
            for (once, on, picked) in [
                (true, true, true),
                (false, true, true),
                (true, false, true),
                (true, true, false),
            ] {
                let r = Replay::first_round_landed().await;
                r.ana_chose(|s| {
                    s.fixes = FixChoice::Never;
                    s.on = on;
                    if !picked {
                        s.repos = vec!["fernway/other".into()];
                    }
                })
                .await;
                let mut sets = vec![(
                    "local_follow_choice",
                    text(if once { "local_once" } else { "" }),
                )];
                if cloud {
                    sets.push(("origin_executor", text("cloud")));
                    sets.push(("origin_device", text("")));
                }
                r.tables().set_run(TEAM, &r.run, &sets).await.unwrap();
                let routed = r.a_comment_is_routed(9).await;
                let story = r.whole_story();
                let there = once && on && picked;
                assert_eq!(matches!(routed, Routed::Local), there, "{cloud} {story}");
                let row = r.row();
                assert_eq!(row["local_follow_choice"], json!(""), "{story}");
                let said = row.to_string().contains("This round runs in the cloud: ");
                assert_eq!(said, once && !there, "{story}");
            }
        }
    });
}

/// A round that no machine of its person would be offered doesn't wait for one:
/// the cloud takes it at once, and the run says why.
#[test]
fn a_round_nobody_is_offered_goes_to_the_cloud_at_once() {
    use crate::passes::local_run::fix_route::Routed;
    deep(|| async {
        for (paused, picked, says) in [
            (true, true, "switched off or paused runs"),
            (false, false, "didn't pick this repository"),
            (false, true, ""),
        ] {
            let r = Replay::first_round_landed().await;
            r.ana_chose(|s| {
                s.paused = paused;
                if !picked {
                    s.repos = vec!["fernway/other".into()];
                }
            })
            .await;
            let routed = r.a_comment_is_routed(9).await;
            let story = r.whole_story();
            assert_eq!(matches!(routed, Routed::Local), says.is_empty(), "{story}");
            assert!(r.row().to_string().contains(says), "{story}");
        }
    });
}

/// While it can't be read whether a machine has a round of the run, the next
/// one waits, and never goes to the cloud. After ten minutes the run says so,
/// once.
#[test]
fn a_round_that_waits_for_long_says_what_for() {
    use crate::passes::local_run::fix_route::Routed;
    deep(|| async {
        let r = Replay::first_round_landed().await;
        let now = chrono::Utc::now().timestamp();
        let long = format!("{} {}", now - 601, now - 60);
        for (since, says) in [("", 0), (long.as_str(), 1), ("", 1)] {
            if !since.is_empty() {
                let since = [("local_place_waits", text(since))];
                r.tables().set_run(TEAM, &r.run, &since).await.unwrap();
            }
            r.aws.store.fail_reads("settings", TEAM);
            let routed = r.a_comment_is_routed(9).await;
            r.aws.store.works_again();
            assert!(matches!(routed, Routed::Busy), "{}", r.whole_story());
            let said = r.row()["progress_notes"].to_string();
            let said = said.matches("can't read yet whether a machine").count();
            assert_eq!(said, says, "{}", r.whole_story());
        }
        let routed = r.a_comment_is_routed(9).await;
        assert!(matches!(routed, Routed::Local), "{}", r.whole_story());
        assert_eq!(r.row()["local_place_waits"], json!(""));
    });
}

/// A round's place that can't be read for ten minutes: the cloud takes the
/// round, and the run says so. The machine chosen for it stays chosen until
/// the round is placed.
#[test]
fn a_place_that_cant_be_read_sends_the_round_to_the_cloud_in_the_end() {
    use crate::passes::local_run::fix_route::Routed;
    deep(|| async {
        let r = Replay::first_round_landed().await;
        let route = common::local_runs::team_route::machine_route("mbp", "Ana Moreau");
        let chosen = [("local_fix_pending", text(&route))];
        r.tables().set_run(TEAM, &r.run, &chosen).await.unwrap();
        // Her saved settings don't read.
        let key = format!("{}{ANA}", common::local_runs::store::PERSON_PREFIX);
        let broken = [
            ("pk", json!(TEAM)),
            ("sk", json!(key)),
            ("data", json!("{")),
        ];
        r.aws.store.put("settings", &broken);
        let routed = r.a_comment_is_routed(9).await;
        assert!(matches!(routed, Routed::Busy), "{}", r.whole_story());
        assert_eq!(r.row()["local_fix_pending"], json!(route));
        let now = chrono::Utc::now().timestamp();
        let long = format!("{} {}", now - 601, now - 60);
        let since = [("local_place_unread", text(&long))];
        r.tables().set_run(TEAM, &r.run, &since).await.unwrap();
        let routed = r.a_comment_is_routed(9).await;
        assert!(matches!(routed, Routed::Cloud), "{}", r.whole_story());
        let row = r.row();
        assert_eq!(row["local_fix_pending"], json!(""));
        assert_eq!(row["local_place_unread"], json!(""));
        assert!(row.to_string().contains("couldn't read where this round"));
    });
}
