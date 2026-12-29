//! zz. A CI fix moved one stop of a hero's shade and every check passed. A
//! planned-work round then put the ticket's stop back and turned the
//! contrast check into a note. Nothing put the fix back on Retry until the
//! run waited on its checks once more: the check of the plan came first,
//! read the old value as the work, and a fix that did come back was guarded
//! only once the checks had passed on it again.
//!
//! Guarantees, replayed from the queue message on (an invented storefront;
//! nothing from a real run):
//! - Retry of a cancelled or failed run, in the cloud or on a person's
//!   machine, puts the fix and its check back before any model is asked
//!   (`green_fix::at_start`), and so does a run that goes back to its checks,
//!   with a round parked or not (`green_fix::before_resume`);
//! - the check of the plan reads the restored files and is told they stay;
//! - nothing later in the run takes them out again: not a round that writes
//!   straight to the branch, not one that lands, not a machine's work, which
//!   lands without those files and with a note that names them;
//! - a landing of a machine's work that stops halfway, or can't start, is
//!   picked up again and lands once;
//! - when the checks fail on the fix again, a CI fix chooses another value
//!   and leaves the check as it is;
//! - what a person changed by hand stays as they left it;
//! - merging the base branch in keeps them when both changed the same line: a
//!   merge without the fix is asked for once more, then the fix's lines are
//!   put back at their place, then a coding step works them in. Only when
//!   that fails too is nothing pushed, and the run says what is missing. A
//!   value the base changed itself is the base's, and the run says which fix
//!   gave way.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use aws_sdk_dynamodb::types::AttributeValue;
use base64::Engine;
use common::local_runs::api::machines::RouteReason;
use common::local_runs::api::plan_here::PLAN_ROUND;
use common::local_runs::api::run::{Brief, RoundKind};
use common::local_runs::api::upload::FileChange;
use common::local_runs::sent;
use common::local_runs::store::{Accepted, AcceptedCommit, Tables};
use common::local_runs::LandMessage;
use common::messages::{ResumeMessage, WorkerMessage};
use serde_json::{json, Value};

use crate::models::{TicketMessage, TicketSource, TokenUsage};
use crate::passes::local_run::plan_here::{after_round, Draft};
use crate::replay_git::{Git, Pull, BASE};
use crate::replay_local::{self, deep, good_plan, streamed, ANA, TEAM};
use crate::WorkerState;

pub(super) const REPO: &str = "/repos/fernway/shop";
pub(super) const BRANCH: &str = "coderhelm/shop-31-hero";
const HERO: &str = "src/hero.tsx";
const SPEC: &str = "e2e/hero-contrast.spec.ts";
const FOOTER: &str = "src/footer.tsx";
const TICKET: &str = "Restyle the hero.\n\nAcceptance criteria\n\
    - The shade is `linear-gradient(black 0%, transparent 60%)`\n\
    - White text stays readable over a bright photo\n";
const ITEM: &str =
    "`src/hero.tsx` ends the shade at 80% where the plan's task says `transparent 60%`.";
const CHECK: &str = "  expect(ratio).toBeGreaterThanOrEqual(3);\n";
const NOTE: &str =
    "  test.info().annotations.push({ type: \"contrast\", description: String(ratio) });\n";
const MERGE: &str = "You resolve one merge conflict";
const JUDGE: &str = "You check a code change before its pull request opens";

fn hero(stop: u32) -> String {
    format!(
        "export function Hero({{ title }}: {{ title: string }}) {{\n  const shade = \
         \"linear-gradient(black 0%, transparent {stop}%)\";\n  return <h1 style={{{{ background: \
         shade }}}}>{{title}}</h1>;\n}}\n"
    )
}

fn spec(line: &str) -> String {
    format!(
        "import {{ expect, test }} from \"@playwright/test\";\nimport {{ contrast }} from \
         \"./contrast\";\n\ntest(\"the hero's text stays readable\", async ({{ page }}) => {{\n  \
         await page.goto(\"/\");\n  const ratio = await contrast(page, \"h1\");\n{line}}});\n"
    )
}

/// What happened, in order: every push to the pull request's branch and
/// every request the model got.
#[derive(Debug, Clone)]
pub(super) enum Step {
    Push {
        message: String,
        kept: bool,
        /// The branch's stop and what its test asks, for a failed assertion.
        has: String,
    },
    Model(String),
}

// ── GitHub, with the history the run left ──────────────────────────────

pub(super) fn commit(git: &mut Git, parent: &str, message: &str, files: &[(&str, &str)]) -> String {
    commit_by(git, "coderhelm[bot]", parent, message, files)
}

fn commit_by(
    git: &mut Git,
    who: &str,
    parent: &str,
    message: &str,
    files: &[(&str, &str)],
) -> String {
    let (_, at) = git.answer("GET", &format!("{REPO}/git/commits/{parent}"), b"");
    let tree: Vec<Value> = files
        .iter()
        .map(|(p, t)| json!({"path": p, "type": "blob", "mode": crate::clients::git_mode::FILE, "content": t}))
        .collect();
    let mut post = |to: &str, v: Value| {
        let (_, made) = git.answer(
            "POST",
            &format!("{REPO}/git/{to}"),
            v.to_string().as_bytes(),
        );
        made["sha"].as_str().unwrap().to_string()
    };
    let tree = post(
        "trees",
        json!({"base_tree": at["tree"]["sha"], "tree": tree}),
    );
    post(
        "commits",
        json!({"message": message, "tree": tree, "parents": [parent],
               "author": {"name": who, "date": "2030-01-01T00:00:00Z"}}),
    )
}

/// A commit on `main` by somebody of the team with the hero as `text`.
fn on_main(git: &mut Git, text: &str) -> String {
    let main = format!("{REPO}/git/refs/heads/main");
    let at = git.answer("GET", &main, b"").1["object"]["sha"].clone();
    let at = at.as_str().unwrap_or(BASE).to_string();
    let sha = commit_by(git, "Devon Li", &at, "Hero", &[(HERO, text)]);
    git.answer("PATCH", &main, json!({"sha": sha}).to_string().as_bytes());
    sha
}

/// Each changed file's patch as GitHub gives it: the changed lines only.
fn patches(git: &Git, files: &mut Value, from: &str, to: &str) {
    for f in files.as_array_mut().into_iter().flatten() {
        let path = f["filename"].as_str().unwrap_or("").to_string();
        let text = |at: &str| git.read(at, &path).unwrap_or_default();
        let whole = crate::clients::kept::patch(&path, &text(from), &text(to));
        let hunks = whole.find("@@").map_or("", |i| &whole[i..]);
        f["patch"] = json!(hunks.trim_end());
    }
}

/// Every commit carries its author's account, as GitHub names it.
fn accounts(v: &mut Value) {
    match v {
        Value::Array(a) => a.iter_mut().for_each(accounts),
        Value::Object(o) => {
            for side in ["author", "committer"] {
                let who = o
                    .get("commit")
                    .and_then(|c| c[side]["name"].as_str().map(str::to_string));
                let Some(who) = who else { continue };
                let kind = if who.ends_with("[bot]") {
                    "Bot"
                } else {
                    "User"
                };
                o.insert(side.into(), json!({"login": who, "type": kind, "id": 7}));
            }
            o.values_mut().for_each(accounts);
        }
        _ => {}
    }
}

fn github(
    git: &mut Git,
    ci: &HashMap<String, &'static str>,
    (method, path, sent): (&str, &str, &[u8]),
) -> (u16, Value) {
    let p = path.split('?').next().unwrap_or(path);
    let rest: Vec<&str> = p
        .strip_prefix(REPO)
        .unwrap_or("")
        .trim_start_matches('/')
        .split('/')
        .collect();
    let (status, mut out) = match (method, rest.as_slice()) {
        ("PUT", ["contents", file @ ..]) => {
            let v: Value = serde_json::from_slice(sent).unwrap_or(Value::Null);
            let s = |k: &str| v[k].as_str().unwrap_or("").to_string();
            let content = base64::engine::general_purpose::STANDARD
                .decode(s("content"))
                .unwrap_or_default();
            let text = String::from_utf8_lossy(&content).to_string();
            let to = format!("{REPO}/git/refs/heads/{}", s("branch"));
            let at = git.answer("GET", &to, b"").1["object"]["sha"].clone();
            let file = urlencoding::decode(&file.join("/")).unwrap().to_string();
            let sha = commit(
                git,
                at.as_str().unwrap_or(""),
                &s("message"),
                &[(&file, &text)],
            );
            git.answer("PATCH", &to, json!({"sha": sha}).to_string().as_bytes());
            (200, json!({"content": {}, "commit": {"sha": sha}}))
        }
        ("GET", ["commits", at @ .., "check-runs"]) => {
            let at = urlencoding::encode(&at.join("/")).to_string();
            let sha = git.answer("GET", &format!("{REPO}/commits/{at}"), b"").1["sha"].clone();
            let ended = sha.as_str().and_then(|s| ci.get(s));
            let run = json!({"id": 21, "name": "e2e", "head_sha": sha, "html_url": "",
                "status": if ended.is_some() { "completed" } else { "in_progress" },
                "conclusion": ended, "started_at": "2030-01-01T00:00:00Z",
                "completed_at": ended.map(|_| "2030-01-01T00:01:00Z"),
                "app": {"slug": "github-actions", "id": 15368}, "output": {}});
            (200, json!({"total_count": 1, "check_runs": [run]}))
        }
        ("GET", ["commits", at]) if !at.is_empty() => {
            let (status, mut c) = git.answer(method, path, sent);
            if let (Some(to), Some(from)) = (
                c["sha"].as_str().map(str::to_string),
                c["parents"][0]["sha"].as_str().map(str::to_string),
            ) {
                let span = format!("{REPO}/compare/{from}...{to}");
                c["files"] = git.answer("GET", &span, b"").1["files"].clone();
                patches(git, &mut c["files"], &from, &to);
            }
            (status, c)
        }
        ("GET", ["commits", at @ .., "status"]) if at.len() > 1 => {
            let at = format!("{REPO}/commits/{}", urlencoding::encode(&at.join("/")));
            let sha = git.answer("GET", &at, b"").1["sha"].clone();
            let at = format!("{REPO}/commits/{}/status", sha.as_str().unwrap_or(""));
            git.answer("GET", &at, b"")
        }
        ("GET", ["compare", ..]) => {
            let (status, mut c) = git.answer(method, path, sent);
            let from = c["merge_base_commit"]["sha"]
                .as_str()
                .unwrap_or("")
                .to_string();
            let to = p
                .split_once("...")
                .map_or(String::new(), |(_, t)| t.to_string());
            patches(git, &mut c["files"], &from, &to);
            (status, c)
        }
        ("GET", ["pulls", "1", "files"]) => {
            let (status, mut c) = git.answer(method, path, sent);
            let head = git.head();
            patches(git, &mut c, BASE, &head);
            (status, c)
        }
        _ => git.answer(method, path, sent),
    };
    accounts(&mut out);
    (status, out)
}

// ── The model: it always wants the old value ───────────────────────────

pub(super) fn asks_for_tools(calls: &[(&str, Value)]) -> String {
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

/// Whether a request is a coding model's.
pub(super) fn writes_code(req: &Value) -> bool {
    req["tools"]
        .as_array()
        .is_some_and(|t| t.iter().any(|t| t["name"] == "write_file"))
}

fn model(req: &Value, shade: String, merges: &mut Vec<String>) -> String {
    if req["system"].to_string().contains(MERGE) {
        let line = match merges.len() {
            0 | 1 => merges.first().cloned().unwrap_or_default(),
            _ => merges.remove(0),
        };
        return streamed(&format!("<resolved>\n{line}</resolved>"));
    }
    if req["system"].to_string().contains(JUDGE) {
        let f = json!({"findings": [{"point": "planned_work", "detail": ITEM}]});
        return streamed(&format!("```json\n{f}\n```"));
    }
    if !writes_code(req) {
        return streamed("{}");
    }
    if req["messages"].to_string().contains("tool_result") {
        return streamed("The shade is as the plan says.");
    }
    let write = |path: &str, text: String| {
        (
            "write_file",
            json!({"path": path, "content": text, "message": "Use the planned shade",
                   "reason": "The plan names this value."}),
        )
    };
    asks_for_tools(&[write(HERO, shade), write(SPEC, spec(NOTE))])
}

// ── The run ────────────────────────────────────────────────────────────

/// A coding model: its answer to a request.
pub(super) type Coder = Box<dyn Fn(&Value) -> String + Send>;

pub(super) struct Shop {
    /// Never dropped: the steps after the push ask for services the
    /// stand-in doesn't have (a sandbox), and go on without them.
    pub(super) aws: std::mem::ManuallyDrop<crate::fake_aws::Fake>,
    pub(super) state: WorkerState,
    pub(super) git: Arc<Mutex<Git>>,
    ci: Arc<Mutex<HashMap<String, &'static str>>>,
    pub(super) steps: Arc<Mutex<Vec<Step>>>,
    /// The stop the checks pass with.
    passes_at: u32,
    /// The stop a coding model writes.
    wants: Arc<Mutex<u32>>,
    /// What it answers for a line both sides of a merge changed, in turn;
    /// the last one from then on.
    merges: Arc<Mutex<Vec<String>>>,
    /// The hero a coding model writes, when not the plain one.
    rewrite: Arc<Mutex<Option<String>>>,
    /// What a coding model answers, when not that.
    pub(super) coder: Arc<Mutex<Option<Coder>>>,
    /// The run that ended, and the one Retry starts.
    old: String,
    run: String,
    taken: usize,
}

impl Shop {
    /// The storefront as the earlier run left it, that run `status`.
    async fn left(status: &str) -> Shop {
        Shop::left_on(status, None).await
    }

    /// The same where `main` had a hero already.
    async fn left_on(status: &str, first: Option<String>) -> Shop {
        let aws = crate::fake_aws::start().await;
        let mut git = Git::new();
        let start = match first {
            Some(text) => on_main(&mut git, &text),
            None => BASE.to_string(),
        };
        let built = commit(
            &mut git,
            &start,
            "SHOP-31: Restyle the hero",
            &[(HERO, &hero(60)), (SPEC, &spec(CHECK))],
        );
        let fixed = commit(
            &mut git,
            &built,
            "SHOP-31: Fix the failing checks",
            &[(HERO, &hero(80))],
        );
        let undone = commit(
            &mut git,
            &fixed,
            "SHOP-31: Finish the planned work still not done",
            &[(HERO, &hero(60)), (SPEC, &spec(NOTE))],
        );
        let at = json!({"ref": format!("refs/heads/{BRANCH}"), "sha": undone});
        git.answer(
            "POST",
            &format!("{REPO}/git/refs"),
            at.to_string().as_bytes(),
        );
        git.pull = Some(Pull {
            title: "SHOP-31: Restyle the hero".into(),
            body: "The hero's shade, as the ticket gives it.".into(),
            branch: BRANCH.into(),
            draft: true,
            merged: false,
        });
        let ci = HashMap::from([(built, "failure"), (fixed, "success"), (undone, "success")]);
        Shop::on(aws, git, ci, status).await
    }

    /// A run `status` on such a repository, whose CI ended as `ci` says on
    /// each commit.
    pub(super) async fn on(
        aws: crate::fake_aws::Fake,
        git: Git,
        ci: HashMap<String, &'static str>,
        status: &str,
    ) -> Shop {
        std::env::set_var("ANALYTICS_TABLE_NAME", "analytics");
        let (git, ci) = (Arc::new(Mutex::new(git)), Arc::new(Mutex::new(ci)));
        let steps: Arc<Mutex<Vec<Step>>> = Default::default();
        let answers = {
            let (git, ci, steps) = (git.clone(), ci.clone(), steps.clone());
            move |method: &str, path: &str, sent: &[u8]| {
                let mut g = git.lock().unwrap();
                let before = g.head();
                let out = github(&mut g, &ci.lock().unwrap(), (method, path, sent));
                let head = g.head();
                if head != before {
                    let c = g
                        .answer("GET", &format!("{REPO}/git/commits/{head}"), b"")
                        .1;
                    steps.lock().unwrap().push(Step::Push {
                        message: c["message"].as_str().unwrap_or("").to_string(),
                        kept: stays(&g),
                        has: has(&g),
                    });
                }
                out
            }
        };
        let key = format!("replay-{}", ulid::Ulid::new());
        let heard = steps.clone();
        let wants = Arc::new(Mutex::new(60));
        let stop = wants.clone();
        let merges: Arc<Mutex<Vec<String>>> = Default::default();
        let lines = merges.clone();
        let rewrite: Arc<Mutex<Option<String>>> = Default::default();
        let written = rewrite.clone();
        let coder: Arc<Mutex<Option<Coder>>> = Default::default();
        let codes = coder.clone();
        let reply = move |req: &Value| {
            heard.lock().unwrap().push(Step::Model(req.to_string()));
            if let Some(code) = codes.lock().unwrap().as_ref().filter(|_| writes_code(req)) {
                return code(req);
            }
            let shade = written.lock().unwrap().clone();
            let shade = shade.unwrap_or_else(|| hero(*stop.lock().unwrap()));
            model(req, shade, &mut lines.lock().unwrap())
        };
        replay_local::serve_model(&key, Arc::new(reply)).await;
        let http = replay_local::github(Arc::new(answers)).await;
        let state =
            crate::fake_aws_state::state_with(&aws.url, http, &replay_local::self_signed().0);

        let old = ulid::Ulid::new().to_string();
        let now = chrono::Utc::now().to_rfc3339();
        let put = |table: &str, item: Value| {
            let item: Vec<(&str, Value)> = item
                .as_object()
                .unwrap()
                .iter()
                .map(|(k, v)| (k.as_str(), v.clone()))
                .collect();
            aws.store.put(table, &item);
        };
        put(
            "settings",
            json!({"pk": TEAM, "sk": "SETTINGS#MODEL_PROVIDER", "api_key": key}),
        );
        put(
            "users",
            json!({"pk": TEAM, "sk": ANA, "role": "member", "status": "active",
                   "email": "ana@fernway.example", "name": "Ana Moreau", "github_login": "ana-moreau"}),
        );
        put(
            "repos",
            json!({"pk": TEAM, "sk": "REPO#fernway/shop", "repo_name": "fernway/shop", "enabled": true}),
        );
        put(
            "runs",
            json!({"team_id": TEAM, "run_id": old, "ticket_id": "SHOP-31", "ticket_source": "jira",
                   "title": "Restyle the hero", "ticket_body": TICKET, "status": status,
                   "current_pass": "review", "repo": "fernway/shop", "branch": BRANCH,
                   "base_branch": "main", "installation_id": 7, "issue_number": 0, "pr_number": 1,
                   "pr_url": "https://github.com/fernway/shop/pull/1",
                   "created_at": now, "updated_at": now}),
        );
        let shop = Shop {
            aws: std::mem::ManuallyDrop::new(aws),
            state,
            git,
            ci,
            steps,
            passes_at: 80,
            wants,
            merges,
            rewrite,
            coder,
            old,
            run: ulid::Ulid::new().to_string(),
            taken: 0,
        };
        shop.keep_plan();
        shop
    }

    /// The earlier run's plan and triage, as it left them.
    fn keep_plan(&self) {
        let prefix = crate::passes::openspec_prefix(TEAM, "SHOP-31", "fernway", "shop");
        let tasks = "- [x] `src/hero.tsx`: [modify] End the shade at `transparent 60%`\n\
             - [x] `e2e/hero-contrast.spec.ts`: [new] Check the text's contrast\n";
        for (name, text) in [
            (
                "proposal.md",
                "# Restyle the hero\n\n## Scope\n- In: the hero's shade.\n",
            ),
            (
                "design.md",
                "## Smallest change\nThe shade in `src/hero.tsx`.\n",
            ),
            ("tasks.md", tasks),
            (
                "spec.md",
                "Given the hero, when it shows, then its text is readable.\n",
            ),
            (crate::passes::plan::PLAN_RUN_FILE, self.old.as_str()),
        ] {
            let key = format!("{prefix}/{name}");
            self.aws
                .store
                .put_object("bucket", &key, text.as_bytes().to_vec());
        }
        let triage = json!({"triage": {"complexity": "simple", "summary": "Restyle the hero.",
            "branch_slug": "hero", "clarity": "clear", "questions": [], "intent": "feature"}});
        self.aws.store.put_object(
            "bucket",
            &crate::passes::run_triage_key(TEAM, "SHOP-31", &self.old),
            triage.to_string().into_bytes(),
        );
    }

    /// The earlier run's coding was done.
    async fn coded(self) -> Shop {
        let used = TokenUsage::default();
        crate::passes::save_checkpoint(&self.state, TEAM, &self.old, "review", BRANCH, 0, &used)
            .await;
        self
    }

    /// What Retry queues: a new run that goes on from the earlier one.
    fn retry(&self, assignee: Option<&str>) -> TicketMessage {
        TicketMessage {
            team_id: TEAM.into(),
            ticket_id: "SHOP-31".into(),
            title: "Restyle the hero".into(),
            body: TICKET.into(),
            source: TicketSource::Jira,
            installation_id: 7,
            base_branch: "main".into(),
            assignee_id: assignee.map(str::to_string),
            new_run_id: Some(self.run.clone()),
            resume_from: Some(self.old.clone()),
            ..Default::default()
        }
    }

    fn tables(&self) -> Tables {
        crate::passes::local_run::tables(&self.state)
    }

    async fn step(&self, msg: TicketMessage) {
        if let Err(e) = Box::pin(crate::passes::orchestrate_ticket(&self.state, msg)).await {
            eprintln!("the step ended with: {e}");
        }
    }

    pub(super) async fn resume(&self, msg: ResumeMessage) {
        if let Err(e) = Box::pin(crate::passes::resume::run(&self.state, msg)).await {
            eprintln!("the resume ended with: {e}");
        }
    }

    /// CI measures the head: it passes with the right stop and the check, and
    /// with any stop once the check is gone. A branch without the hero
    /// keeps the results it was given.
    fn checks_run(&self) {
        let git = self.git.lock().unwrap();
        let read = |p: &str| git.read(BRANCH, p).unwrap_or_default();
        if read(HERO).is_empty() {
            return;
        }
        let stop = format!("transparent {}%", self.passes_at);
        let ok = read(HERO).contains(&stop) || !read(SPEC).contains(CHECK);
        let ended = if ok { "success" } else { "failure" };
        self.ci.lock().unwrap().insert(git.head(), ended);
    }

    /// The step comes when it is due: some minutes after the last one.
    pub(super) fn time_passes(&self) {
        let now = chrono::Utc::now();
        for mut row in self.aws.store.rows("runs") {
            if row["status"] == json!("awaiting_ci") {
                row["updated_at"] = json!((now - chrono::Duration::minutes(5)).to_rfc3339());
                row[common::ci_watch::DUE_FIELD] = json!(now.timestamp() - 1);
                self.keep_row(&row);
            }
        }
    }

    pub(super) fn keep_row(&self, row: &Value) {
        let row = row.as_object().unwrap().iter();
        let item: Vec<(&str, Value)> = row.map(|(k, v)| (k.as_str(), v.clone())).collect();
        self.aws.store.put("runs", &item);
    }

    /// Everything the run queues for itself from here, `most` steps of it.
    pub(super) async fn go_on(&mut self, most: usize) {
        for _ in 0..most {
            let sent = self.aws.store.sent();
            let Some(body) = sent.get(self.taken) else {
                return;
            };
            self.taken += 1;
            self.checks_run();
            self.time_passes();
            match serde_json::from_str::<WorkerMessage>(body) {
                Ok(WorkerMessage::Ticket(m)) => self.step(m).await,
                Ok(WorkerMessage::Resume(m)) => self.resume(m).await,
                _ => {}
            }
        }
    }

    /// A planned-work round that writes straight to the pull request's
    /// branch, as the check of the plan starts one.
    async fn round_for_the_plan(&self) {
        let msg = TicketMessage {
            repo_owner: "fernway".into(),
            repo_name: "shop".into(),
            ..self.retry(None)
        };
        let secrets = &self.state.secrets;
        let github = crate::clients::github::GitHubClient::new(
            &secrets.github_app_id,
            &secrets.github_private_key,
            7,
            &self.state.http,
        )
        .unwrap();
        let provider = crate::agent::provider::ModelProvider::load_for_team(
            &self.state.dynamo,
            &self.state.config.settings_table_name,
            TEAM,
        )
        .await
        .unwrap();
        let plan = crate::passes::plan::PlanResult {
            proposal: String::new(),
            design: String::new(),
            tasks: format!("- [ ] `{HERO}`: [modify] End the shade at `transparent 60%`\n- [ ] `{SPEC}`: [modify] Check the contrast\n"),
            spec: String::new(),
            repo_tasks: Vec::new(),
            fix: None,
        };
        let before = self.steps.lock().unwrap().len();
        let (mut used, cache) = (TokenUsage::default(), crate::passes::FileCache::new());
        let round = crate::passes::implement::run(
            &self.state,
            &msg,
            &github,
            &plan,
            BRANCH,
            &[],
            "",
            Some(ITEM),
            "medium",
            &provider,
            &mut used,
            &cache,
            None,
            None,
            crate::passes::write_guard::RoundFor::ProofGap,
        );
        if let Err(e) = Box::pin(round).await {
            eprintln!("the planned-work round ended with: {e}");
        }
        let steps = self.steps.lock().unwrap();
        let asked = steps[before..].iter().any(|s| matches!(s, Step::Model(_)));
        assert!(asked, "the round never ran");
    }

    /// The fix and its check are back before a model was asked anything.
    fn back_first(&self) {
        let first = self.steps.lock().unwrap().first().cloned();
        let ok = matches!(&first, Some(Step::Push { kept: true, .. }));
        assert!(
            ok,
            "the first thing isn't the fix coming back\n{}",
            self.story()
        );
    }

    /// No push since has taken them out, and they are on the branch now.
    fn still_there(&self, after: &str) {
        let steps = self.steps.lock().unwrap().clone();
        let lost = steps
            .iter()
            .any(|s| matches!(s, Step::Push { kept: false, .. }));
        assert!(
            !lost && stays(&self.git.lock().unwrap()),
            "gone after {after}\n{}",
            self.story()
        );
    }

    /// The hero on the pull request's branch.
    fn shade(&self) -> String {
        let git = self.git.lock().unwrap();
        git.read(BRANCH, HERO).unwrap_or_default()
    }

    /// The requests the check of the plan got.
    fn judged(&self) -> Vec<String> {
        let steps = self.steps.lock().unwrap();
        steps
            .iter()
            .filter_map(|s| match s {
                Step::Model(r) if r.contains(JUDGE) => Some(r.clone()),
                _ => None,
            })
            .collect()
    }

    async fn brief(&self, round: u32) -> Option<Brief> {
        replay_local::brief_of(&self.tables(), TEAM, &self.run, round).await
    }

    /// Everything a failed assertion needs to be read without running it.
    pub(super) fn story(&self) -> String {
        let mut out = String::new();
        for s in self.steps.lock().unwrap().iter() {
            out.push_str(&match s {
                Step::Push { message, kept, has } => {
                    format!("push  kept={kept} {message:?}\n      {has}\n")
                }
                Step::Model(r) => {
                    let r: Value = serde_json::from_str(r).unwrap_or(Value::Null);
                    let sys: String = r["system"].to_string().chars().take(140).collect();
                    format!("model {sys}\n")
                }
            });
        }
        for r in self.aws.store.rows("runs") {
            out.push_str(&format!(
                "run {} status {} error {} {}\nnotes {:#}\n",
                r["run_id"], r["status"], r["error_kind"], r["error_message"], r["progress_notes"]
            ));
        }
        let mut git = self.git.lock().unwrap();
        let (_, listed) = git.answer("GET", &format!("{REPO}/pulls/1/commits"), b"");
        for c in listed.as_array().into_iter().flatten() {
            let (to, from) = (c["sha"].as_str().unwrap(), &c["parents"][0]["sha"]);
            let span = format!("{REPO}/compare/{}...{to}", from.as_str().unwrap_or(""));
            let files = git.answer("GET", &span, b"").1["files"].clone();
            let names = files
                .as_array()
                .into_iter()
                .flatten()
                .map(|f| &f["filename"]);
            let names: Vec<&Value> = names.collect();
            out.push_str(&format!("commit {to} {} {names:?}\n", c["message"]));
        }
        out.push_str(&format!("GitHub didn't know: {:#?}\n", git.unknown));
        out.push_str(&format!("queued: {:#?}\n", self.aws.store.sent()));
        out
    }
}

/// The fix's stop and the check as it was are on the branch.
fn stays(git: &Git) -> bool {
    let read = |p: &str| git.read(BRANCH, p).unwrap_or_default();
    read(HERO).contains("transparent 80%") && read(SPEC).contains(CHECK)
}

fn has(git: &Git) -> String {
    let read = |p: &str| git.read(BRANCH, p).unwrap_or_default();
    let (shade, test) = (read(HERO), read(SPEC));
    let stop = shade.split("transparent ").nth(1).unwrap_or("");
    let stop = stop.split('"').next().unwrap_or("");
    format!("{stop} {}", test.lines().rev().nth(1).unwrap_or("").trim())
}

/// Retry of a run whose coding was done, from its queue message to the last
/// step it queues.
fn a_retry_of(status: &'static str) {
    deep(move || async move {
        let mut r = Shop::left(status).await.coded().await;
        r.step(r.retry(None)).await;
        r.back_first();
        let judged = r.judged();
        assert!(
            !judged.is_empty(),
            "the plan was never checked\n{}",
            r.story()
        );
        for asked in &judged {
            assert!(asked.contains("transparent 80%"), "{asked}");
            assert!(asked.contains("Fixes a failing check needed"), "{asked}");
        }
        r.still_there("the first step");
        r.go_on(6).await;
        r.still_there("the steps after it");
        r.round_for_the_plan().await;
        r.still_there("a planned-work round on the branch");
    });
}

#[test]
fn retry_of_a_cancelled_run_puts_the_fix_back_first() {
    a_retry_of("cancelled");
}

#[test]
fn retry_of_a_failed_run_puts_the_fix_back_first() {
    a_retry_of("failed");
}

/// The run goes back to its checks (Retry on a red check, or simply its
/// next look), here with the head red.
#[test]
fn a_run_back_on_its_checks_puts_the_fix_back_first() {
    deep(|| async {
        let mut r = Shop::left("awaiting_ci").await;
        let head = r.git.lock().unwrap().head();
        r.ci.lock().unwrap().insert(head, "failure");
        r.waits(json!({"ci_retry_fresh": true}));
        r.resume(r.look()).await;
        r.back_first();
        r.go_on(4).await;
        r.still_there("the looks after it");
    });
}

/// The same with a planned-work round parked for this invocation.
#[test]
fn a_parked_round_waits_for_the_fix_to_be_back() {
    deep(|| async {
        let mut r = Shop::left("awaiting_ci").await;
        let now = chrono::Utc::now();
        r.waits(json!({(common::run_round::FIELD): {
            "kind": "planned_work", "number": 1, "attempt": 1, "state": "pending",
            "started_at": now.to_rfc3339(),
            "deadline_at": (now + chrono::Duration::hours(1)).to_rfc3339(),
            "feedback": ITEM, "scoped": true, "open": [ITEM]}}));
        r.resume(r.look()).await;
        r.back_first();
        r.go_on(4).await;
        r.still_there("the parked round");
    });
}

impl Shop {
    /// Adds `more` to the record of the run that waits on its checks.
    pub(super) fn waits(&self, more: Value) {
        let mut row = self.aws.store.rows("runs").remove(0);
        for (k, v) in more.as_object().unwrap() {
            row[k] = v.clone();
        }
        self.keep_row(&row);
    }

    pub(super) fn look(&self) -> ResumeMessage {
        ResumeMessage {
            team_id: TEAM.into(),
            run_id: self.old.clone(),
            installation_id: 7,
            ..Default::default()
        }
    }
}

/// The checks fail on the fix that came back: the run chooses another value
/// for the shade, can't touch the check, and ends with every check passing.
#[test]
fn a_put_back_fix_the_checks_refuse_gets_another_fix() {
    deep(|| async {
        let mut r = Shop::left("awaiting_ci").await;
        // No sandbox: CI is the first run of a fix.
        r.state.config.sandbox_project_name.clear();
        r.passes_at = 90;
        *r.wants.lock().unwrap() = 90;
        r.resume(r.look()).await;
        r.back_first();
        r.go_on(8).await;
        let git = r.git.lock().unwrap();
        let read = |p: &str| git.read(BRANCH, p).unwrap_or_default();
        let (shade, check) = (read(HERO), read(SPEC));
        drop(git);
        assert!(shade.contains("transparent 90%"), "{shade}\n{}", r.story());
        assert!(check.contains(CHECK), "{check}\n{}", r.story());
        let pushes = r.steps.lock().unwrap().clone();
        let pushes = pushes.iter().filter(|s| matches!(s, Step::Push { .. }));
        assert_eq!(pushes.count(), 2, "one put back, one fix\n{}", r.story());
        let looser = r.steps.lock().unwrap().iter().any(|s| match s {
            Step::Model(m) => m.contains("it loosens a test the checks passed with"),
            Step::Push { .. } => false,
        });
        assert!(looser, "the coder was never told\n{}", r.story());
    });
}

/// Somebody took the fix out by hand, or changed the check after the round
/// did: neither comes back, on Retry or on the run's next look.
fn a_person_wrote(path: &'static str, text: String) {
    deep(move || async move {
        let r = Shop::left("cancelled").await.coded().await;
        {
            let mut git = r.git.lock().unwrap();
            let head = git.head();
            // Titled as one of CoderHelm's own rounds.
            let title = "SHOP-31: Finish the planned work still not done";
            let sha = commit_by(&mut git, "Devon Li", &head, title, &[(path, &text)]);
            let to = format!("{REPO}/git/refs/heads/{BRANCH}");
            git.answer("PATCH", &to, json!({"sha": sha}).to_string().as_bytes());
        }
        r.step(r.retry(None)).await;
        assert!(!r.judged().is_empty(), "no plan check\n{}", r.story());
        let back = r
            .steps
            .lock()
            .unwrap()
            .iter()
            .any(|s| matches!(s, Step::Push { message, .. } if message.contains("It is back")));
        assert!(!back, "{}", r.story());
        let now = r.git.lock().unwrap().read(BRANCH, path);
        assert_eq!(now, Some(text), "{}", r.story());
    });
}

#[test]
fn what_a_person_took_out_stays_out() {
    a_person_wrote(HERO, hero(70));
}

#[test]
fn a_check_a_person_changed_stays_as_they_left_it() {
    a_person_wrote(SPEC, spec("  expect(ratio).toBeGreaterThan(2);\n"));
}

/// Retry with the person's machine on: it plans and codes there. The fix is
/// back before the machine is asked and the machine is told it stays. Work
/// it sends that takes the fix out lands without those files: the rest is
/// kept, and the run says what was left out.
fn on_a_persons_machine(planned: bool) {
    deep(move || async move {
        let mut r = Shop::left("failed").await;
        if !planned {
            // The plan on file is another run's: the machine plans.
            let prefix = crate::passes::openspec_prefix(TEAM, "SHOP-31", "fernway", "shop");
            let key = format!("{prefix}/{}", crate::passes::plan::PLAN_RUN_FILE);
            r.aws.store.put_object("bucket", &key, b"another".to_vec());
        }
        let t = r.tables();
        replay_local::ready_machine(&t).await;
        r.step(r.retry(Some(ANA))).await;
        r.back_first();
        if !planned {
            r.machine_plans().await;
        }
        let brief = r
            .brief(1)
            .await
            .unwrap_or_else(|| panic!("the machine wasn't asked to code\n{}", r.story()));
        assert_eq!(brief.kind, RoundKind::Initial);
        let told = serde_json::to_string(&brief).unwrap();
        assert!(told.contains("Fixes a failing check needed"), "{told}");

        r.machine_sends(&brief).await;
        r.still_there("the machine's work");
        let footer = r.git.lock().unwrap().read(BRANCH, FOOTER);
        assert!(footer.is_some(), "the rest is lost\n{}", r.story());
        let said = r.aws.store.rows("runs").iter().any(|row| {
            let notes = row["progress_notes"].to_string();
            notes.contains("Kept the machine's work except its changes to") && notes.contains(HERO)
        });
        assert!(said, "nothing says what was left out\n{}", r.story());
        r.go_on(4).await;
        r.still_there("the cloud going on from it");
    });
}

#[test]
fn retry_on_a_persons_machine_puts_the_fix_back_first() {
    on_a_persons_machine(true);
}

#[test]
fn a_machine_that_plans_the_retry_knows_the_fix_stays() {
    on_a_persons_machine(false);
}

impl Shop {
    /// The machine is asked for the plan, is told the fix stays, and sends
    /// one; asked again, it sends the same.
    async fn machine_plans(&mut self) {
        let t = self.tables();
        let asked = self.brief(PLAN_ROUND).await;
        let asked = asked.unwrap_or_else(|| panic!("no plan was asked for\n{}", self.story()));
        let asked = serde_json::to_string(&asked).unwrap();
        assert!(asked.contains("Fixes a failing check needed"), "{asked}");
        for _ in 0..2 {
            let plan = Draft {
                text: good_plan()
                    .replace("src/cart/summary.test.ts", SPEC)
                    .replace("src/cart/summary.ts", HERO),
                ..Default::default()
            };
            let key = Tables::blob_key(TEAM, &self.run, PLAN_ROUND, "plan");
            t.put_blob(&key, &plan).await.unwrap();
            self.taken = self.aws.store.sent().len();
            let rec = t.run_local(TEAM, &self.run).await.unwrap().unwrap();
            let why = RouteReason::AssigneeRunner;
            after_round(&self.state, &t, TEAM, &self.run, &rec, why)
                .await
                .unwrap();
            self.go_on(1).await;
            if self.brief(1).await.is_some() {
                return;
            }
        }
    }

    /// The machine sends the old stop and the note as its round's work.
    async fn machine_sends(&self, brief: &Brief) {
        self.machine_sends_as(brief, hero(60), spec(NOTE), None)
            .await;
    }

    /// The machine sends these two files, with what it found in them.
    async fn machine_sends_as(
        &self,
        brief: &Brief,
        shade: String,
        check: String,
        recheck: Option<common::local_runs::api::recheck::Recheck>,
    ) {
        let landing = self.machine_uploads(brief, shade, check, recheck).await;
        crate::passes::local_run::land::run(&self.state, landing)
            .await
            .unwrap();
    }

    /// The same work taken by the gate, its landing not started: kept on the
    /// run as the gate keeps it.
    async fn machine_uploads(
        &self,
        brief: &Brief,
        shade: String,
        check: String,
        recheck: Option<common::local_runs::api::recheck::Recheck>,
    ) -> LandMessage {
        let t = self.tables();
        let round = brief.round;
        let now = chrono::Utc::now().timestamp();
        let starts = self.starts(brief).await;
        let lease = t
            .claim_lease(
                TEAM,
                &self.run,
                "device:mbp",
                round,
                brief.kind,
                now,
                &starts,
            )
            .await
            .unwrap()
            .expect("the machine takes the round");
        // As the gateway's claim records it.
        let here = common::local_runs::api::machines::Executor::Local;
        t.set_origin(TEAM, &self.run, here, "mbp").await.unwrap();
        let file = |path: &str, text: String| FileChange {
            path: path.into(),
            mode: crate::clients::git_mode::FILE.into(),
            content_b64: Some(base64::engine::general_purpose::STANDARD.encode(text)),
        };
        let work = Accepted {
            base_sha: brief.base_sha.clone(),
            repo: "fernway/shop".into(),
            installation_id: 7,
            person_id: ANA.into(),
            commits: vec![AcceptedCommit {
                message: "Use the planned shade".into(),
                files: vec![
                    file(HERO, shade),
                    file(SPEC, check),
                    file(FOOTER, "export const Footer = () => null;\n".into()),
                ],
            }],
            recheck,
            lockfiles: Default::default(),
        };
        let key = Tables::blob_key(TEAM, &self.run, round, "upload-1");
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
        self.keep(&landing, lease.epoch).await;
        // It is kept until it is known where it is, and what it has isn't.
        let open = [sent::opened(&[&landing.upload_key])];
        t.set_run(TEAM, &self.run, &open).await.unwrap();
        let rec = t.run_local(TEAM, &self.run).await.unwrap().unwrap();
        let mut older = rec.work_in(&landing.upload_key);
        older.retain(|k| *k != landing.upload_key);
        t.work_ends(TEAM, &self.run, &older, "").await.unwrap();
        landing
    }

    /// What the claim of a round says it starts with.
    async fn starts(&self, brief: &Brief) -> Vec<(&'static str, AttributeValue)> {
        let text = |v: &str| AttributeValue::S(v.into());
        let from = common::local_runs::store::GOES_ON_FROM;
        if brief.check_only.is_some() {
            return vec![(from, text(""))];
        }
        let rec = self.tables().run_local(TEAM, &self.run).await;
        let rec = rec.unwrap().unwrap();
        let (codes, none) = sent::codes();
        vec![(from, text(&rec.checkpoint)), (codes, text(&none))]
    }

    /// Its machine sent half of `round` and went away.
    async fn sends_half(&self, round: u32) {
        let t = self.tables();
        let key = Tables::blob_key(TEAM, &self.run, round, &sent::checkpoint(1));
        t.put_blob(&key, &json!("half")).await.unwrap();
        let rec = t.run_local(TEAM, &self.run).await.unwrap().unwrap();
        let mut sets = sent::goes_on_from(&rec, &key);
        sets.push(sent::sent_now(1_766_600_000));
        t.set_run(TEAM, &self.run, &sets).await.unwrap();
    }

    /// The run landed: none of its machine's work waits for anything, and the
    /// only branch is its own.
    async fn nothing_is_left(&self) {
        let rec = self.tables().run_local(TEAM, &self.run).await;
        let rec = rec.unwrap().unwrap();
        assert_eq!(rec.kept.open(), [""; 0], "{}", self.story());
        assert_eq!(rec.checkpoint, "", "{}", self.story());
        let g = self.git.lock().unwrap();
        let heads = g.refs.keys().filter_map(|r| r.strip_prefix("heads/"));
        let more: Vec<_> = heads.filter(|b| !["main", BRANCH].contains(b)).collect();
        assert!(more.is_empty(), "{more:?}");
    }

    /// The landing kept on the run, for the lease at `epoch`.
    async fn keep(&self, m: &LandMessage, epoch: u64) {
        let sets = [
            (
                "local_landing",
                AttributeValue::S(serde_json::to_string(m).unwrap()),
            ),
            ("local_landing_epoch", AttributeValue::N(epoch.to_string())),
        ];
        self.tables().set_run(TEAM, &self.run, &sets).await.unwrap();
    }

    /// Ana's machine did the work of a Retry; its landing hasn't started.
    async fn finished() -> (Shop, LandMessage) {
        let r = Shop::left("failed").await;
        replay_local::ready_machine(&r.tables()).await;
        r.step(r.retry(Some(ANA))).await;
        let brief = r.brief(1).await.expect("the machine is asked to code");
        let landing = r.machine_uploads(&brief, hero(60), spec(NOTE), None).await;
        (r, landing)
    }

    /// Its landing stops once the branch moved, and its lease runs out.
    async fn stops_after_its_push(&self, landing: &LandMessage) {
        let held = self.aws.store.stop_update("pushed");
        tokio::select! {
            _ = crate::passes::local_run::land::run(&self.state, landing.clone()) => {
                panic!("never landed\n{}", self.story())
            }
            _ = held.came.notified() => {}
        }
        assert!(
            self.footer().is_some(),
            "nothing was pushed\n{}",
            self.story()
        );
        self.lease_runs_out();
    }

    /// Where the pull request's branch is.
    fn at(&self) -> String {
        self.git.lock().unwrap().head()
    }

    /// The branch is put at `sha`, as a person's forced push does.
    fn somebody_moves_it_to(&self, sha: &str) {
        let at = format!("{REPO}/git/refs/heads/{BRANCH}");
        let sent = json!({"sha": sha, "force": true}).to_string();
        self.git
            .lock()
            .unwrap()
            .answer("PATCH", &at, sent.as_bytes());
    }

    /// One text or number of the run's record.
    fn on_run(&self, field: &str) -> Value {
        let rows = self.aws.store.rows("runs");
        let row = rows.iter().find(|r| r["run_id"] == json!(self.run));
        row.map_or(Value::Null, |r| r[field].clone())
    }

    /// The worker that held the landing is gone, and its lease ran out.
    fn lease_runs_out(&self) {
        let rows = self.aws.store.rows("runs");
        let mut row = rows
            .into_iter()
            .find(|r| r["run_id"] == json!(self.run))
            .unwrap();
        row["lease_until"] = json!(chrono::Utc::now().timestamp() - 1);
        self.keep_row(&row);
    }

    /// Somebody commits on the pull request's branch. The new head.
    fn somebody_commits(&self) -> String {
        let mut git = self.git.lock().unwrap();
        let head = git.head();
        let sha = commit_by(
            &mut git,
            "sam",
            &head,
            "Add a banner",
            &[("src/banner.tsx", "export const Banner = () => null;\n")],
        );
        let at = format!("{REPO}/git/refs/heads/{BRANCH}");
        git.answer("PATCH", &at, json!({"sha": sha}).to_string().as_bytes());
        sha
    }

    /// The next steps queued for the run so far.
    fn next_steps(&self) -> usize {
        let sent = self.aws.store.sent();
        let ticket = |m: &&String| {
            matches!(
                serde_json::from_str::<WorkerMessage>(m),
                Ok(WorkerMessage::Ticket(_))
            )
        };
        sent.iter().filter(ticket).count()
    }
}

/// A person's machine finished its work and the worker landing it stopped at
/// the write of `step`, after the branch moved. Sent again, the landing goes
/// on from there: nothing is pushed twice, a commit somebody made meanwhile
/// stays, and the run goes on once.
fn a_landing_stops_at(step: &'static str) {
    use crate::passes::local_run::land;
    deep(move || async move {
        let mut r = Shop::left("failed").await;
        replay_local::ready_machine(&r.tables()).await;
        r.step(r.retry(Some(ANA))).await;
        let brief = r.brief(1).await.expect("the machine is asked to code");
        let landing = r.machine_uploads(&brief, hero(60), spec(NOTE), None).await;
        let steps = r.next_steps();
        let held = r.aws.store.stop_update(step);
        tokio::select! {
            _ = land::run(&r.state, landing.clone()) => panic!("never wrote {step}\n{}", r.story()),
            _ = held.came.notified() => {}
        }
        let footer = r.git.lock().unwrap().read(BRANCH, FOOTER);
        assert!(footer.is_some(), "the branch hasn't moved\n{}", r.story());
        let head = r.somebody_commits();

        // While its lease runs it may still be at work: left alone.
        land::run(&r.state, landing.clone()).await.unwrap();
        assert_eq!(r.next_steps(), steps, "two at once\n{}", r.story());

        r.lease_runs_out();
        land::run(&r.state, landing.clone()).await.unwrap();
        assert_eq!(r.next_steps(), steps + 1, "it stays stuck\n{}", r.story());
        assert_eq!(r.git.lock().unwrap().head(), head, "{}", r.story());
        assert_eq!(r.on_run("local_state"), json!("pushed"));
        assert_eq!(r.on_run("local_landing"), json!(""));
        assert_eq!(r.on_run("lease_holder"), json!(""));

        // Done is done, however often it comes.
        land::run(&r.state, landing).await.unwrap();
        assert_eq!(r.next_steps(), steps + 1, "{}", r.story());
        assert_eq!(r.git.lock().unwrap().head(), head, "{}", r.story());
        r.taken = r.aws.store.sent().len();
    });
}

#[test]
fn a_landing_that_stops_once_the_branch_moved_lands_once() {
    a_landing_stops_at("pushed");
}

#[test]
fn a_landing_that_stops_before_the_next_step_goes_on_to_it() {
    a_landing_stops_at("implement");
}

/// The same in a round on the pull request's own branch: its one commit is
/// recognised, never pushed again or refused as somebody's change.
#[test]
fn a_fix_round_that_stops_after_its_push_lands_once() {
    use crate::passes::local_run::land;
    deep(|| async {
        let r = Shop::left("failed").await;
        let t = r.tables();
        replay_local::ready_machine(&t).await;
        r.step(r.retry(Some(ANA))).await;
        let mut brief = r.brief(1).await.expect("the machine is asked to code");
        brief.kind = RoundKind::CiFix;
        brief.base_sha = r.git.lock().unwrap().head();
        let key = Tables::blob_key(TEAM, &r.run, 1, "brief");
        t.put_blob(&key, &brief).await.unwrap();
        let on = AttributeValue::S(BRANCH.into());
        t.set_run(TEAM, &r.run, &[("local_pr_branch", on)])
            .await
            .unwrap();
        let landing = r.machine_uploads(&brief, hero(60), spec(NOTE), None).await;
        let held = r.aws.store.stop_update("pushed");
        tokio::select! {
            _ = land::run(&r.state, landing.clone()) => panic!("never landed\n{}", r.story()),
            _ = held.came.notified() => {}
        }
        assert!(r.footer().is_some(), "nothing was pushed\n{}", r.story());
        let head = r.somebody_commits();
        r.lease_runs_out();
        // Retry put the run back to work to land it: CI comes next.
        let working = AttributeValue::S("running".into());
        t.set_run(TEAM, &r.run, &[("status", working)])
            .await
            .unwrap();
        land::run(&r.state, landing).await.unwrap();
        assert_eq!(r.on_run("local_state"), json!("pushed"), "{}", r.story());
        assert_eq!(r.on_run("local_landing"), json!(""));
        assert_eq!(r.git.lock().unwrap().head(), head, "{}", r.story());
        assert_eq!(r.on_run("status"), json!("awaiting_ci"), "{}", r.story());
    });
}

/// The run moved on without this landing (another worker did it, and never
/// took it off the run): sent again, it moves nothing.
#[test]
fn a_landing_the_run_moved_on_without_is_over() {
    use crate::passes::local_run::land;
    deep(|| async {
        for cloud in ["", "it was asleep"] {
            let (r, landing) = Shop::finished().await;
            let landing = LandMessage {
                cloud: cloud.into(),
                ..landing
            };
            r.keep(&landing, landing.epoch).await;
            let t = r.tables();
            let now = chrono::Utc::now().timestamp();
            t.take_over(TEAM, &r.run, landing.epoch, "cloud:land", now, &[])
                .await
                .unwrap();
            t.release(TEAM, &r.run, "cloud:land", landing.epoch + 1, &[])
                .await
                .unwrap();
            let (head, steps) = (r.somebody_commits(), r.next_steps());
            land::run(&r.state, landing).await.unwrap();
            assert_eq!(r.at(), head, "{cloud}: {}", r.story());
            assert_eq!(r.next_steps(), steps, "{cloud}: {}", r.story());
        }
    });
}

/// A round isn't offered while finished work is on its way to the branch. Once
/// the run went on without that work, it is off the run with the new round.
#[test]
fn a_new_round_ends_an_earlier_landing() {
    use common::local_runs::api::machines::{Executor, LocalState};
    deep(|| async {
        for state in [LocalState::Queued, LocalState::WaitingForMachine] {
            let (r, _) = Shop::finished().await;
            let t = r.tables();
            assert!(t
                .run_local(TEAM, &r.run)
                .await
                .unwrap()
                .unwrap()
                .landing
                .is_some());
            let why = RouteReason::AssigneeRunner;
            let offer = || t.set_route(TEAM, &r.run, Executor::Local, why, Some(state));
            let before = (r.on_run("local_landing"), r.on_run("local_state"));
            assert!(offer().await.is_err(), "offered over it\n{}", r.story());
            let after = (r.on_run("local_landing"), r.on_run("local_state"));
            assert_eq!(after, before, "{}", r.story());
            let on = r.on_run("lease_epoch").as_u64().unwrap() + 1;
            let on = [("lease_epoch", AttributeValue::N(on.to_string()))];
            t.set_run(TEAM, &r.run, &on).await.unwrap();
            offer().await.unwrap();
            assert_eq!(r.on_run("local_landing"), json!(""));
        }
    });
}

/// Somebody committed while the machine had the run, and then it moves to
/// the cloud: the work so far goes there on top of their commit.
#[test]
fn a_move_to_the_cloud_takes_the_work_and_their_commit() {
    use crate::passes::local_run::tick;
    deep(|| async {
        let r = Shop::left("failed").await;
        let gone = r.machine_goes_away().await;
        let steps = r.next_steps();
        let theirs = r.somebody_commits();
        tick::run(&r.state, gone).await.unwrap();
        assert!(r.has_commit(&theirs), "{}", r.story());
        assert!(r.footer().is_some(), "the work is lost\n{}", r.story());
        assert_eq!(r.next_steps(), steps + 1, "{}", r.story());
        assert_eq!(r.on_run("local_landing"), json!(""));
    });
}

/// The work was pushed and its worker stopped; then somebody squashed the
/// branch. The work is there, so the branch stays as they left it.
#[test]
fn a_landing_picked_up_after_a_squash_moves_nothing() {
    use crate::passes::local_run::land;
    deep(|| async {
        let (r, landing) = Shop::finished().await;
        let steps = r.next_steps();
        r.stops_after_its_push(&landing).await;
        let squashed = {
            let mut g = r.git.lock().unwrap();
            let read = |p: &str| g.read(BRANCH, p).unwrap();
            let (h, s, f) = (read(HERO), read(SPEC), read(FOOTER));
            let files = [(HERO, h.as_str()), (SPEC, &s), (FOOTER, &f)];
            commit_by(&mut g, "sam", BASE, "Restyle the hero", &files)
        };
        r.somebody_moves_it_to(&squashed);
        land::run(&r.state, landing).await.unwrap();
        assert_eq!(r.at(), squashed, "{}", r.story());
        assert_eq!(r.next_steps(), steps + 1, "{}", r.story());
    });
}

/// What an earlier try wrote couldn't be read: that is never taken for
/// "nothing there", and the landing goes on once it can.
#[test]
fn a_failed_read_is_never_nothing_there() {
    use crate::passes::local_run::land;
    deep(|| async {
        let (r, landing) = Shop::finished().await;
        let steps = r.next_steps();
        r.stops_after_its_push(&landing).await;
        let head = r.somebody_commits();
        r.aws
            .store
            .fail_field_reads("runs", TEAM, "local_landing_built");
        land::run(&r.state, landing.clone()).await.unwrap();
        assert_eq!(r.at(), head, "{}", r.story());
        assert_eq!(r.next_steps(), steps, "{}", r.story());
        assert_eq!(r.kept().upload_key, landing.upload_key);

        r.aws.store.reads_work_again();
        land::run(&r.state, landing).await.unwrap();
        assert_eq!(r.at(), head, "{}", r.story());
        assert_eq!(r.next_steps(), steps + 1, "{}", r.story());
    });
}

/// A landing that can't start is sent again a limited number of times in a
/// row; then the sweep, with its own limit, has it.
#[test]
fn a_landing_that_never_starts_is_not_sent_for_ever() {
    deep(|| async {
        let (r, landing) = Shop::finished().await;
        let mut m = serde_json::to_value(&landing).unwrap();
        r.aws.store.fail_reads("runs", TEAM);
        let mut sends = 0;
        while sends <= 40 {
            let before = r.aws.store.sent().len();
            let msg: LandMessage = serde_json::from_value(m.clone()).unwrap();
            crate::passes::local_run::land::run(&r.state, msg)
                .await
                .unwrap();
            let Some(next) = r.aws.store.sent().into_iter().nth(before) else {
                break;
            };
            m = serde_json::from_str(&next).unwrap();
            sends += 1;
        }
        assert_eq!(sends, 10, "{}", r.story());
    });
}

impl Shop {
    /// A run whose machine sent work so far and then went away: the message
    /// that moves it to the cloud.
    async fn machine_goes_away(&self) -> common::local_runs::TickMessage {
        let t = self.tables();
        replay_local::ready_machine(&t).await;
        self.step(self.retry(Some(ANA))).await;
        let brief = self.brief(1).await.expect("the machine is asked to code");
        let work = self
            .machine_uploads(&brief, hero(60), spec(NOTE), None)
            .await;
        let text = |v: &str| AttributeValue::S(v.into());
        let sets = [
            ("local_checkpoint", text(&work.upload_key)),
            ("local_landing", text("")),
        ];
        t.set_run(TEAM, &self.run, &sets).await.unwrap();
        common::local_runs::TickMessage {
            team_id: TEAM.into(),
            run_id: self.run.clone(),
            round: 1,
            tick: common::local_runs::Tick::ToCloud {
                reason: RouteReason::AssigneeOfflineWaited.as_str().into(),
                epoch: None,
            },
        }
    }

    /// The landing kept on the run, as the sweep sends it.
    fn kept(&self) -> LandMessage {
        let kept = self.on_run("local_landing");
        serde_json::from_str(kept.as_str().unwrap_or(""))
            .unwrap_or_else(|_| panic!("the work isn't kept\n{}", self.story()))
    }
}

/// The worker stopped while the run moved to the cloud, its machine's work
/// already on the branch: the move goes on from there, with one next step,
/// and a commit made meanwhile stays.
#[test]
fn a_move_to_the_cloud_that_stopped_goes_on() {
    use crate::passes::local_run::{land, tick};
    deep(|| async {
        let r = Shop::left("failed").await;
        let gone = r.machine_goes_away().await;
        let steps = r.next_steps();
        let held = r.aws.store.stop_update("implement_started");
        tokio::select! {
            _ = tick::run(&r.state, gone) => panic!("it never carried the work\n{}", r.story()),
            _ = held.came.notified() => {}
        }
        assert!(r.footer().is_some(), "nothing was carried\n{}", r.story());
        let head = r.somebody_commits();
        let work = r.kept();
        // It may still be at work.
        land::run(&r.state, work.clone()).await.unwrap();
        assert_eq!(r.next_steps(), steps, "two at once\n{}", r.story());

        r.lease_runs_out();
        land::run(&r.state, work.clone()).await.unwrap();
        assert_eq!(r.next_steps(), steps + 1, "it stays stuck\n{}", r.story());
        assert_eq!(r.git.lock().unwrap().head(), head, "{}", r.story());
        assert_eq!(r.on_run("local_landing"), json!(""));
        assert_eq!(r.on_run("lease_holder"), json!(""));
        land::run(&r.state, work).await.unwrap();
        assert_eq!(r.next_steps(), steps + 1, "{}", r.story());
    });
}

/// An interrupted run nobody started again ended, and its person pressed
/// Retry (`retry_wait` in the gateway): the cloud goes on from the work the
/// machine had sent, also when no round waits for a machine any more.
#[test]
fn a_run_that_waited_too_long_goes_on_from_its_machines_work() {
    use crate::passes::local_run::tick;
    deep(|| async {
        let r = Shop::left("failed").await;
        let gone = r.machine_goes_away().await;
        let t = r.tables();
        t.delete_work(TEAM, ANA, &r.run).await.unwrap();
        let waits = AttributeValue::S("awaiting_start".into());
        let sets = [("local_state", waits)];
        t.set_run(TEAM, &r.run, &sets).await.unwrap();
        let steps = r.next_steps();
        let epoch = r.on_run("lease_epoch").as_u64().unwrap_or(0);
        let asked = common::local_runs::TickMessage {
            tick: common::local_runs::Tick::ToCloud {
                reason: RouteReason::OverrideCloud.as_str().into(),
                epoch: Some(epoch),
            },
            ..gone
        };
        tick::run(&r.state, asked).await.unwrap();
        assert!(r.footer().is_some(), "the work is lost\n{}", r.story());
        assert_eq!(r.next_steps(), steps + 1, "{}", r.story());
        assert_eq!(r.on_run("executor"), json!("cloud"));
    });
}

/// The machine's work couldn't be put on its branch: the cloud doesn't go on
/// without it, and the next try carries it.
#[test]
fn the_cloud_never_goes_on_without_the_machines_work() {
    use crate::passes::local_run::{land, tick};
    deep(|| async {
        let r = Shop::left("failed").await;
        let gone = r.machine_goes_away().await;
        let steps = r.next_steps();
        r.aws.store.fail_reads("users", TEAM);
        tick::run(&r.state, gone).await.unwrap();
        assert_eq!(
            r.next_steps(),
            steps,
            "it went on without it\n{}",
            r.story()
        );
        assert_eq!(r.footer(), None, "{}", r.story());
        let work = r.kept();

        r.aws.store.reads_work_again();
        land::run(&r.state, work).await.unwrap();
        assert_eq!(r.next_steps(), steps + 1, "{}", r.story());
        assert!(r.footer().is_some(), "the work is lost\n{}", r.story());
        assert_eq!(r.on_run("local_landing"), json!(""));
    });
}

/// The worker stopped right after it queued the next step, before it could
/// say the landing was over. The step starts, and the landing sent again
/// queues no second one.
#[test]
fn a_next_step_that_started_is_never_queued_again() {
    use crate::passes::local_run::land;
    deep(|| async {
        let r = Shop::left("failed").await;
        replay_local::ready_machine(&r.tables()).await;
        r.step(r.retry(Some(ANA))).await;
        let brief = r.brief(1).await.expect("the machine is asked to code");
        let landing = r.machine_uploads(&brief, hero(60), spec(NOTE), None).await;
        land::run(&r.state, landing.clone()).await.unwrap();
        let next = r.aws.store.sent().into_iter().rev().find_map(|m| {
            match serde_json::from_str::<WorkerMessage>(&m) {
                Ok(WorkerMessage::Ticket(m)) => Some(m),
                _ => None,
            }
        });
        let next = next.expect("the next step is queued");
        // As that worker left it.
        let epoch = r.on_run("lease_epoch").as_u64().unwrap();
        r.keep(&landing, epoch).await;
        let holder = AttributeValue::S("cloud:land".into());
        let sets = [("lease_holder", holder)];
        r.tables().set_run(TEAM, &r.run, &sets).await.unwrap();
        r.lease_runs_out();
        assert_eq!(r.on_run("local_state"), json!("pushed"));

        r.step(next).await;
        let steps = r.next_steps();
        land::run(&r.state, landing).await.unwrap();
        assert_eq!(r.next_steps(), steps, "a second step\n{}", r.story());
    });
}

/// A CI fix whose landing is picked up twice is one of the run's fix cycles.
#[test]
fn a_fix_round_landed_twice_counts_once() {
    deep(|| async {
        let r = Shop::left("failed").await;
        let table = &r.state.config.checkpoints_table_name;
        let sk = format!("RUN#{}", r.run);
        let row = [
            ("team_id", json!(TEAM)),
            ("sk", json!(sk)),
            ("review_cycle", json!(1)),
        ];
        r.aws.store.put(table, &row);
        let cycles = || {
            let rows = r.aws.store.rows(table);
            let row = rows.iter().find(|x| x["sk"] == json!(sk)).unwrap();
            row["review_cycle"].as_u64()
        };
        for (round, count) in [(2, 2), (2, 2), (3, 3)] {
            crate::passes::resume::count_ci_cycle(&r.state, TEAM, &r.run, round).await;
            assert_eq!(cycles(), Some(count), "round {round}");
        }
    });
}

/// The run couldn't be read when its landing came: the landing is sent again,
/// and the finished work stays on the run.
#[test]
fn a_landing_that_cannot_start_is_sent_again() {
    deep(move || async move {
        let r = Shop::left("failed").await;
        replay_local::ready_machine(&r.tables()).await;
        r.step(r.retry(Some(ANA))).await;
        let brief = r.brief(1).await.expect("the machine is asked to code");
        let landing = r.machine_uploads(&brief, hero(60), spec(NOTE), None).await;
        let before = r.aws.store.sent().len();
        r.aws.store.fail_reads("runs", TEAM);
        let _ = crate::passes::local_run::land::run(&r.state, landing.clone()).await;
        let sent: Vec<WorkerMessage> = r.aws.store.sent()[before..]
            .iter()
            .filter_map(|m| serde_json::from_str(m).ok())
            .collect();
        assert!(
            matches!(sent.as_slice(), [WorkerMessage::LocalLand(m)]
                if m.upload_key == landing.upload_key),
            "the finished work is dropped: {sent:?}"
        );
        assert_ne!(r.on_run("local_landing"), json!(""));
    });
}

impl Shop {
    /// Somebody commits on the pull request's branch. The new head.
    fn somebody_writes(&self, path: &str, text: &str) -> String {
        let mut git = self.git.lock().unwrap();
        let head = git.head();
        let sha = commit_by(&mut git, "sam", &head, "Change by hand", &[(path, text)]);
        let at = format!("{REPO}/git/refs/heads/{BRANCH}");
        git.answer("PATCH", &at, json!({"sha": sha}).to_string().as_bytes());
        sha
    }

    /// Whether the branch still has the commit `sha`.
    fn has_commit(&self, sha: &str) -> bool {
        let at = format!("{REPO}/compare/{sha}...{BRANCH}");
        let way = self.git.lock().unwrap().answer("GET", &at, b"").1["status"].clone();
        way == "ahead" || way == "identical"
    }

    /// Its landing pushed the work and got no further.
    async fn pushed(landing: &LandMessage, r: &Shop) {
        let held = r.aws.store.stop_update("pushed");
        tokio::select! {
            _ = crate::passes::local_run::land::run(&r.state, landing.clone()) => {
                panic!("never landed\n{}", r.story())
            }
            _ = held.came.notified() => {}
        }
        assert!(r.footer().is_some(), "nothing was pushed\n{}", r.story());
    }

    /// The run goes on in the cloud with that landing's work.
    async fn to_the_cloud(&self, landing: &LandMessage) {
        let why = RouteReason::RunnerNotReady;
        crate::passes::local_run::tick::to_cloud(&self.state, TEAM, &self.run, why, Some(landing))
            .await;
    }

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
}

const BANNER: &str = "src/banner.tsx";
const THEIRS: &str = "export const Banner = () => null;\n";

/// Somebody committed on the run's branch while the machine worked: the
/// machine's work goes on top, and nothing of theirs is lost. The earlier
/// try's commits stay too, under the work that takes their place.
#[test]
fn a_round_from_a_machine_keeps_every_commit_on_the_branch() {
    use crate::passes::local_run::land;
    deep(|| async {
        let (r, landing) = Shop::finished().await;
        let earlier = r.at();
        land::run(&r.state, landing).await.unwrap();
        assert!(r.footer().is_some(), "{}", r.story());
        assert!(r.has_commit(&earlier), "{}", r.story());

        let (r, landing) = Shop::finished().await;
        let theirs = r.somebody_writes(BANNER, THEIRS);
        land::run(&r.state, landing).await.unwrap();
        assert!(r.has_commit(&theirs), "{}", r.story());
        assert!(r.footer().is_some(), "the work is lost\n{}", r.story());
        let banner = r.git.lock().unwrap().read(BRANCH, BANNER);
        assert_eq!(banner.as_deref(), Some(THEIRS), "{}", r.story());
    });
}

/// What somebody committed clashes with the work: the branch stays exactly
/// as they left it, and the run says so.
#[test]
fn a_branch_whose_commits_clash_is_left_alone() {
    use crate::passes::local_run::land;
    deep(|| async {
        let (r, landing) = Shop::finished().await;
        let steps = r.next_steps();
        let theirs = r.somebody_writes(FOOTER, "export const Footer = () => 1;\n");
        land::run(&r.state, landing).await.unwrap();
        assert_eq!(r.at(), theirs, "{}", r.story());
        assert!(r.says("The branch stays as it is"), "{}", r.story());
        assert!(!r.says("didn't pass CoderHelm's checks"), "{}", r.story());
        assert!(!r.says("didn't take the run"), "{}", r.story());
        // The work is on a branch of its own, and the cloud goes on.
        let aside = format!("{BRANCH}-machine-1");
        assert!(r.says(&aside), "{}", r.story());
        let work = r.git.lock().unwrap().read(&aside, FOOTER);
        let machines = "export const Footer = () => null;\n";
        assert_eq!(work.as_deref(), Some(machines), "{}", r.story());
        assert_eq!(r.next_steps(), steps + 1, "{}", r.story());
        assert_eq!(r.on_run("local_landing"), json!(""));
    });
}

/// The work was pushed, somebody committed on top, and then the run went to
/// the cloud with the same work: the branch stays as they left it.
#[test]
fn a_move_to_the_cloud_keeps_what_was_pushed_meanwhile() {
    deep(|| async {
        let (r, landing) = Shop::finished().await;
        Shop::pushed(&landing, &r).await;
        let theirs = r.somebody_writes(BANNER, THEIRS);
        r.to_the_cloud(&landing).await;
        assert_eq!(r.at(), theirs, "{}", r.story());
    });
}

/// The same when somebody squashed the branch after the push.
#[test]
fn a_branch_squashed_after_the_push_stays_as_it_is() {
    deep(|| async {
        let (r, landing) = Shop::finished().await;
        Shop::pushed(&landing, &r).await;
        let squashed = {
            let mut g = r.git.lock().unwrap();
            let read = |p: &str| g.read(BRANCH, p).unwrap();
            let (h, s, f) = (read(HERO), read(SPEC), read(FOOTER));
            let files = [(HERO, h.as_str()), (SPEC, &s), (FOOTER, &f)];
            commit_by(&mut g, "sam", BASE, "Restyle the hero", &files)
        };
        r.somebody_moves_it_to(&squashed);
        r.to_the_cloud(&landing).await;
        assert_eq!(r.at(), squashed, "{}", r.story());
    });
}

/// A person's commit is on the branch before the round is offered: no machine
/// is asked to write without it.
#[test]
fn a_machine_is_not_asked_to_work_over_a_persons_commit() {
    deep(|| async {
        let r = Shop::left("failed").await;
        replay_local::ready_machine(&r.tables()).await;
        let theirs = r.somebody_writes(BANNER, THEIRS);
        r.step(r.retry(Some(ANA))).await;
        assert!(r.brief(1).await.is_none(), "{}", r.story());
        assert!(r.has_commit(&theirs), "{}", r.story());
        assert!(r.says("no machine was asked"), "{}", r.story());
        let rows = r.aws.store.rows("runs");
        let run = rows.iter().find(|x| x["run_id"] == json!(r.run)).unwrap();
        assert_eq!(run["route_why"], json!("other"), "{}", r.story());
    });
}

/// Each way a branch can stand when the work gets there.
#[test]
fn work_is_put_on_a_branch_without_taking_anything_off() {
    use crate::passes::local_run::land::{put_on_branch, Earlier, Put};
    deep(|| async {
        let r = Shop::left("failed").await;
        let git = r.github();
        let paths = [HERO.to_string()];
        const LEFT: &str = "src/left.ts";
        let (work, own, alike) = {
            let mut g = r.git.lock().unwrap();
            let work = commit(&mut g, BASE, "The work", &[(HERO, &hero(40))]);
            let mut earlier = |shade: String| {
                let files = [(HERO, shade.as_str()), (LEFT, "export {};\n")];
                commit(&mut g, BASE, "An earlier try", &files)
            };
            let (own, alike) = (earlier(hero(10)), earlier(hero(40)));
            (work, own, alike)
        };
        let new = ("fernway", "shop", "feature/new");
        let head = |branch: &str| {
            let at = format!("{REPO}/git/ref/heads/{branch}");
            let v = r.git.lock().unwrap().answer("GET", &at, b"").1;
            v["object"]["sha"].as_str().unwrap_or("").to_string()
        };
        let make = |branch: &str, sha: &str| {
            let sent = json!({"ref": format!("refs/heads/{branch}"), "sha": sha}).to_string();
            let mut g = r.git.lock().unwrap();
            g.answer("POST", &format!("{REPO}/git/refs"), sent.as_bytes());
        };

        // Not read is never "no branch".
        r.git.lock().unwrap().refuses = Some("git/ref/heads/feature/new");
        let e = put_on_branch(&git, new, &work, Earlier::UpTo(""), &paths).await;
        assert!(e.unwrap_err().contains("couldn't be read"));
        r.git.lock().unwrap().refuses = None;
        put_on_branch(&git, new, &work, Earlier::UpTo(""), &paths)
            .await
            .unwrap();
        assert_eq!(head("feature/new"), work);

        // CoderHelm's own earlier try, where the round was offered or not
        // known: the work takes its place, on top of it, and what only that try
        // had is gone.
        for (branch, was, offered) in [
            ("feature/a", &own, own.as_str()),
            ("feature/b", &own, ""),
            ("feature/d", &alike, alike.as_str()),
        ] {
            make(branch, was);
            let on = ("fernway", "shop", branch);
            let put = put_on_branch(&git, on, &work, Earlier::UpTo(offered), &paths);
            let put = put.await.unwrap();
            let now = head(branch);
            assert_eq!(put, Put::InPlace(now.clone()), "{branch}");
            let g = r.git.lock().unwrap();
            assert_eq!(g.parents(&now), vec![was.clone(), work.clone()], "{branch}");
            assert_eq!(g.read(branch, HERO), Some(hero(40)), "{branch}");
            assert_eq!(g.read(branch, LEFT), None, "{branch}");
        }

        // Somebody committed on top of the earlier try: only that is merged
        // with the work, and nothing CoderHelm made for the merge stays. Not
        // when GitHub refuses it either.
        let theirs = {
            let mut g = r.git.lock().unwrap();
            let files = [(BANNER, THEIRS)];
            commit_by(&mut g, "sam", &own, "By hand", &files)
        };
        let made_for_it = || {
            let g = r.git.lock().unwrap();
            let held = |r: &&String| r.contains("coderhelm-rebase/");
            g.refs.keys().filter(held).count()
        };
        make("feature/e", &theirs);
        let on = ("fernway", "shop", "feature/e");
        r.git.lock().unwrap().refuses = Some("/merges");
        let e = put_on_branch(&git, on, &work, Earlier::UpTo(&own), &paths).await;
        assert!(e.unwrap_err().contains("couldn't be merged"));
        assert_eq!((head("feature/e"), made_for_it()), (theirs.clone(), 0));
        r.git.lock().unwrap().refuses = None;
        let put = put_on_branch(&git, on, &work, Earlier::UpTo(&own), &paths);
        assert_eq!(put.await.unwrap(), Put::Merged(head("feature/e")));
        assert_eq!(made_for_it(), 0);
        {
            let now = head("feature/e");
            let g = r.git.lock().unwrap();
            assert_eq!(g.parents(&now)[0], theirs);
            assert_eq!(g.read("feature/e", HERO), Some(hero(40)));
            assert_eq!(g.read("feature/e", BANNER).as_deref(), Some(THEIRS));
            assert_eq!(g.read("feature/e", LEFT), None);
        }

        // CoderHelm's own too, but not what the round was offered on.
        make("feature/c", &own);
        let on = ("fernway", "shop", "feature/c");
        let e = put_on_branch(&git, on, &work, Earlier::UpTo(BASE), &paths).await;
        assert!(e.unwrap_err().contains("didn't expect"));
        assert_eq!((head("feature/c"), made_for_it()), (own, 0));

        // A round's own branch, left from a round on a pull request that was
        // rewritten since: only the new work is in its files.
        make("feature/f", &theirs);
        let on = ("fernway", "shop", "feature/f");
        let put = put_on_branch(&git, on, &work, Earlier::All, &paths);
        assert_eq!(put.await.unwrap(), Put::InPlace(head("feature/f")));
        assert_eq!(r.git.lock().unwrap().read("feature/f", BANNER), None);

        // A squash made on GitHub, in CoderHelm's name with a person's work.
        let squash = {
            let mut g = r.git.lock().unwrap();
            let message = "Restyle\n\nCo-authored-by: Sam <sam@fernway.example>";
            commit(&mut g, BASE, message, &[(HERO, &hero(20))])
        };
        make("feature/g", &squash);
        let e = git.own_head("fernway", "shop", "feature/g", BASE).await;
        assert!(e.unwrap_err().to_string().contains("didn't make"));
        make("feature/h", &work);
        let own = git.own_head("fernway", "shop", "feature/h", BASE).await;
        assert_eq!(own.unwrap(), work);
        // Nor is it started over, with no pull request to keep it: only what
        // is CoderHelm's own is.
        r.git.lock().unwrap().pull = None;
        let again = git.start_branch("fernway", "shop", "feature/g", "main");
        assert!(again.await.unwrap_err().to_string().contains("Sam"));
        assert_eq!(head("feature/g"), squash);
        let again = git.start_branch("fernway", "shop", "feature/h", "main");
        again.await.unwrap();
        assert_ne!(head("feature/h"), work);
    });
}

/// GitHub didn't answer for a moment as the work was to land, and the move
/// to the cloud put it there: the run never says the branch stayed as it was.
#[test]
fn a_moment_without_github_is_not_told_as_a_branch_left_alone() {
    use crate::passes::local_run::land;
    deep(|| async {
        let (r, landing) = Shop::finished().await;
        let theirs = r.somebody_writes(BANNER, THEIRS);
        r.git.lock().unwrap().refuses_once = Some("/merges");
        land::run(&r.state, landing).await.unwrap();
        assert_ne!(r.at(), theirs, "{}", r.story());
        assert!(r.footer().is_some(), "{}", r.story());
        assert!(!r.says("stays as it is"), "{}", r.story());
        assert!(
            r.says("couldn't see the machine's work land"),
            "{}",
            r.story()
        );
    });
}

impl Shop {
    /// Ana's machine, on `runner`, sent work that took the fix out and had
    /// checked it: it landed without those files.
    async fn left_out_on(runner: &str) -> Shop {
        Shop::left_out_after(runner, true).await
    }

    /// `half`: the machine had sent half of the round before, and went on from
    /// that.
    async fn left_out_after(runner: &str, half: bool) -> Shop {
        let r = Shop::left("failed").await;
        replay_local::ready_machine_with(&r.tables(), runner).await;
        r.step(r.retry(Some(ANA))).await;
        let brief = r.brief(1).await;
        let brief = brief.unwrap_or_else(|| panic!("no round to code\n{}", r.story()));
        if half {
            r.sends_half(1).await;
        }
        let found = Some(replay_local::all_passed());
        r.machine_sends_as(&brief, hero(60), spec(NOTE), found)
            .await;
        r
    }

    fn footer(&self) -> Option<String> {
        self.git.lock().unwrap().read(BRANCH, FOOTER)
    }

    fn says(&self, what: &str) -> bool {
        let rows = self.aws.store.rows("runs");
        rows.iter()
            .any(|r| r["progress_notes"].to_string().contains(what))
    }
}

const OTHER_CODE: &str = "so this isn't the code it checked";

/// What the machine found is about other code than what lands, so the same
/// machine checks that first, and no check runs in the cloud.
#[test]
fn the_machine_checks_the_code_that_lands_without_some_of_its_files() {
    deep(|| async {
        let runner = common::local_runs::api::run::CHECK_ONLY_RUNNER;
        let r = Shop::left_out_on(runner).await;
        let brief = r.brief(2).await;
        let brief = brief.unwrap_or_else(|| panic!("nothing to check\n{}", r.story()));
        let only = brief.check_only.clone().expect("the round only checks");
        assert!(!only.commit.is_empty() && !only.description.is_empty());
        assert_eq!(r.footer(), None, "it landed before anyone checked it");

        // A takeover waits for it, though the run doesn't name that round.
        use common::local_runs::check_again::Asked;
        let t = r.tables();
        let rec = t.run_local(TEAM, &r.run).await.unwrap().unwrap();
        let waits = t.work(TEAM, ANA, &r.run).await.unwrap().unwrap();
        assert_eq!((rec.round, waits.round), (1, 2), "{}", r.story());
        let (now, due) = (chrono::Utc::now().timestamp(), waits.due_at());
        for (at, asked) in [(now, Asked::Until(due)), (due, Asked::Late)] {
            let is = t.check_asked(TEAM, &rec, Some(&waits), at).await;
            assert_eq!(is, Ok(Some(asked)), "{}", r.story());
        }

        let (shade, check) = {
            let g = r.git.lock().unwrap();
            (g.read(BRANCH, HERO).unwrap(), g.read(BRANCH, SPEC).unwrap())
        };
        let found = Some(replay_local::all_passed());
        r.machine_sends_as(&brief, shade, check, found).await;
        r.still_there("the machine's checked work");
        assert!(r.footer().is_some(), "the rest is lost\n{}", r.story());
        assert!(!r.says(OTHER_CODE), "the cloud checked it\n{}", r.story());
        assert!(r.brief(3).await.is_none(), "{}", r.story());
        let rec = t.run_local(TEAM, &r.run).await.unwrap().unwrap();
        let is = t.check_asked(TEAM, &rec, None, now).await;
        assert_eq!(is, Ok(None), "it landed\n{}", r.story());
        r.nothing_is_left().await;
    });
}

/// The same when nothing was sent before the finished work.
#[test]
fn a_round_that_was_checked_again_leaves_nothing_open() {
    deep(|| async {
        let runner = common::local_runs::api::run::CHECK_ONLY_RUNNER;
        let r = Shop::left_out_after(runner, false).await;
        let brief = r.brief(2).await.expect("a round to check");
        let (shade, check) = {
            let g = r.git.lock().unwrap();
            (g.read(BRANCH, HERO).unwrap(), g.read(BRANCH, SPEC).unwrap())
        };
        let found = Some(replay_local::all_passed());
        r.machine_sends_as(&brief, shade, check, found).await;
        assert!(r.footer().is_some(), "{}", r.story());
        r.nothing_is_left().await;
    });
}

/// The machine went away before it checked: the same work lands with the
/// cloud's checks, and nothing is written again.
#[test]
fn the_cloud_checks_it_when_the_machine_went_away() {
    deep(|| async {
        let runner = common::local_runs::api::run::CHECK_ONLY_RUNNER;
        let r = Shop::left_out_on(runner).await;
        assert!(r.brief(2).await.is_some(), "{}", r.story());
        let before = r.aws.store.sent().len();
        let gone = common::local_runs::TickMessage {
            team_id: TEAM.into(),
            run_id: r.run.clone(),
            round: 2,
            tick: common::local_runs::Tick::ToCloud {
                reason: RouteReason::AssigneeOfflineWaited.as_str().into(),
                epoch: None,
            },
        };
        crate::passes::local_run::tick::run(&r.state, gone)
            .await
            .unwrap();
        let sent = r.aws.store.sent();
        assert_eq!(sent.len(), before + 1, "{}", r.story());
        let Ok(WorkerMessage::LocalLand(m)) = serde_json::from_str(&sent[before]) else {
            panic!("the work wasn't landed\n{}", r.story());
        };
        // Kept on the run too, so a lost message is no lost work.
        let kept = r.on_run("local_landing");
        let kept: LandMessage = serde_json::from_str(kept.as_str().unwrap_or("")).unwrap();
        assert_eq!(kept, m);
        crate::passes::local_run::land::run(&r.state, m)
            .await
            .unwrap();
        r.still_there("the work the cloud checked");
        assert!(r.footer().is_some(), "the rest is lost\n{}", r.story());
        assert!(r.says("didn't take the new checks"), "{}", r.story());
        r.nothing_is_left().await;
    });
}

/// The person took the run over while their machine was to check the code: it
/// stays with them, whatever was decided before.
#[test]
fn a_takeover_while_the_machine_checks_stays_with_the_person() {
    deep(|| async {
        let runner = common::local_runs::api::run::CHECK_ONLY_RUNNER;
        let r = Shop::left_out_on(runner).await;
        assert!(r.brief(2).await.is_some(), "{}", r.story());
        let taken = AttributeValue::S("taken_over".into());
        let t = r.tables();
        t.set_run(TEAM, &r.run, &[("local_state", taken)])
            .await
            .unwrap();
        let (sent, epoch) = (r.aws.store.sent().len(), r.on_run("lease_epoch"));
        let gone = common::local_runs::TickMessage {
            team_id: TEAM.into(),
            run_id: r.run.clone(),
            round: 2,
            tick: common::local_runs::Tick::ToCloud {
                reason: RouteReason::AssigneeOfflineWaited.as_str().into(),
                epoch: None,
            },
        };
        crate::passes::local_run::tick::run(&r.state, gone)
            .await
            .unwrap();
        assert_eq!(r.on_run("local_state"), json!("taken_over"));
        assert_eq!(r.on_run("lease_epoch"), epoch);
        assert_eq!(r.aws.store.sent().len(), sent, "{}", r.story());
    });
}

/// A machine that took the round and went to sleep has five minutes to come
/// back, however long the team waits for its work.
#[test]
fn a_machine_that_sleeps_in_the_checks_is_not_waited_for() {
    deep(|| async {
        let runner = common::local_runs::api::run::CHECK_ONLY_RUNNER;
        let r = Shop::left_out_on(runner).await;
        let t = r.tables();
        let brief = r.brief(2).await.expect("a round to check");
        let mut work = t.work(TEAM, ANA, &r.run).await.unwrap().unwrap();
        work.state = "claimed".into();
        work.device = "mbp".into();
        t.put_work(&work).await.unwrap();
        // Its lease ended six minutes ago; the team waits longer.
        let ended = chrono::Utc::now().timestamp() - 360;
        let taken = ended - common::local_runs::api::LEASE_SECS;
        let starts = r.starts(&brief).await;
        let lease = t
            .claim_lease(TEAM, &r.run, "device:mbp", 2, brief.kind, taken, &starts)
            .await
            .unwrap()
            .expect("the machine takes the round");
        let before = r.aws.store.sent().len();
        let look = common::local_runs::TickMessage {
            team_id: TEAM.into(),
            run_id: r.run.clone(),
            round: 2,
            tick: common::local_runs::Tick::Check { epoch: lease.epoch },
        };
        crate::passes::local_run::tick::run(&r.state, look)
            .await
            .unwrap();
        let sent = r.aws.store.sent();
        let landing = sent.get(before).map(|b| serde_json::from_str(b));
        let Some(Ok(WorkerMessage::LocalLand(m))) = landing else {
            panic!("still waiting for the machine\n{}", r.story());
        };
        assert!(m.cloud.contains("went to sleep"), "{}", m.cloud);
        crate::passes::local_run::land::run(&r.state, m)
            .await
            .unwrap();
        assert!(r.footer().is_some(), "{}", r.story());
        r.nothing_is_left().await;
    });
}

/// An older runner would write the ticket again: it is never asked, and the
/// machine's results still don't stand.
#[test]
fn an_older_runner_is_never_asked_to_only_check() {
    deep(|| async {
        let r = Shop::left_out_on("0.1.22").await;
        assert!(r.brief(2).await.is_none(), "{}", r.story());
        r.still_there("the work the cloud checked");
        assert!(r.footer().is_some(), "the rest is lost\n{}", r.story());
        assert!(r.says("its runner is too old"), "{}", r.story());
    });
}

/// The fix is back on the pull request, `main` gets the hero as `text`, and
/// the run settles the conflict; the model answers it with `merges`, in turn.
async fn main_changed_the_line(text: String, passes_at: u32, merges: &[String]) -> Shop {
    main_changed(text, passes_at, merges, |_| ()).await
}

async fn main_changed(
    text: String,
    passes_at: u32,
    merges: &[String],
    then: impl Fn(&Shop),
) -> Shop {
    let mut r = Shop::left_on("awaiting_ci", Some(hero(50))).await;
    r.state.config.sandbox_project_name.clear();
    r.resume(r.look()).await;
    r.back_first();
    on_main(&mut r.git.lock().unwrap(), &text);
    *r.merges.lock().unwrap() = merges.to_vec();
    r.passes_at = passes_at;
    then(&r);
    let started = crate::passes::resume::start_conflict_round_on(&r.state, TEAM, 7, &r.old).await;
    assert!(started, "no conflict round\n{}", r.story());
    r.go_on(6).await;
    r
}

/// How often a model was asked about a conflict.
fn asked_to_merge(r: &Shop) -> usize {
    let steps = r.steps.lock().unwrap();
    let asked = |s: &&Step| matches!(s, Step::Model(m) if m.contains(MERGE));
    steps.iter().filter(asked).count()
}

/// Whether `main` is merged into the pull request's branch.
fn merged(r: &Shop) -> bool {
    let steps = r.steps.lock().unwrap();
    let merge =
        |s: &Step| matches!(s, Step::Push { message, .. } if message.contains("Merge main"));
    steps.iter().any(merge)
}

/// The shade's line with a type on it, as `main` rewrote it.
fn typed(stop: u32) -> String {
    let line = hero(stop).lines().nth(1).unwrap().to_string() + "\n";
    line.replace("const shade =", "const shade: string =")
}

fn typed_hero(stop: u32) -> String {
    hero(stop).replace("const shade =", "const shade: string =")
}

/// `main` wrote the same line another way, with the old value in it. The
/// model takes `main`'s line whole at first, then puts both together.
#[test]
fn a_settled_conflict_keeps_the_fix() {
    deep(|| async {
        let r = main_changed_the_line(typed_hero(50), 80, &[typed(50), typed(80)]).await;
        r.still_there("the merge of main");
        assert!(merged(&r), "never merged\n{}", r.story());
        assert_eq!(asked_to_merge(&r), 2, "{}", r.story());
        assert_eq!(r.shade(), typed_hero(80), "{}", r.story());
    });
}

/// The model never keeps the fix: its value goes back into `main`'s line
/// without another call, and the merge lands.
#[test]
fn a_fix_the_model_drops_twice_is_put_back_without_it() {
    deep(|| async {
        let r = main_changed_the_line(typed_hero(50), 80, &[typed(50)]).await;
        r.still_there("the merge of main");
        assert!(merged(&r), "never merged\n{}", r.story());
        assert_eq!(asked_to_merge(&r), 2, "{}", r.story());
        assert_eq!(r.shade(), typed_hero(80));
    });
}

/// `main`'s line has the old value in two places now.
fn either(wide: u32, narrow: u32) -> String {
    let shade = |stop: u32| format!("\"linear-gradient(black 0%, transparent {stop}%)\"");
    format!(
        "  const shade = wide ? {} : {};\n",
        shade(wide),
        shade(narrow)
    )
}

fn either_hero(wide: u32, narrow: u32) -> String {
    let line = hero(50).lines().nth(1).unwrap().to_string() + "\n";
    hero(50).replace(&line, &either(wide, narrow))
}

/// Which place the fix belongs in isn't clear there: a coding step is told
/// the missing lines, and its work is part of the one merge commit.
#[test]
fn a_fix_that_no_longer_fits_is_worked_in_by_a_coding_step() {
    deep(|| async {
        let r = main_changed(either_hero(50, 50), 80, &[either(50, 50)], |r| {
            *r.rewrite.lock().unwrap() = Some(either_hero(80, 80));
        })
        .await;
        r.still_there("the merge of main");
        assert!(merged(&r), "never merged\n{}", r.story());
        assert_eq!(r.shade(), either_hero(80, 80), "{}", r.story());
        let steps = r.steps.lock().unwrap().clone();
        let told = |s: &Step| match s {
            Step::Model(m) => {
                m.contains("must have what these lines did") && m.contains("transparent 80%")
            }
            Step::Push { .. } => false,
        };
        assert!(steps.iter().any(told), "{}", r.story());
        let pushes = steps.iter().filter(|s| matches!(s, Step::Push { .. }));
        assert_eq!(pushes.count(), 2, "one put back, one merge\n{}", r.story());
    });
}

/// Not even the coding step puts it in: nothing is pushed, nothing is asked
/// again, and the run says what is missing.
#[test]
fn a_merge_without_the_fix_is_never_pushed() {
    deep(|| async {
        let r = main_changed(either_hero(50, 50), 80, &[either(50, 50)], |r| {
            *r.rewrite.lock().unwrap() = Some(either_hero(50, 50));
        })
        .await;
        r.still_there("the refused merge");
        assert!(!merged(&r), "{}", r.story());
        assert_eq!(asked_to_merge(&r), 2, "asked again\n{}", r.story());
        let notes = r.aws.store.rows("runs")[0]["progress_notes"].to_string();
        assert!(
            notes.contains("missing in `src/hero.tsx`") && notes.contains("transparent 80%"),
            "{}",
            r.story()
        );
    });
}

/// `main` changed the value itself: it wins without a model, the check stays,
/// the run says which fix gave way, and nothing puts that fix back.
#[test]
fn a_value_main_changed_itself_is_mains() {
    deep(|| async {
        let r = main_changed_the_line(hero(70), 70, &[typed(80)]).await;
        let git = r.git.lock().unwrap();
        let read = |p: &str| git.read(BRANCH, p).unwrap_or_default();
        let (shade, check) = (read(HERO), read(SPEC));
        drop(git);
        assert!(shade.contains("transparent 70%"), "{shade}\n{}", r.story());
        assert!(check.contains(CHECK), "{check}\n{}", r.story());
        assert!(merged(&r), "{}", r.story());
        assert_eq!(asked_to_merge(&r), 0, "{}", r.story());
        let rows = json!(r.aws.store.rows("runs")).to_string();
        assert!(
            rows.contains("`main` changed a value that a fix"),
            "{}",
            r.story()
        );
    });
}

/// The same conflict on the machine that wrote the code. It takes `main`'s
/// line whole, which drops the fix: the merge that is pushed has both, and
/// no model settles it here.
#[test]
fn a_conflict_a_machine_settles_without_the_fix_still_keeps_it() {
    deep(|| async {
        let mut r = Shop::left_on("awaiting_ci", Some(hero(50))).await;
        r.state.config.sandbox_project_name.clear();
        r.resume(r.look()).await;
        r.back_first();
        // The run is Ana's machine's from here.
        r.run = r.old.clone();
        let t = r.tables();
        replay_local::ready_machine_with(&t, common::local_runs::api::run::CONFLICT_RUNNER).await;
        let here = common::local_runs::api::machines::Executor::Local;
        t.set_origin(TEAM, &r.run, here, "mbp").await.unwrap();
        let ana = || aws_sdk_dynamodb::types::AttributeValue::S(ANA.into());
        let hers = [
            ("runner_person", ana()),
            ("assignee_id", ana()),
            ("local_written_by", ana()),
        ];
        t.set_run(TEAM, &r.run, &hers).await.unwrap();
        // The hand-off to a machine keeps the ticket with the run, its
        // repository known by then.
        let ticket = TicketMessage {
            repo_owner: "fernway".into(),
            repo_name: "shop".into(),
            ..r.retry(Some(ANA))
        };
        use crate::passes::local_run::hand_off::keep_ticket;
        let unnamed = keep_ticket(&t, &r.retry(Some(ANA)), &r.run).await;
        assert!(unnamed.is_err(), "kept without a repository");
        keep_ticket(&t, &ticket, &r.run).await.unwrap();

        on_main(&mut r.git.lock().unwrap(), &typed_hero(50));
        let started =
            crate::passes::resume::start_conflict_round_on(&r.state, TEAM, 7, &r.run).await;
        assert!(started, "no conflict round\n{}", r.story());
        r.go_on(6).await;
        let brief = r.brief(2).await;
        let brief = brief.unwrap_or_else(|| panic!("not the machine's\n{}", r.story()));
        assert_eq!(brief.kind, RoundKind::Conflict);
        assert!(!merged(&r), "pushed before it was settled\n{}", r.story());

        r.machine_sends_as(&brief, typed_hero(50), spec(CHECK), None)
            .await;
        r.go_on(6).await;
        r.still_there("the merge the machine settled");
        assert!(merged(&r), "never merged\n{}", r.story());
        assert_eq!(r.shade(), typed_hero(80), "{}", r.story());
        assert_eq!(asked_to_merge(&r), 0, "{}", r.story());
    });
}
