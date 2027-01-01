//! zz. A plan had tasks in two repositories. The coder ticked its first
//! file, and the ticked list of the plan's own repository was saved over
//! the whole plan's: the next step read a plan of one repository and built
//! only that one. A Retry took that list up without what the run still owed.
//!
//! Guarantee, replayed from the queue message on (an invented storefront;
//! nothing from a real run): a round ticks its own tasks in the saved list
//! and changes nothing else in it, in a later step and in a Retry. A list
//! cut down before is put back from the bucket's earlier versions; when
//! none is left the run stops and names the repositories. A Retry owes what
//! the run before it owed, and is never written as done before that.

use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc, Mutex,
};

use serde_json::{json, Value};

use crate::models::{TicketMessage, TicketSource};
use crate::replay_git::Git;
use crate::replay_local::{self, deep, streamed, TEAM};
use crate::WorkerState;

const SPEC: &str = "e2e/gift-note.spec.ts";
const KEY: &str = "SHOP-61";
const TICKET: &str = "The gift note test fails about one run in five.";
const FIXED: &str = "test(\"the gift note shows\", async ({ page }) => {\n  await page.goto(\"/cart\");\n  await expect(page.getByTestId(\"note\")).toBeVisible();\n});\n";

fn writes_the_fix() -> String {
    let input = json!({"path": SPEC, "content": FIXED, "message": "Wait for the gift note",
        "reason": "The test read the note too early."});
    [
        json!({"type":"message_start","message":{"id":"m","type":"message","role":"assistant","model":"x",
            "content":[],"stop_reason":null,"usage":{"input_tokens":10,"output_tokens":1}}}),
        json!({"type":"content_block_start","index":0,
            "content_block":{"type":"tool_use","id":"t0","name":"write_file","input":{}}}),
        json!({"type":"content_block_delta","index":0,
            "delta":{"type":"input_json_delta","partial_json":input.to_string()}}),
        json!({"type":"content_block_stop","index":0}),
        json!({"type":"message_delta","delta":{"stop_reason":"tool_use"},"usage":{"output_tokens":5}}),
        json!({"type":"message_stop"}),
    ]
    .iter()
    .map(|e| format!("event: {}\ndata: {e}\n\n", e["type"].as_str().unwrap()))
    .collect()
}

/// A request of a step that writes code.
fn codes(req: &Value) -> bool {
    req["tools"]
        .as_array()
        .is_some_and(|t| t.iter().any(|t| t["name"] == "write_file"))
}

struct Run {
    /// Never dropped: later steps ask for services the stand-in doesn't have.
    aws: std::mem::ManuallyDrop<crate::fake_aws::Fake>,
    state: WorkerState,
    asked: Arc<Mutex<Vec<Value>>>,
    git: Arc<Mutex<Git>>,
    /// The second repository's coder writes nothing.
    late: Arc<AtomicBool>,
    /// What the run owed at each call of a coder.
    owed: Arc<Mutex<Vec<Value>>>,
    /// What a planner that is asked for a plan answers.
    plans: Arc<Mutex<String>>,
    /// What somebody wrote that the next step's message brings.
    words: Vec<common::steer::Message>,
    id: String,
}

fn whole() -> String {
    let task = format!("- [ ] `{SPEC}`: [modify] Wait until the note is visible\n");
    format!("## fernway/shop\n\n{task}\n## fernway/mail\n\n{task}")
}

impl Run {
    async fn new() -> Run {
        std::env::set_var("ANALYTICS_TABLE_NAME", "analytics");
        let aws = crate::fake_aws::start().await;
        let mut git = Git::new();
        git.main_moves(SPEC, "test(\"the gift note shows\", async () => {});\n");
        let mut mail = Git::named("mail");
        mail.main_moves(SPEC, "test(\"the gift note shows\", async () => {});\n");
        git.mail = Some(Box::new(mail));
        let git = Arc::new(Mutex::new(git));
        let g = git.clone();
        let http = replay_local::github(Arc::new(move |m: &str, p: &str, b: &[u8]| {
            g.lock().unwrap().answer(m, p, b)
        }))
        .await;
        let asked: Arc<Mutex<Vec<Value>>> = Default::default();
        let heard = asked.clone();
        let key = format!("replay-{}", ulid::Ulid::new());
        let id = ulid::Ulid::new().to_string();
        let late: Arc<AtomicBool> = Default::default();
        let waits = late.clone();
        let owed: Arc<Mutex<Vec<Value>>> = Default::default();
        let (owes, store) = (owed.clone(), aws.store.clone());
        let plans: Arc<Mutex<String>> = Default::default();
        let planner = plans.clone();
        let reply = move |req: &Value| {
            heard.lock().unwrap().push(req.clone());
            if req["system"].to_string().contains("planning engineer") {
                return streamed(&planner.lock().unwrap());
            }
            if codes(req) {
                let now = store.rows("runs")[0]["plan_owed"].clone();
                owes.lock().unwrap().push(now);
            }
            let mail = req["system"].to_string().contains("fernway/mail");
            if codes(req) && mail && waits.load(Ordering::SeqCst) {
                return streamed("{}");
            }
            if codes(req) && !req["messages"].to_string().contains("tool_result") {
                return writes_the_fix();
            }
            streamed("{}")
        };
        replay_local::serve_model(&key, Arc::new(reply)).await;
        let state =
            crate::fake_aws_state::state_with(&aws.url, http, &replay_local::self_signed().0);
        let now = chrono::Utc::now().to_rfc3339();
        let run = Run {
            aws: std::mem::ManuallyDrop::new(aws),
            state,
            asked,
            git,
            late,
            owed,
            plans,
            words: Vec::new(),
            id: id.clone(),
        };
        run.put(
            "settings",
            json!({"pk": TEAM, "sk": "SETTINGS#MODEL_PROVIDER", "api_key": key}),
        );
        for repo in ["fernway/shop", "fernway/mail"] {
            run.put(
                "repos",
                json!({"pk": TEAM, "sk": format!("REPO#{repo}"), "repo_name": repo, "enabled": true}),
            );
        }
        run.put(
            "runs",
            json!({"team_id": TEAM, "run_id": id, "ticket_id": KEY, "ticket_source": "jira",
                "title": "Flaky gift note test", "ticket_body": TICKET, "status": "running",
                "current_pass": "plan", "repo": "fernway/shop", "base_branch": "main",
                "installation_id": 7, "issue_number": 0, "pr_number": 0,
                "created_at": now, "updated_at": now}),
        );
        let mut planned = crate::passes::steps::PlanState::new("fernway", "shop", "main");
        planned.planned(&[]);
        planned.checked = true;
        crate::passes::steps::save_plan(&run.state, TEAM, &id, &planned).await;
        let fix = json!({"fix_location": "code", "intent": "bug",
            "cause": "The test reads the note before the page has drawn it.",
            "evidence": {"looked_up": [format!("{SPEC}: reads the note once, with no wait")],
                "code_rule": "The note shows once the cart has loaded", "basis": "code",
                "producer": {"kind": "code", "where": format!("fernway/shop:{SPEC}:1")},
                "scope": "one test"}});
        for (name, text) in [
            (
                "proposal.md",
                "# Wait for the gift note\n\n## Scope\n- In: the test.\n".to_string(),
            ),
            (
                "design.md",
                format!("## Smallest change\nThe wait in `{SPEC}`.\n"),
            ),
            ("tasks.md", whole()),
            (
                "spec.md",
                "Given a gift note, when the cart opens, then it shows.\n".to_string(),
            ),
            (crate::passes::plan::PLAN_RUN_FILE, id.clone()),
            (crate::passes::plan::PLAN_KEY_FILE, "the plan's key".into()),
            (crate::passes::fix_location::FILE, fix.to_string()),
        ] {
            run.save(name, text);
        }
        let triage = json!({"triage": {"complexity": "simple", "summary": "A flaky test.",
            "branch_slug": "gift-note", "clarity": "clear", "questions": [], "intent": "bug"}});
        run.aws.store.put_object(
            "bucket",
            &crate::passes::run_triage_key(TEAM, KEY, &id),
            triage.to_string().into_bytes(),
        );
        run
    }

    fn put(&self, table: &str, item: Value) {
        let item: Vec<(&str, Value)> = item
            .as_object()
            .unwrap()
            .iter()
            .map(|(k, v)| (k.as_str(), v.clone()))
            .collect();
        self.aws.store.put(table, &item);
    }

    /// The team's monthly limit is `max` new tokens, and 5,000 are used.
    fn limit_is(&self, max: u64) {
        self.put(
            "settings",
            json!({"pk": TEAM, "sk": common::token_limits::SETTINGS_SK,
                common::token_limits::MAX_NEW_TOKENS: max}),
        );
        let month = chrono::Utc::now().format("%Y-%m").to_string();
        self.put(
            "analytics",
            json!({"team_id": TEAM, "period": month, "total_tokens_in": 5000}),
        );
    }

    /// Whether the team lets CoderHelm open a pull request in `fernway/mail`.
    async fn may_open_in_mail(&self, may: bool) {
        use common::agent_policy::{store, Decision, TeamPolicy};
        let db = store::DynamoStore::new(
            self.state.dynamo.clone(),
            self.state.config.settings_table_name.clone(),
        );
        let before = store::PolicyStore::load(&db, TEAM).await.unwrap().version;
        let mut p = TeamPolicy::starting();
        p.version = before + 1;
        if !may {
            let rule = json!({"id": "no-mail", "scope": "repo", "repo": "fernway/mail",
                "tool": "open_pull_request", "decision": Decision::Deny});
            p.rules.push(serde_json::from_value(rule).unwrap());
        }
        store::PolicyStore::save(&db, TEAM, &p, before)
            .await
            .unwrap();
    }

    fn save(&self, name: &str, text: String) {
        let prefix = crate::passes::openspec_prefix(TEAM, KEY, "fernway", "shop");
        self.aws
            .store
            .put_object("bucket", &format!("{prefix}/{name}"), text.into_bytes());
    }

    fn tasks(&self, repo: &str) -> String {
        let prefix = crate::passes::openspec_prefix(TEAM, KEY, "fernway", repo);
        self.aws
            .store
            .object("bucket", &format!("{prefix}/tasks.md"))
            .map(|o| String::from_utf8_lossy(&o.body).into_owned())
            .unwrap_or_default()
    }

    fn row(&self) -> Value {
        let rows = self.aws.store.rows("runs");
        rows.into_iter()
            .find(|r| r["run_id"] == json!(self.id))
            .expect("the run")
    }

    async fn step(&self, nth: u32) {
        self.sends(nth, Some(self.id.clone()), None).await
    }

    async fn sends(&self, nth: u32, id: Option<String>, resume_from: Option<String>) {
        let msg = TicketMessage {
            team_id: TEAM.into(),
            ticket_id: KEY.into(),
            title: "Flaky gift note test".into(),
            body: TICKET.into(),
            source: TicketSource::Jira,
            installation_id: 7,
            base_branch: "main".into(),
            repo_owner: "fernway".into(),
            repo_name: "shop".into(),
            continuation: nth,
            continuation_run_id: id,
            resume_from,
            words: self.words.clone(),
            ..Default::default()
        };
        let began = crate::passes::plan_continue::step_began();
        if let Err(e) = Box::pin(crate::passes::orchestrate_ticket(&self.state, msg)).await {
            eprintln!("step {nth} ended with: {e}");
        }
        let more = crate::passes::plan_continue::after_step(&self.state, TEAM, &began).await;
        eprintln!("step {nth}: {more} queued after it");
    }

    async fn retry(&mut self) {
        let mut row = self.row();
        row["status"] = json!("failed");
        row["current_pass"] = json!("implement");
        self.put("runs", row);
        let first = self.id.clone();
        self.sends(0, None, Some(first.clone())).await;
        let rows = self.aws.store.rows("runs");
        let mut ids = rows.iter().filter_map(|r| r["run_id"].as_str());
        let new = ids.rfind(|id| *id != first);
        self.id = new.expect("the Retry's run").to_string();
    }

    /// One round of the coder with a list of its own: the files it wrote.
    async fn rounds(&self, branch: &str, task: &str) -> Vec<String> {
        let plans = crate::passes::write_guard::RoundFor::PlanTasks;
        self.round_for(branch, task, plans).await
    }

    async fn round_for(
        &self,
        branch: &str,
        task: &str,
        what: crate::passes::write_guard::RoundFor,
    ) -> Vec<String> {
        let msg = TicketMessage {
            team_id: TEAM.into(),
            ticket_id: KEY.into(),
            installation_id: 7,
            base_branch: "main".into(),
            repo_owner: "fernway".into(),
            repo_name: "shop".into(),
            ..Default::default()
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
        .unwrap()
        .for_run(&self.id, "fernway/shop", "", "");
        let plan = crate::passes::plan::PlanResult {
            proposal: String::new(),
            design: String::new(),
            spec: String::new(),
            tasks: format!("- [ ] `{SPEC}`: [modify] {task}\n"),
            repo_tasks: vec![],
            fix: None,
        };
        let wrote = crate::passes::implement::run(
            &self.state,
            &msg,
            &github,
            &plan,
            branch,
            &[],
            "",
            None,
            "simple",
            &provider,
            &mut Default::default(),
            &Default::default(),
            Some(&self.id),
            None,
            what,
        )
        .await
        .unwrap();
        wrote.files_modified
    }

    /// What the run's record says of the plan's tasks.
    fn marks(&self) -> common::run_state::TaskMarks {
        let text = self.row()["task_marks"].as_str().unwrap_or("").to_string();
        common::run_state::TaskMarks::from_json(&text).expect("the plan's tasks")
    }

    /// The repositories whose coder was started.
    fn coded(&self) -> Vec<&'static str> {
        let asked = self.asked.lock().unwrap();
        let asked: Vec<String> = asked
            .iter()
            .filter(|q| codes(q))
            .map(|q| q.to_string())
            .collect();
        ["fernway/shop", "fernway/mail"]
            .into_iter()
            .filter(|r| asked.iter().any(|q| q.contains(r)))
            .collect()
    }

    /// The repositories with a pull request.
    fn pulls(&self) -> Vec<&'static str> {
        let git = self.git.lock().unwrap();
        let mail = git.mail.as_ref().unwrap();
        [(BOTH[0], &git.pull), (BOTH[1], &mail.pull)]
            .into_iter()
            .filter(|(_, p)| p.is_some())
            .map(|(r, _)| r)
            .collect()
    }

    /// The saved plan has both repositories, with `ticked` tasks done.
    fn whole(&self, ticked: usize) {
        let now = self.tasks("shop");
        assert_eq!(now.replace("- [x]", "- [ ]").trim(), whole().trim());
        assert_eq!(now.matches("- [x]").count(), ticked, "{now}");
    }

    /// The list as the coder of the plan's own repository once left it.
    fn cut_down(&self) {
        self.save(
            "tasks.md",
            format!("- [x] `{SPEC}`: [modify] Wait until the note is visible"),
        );
    }

    /// The run recorded that it owes both repositories.
    fn recorded(&self) {
        let plan = common::plan_repos::PlanRepos::of_tasks("fernway/shop", &whole()).unwrap();
        let mut row = self.row();
        row["plan_repos"] = json!(plan.to_json());
        row["plan_owed"] = json!(2);
        self.put("runs", row);
    }

    /// It stopped, and says which repositories have no pull request.
    fn stopped_by_name(&self) {
        let row = self.row();
        let said = row.to_string();
        assert_eq!(row["status"], json!("failed"), "{row:#}");
        assert!(said.contains("fernway/shop and fernway/mail"), "{row:#}");
        assert_eq!(self.coded(), [""; 0], "it built one repository");
    }
}

/// The plan has one list: each repository's coder ticks its part there.
#[test]
fn the_plans_list_shows_what_each_repository_did() {
    deep(|| async {
        let r = Run::new().await;
        r.late.store(true, Ordering::SeqCst);
        r.step(1).await;
        r.whole(1);
        let done = |repo: &str| {
            let part = common::plan_repos::tasks_in(&r.tasks("shop"), repo);
            common::plan_repos::count_tasks(&part)
        };
        assert_eq!((done(BOTH[0]), done(BOTH[1])), ((1, 1), (0, 1)));
        r.late.store(false, Ordering::SeqCst);
        r.step(2).await;
        assert_eq!((done(BOTH[0]), done(BOTH[1])), ((1, 1), (1, 1)));
        assert_eq!(r.tasks("mail"), "", "a second list");
        // A fix round on the second pull request is given its own part.
        let msg = TicketMessage {
            team_id: TEAM.into(),
            ticket_id: KEY.into(),
            repo_owner: "fernway".into(),
            repo_name: "mail".into(),
            ..Default::default()
        };
        let t = crate::passes::local_run::tables(&r.state);
        let (about, tasks) =
            crate::passes::local_run::fix_brief::plan_for_fix(&r.state, &t, &msg, &r.id).await;
        assert!(about.contains("Wait for the gift note"), "{about}");
        assert_eq!(tasks.len(), 1);
    });
}

/// An earlier attempt had ticked both, and its branches are gone.
#[test]
fn a_branch_that_starts_over_has_its_tasks_open_again() {
    deep(|| async {
        let r = Run::new().await;
        r.save("tasks.md", whole().replace("- [ ]", "- [x]"));
        r.late.store(true, Ordering::SeqCst);
        r.step(1).await;
        assert_eq!(r.pulls(), ["fernway/shop"], "{:#}", r.row());
        r.whole(1);
        let asked = r.asked.lock().unwrap();
        let mut coder = asked.iter().filter(|q| codes(q)).map(Value::to_string);
        assert!(coder.all(|q| !q.contains("- [x]")), "told it was done");
        // The count of done tasks starts at what the branches have.
        let row = r.row();
        let kept = |field: &str| -> Value {
            serde_json::from_str(row[field].as_str().unwrap_or("null")).unwrap()
        };
        assert_eq!(kept("run_guard")["tasks_done"], json!(1), "{row:#}");
        let part = &kept("plan_repos")["parts"][1];
        assert_eq!(part["repo"], json!(BOTH[1]), "{row:#}");
        assert_eq!(part["done"].as_u64().unwrap_or(0), 0, "{row:#}");
    });
}

/// Ticks an earlier attempt left count only as far as the branch the run
/// starts on does them.
#[test]
fn a_kept_branch_counts_what_it_does_itself() {
    use crate::passes::{first_start_does, plan::RepoTasks};
    deep(|| async {
        let r = Run::new().await;
        r.step(1).await;
        assert_eq!(r.pulls(), BOTH, "{:#}", r.row());
        let secrets = &r.state.secrets;
        let github = crate::clients::github::GitHubClient::new(
            &secrets.github_app_id,
            &secrets.github_private_key,
            7,
            &r.state.http,
        )
        .unwrap();
        let branch = r.git.lock().unwrap().pull.as_ref().unwrap().branch.clone();
        let rt = RepoTasks {
            owner: "fernway".into(),
            name: "shop".into(),
            tasks: format!(
                "- [x] `{SPEC}`: [modify] Wait\n- [x] `src/gift/print.ts`: [modify] Print it\n"
            ),
        };
        let does = |run: &'static str, branch: String| {
            let (r, github, rt) = (&r, &github, &rt);
            async move {
                let id = if run.is_empty() { &r.id } else { run };
                let cov = first_start_does(&r.state, TEAM, id, github, rt, &branch).await;
                cov.map(|c| c.done.iter().map(|t| t.path.clone()).collect::<Vec<_>>())
            }
        };
        assert_eq!(does("next", branch.clone()).await, Some(vec![SPEC.into()]));
        r.git.lock().unwrap().shows_no_files = u32::MAX;
        assert_eq!(does("next", branch.clone()).await, None, "not shown yet");
        r.git.lock().unwrap().shows_no_files = 0;
        assert_eq!(does("next", "gone".into()).await, Some(vec![]));
        assert_eq!(does("", branch).await, None, "its own work");
    });
}

/// Both repositories' tasks are numbered through the plan's one list, and
/// the last one of each ends with its coding.
#[test]
fn the_record_says_when_each_repositorys_tasks_ended() {
    deep(|| async {
        let r = Run::new().await;
        r.step(1).await;
        assert_eq!(r.pulls(), BOTH, "{:#}", r.row());
        let m = r.marks();
        assert_eq!((m.total, m.done, m.now, m.coding), (2, 2, None, false));
        for n in [1, 2] {
            let (from, to) = m.at[&n];
            assert!(from > 0 && to >= from, "{m:?}");
        }
    });
}

/// Another kind of round isn't the plan's coding, and one that was cut short
/// before it isn't going on.
#[test]
fn a_fix_before_the_pull_request_leaves_the_plans_tasks_done() {
    deep(|| async {
        let r = Run::new().await;
        r.git
            .lock()
            .unwrap()
            .somebody_writes("fix", "notes.md", "x\n");
        let ticked = whole().replace("[ ]", "[x]");
        r.save("tasks.md", ticked.clone());
        let mut m = common::run_state::TaskMarks::coding(None, &whole(), "fernway/mail");
        m.began(&whole(), &ticked, 100);
        assert_eq!((m.done, m.now), (1, Some(2)));
        let mut row = r.row();
        row["task_marks"] = json!(m.to_json());
        r.put("runs", row);
        let fix = crate::passes::write_guard::RoundFor::SecurityFix;
        r.round_for("fix", "Close the hole", fix).await;
        let m = r.marks();
        assert_eq!((m.done, m.now, m.coding), (2, None, false));
        // When its coding ended isn't known.
        assert_eq!(m.at[&2], (100, 0));
    });
}

/// A step may be cut short in its first repository.
#[test]
fn what_a_plan_owes_is_kept_before_any_code() {
    deep(|| async {
        let r = Run::new().await;
        r.step(1).await;
        assert_eq!(r.owed.lock().unwrap().first(), Some(&json!(2)));
    });
}

#[test]
fn a_retry_builds_every_repository() {
    deep(|| async {
        let mut r = Run::new().await;
        r.late.store(true, Ordering::SeqCst);
        r.step(1).await;
        r.late.store(false, Ordering::SeqCst);
        r.retry().await;
        assert_eq!(r.pulls(), BOTH, "{:#}", r.row());
        let row = r.row();
        assert_eq!(row["plan_owed"], json!(0), "{row:#}");
        assert!(row["plan_taken_up"].is_null(), "{row:#}");
    });
}

#[test]
fn a_plan_cut_down_before_is_whole_again() {
    deep(|| async {
        // The run's record says there was more.
        let r = Run::new().await;
        r.cut_down();
        r.recorded();
        r.step(1).await;
        assert_eq!(r.pulls(), BOTH, "{:#}", r.row());
        r.whole(2);
        // So does the record of the run a Retry follows.
        let mut r = Run::new().await;
        r.cut_down();
        r.recorded();
        r.retry().await;
        assert_eq!(r.pulls(), BOTH, "{:#}", r.row());
        // So does the plan's own proposal.
        let r = Run::new().await;
        r.save(
            "proposal.md",
            "# The note, here and in `fernway/mail`\n".into(),
        );
        r.save("tasks.md", whole());
        r.cut_down();
        r.step(1).await;
        assert_eq!(r.pulls(), BOTH, "{:#}", r.row());
    });
}

/// A plan of one repository never has its versions listed.
#[test]
fn nothing_is_looked_for_when_nothing_says_there_was_more() {
    deep(|| async {
        let r = Run::new().await;
        r.cut_down();
        let prefix = crate::passes::openspec_prefix(TEAM, KEY, "fernway", "shop");
        let plan = crate::passes::load_cached_plan_files(&r.state, &prefix, None).await;
        assert!(plan.unwrap().repo_tasks.is_empty());
        assert!(!r.tasks("shop").contains("## "));
    });
}

#[test]
fn with_no_earlier_version_left_the_run_stops_and_names_them() {
    deep(|| async {
        let r = Run::new().await;
        r.cut_down();
        r.recorded();
        r.aws.store.drop_versions();
        r.step(1).await;
        r.stopped_by_name();
        // A Retry of a run in that state too.
        let mut r = Run::new().await;
        r.cut_down();
        r.recorded();
        r.aws.store.drop_versions();
        r.retry().await;
        r.stopped_by_name();
    });
}

/// From its first step on a Retry owes what the run before it did: a done
/// ending is refused, a question to a person isn't.
#[test]
fn a_retry_is_not_done_before_the_plan_it_took_up() {
    use common::run_ending::{self, Done, EndWrite, RunEnd, WaitOn, Waiting};
    deep(|| async {
        let r = Run::new().await;
        r.recorded();
        let next = "the-retry";
        r.put(
            "runs",
            json!({"team_id": TEAM, "run_id": next, "status": "running"}),
        );
        crate::passes::plan_continue::take_over(&r.state, TEAM, &r.id, next).await;
        let ends = |end: RunEnd| {
            let w = run_ending::gate(next, &end);
            r.state
                .dynamo
                .update_item()
                .table_name("runs")
                .key("team_id", crate::passes::attr_s(TEAM))
                .key("run_id", crate::passes::attr_s(next))
                .update_expression("SET #s = :s, status_run_id = :sri")
                .expression_attribute_names("#s", "status")
                .run_status(":s", &w)
                .send()
        };
        let done = || {
            RunEnd::Done(Done::Pr {
                number: 4,
                url: "https://github.com/fernway/shop/pull/4".into(),
            })
        };
        assert!(ends(done()).await.is_err(), "done with nothing built");
        let asks = RunEnd::Waiting(Waiting {
            on: WaitOn::Person {
                who: "a team admin".into(),
                action: "say yes to the plan".into(),
            },
            evidence: "the team approves plans before they are coded".into(),
        });
        ends(asks).await.expect("it may ask");
        let mut plan = common::plan_repos::PlanRepos::of_tasks("fernway/shop", &whole()).unwrap();
        plan = plan.with_prs([("fernway/shop", 4), ("fernway/mail", 2)]);
        crate::passes::plan_continue::record(&r.state, TEAM, next, &plan).await;
        ends(done()).await.expect("both have their pull request");
    });
}

/// Its plan is gone in a later step, and the new one finds nothing to do.
#[test]
fn a_retry_whose_plan_is_gone_ends_by_its_new_plan() {
    deep(|| async {
        let r = Run::new().await;
        r.recorded();
        let mut row = r.row();
        row.as_object_mut().unwrap().remove("plan_owed");
        row["plan_taken_up"] = json!(2);
        r.put("runs", row);
        r.save(crate::passes::plan::PLAN_RUN_FILE, String::new());
        let plan = replay_local::good_plan();
        let (from, rest) = plan.split_once("```tasks.md\n").unwrap();
        let (_, to) = rest.split_once("\n```").unwrap();
        *r.plans.lock().unwrap() = format!(
            "{from}```tasks.md\n{} `{SPEC}:1` waits for the note already.\n```{to}",
            crate::passes::no_change::SENTINEL
        );
        r.step(1).await;
        let row = r.row();
        assert_eq!(row["run_ending"]["reason"], json!("no_change"), "{row:#}");
        assert!(row["plan_taken_up"].is_null(), "{row:#}");
        assert_eq!(r.coded(), [""; 0]);
    });
}

#[test]
fn a_retry_ends_when_another_run_has_the_pull_request() {
    deep(|| async {
        let r = Run::new().await;
        let mut row = r.row();
        row["plan_taken_up"] = json!(2);
        r.put("runs", row);
        let msg = TicketMessage {
            team_id: TEAM.into(),
            ticket_id: KEY.into(),
            ..Default::default()
        };
        crate::passes::pr_holder::stop_busy(
            &r.state,
            &msg,
            &r.id,
            &Default::default(),
            &std::time::Instant::now(),
            (BOTH[0], 4, "https://github.com/fernway/shop/pull/4", "Note"),
            "another",
            "it is coding",
        )
        .await;
        let row = r.row();
        let covered = common::run_status::COVERED_BY_PR;
        assert_eq!(row["status"], json!(covered), "{row:#}");
    });
}

#[test]
fn a_repository_whose_pull_request_is_merged_is_not_built_again() {
    deep(|| async {
        let mut r = Run::new().await;
        r.late.store(true, Ordering::SeqCst);
        r.step(1).await;
        assert_eq!(r.pulls(), ["fernway/shop"], "{:#}", r.row());
        let head = {
            let mut git = r.git.lock().unwrap();
            git.pull.as_mut().unwrap().merged = true;
            git.head()
        };
        r.late.store(false, Ordering::SeqCst);
        r.retry().await;
        let row = r.row();
        assert_eq!(r.pulls(), BOTH, "{row:#}");
        assert_eq!(r.git.lock().unwrap().head(), head, "built again");
        let kept = row["plan_repos"].as_str().unwrap();
        let kept = common::plan_repos::PlanRepos::from_json(kept).unwrap();
        assert!(kept.parts.iter().all(|p| p.pr == 1), "{kept:?}");
        assert_eq!(row["plan_owed"], json!(0), "{row:#}");
    });
}

fn wrote(text: &str, route: common::steer::Route) -> common::steer::Message {
    let from = common::steer::Source::Page;
    common::steer::Message::new("u1", "Priya Nair", from, text, route)
}

/// The plan was kept, and `fernway/shop` was merged before the Retry.
async fn retried_after_a_merge(before: &str, after: &str) -> Run {
    let wrote = |t: &str| match t {
        "" => Vec::new(),
        t => vec![wrote(t, common::steer::Route::Carried)],
    };
    let mut r = Run::new().await;
    r.words = wrote(before);
    r.late.store(true, Ordering::SeqCst);
    r.step(1).await;
    assert_eq!(r.pulls(), ["fernway/shop"], "{:#}", r.row());
    r.git.lock().unwrap().pull.as_mut().unwrap().merged = true;
    r.late.store(false, Ordering::SeqCst);
    r.words = wrote(after);
    r.retry().await;
    assert_eq!(r.pulls(), BOTH, "{:#}", r.row());
    assert_eq!(r.row()["plan_owed"], json!(0), "{:#}", r.row());
    r
}

/// Whether the run's one message counts as followed, and whether the page
/// says that it didn't reach the merged repository.
fn followed_and_told(r: &Run) -> (bool, bool) {
    let row = r.row();
    let words = row["steer"].as_str().unwrap_or("[]");
    let words: Vec<common::steer::Message> = serde_json::from_str(words).unwrap();
    let [word] = &words[..] else {
        panic!("one message: {row:#}")
    };
    assert_eq!(word.coded, !word.done_at.is_empty(), "{row:#}");
    let says = "didn't reach a coder in fernway/shop: its pull request #1 is merged";
    (!word.done_at.is_empty(), row.to_string().contains(says))
}

/// Written after one repository's pull request was merged: the other's coder
/// has it, and nobody can tell which of the two it is about.
#[test]
fn a_message_after_a_merge_is_not_called_followed() {
    deep(|| async {
        let r = retried_after_a_merge("", "Wait in the summary's test too").await;
        assert_eq!(followed_and_told(&r), (false, true), "{:#}", r.row());
        let asked = r.asked.lock().unwrap();
        let mut coder = asked.iter().filter(|q| codes(q)).map(Value::to_string);
        assert!(coder.any(|q| q.contains("Wait in the summary's test too")));
    });
}

/// The merged repository's coder had it before the merge, in the run the
/// Retry follows.
#[test]
fn a_message_both_coders_had_is_followed() {
    deep(|| async {
        let r = retried_after_a_merge("Wait in the summary's test too", "").await;
        assert_eq!(followed_and_told(&r), (true, false), "{:#}", r.row());
    });
}

/// The first repository's pull request is open, and the step of the second
/// waits for the token limit. Somebody writes, and the same run goes on.
#[test]
fn a_message_beside_an_open_pull_request_is_asked_for_there() {
    deep(|| async {
        let r = Run::new().await;
        r.late.store(true, Ordering::SeqCst);
        r.step(1).await;
        assert_eq!(r.pulls(), ["fernway/shop"], "{:#}", r.row());
        r.late.store(false, Ordering::SeqCst);
        r.limit_is(1000);
        r.step(2).await;
        assert_eq!(r.row()["status"], json!("needs_input"), "{:#}", r.row());
        let word = wrote(
            "Wait in the summary's test too",
            common::steer::Route::Retry,
        );
        common::steer::append(&r.state.dynamo, "runs", TEAM, &r.id, &word)
            .await
            .unwrap();
        r.limit_is(1_000_000_000);
        r.step(3).await;
        let row = r.row();
        assert_eq!(r.pulls(), BOTH, "{row:#}");
        assert_eq!(followed_and_told(&r), (false, false), "{row:#}");
        let says = "didn't reach a coder in fernway/shop: its code was finished before that. \
                    If it is about fernway/shop, ask for it on pull request #1.";
        assert!(row.to_string().contains(says), "{row:#}");
        assert!(!row.to_string().contains("a coder in fernway/mail"));
    });
}

/// CoderHelm may not open a pull request in the second repository until after
/// the first one's coder had the message: the coder a Retry starts there is
/// asked to do it, not told that a pull request has it.
#[test]
fn a_message_waits_for_a_repository_that_gets_access_later() {
    deep(|| async {
        let mut r = Run::new().await;
        r.may_open_in_mail(false).await;
        r.words = vec![wrote(
            "Wait in the summary's test too",
            common::steer::Route::Carried,
        )];
        r.step(1).await;
        let row = r.row();
        assert_eq!(r.pulls(), ["fernway/shop"], "{row:#}");
        assert_eq!(followed_and_told(&r), (false, false), "{row:#}");
        let says = "didn't reach a coder in fernway/mail: CoderHelm can't open a pull request";
        assert!(row.to_string().contains(says), "{row:#}");
        r.may_open_in_mail(true).await;
        r.words.clear();
        r.asked.lock().unwrap().clear();
        r.retry().await;
        assert_eq!(r.pulls(), BOTH, "{:#}", r.row());
        {
            let asked = r.asked.lock().unwrap();
            let mail = |q: &&Value| codes(q) && q["system"].to_string().contains("fernway/mail");
            let first = asked.iter().find(mail).expect("mail's coder").to_string();
            assert!(first.contains("Wait in the summary's test too"), "{first}");
            assert!(first.contains("Do what it asks"), "{first}");
            assert!(!first.contains("The pull request has it already"));
        }
        assert_eq!(followed_and_told(&r), (true, false), "{:#}", r.row());
    });
}

/// A plan made anew for one repository stays that, whatever the run had.
#[test]
fn a_newer_plan_of_one_repository_is_left_as_it_is() {
    deep(|| async {
        let r = Run::new().await;
        r.recorded();
        let prefix = crate::passes::openspec_prefix(TEAM, KEY, "fernway", "shop");
        let old = chrono::Utc::now().timestamp() - 600;
        r.aws
            .store
            .date_object("bucket", &format!("{prefix}/tasks.md"), old);
        r.save("proposal.md", "# Only the test\n".into());
        r.cut_down();
        let one = r.tasks("shop");
        let had = crate::passes::plan_continue::repos_of(&r.state, TEAM, &r.id).await;
        assert!(had.is_some());
        let plan = crate::passes::load_cached_plan_files(&r.state, &prefix, had.as_ref()).await;
        assert!(plan.unwrap().repo_tasks.is_empty());
        assert_eq!(r.tasks("shop"), one);
    });
}

/// The saved list can't be read while a round codes.
#[test]
fn a_list_that_cant_be_read_is_not_written() {
    deep(|| async {
        let r = Run::new().await;
        r.git
            .lock()
            .unwrap()
            .somebody_writes("fix", "notes.md", "x\n");
        r.aws.store.fail_object_reads("tasks.md");
        let wrote = r.rounds("fix", "Wait until the note is visible").await;
        assert_eq!(wrote, [SPEC]);
        r.aws.store.works_again();
        r.whole(0);
    });
}

/// A merge and a dependency's fix give the coder a list of their own.
#[test]
fn a_round_with_its_own_list_leaves_the_plan_alone() {
    deep(|| async {
        let r = Run::new().await;
        r.git
            .lock()
            .unwrap()
            .somebody_writes("fix", "notes.md", "x\n");
        let wrote = r.rounds("fix", "Work the fix into the merged code").await;
        assert_eq!(wrote, [SPEC]);
        r.whole(0);
    });
}

const BOTH: [&str; 2] = ["fernway/shop", "fernway/mail"];

#[test]
fn a_later_step_builds_every_repository_still() {
    deep(|| async {
        let r = Run::new().await;
        r.late.store(true, Ordering::SeqCst);
        r.step(1).await;
        assert_eq!(r.pulls(), ["fernway/shop"], "{:#}", r.row());
        r.whole(1);
        r.late.store(false, Ordering::SeqCst);
        r.step(2).await;
        assert_eq!(r.pulls(), BOTH, "{:#}", r.row());
        r.whole(2);
        assert_eq!(r.row()["plan_owed"], json!(0));
    });
}
