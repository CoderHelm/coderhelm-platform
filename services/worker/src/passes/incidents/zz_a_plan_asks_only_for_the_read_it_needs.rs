//! zz. A run found the cause of a bug, settled that the fix is in the code
//! and wrote a complete plan. On the way, AWS refused its role one read the
//! plan didn't use. The run put the finished plan aside, asked a person to
//! grant that read and waited.
//!
//! Guarantee, replayed from the queue message on (an invented storefront;
//! nothing from a real run): a finished plan that doesn't depend on the
//! refused read goes on to coding, with the read in one line of the run's
//! notes; a plan that can't know the fix without it still asks before any
//! code, the grant wakes that run, and the plan written without the read is
//! never built. Any question the stop judge has is a "don't go on". When it
//! gives no answer, a plan whose fix the planner settled is built and one
//! without a settled fix, or with something open, asks.

use std::sync::{Arc, Mutex};

use serde_json::{json, Value};

use crate::models::{TicketMessage, TicketSource};
use crate::replay_git::Git;
use crate::replay_local::{self, deep, streamed, TEAM};
use crate::WorkerState;

const SPEC: &str = "e2e/gift-note.spec.ts";
const KEY: &str = "SHOP-52";
const ACCOUNT: &str = "123456789012";
const TICKET: &str = "The gift note test fails about one run in five.";
const FIXED: &str = "test(\"the gift note shows\", async ({ page }) => {\n  await page.goto(\"/cart\");\n  await expect(page.getByTestId(\"note\")).toBeVisible();\n});\n";

/// What the stop judge answers about the refused read.
#[derive(Clone, Copy, PartialEq)]
enum Judge {
    NotNeeded,
    Needed,
    /// A question about something else than the read.
    Choice,
    Unreadable,
}

impl Judge {
    fn says(self) -> String {
        let answer = |verdict: &str, only: &str, assumption: &str| {
            json!({"verdict": verdict, "assumption": assumption,
                "question": "Can someone allow the read the plan rests on?",
                "person_only": only, "tried": ["made the read: refused"],
                "options": ["Allow it", "Skip it"], "default": "Allow it", "deadline_hours": 4,
                "blocker": "", "evidence": [], "category": "", "location": ""})
            .to_string()
        };
        match self {
            Judge::NotNeeded => answer(
                "proceed",
                "",
                "the test reads the note before the page has drawn it, as its code shows",
            ),
            Judge::Needed => answer("ask", "access", ""),
            Judge::Choice => answer("ask", "product_choice", ""),
            Judge::Unreadable => "nothing anyone can read".to_string(),
        }
    }
}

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

/// The plan the run comes with.
#[derive(Clone, Copy, PartialEq)]
enum Plan {
    /// The planner said where the fix goes; a read was refused meanwhile.
    Settled,
    /// It didn't.
    NoFix,
    /// Settled, for two repositories, with nothing refused.
    Two,
    /// The plan that passed is gone: this step's planner writes one anew
    /// and is refused a read while it does.
    Anew,
}

struct Run {
    /// Never dropped: later steps ask for services the stand-in doesn't have.
    aws: std::mem::ManuallyDrop<crate::fake_aws::Fake>,
    state: WorkerState,
    asked: Arc<Mutex<Vec<Value>>>,
    id: String,
}

impl Run {
    /// The step after planning of a run whose plan is written and whose role
    /// was refused one read while it was. `settled`: the planner said where
    /// the fix goes.
    async fn planned(judge: Judge, settled: bool) -> Run {
        let plan = if settled { Plan::Settled } else { Plan::NoFix };
        Run::with(judge, plan).await
    }

    async fn with(judge: Judge, plan: Plan) -> Run {
        let run = Run::ready(judge, plan).await;
        run.step(1).await;
        run
    }

    /// The same before that step.
    async fn ready(judge: Judge, plan: Plan) -> Run {
        std::env::set_var("ANALYTICS_TABLE_NAME", "analytics");
        let aws = crate::fake_aws::start().await;
        let mut git = Git::new();
        git.main_moves(SPEC, "test(\"the gift note shows\", async () => {});\n");
        if plan == Plan::Two {
            let mut mail = Git::named("mail");
            mail.main_moves(SPEC, "test(\"the gift note shows\", async () => {});\n");
            git.mail = Some(Box::new(mail));
        }
        let git = Mutex::new(git);
        let http = replay_local::github(Arc::new(move |m: &str, p: &str, b: &[u8]| {
            git.lock().unwrap().answer(m, p, b)
        }))
        .await;
        let asked: Arc<Mutex<Vec<Value>>> = Default::default();
        let heard = asked.clone();
        let key = format!("replay-{}", ulid::Ulid::new());
        let id = ulid::Ulid::new().to_string();
        let (store, run) = (aws.store.clone(), id.clone());
        let reply = move |req: &Value| {
            heard.lock().unwrap().push(req.clone());
            if plan == Plan::Anew && req["system"].to_string().contains("planning engineer") {
                refuse(&store, &run, &need(), 0);
                // Files it creates: the stand-in has no answer for whether
                // a file is there on HEAD.
                let new = replay_local::good_plan()
                    .replace("cart/summary", "cart/note")
                    .replace("[modify]", "[create]");
                return streamed(&new);
            }
            if req["system"].to_string().contains("ticket triage agent") {
                return streamed(&triage()["triage"].to_string());
            }
            if req["system"].to_string().contains("stop judge") {
                return streamed(&judge.says());
            }
            // Its coder writes nothing: the run goes on in a next step.
            let mail = req["system"].to_string().contains("fernway/mail");
            if plan == Plan::Two && codes(req) && mail {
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
            "repos",
            json!({"pk": TEAM, "sk": "REPO#fernway/shop", "repo_name": "fernway/shop", "enabled": true}),
        );
        put(
            "runs",
            json!({"team_id": TEAM, "run_id": id, "ticket_id": KEY, "ticket_source": "jira",
                "title": "Flaky gift note test", "ticket_body": TICKET, "status": "running",
                "current_pass": "plan",
                "repo": "fernway/shop", "base_branch": "main", "installation_id": 7,
                "issue_number": 0, "pr_number": 0, "created_at": now, "updated_at": now}),
        );
        if plan == Plan::Two {
            put(
                "repos",
                json!({"pk": TEAM, "sk": "REPO#fernway/mail", "repo_name": "fernway/mail", "enabled": true}),
            );
        } else {
            // Refused while an earlier step wrote the plan, which this one
            // takes up; another read, in another account, before planning
            // started.
            refuse(&aws.store, &id, &need(), 60_000);
            let mut before = need();
            before.account = "012345678901".into();
            refuse(&aws.store, &id, &before, 300_000);
        }
        let mut planned = crate::passes::steps::PlanState::new("fernway", "shop", "main");
        planned.planned(&[]);
        planned.checked = true;
        planned.started_ms = chrono::Utc::now().timestamp_millis() - 120_000;
        planned.reads_settled = plan == Plan::Anew;
        crate::passes::steps::save_plan(&state, TEAM, &id, &planned).await;
        let prefix = crate::passes::openspec_prefix(TEAM, KEY, "fernway", "shop");
        let fix = json!({"fix_location": "code", "intent": "bug",
            "cause": "The test reads the note before the page has drawn it.",
            "evidence": {"looked_up": [format!("{SPEC}: reads the note once, with no wait")],
                "code_rule": "The note shows once the cart has loaded", "basis": "code",
                "producer": {"kind": "code", "where": format!("fernway/shop:{SPEC}:1")},
                "scope": "one test"}});
        let mut files = vec![
            (
                "proposal.md",
                "# Wait for the gift note\n\n## Scope\n- In: the test.\n".to_string(),
            ),
            (
                "design.md",
                format!("## Smallest change\nThe wait in `{SPEC}`.\n"),
            ),
            ("tasks.md", {
                let task = format!("- [ ] `{SPEC}`: [modify] Wait until the note is visible\n");
                match plan {
                    Plan::Two => {
                        format!("## fernway/shop\n\n{task}\n## fernway/mail\n\n{task}")
                    }
                    _ => task,
                }
            }),
            (
                "spec.md",
                "Given a gift note, when the cart opens, then it shows.\n".to_string(),
            ),
            (
                crate::passes::plan::PLAN_RUN_FILE,
                if plan == Plan::Anew { "" } else { &id }.to_string(),
            ),
            (
                crate::passes::plan::PLAN_KEY_FILE,
                "the plan's key".to_string(),
            ),
        ];
        if plan != Plan::NoFix {
            files.push((crate::passes::fix_location::FILE, fix.to_string()));
        }
        for (name, text) in files {
            aws.store
                .put_object("bucket", &format!("{prefix}/{name}"), text.into_bytes());
        }
        aws.store.put_object(
            "bucket",
            &crate::passes::run_triage_key(TEAM, KEY, &id),
            triage().to_string().into_bytes(),
        );
        Run {
            aws: std::mem::ManuallyDrop::new(aws),
            state,
            asked,
            id,
        }
    }

    async fn step(&self, nth: u32) {
        let msg = TicketMessage {
            continuation: nth,
            ..self.next()
        };
        if let Err(e) = Box::pin(crate::passes::orchestrate_ticket(&self.state, msg)).await {
            eprintln!("the step ended with: {e}");
        }
    }

    /// The judge was asked whether the plan needs a refused read.
    fn judged(&self) -> bool {
        let asked = self.asked.lock().unwrap();
        asked.iter().any(|q| {
            q["messages"]
                .to_string()
                .contains("without the AWS reads it was refused")
        })
    }

    /// The message that goes on with the run after its plan.
    fn next(&self) -> TicketMessage {
        TicketMessage {
            team_id: TEAM.into(),
            ticket_id: KEY.into(),
            title: "Flaky gift note test".into(),
            body: TICKET.into(),
            source: TicketSource::Jira,
            installation_id: 7,
            base_branch: "main".into(),
            repo_owner: "fernway".into(),
            repo_name: "shop".into(),
            continuation: 1,
            continuation_run_id: Some(self.id.clone()),
            ..Default::default()
        }
    }

    fn row(&self) -> Value {
        let rows = self.aws.store.rows("runs");
        rows.into_iter()
            .find(|r| r["run_id"] == json!(self.id))
            .expect("the run")
    }

    fn coded(&self) -> bool {
        self.asked.lock().unwrap().iter().any(codes)
    }

    fn story(&self) -> String {
        let asked = self.asked.lock().unwrap();
        let systems: Vec<String> = asked
            .iter()
            .map(|r| r["system"].to_string().chars().take(120).collect())
            .collect();
        format!("{:#}\nmodel calls: {systems:#?}", self.row())
    }

    /// The run went on to code its plan, and told the refused read once.
    async fn went_on(&self) {
        assert!(self.coded(), "nothing was coded\n{}", self.story());
        let row = self.row();
        assert_ne!(row["status"], json!("needs_input"), "{}", self.story());
        assert!(
            row[common::run_questions::FIELD_QUESTIONS].is_null(),
            "{}",
            self.story()
        );
        let steps = crate::passes::steps::load(&self.state, TEAM, &self.id).await;
        assert!(
            steps.planning().is_none_or(|p| p.reads_settled),
            "a later step would decide it again"
        );
        let notes = row["progress_notes"].to_string();
        assert_eq!(notes.matches("AWS refused").count(), 1, "{notes}");
        assert!(notes.contains("API Gateway in account 123456789012"));
        assert!(notes.contains("/settings/integrations/aws/access/?account=123456789012"));
    }

    /// The run waits on the grant, with nothing coded.
    async fn waits(&self) {
        let row = self.row();
        assert_eq!(row["status"], json!("needs_input"), "{}", self.story());
        assert!(!self.coded(), "coded before the read\n{}", self.story());
        let item = self
            .state
            .dynamo
            .get_item()
            .table_name("runs")
            .key("team_id", crate::passes::attr_s(TEAM))
            .key("run_id", crate::passes::attr_s(&self.id))
            .send()
            .await
            .unwrap()
            .item
            .unwrap();
        // Granting the read wakes it, and nothing less does.
        let items = [item];
        let waits = crate::passes::run_wake::aws_access_waits(&items);
        assert_eq!(waits.len(), 1, "{}", self.story());
        let grant = common::run_wake::aws_grant_of(&items[0]).expect("the grant it asks for");
        assert_eq!(grant.account, ACCOUNT, "the grant of an earlier refusal");
        let wait = common::run_wait::WaitingOn::of_item(&items[0]).unwrap_or_default();
        let wakes = |scopes: &[&str]| {
            let held = common::aws_access::Access {
                scopes: scopes.iter().map(|s| s.to_string()).collect(),
                ..Default::default()
            };
            common::run_wake::aws_access_wakes(
                "needs_input",
                &wait.handback,
                Some(&grant),
                ACCOUNT,
                |n| common::aws_access::covers(&held, n),
            )
        };
        assert!(!wakes(&[]));
        assert!(wakes(&["apigateway"]));
        // The run it starts plans with the read: the plan written without it
        // is nobody's, by run or by key.
        assert!(
            crate::passes::load_run_plan(&self.state, &self.next(), &self.id)
                .await
                .is_none(),
            "the plan written without the read would be built"
        );
        let prefix = crate::passes::openspec_prefix(TEAM, KEY, "fernway", "shop");
        let file = |name: &str| format!("{prefix}/{name}");
        let key = file(crate::passes::plan::PLAN_KEY_FILE);
        assert!(self.aws.store.object("bucket", &key).is_none());
        // Nor when the plan's files couldn't be changed.
        let by_key = || {
            crate::passes::load_existing_plan(
                &self.state,
                TEAM,
                KEY,
                "fernway",
                "shop",
                "the ticket",
                "the plan's key",
            )
        };
        self.aws
            .store
            .put_object("bucket", &key, b"the plan's key".to_vec());
        assert!(by_key().await.plan.is_none(), "taken up by its key");
        self.aws.store.put_object(
            "bucket",
            &file(crate::passes::plan::PLAN_RUN_FILE),
            self.id.clone().into_bytes(),
        );
        assert!(by_key().await.plan.is_none(), "taken up by its key");
        assert!(
            crate::passes::load_run_plan(&self.state, &self.next(), &self.id)
                .await
                .is_none(),
            "taken up by its run"
        );
        // A plan the run saves after that is its own again.
        crate::passes::plan::mark_plan_run(&self.state, &self.next(), &self.id).await;
        assert!(
            crate::passes::load_run_plan(&self.state, &self.next(), &self.id)
                .await
                .is_some(),
            "the run's new plan is refused too"
        );
    }
}

/// Keeps a read run `run` was refused `ago` milliseconds ago.
fn refuse(store: &crate::fake_aws::Store, run: &str, need: &common::aws_access::Need, ago: i64) {
    let sk = format!("AWS_NEED#{run}#{}#{}", need.account, need.scope);
    store.put(
        "settings",
        &[
            ("pk", json!(TEAM)),
            ("sk", json!(sk)),
            ("record_type", json!("aws_access_need")),
            ("need", json!(serde_json::to_string(need).unwrap())),
            ("at", json!(chrono::Utc::now().timestamp_millis() - ago)),
        ],
    );
}

/// What triage says of the ticket.
fn triage() -> Value {
    json!({"triage": {"complexity": "simple", "summary": "A flaky test.",
        "branch_slug": "gift-note", "clarity": "clear", "questions": [], "intent": "bug"}})
}

/// The read AWS refused.
fn need() -> common::aws_access::Need {
    common::aws_access::need_for(
        ACCOUNT,
        "apigateway:GET",
        "arn:aws:apigateway:us-east-1::/apis",
    )
    .unwrap()
}

/// A request of a step that writes code.
fn codes(req: &Value) -> bool {
    req["tools"]
        .as_array()
        .is_some_and(|t| t.iter().any(|t| t["name"] == "write_file"))
}

#[test]
fn a_complete_plan_goes_on_without_the_read_it_never_needed() {
    deep(|| async {
        let r = Run::planned(Judge::NotNeeded, true).await;
        r.went_on().await;
        // The judge had the plan and the refused read in view.
        let asked = r.asked.lock().unwrap();
        let seen = asked
            .iter()
            .find(|q| q["system"].to_string().contains("stop judge"))
            .expect("the judge was asked")["messages"]
            .to_string();
        assert!(seen.contains("Wait until the note is visible"), "{seen}");
        assert!(seen.contains("before the page has drawn it"), "{seen}");
        assert!(seen.contains("AWS refused apigateway:GET"), "{seen}");
    });
}

#[test]
fn a_plan_that_rests_on_the_read_asks_and_the_grant_wakes_it() {
    deep(|| async { Run::planned(Judge::Needed, true).await.waits().await });
}

#[test]
fn a_question_about_something_else_is_no_go_ahead() {
    deep(|| async { Run::planned(Judge::Choice, true).await.waits().await });
}

/// Across repositories the run keeps its planning state while it codes: a
/// read the coder is refused in one step is not the plan's in the next.
#[test]
fn a_coders_refused_read_never_drops_a_plan_across_repositories() {
    deep(|| async {
        let r = Run::with(Judge::Needed, Plan::Two).await;
        assert!(r.coded(), "{}", r.story());
        assert!(!r.judged(), "nothing was refused yet");
        let steps = crate::passes::steps::load(&r.state, TEAM, &r.id).await;
        let planning = steps.planning().expect("the planning state is kept");
        assert!(planning.reads_settled);
        refuse(&r.aws.store, &r.id, &need(), 0);
        let calls = |r: &Run| r.asked.lock().unwrap().iter().filter(|q| codes(q)).count();
        let first = calls(&r);
        r.step(2).await;
        assert!(calls(&r) > first, "step 2 reached no coder\n{}", r.story());
        assert!(!r.judged(), "judged as the plan's\n{}", r.story());
        assert!(
            crate::passes::load_run_plan(&r.state, &r.next(), &r.id)
                .await
                .is_some(),
            "the plan was dropped\n{}",
            r.story()
        );
        assert_ne!(r.row()["status"], json!("needs_input"), "{}", r.story());
    });
}

/// A plan written anew is judged on its own refused reads, whatever was
/// settled about the one before it.
#[test]
fn a_plan_written_anew_is_judged_too() {
    deep(|| async {
        let r = Run::with(Judge::Needed, Plan::Anew).await;
        assert!(r.judged(), "{}", r.story());
        r.waits().await;
    });
}

/// What somebody wrote to the run stays with it while it waits for the read:
/// the run the grant starts plans with it.
#[test]
fn the_plan_after_the_grant_still_has_what_was_written() {
    use common::steer::{self, Message, Route, Source};
    deep(|| async {
        let r = Run::ready(Judge::Needed, Plan::Anew).await;
        let said = "Keep the note on one line";
        let word = Message::new("u1", "Priya", Source::Page, said, Route::Carried);
        let kept = steer::append(&r.state.dynamo, "runs", TEAM, &r.id, &word);
        kept.await.unwrap();
        r.step(1).await;
        let planner = |from: usize| {
            let asked = r.asked.lock().unwrap();
            let plans = |q: &&Value| q["system"].to_string().contains("planning engineer");
            let first = asked[from..].iter().find(plans).cloned();
            first.map(|q| q["messages"].to_string())
        };
        let first = planner(0).expect("the first plan");
        assert!(first.contains(said), "{first}");
        assert_eq!(r.row()["status"], json!("needs_input"), "{}", r.story());
        assert!(!r.coded(), "{}", r.story());

        let from = r.asked.lock().unwrap().len();
        let woken = TicketMessage {
            continuation: 0,
            continuation_run_id: None,
            new_run_id: Some(ulid::Ulid::new().to_string()),
            resume_from: Some(r.id.clone()),
            ..r.next()
        };
        let step = Box::pin(crate::passes::orchestrate_ticket(&r.state, woken));
        if let Err(e) = step.await {
            eprintln!("the step ended with: {e}");
        }
        let again = planner(from).unwrap_or_else(|| panic!("no new plan: {}", r.story()));
        assert!(again.contains(said), "{again}");
    });
}

/// A plan is settled only with nothing left open on it.
#[test]
fn an_open_gap_or_question_is_not_a_settled_plan() {
    let plan = |gaps: &[&str], questions: &[&str]| crate::passes::plan::PlanResult {
        tasks: format!("- [ ] `{SPEC}`: [modify] Wait until the note is visible\n"),
        fix: serde_json::from_value(json!({"fix_location": "code", "cause": "Read too early.",
            "open_gaps": gaps, "questions": questions}))
        .ok(),
        ..Default::default()
    };
    assert!(crate::passes::fix_is_decided(&plan(&[], &[])));
    assert!(!crate::passes::fix_is_decided(&plan(
        &["who calls it wasn't read"],
        &[]
    )));
    assert!(!crate::passes::fix_is_decided(&plan(
        &[],
        &["Which total does the note show?"]
    )));
}

/// The judge is told when the plan it reads was cut.
#[test]
fn a_cut_plan_says_so_to_the_judge() {
    let task = format!("- [ ] `{SPEC}`: [modify] Wait until the note is visible\n");
    let plan = |n: usize| {
        crate::passes::plan_in_short(&crate::passes::plan::PlanResult {
            tasks: task.repeat(n),
            ..Default::default()
        })
    };
    assert!(!plan(2).contains("cut here"));
    assert!(plan(80).contains("cut here to fit"));
}

#[test]
fn an_unreadable_decision_builds_a_settled_plan() {
    deep(|| async { Run::planned(Judge::Unreadable, true).await.went_on().await });
}

#[test]
fn an_unreadable_decision_asks_when_the_plan_settled_no_fix() {
    deep(|| async { Run::planned(Judge::Unreadable, false).await.waits().await });
}
