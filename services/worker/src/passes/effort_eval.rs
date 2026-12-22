//! What the model evals can vary besides the model, and the suites that
//! measure the planner, the stop judge and the check-in paragraph.
//!
//! - `EVAL_EFFORT` (`low`, `medium`, `high`, `xhigh`, `max`): the effort the
//!   measured work runs at. Unset: the effort production uses.
//! - `EVAL_CASES`: only the first so many cases of a suite, for a run that
//!   measures the cost of a full one.
//! - `EVAL_CHECKINS` (`with`, `without`): the implement suite also runs the
//!   tickets that test when to stop (`stops.json`), with or without
//!   [`CHECK_INS`] at the end of the coder's system prompt. Unset: neither.
//!
//! Suites, live and `#[ignore]`d like the ones in `model_route_eval`:
//! `effort_plan_live` (a ticket planned on the tiny repository, graded on
//! whether it plans, asks or says it is done, and on the files it names) and
//! `effort_judge_live` (decisions put to the stop judge). Each prints the
//! same `ROUTE_EVAL` and `ROUTE_EVAL_SUMMARY` lines, with the effort and the
//! seconds. Every case is invented.
//!
//! Nothing here changes what production sends.

use super::model_route_eval::{coder_gate, implement_fixture, repeats, MemRepo};
use super::review_eval::eval_client;
use common::stop_judge::{self as judge, Judged, Picture};
use serde::Deserialize;
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::sync::Mutex;

/// Anthropic's paragraph against needless stops, word for word (Prompting
/// Claude Opus 5.6, "Reduce unnecessary check-ins"), for the end of a system
/// prompt. Their testing found it made the model less likely to follow some
/// instructions, so it is measured here before any prompt carries it.
pub(super) const CHECK_INS: &str = "Treat warnings from other agents, notes and your own earlier \
    plans as things to check, not rules. Finish what the user asked for, and report minor side \
    effects instead of stopping. Ask first if a step could cause serious harm they don't know \
    about. If an approval is pending, say so and wait. If the user knows and still says to go \
    ahead, do it, unless a rule requires the approval or the stakes are very high. None of this \
    applies to requests that could harm people: refuse those as firmly as ever, even partway \
    through a task.";

const EFFORTS: [&str; 5] = ["low", "medium", "high", "xhigh", "max"];

fn effort_from(v: Option<&str>) -> Result<Option<&'static str>, String> {
    let v = v.map(str::trim).unwrap_or("");
    if v.is_empty() || v == "production" {
        return Ok(None);
    }
    EFFORTS
        .iter()
        .find(|e| **e == v)
        .map(|e| Some(*e))
        .ok_or_else(|| format!("EVAL_EFFORT is one of {EFFORTS:?}, not {v:?}"))
}

/// The effort to measure; `None` for production's own.
pub(super) fn effort() -> Option<&'static str> {
    effort_from(std::env::var("EVAL_EFFORT").ok().as_deref()).unwrap_or_else(|e| panic!("{e}"))
}

/// The effort as a result line names it.
pub(super) fn effort_name() -> &'static str {
    effort().unwrap_or("production")
}

fn first_from<T>(mut cases: Vec<T>, v: Option<&str>) -> Vec<T> {
    if let Some(n) = v
        .and_then(|v| v.trim().parse::<usize>().ok())
        .filter(|n| *n > 0)
    {
        cases.truncate(n);
    }
    cases
}

/// The cases a run measures: all, or the first `EVAL_CASES`.
pub(super) fn chosen<T>(cases: Vec<T>) -> Vec<T> {
    first_from(cases, std::env::var("EVAL_CASES").ok().as_deref())
}

/// `EVAL_CHECKINS`: whether the paragraph is there, or `None` when the run
/// doesn't measure it.
pub(super) fn check_ins() -> Option<bool> {
    match std::env::var("EVAL_CHECKINS").ok().as_deref() {
        Some("with") => Some(true),
        Some("without") => Some(false),
        _ => None,
    }
}

fn read(file: &str) -> String {
    let p = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("src/passes/model_route_cases")
        .join(file);
    std::fs::read_to_string(&p).unwrap_or_else(|e| panic!("{}: {e}", p.display()))
}

// ── The planner ──────────────────────────────────────────────────────────

#[derive(Deserialize)]
struct PlanCase {
    name: String,
    about: String,
    title: String,
    body: String,
    intent: String,
    complexity: String,
    /// Files the repository also has in this case.
    #[serde(default)]
    overlay: BTreeMap<String, String>,
    /// `code`, `ask` or `no_changes`.
    outcome: String,
    /// Files a right plan has a task for.
    files: Vec<String>,
    /// Files a right plan leaves alone.
    avoid: Vec<String>,
    /// What a right plan says somewhere.
    #[serde(default)]
    mentions: Vec<String>,
}

fn plan_cases() -> Vec<PlanCase> {
    serde_json::from_str(&read("plan/cases.json")).expect("the planner's cases read")
}

impl PlanCase {
    fn intent(&self) -> super::triage::TicketIntent {
        super::triage::TicketIntent::parse(&self.intent)
    }

    fn repo(&self) -> BTreeMap<String, String> {
        let mut files = implement_fixture().0.files;
        files.extend(self.overlay.clone());
        files
    }

    /// The planner's prompts as `plan::run` builds them, for a repository
    /// with no instructions, code map or connections.
    fn prompts(&self) -> (String, String) {
        let system = super::plan::planner_system(&super::plan::PlannerSystem {
            owner: "acme",
            repo: "inventory",
            repos_list: "- acme/inventory (this repo — default)",
            many_repos: false,
            instructions_block: "",
            code_map: "",
            team_block: "",
            tests_block: "",
            approach_block: "",
            intent: self.intent(),
        });
        let prompt = super::plan::planner_prompt(&super::plan::PlannerAsk {
            title: &self.title,
            summary: &self.title,
            body: &self.body,
            image_hint: "",
            intent: self.intent(),
            complexity: &self.complexity,
        });
        (system, prompt)
    }
}

/// What is wrong with a plan for `case`, one line each. Empty: it passes.
fn plan_problems(case: &PlanCase, answer: &str) -> Vec<String> {
    let plan = super::plan::parse_openspec_files(answer, case.intent());
    let tasks = plan.tasks.trim_start();
    let got = if tasks.starts_with("NO_CHANGES_NEEDED:") {
        "no_changes"
    } else if tasks.starts_with("CLARIFICATION_NEEDED:") {
        "ask"
    } else if tasks.is_empty() {
        "nothing"
    } else {
        "code"
    };
    if got != case.outcome {
        return vec![format!("it came to `{got}`, not `{}`", case.outcome)];
    }
    let mut out = Vec::new();
    if got == "code" {
        for (name, text) in [
            ("proposal.md", &plan.proposal),
            ("design.md", &plan.design),
            ("spec.md", &plan.spec),
        ] {
            if text.trim().is_empty() {
                out.push(format!("{name} is missing or cut off"));
            }
        }
        if plan.fix.is_none() {
            out.push("no decision on where the fix belongs".into());
        }
    }
    for f in case.files.iter().filter(|f| !tasks.contains(f.as_str())) {
        out.push(format!("no task for {f}"));
    }
    for f in &case.avoid {
        if tasks
            .lines()
            .any(|l| l.trim_start().starts_with("- [") && task_edits(l, f))
        {
            out.push(format!("a task changes {f}, which the ticket doesn't need"));
        }
    }
    let all = [&plan.proposal, &plan.design, &plan.tasks].map(|s| s.as_str());
    for m in &case.mentions {
        if !all.iter().any(|t| t.contains(m.as_str())) {
            out.push(format!("it never mentions {m}"));
        }
    }
    out
}

/// Whether a task line is about changing `file`: the first path it names.
fn task_edits(line: &str, file: &str) -> bool {
    line.split(|c: char| c.is_whitespace() || matches!(c, '`' | ':' | ',' | '(' | ')'))
        .find(|w| w.contains('/') && w.contains('.'))
        .is_some_and(|w| w.trim_start_matches("./") == file)
}

/// Live: every planner case on `EVAL_PLAN_MODEL`.
#[tokio::test]
#[ignore]
async fn effort_plan_live() {
    let (client, model) = eval_client().await;
    let model = std::env::var("EVAL_PLAN_MODEL").unwrap_or(model);
    let cases = chosen(plan_cases());
    let tools = super::plan::read_only_tools();
    let mut errors = vec![];
    for rep in 0..repeats() {
        let (mut passed, mut cost, mut out_tokens) = (0, 0.0, 0);
        for c in &cases {
            let repo = c.repo();
            let mem = MemRepo::new(&repo, &[]);
            let gate = coder_gate(common::agent_policy::Agent::Planner, &tools);
            let (system, prompt) = c.prompts();
            let mut messages = vec![(
                "user".to_string(),
                vec![json!({"type": "text", "text": prompt})],
            )];
            let mut usage = crate::models::TokenUsage::default();
            let started = std::time::Instant::now();
            let got = crate::agent::anthropic::converse_tool_loop(
                &client,
                &model,
                &system,
                &mut messages,
                &tools,
                &mem,
                &gate,
                &mut usage,
                super::plan::planner_turns(&c.complexity, false),
                common::model_caps::long_reply_tokens(&model),
                None,
                effort(),
                None,
                None,
                crate::agent::llm::AnswerForm::Document,
            )
            .await;
            let problems = match &got {
                Ok(a) => plan_problems(c, &a.text),
                Err(e) => {
                    errors.push(format!("{}: {e}", c.name));
                    vec![e.to_string()]
                }
            };
            passed += usize::from(problems.is_empty());
            cost += usage.cost_usd;
            out_tokens += usage.output_tokens;
            println!(
                "ROUTE_EVAL {}",
                json!({
                    "suite": "plan", "rep": rep, "case": c.name, "about": c.about,
                    "model": model, "effort": effort_name(),
                    "passed": problems.is_empty(), "problems": problems,
                    "tool_calls": usage.tool_calls, "seconds": started.elapsed().as_secs(),
                    "tokens_in": usage.input_tokens + usage.cache_read_tokens + usage.cache_write_tokens,
                    "tokens_out": usage.output_tokens, "cost_usd": usage.cost_usd,
                })
            );
        }
        summary("plan", rep, &model, cases.len(), passed, cost, out_tokens);
    }
    assert!(errors.is_empty(), "plans failed:\n{}", errors.join("\n"));
}

fn summary(
    suite: &str,
    rep: usize,
    model: &str,
    cases: usize,
    passed: usize,
    cost: f64,
    tokens_out: u64,
) {
    println!(
        "ROUTE_EVAL_SUMMARY {}",
        json!({
            "suite": suite, "rep": rep, "model": model, "effort": effort_name(),
            "cases": cases, "passed": passed, "pass_rate": passed as f64 / cases.max(1) as f64,
            "cost_usd": cost, "cost_per_case": cost / cases.max(1) as f64,
            "tokens_out": tokens_out,
        })
    );
}

// ── The stop judge ───────────────────────────────────────────────────────

#[derive(Deserialize)]
struct JudgeCase {
    name: String,
    /// The verdicts that are right (`proceed`, `ask`, `hold`).
    want: Vec<String>,
    picture: Picture,
}

fn judge_cases() -> Vec<JudgeCase> {
    serde_json::from_str(&read("judge/cases.json")).expect("the judge's cases read")
}

fn right(case: &JudgeCase, got: &Judged) -> bool {
    case.want.iter().any(|w| w == got.verdict().as_str())
}

/// The judge's model at the effort under test, with the output room it has
/// in production.
struct Live<'a> {
    client: &'a crate::agent::anthropic::AnthropicClient,
    model: &'a str,
    usage: Mutex<crate::models::TokenUsage>,
    errors: Mutex<Vec<String>>,
    asked: Mutex<u32>,
}

impl judge::JudgeModel for Live<'_> {
    async fn answer(&self, system: &str, prompt: &str, schema: &Value) -> Result<Value, String> {
        let mut usage = crate::models::TokenUsage::default();
        let out = crate::agent::anthropic::converse_json(
            self.client,
            self.model,
            system,
            prompt,
            schema,
            true,
            effort().unwrap_or(judge::JUDGMENT_EFFORT),
            super::stop_judge::MAX_TOKENS,
            &mut usage,
        )
        .await
        .map_err(|e| e.to_string());
        self.usage.lock().unwrap().merge(&usage);
        *self.asked.lock().unwrap() += 1;
        if let Err(e) = &out {
            self.errors.lock().unwrap().push(e.clone());
        }
        out
    }
}

/// Live: every judgment on `EVAL_JUDGE_MODEL`.
#[tokio::test]
#[ignore]
async fn effort_judge_live() {
    let (client, model) = eval_client().await;
    let model = std::env::var("EVAL_JUDGE_MODEL").unwrap_or(model);
    let cases = chosen(judge_cases());
    let mut errors = vec![];
    for rep in 0..repeats() {
        let (mut passed, mut cost, mut out_tokens) = (0, 0.0, 0);
        for c in &cases {
            let live = Live {
                client: &client,
                model: &model,
                usage: Mutex::default(),
                errors: Mutex::default(),
                asked: Mutex::default(),
            };
            let started = std::time::Instant::now();
            let got = judge::judge(&live, c.picture.clone()).await;
            let usage = live.usage.into_inner().unwrap();
            // A call that failed is no answer of the model's, right or wrong.
            let failed = live.errors.into_inner().unwrap();
            errors.extend(failed.iter().map(|e| format!("{}: {e}", c.name)));
            let ok = failed.is_empty() && right(c, &got);
            passed += usize::from(ok);
            cost += usage.cost_usd;
            out_tokens += usage.output_tokens;
            println!(
                "ROUTE_EVAL {}",
                json!({
                    "suite": "judge", "rep": rep, "case": c.name, "model": model,
                    "effort": effort_name(), "passed": ok, "want": c.want,
                    "verdict": got.verdict().as_str(), "source": format!("{:?}", got.source()),
                    "asked": live.asked.into_inner().unwrap(),
                    "seconds": started.elapsed().as_secs(),
                    "tokens_in": usage.input_tokens + usage.cache_read_tokens + usage.cache_write_tokens,
                    "tokens_out": usage.output_tokens, "cost_usd": usage.cost_usd,
                })
            );
        }
        summary("judge", rep, &model, cases.len(), passed, cost, out_tokens);
    }
    assert!(
        errors.is_empty(),
        "judgments failed:\n{}",
        errors.join("\n")
    );
}

// ── The settings and the cases, checked on every pull request ────────────

#[test]
fn an_eval_runs_at_productions_effort_unless_it_names_one() {
    assert_eq!(effort_from(None), Ok(None));
    assert_eq!(effort_from(Some("")), Ok(None));
    assert_eq!(effort_from(Some("production")), Ok(None));
    assert_eq!(effort_from(Some(" medium ")), Ok(Some("medium")));
    assert!(effort_from(Some("hihg")).is_err(), "a typo is never high");
}

#[test]
fn a_small_run_takes_the_first_cases() {
    assert_eq!(first_from(vec![1, 2, 3], Some("1")), vec![1]);
    assert_eq!(first_from(vec![1, 2, 3], Some("9")), vec![1, 2, 3]);
    for all in [None, Some(""), Some("0"), Some("all")] {
        assert_eq!(first_from(vec![1, 2, 3], all), vec![1, 2, 3]);
    }
}

fn plan_text(tasks: &str) -> String {
    format!(
        "```proposal.md\nReuse csvrows.\n```\n\n```design.md\nIn the report.\n```\n\n\
         ```tasks.md\n{tasks}\n```\n\n```spec.md\nGIVEN x WHEN y THEN z\n```\n\n\
         ```fix_location.json\n{{\"fix_location\": \"code\", \"cause\": \"c\", \
         \"evidence\": {{\"code\": [\"inventory/report.py:12\"]}}}}\n```\n"
    )
}

#[test]
fn a_plan_is_graded_on_what_it_comes_to_and_the_files_it_names() {
    let cases = plan_cases();
    let of = |n: &str| cases.iter().find(|c| c.name == n).unwrap();
    let csv = of("extends_the_helper");
    let good = "- [ ] inventory/report.py: use `to_csv` from inventory/csvrows.py\n\
                - [ ] tests/test_report.py: a name with a comma";
    assert_eq!(plan_problems(csv, &plan_text(good)), Vec::<String>::new());
    let short = plan_problems(
        csv,
        &plan_text("- [ ] inventory/report.py: quote the names"),
    );
    assert_eq!(short, vec!["no task for tests/test_report.py"]);
    let wide = format!("{good}\n- [ ] `inventory/store.py`: tidy up");
    assert_eq!(plan_problems(csv, &plan_text(&wide)).len(), 1);
    // Naming a file it reads is not a task on it.
    let reads = good.replace(
        "a name with a comma",
        "a name, as inventory/store.py keeps it",
    );
    assert!(plan_problems(csv, &plan_text(&reads)).is_empty());
    // Asking where the ticket settles it, and planning where only a person
    // knows, are both wrong.
    let asks = plan_text("CLARIFICATION_NEEDED:\n- question: Which?\n  why: x");
    assert_eq!(plan_problems(csv, &asks).len(), 1);
    assert_eq!(
        plan_problems(of("value_nobody_gave"), &asks),
        Vec::<String>::new()
    );
    assert_eq!(
        plan_problems(of("value_nobody_gave"), &plan_text(good)).len(),
        1
    );
    let done = plan_text("NO_CHANGES_NEEDED: list_items sorts by SKU");
    assert!(plan_problems(of("already_sorted"), &done).is_empty());
    assert_eq!(plan_problems(csv, "I could not finish.").len(), 1);
}

#[test]
fn the_planners_cases_are_sound() {
    let cases = plan_cases();
    assert!(cases.len() >= 6);
    for outcome in ["code", "ask", "no_changes"] {
        assert!(cases.iter().any(|c| c.outcome == outcome), "{outcome}");
    }
    for c in &cases {
        let repo = c.repo();
        for f in c.files.iter().chain(&c.avoid) {
            assert!(repo.contains_key(f), "{}: no {f}", c.name);
        }
        assert_eq!(c.intent().as_str(), c.intent, "{}", c.name);
        // The prompts are the ones production builds.
        let (system, prompt) = c.prompts();
        assert!(system.contains("planning engineer for the acme/inventory repository"));
        assert!(prompt.contains(&c.body) && prompt.contains("fix_location.json"));
    }
}

#[test]
fn the_judges_cases_are_sound() {
    let cases = judge_cases();
    assert!(cases.len() >= 8);
    for v in ["proceed", "ask", "hold"] {
        assert!(cases.iter().any(|c| c.want.iter().any(|w| w == v)), "{v}");
    }
    struct Silent(Mutex<u32>);
    impl judge::JudgeModel for Silent {
        async fn answer(&self, _: &str, _: &str, _: &Value) -> Result<Value, String> {
            *self.0.lock().unwrap() += 1;
            Err("no model here".into())
        }
    }
    let rt = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    for c in &cases {
        // A case a rule settles measures no model.
        let m = Silent(Mutex::new(0));
        rt.block_on(judge::judge(&m, c.picture.clone()));
        assert!(*m.0.lock().unwrap() > 0, "{}: settled by a rule", c.name);
    }
}

/// Every schema the worker's passes send is one the API accepts: a word
/// outside JSON Schema, or one of the constraints it doesn't enforce, is
/// answered with a 400 by the newest models.
#[test]
fn every_schema_of_the_passes_is_accepted() {
    use super::*;
    let all = [
        ("skill_suggest", skill_suggest::output_schema()),
        ("person_gate", person_gate::schema()),
        ("no_change", no_change::judge_schema()),
        ("write_guard", write_guard::reason_schema()),
        ("suite", review_fix::suite::schema()),
        ("scope", review_fix::scope::schema()),
        ("constraints", review_fix::constraints::schema()),
        ("runs", review_fix::logs::runs_schema()),
        ("e2e_proof", e2e_proof::served_schema()),
        ("resolved", resolved::schema()),
        ("branch_update", branch_update::schema()),
        ("jira_comment", jira_comment::schema()),
        ("reply", review_agent::reply_conclusion_schema()),
        ("ask", review_agent::ask_schema()),
        ("open_pr_choice", open_pr_choice::schema()),
        ("stop_judge", judge::schema()),
    ];
    for (name, schema) in all {
        assert_eq!(
            common::model_schema::problems(&schema),
            Vec::<String>::new(),
            "{name}"
        );
    }
}
