//! The replay suite: incidents where CoderHelm stopped, asked, blocked or
//! looped when it should have gone on, replayed through the real decision
//! code and graded on the decision, not on wording.
//!
//! Each case is one JSON file in `cases/` (see `README.md` beside this
//! file). Its `case` names the decision path it replays:
//!
//! - `stop_judge`: a picture straight to `common::stop_judge::judge`.
//! - `ticket_route`: triage's intent, the planner's answer, the fix-location
//!   fallback and route, then the stop judge when the route would ask.
//! - `registration`: the new-feature registration rule, from the files.
//! - `run_loop`: a run's continuations through the run guard, the checks'
//!   ledger, the ceiling and the stop judge's licence for each extra cycle.
//! - `review_settled`: a review of a commit whose earlier threads are all
//!   settled, through `named_holding` and `review_verdict::decide`.
//! - `blocker_comment`: a person's comment naming a blocker on an unchanged
//!   commit, through `review_policy` and `review_verdict::decide`.
//! - `deploy_count`: workflow runs through `common::deploy_stats`.
//! - `learning_threads`: review threads at a PR's close through
//!   `rewards::thread_events` (what calibration hears).
//! - `learning_edits`: a merged PR's commits through `common::pr_outcome`
//!   (what counts as people rewriting CoderHelm's work).
//! - `learning_coder_lesson`: an area's setbacks through
//!   `lessons::coder_lesson_text` (what the coder is told).
//! - `decision_overturned`: the outcome log through
//!   `decision_log::overturned_lines` into the stop judge's prompt.
//! - `review_checks`: a pull request's diff, tree and ticket through the
//!   review's checks (`review_rules::e2e_finding`,
//!   `review_rules::diff_check_findings`, the probe gate,
//!   `review_acceptance`) and
//!   `review_discipline::judge`, graded on which findings hold the merge.
//! - `review_gate`: a review's summary and what it holds on through the
//!   consistency gate (`review_standards`), graded on the verdict it posts.
//! - `review_threads`: a finding across several runs through the thread
//!   identity (`review_standards::route`): one issue, one thread.
//! - `reply_context`: the review a reply answers, through
//!   `review_thread_reply::review_section`: its findings are in the prompt.
//! - `review_verify`: a pull request's verification run through
//!   `review_verify::plan` and `review_verify::judge`, graded on the
//!   commands it runs and whether it holds the merge.
//!
//! Where the stop judge is involved the case carries the model's recorded
//! answers for `k` trials (pass^k: every trial must pass, k = 3), so CI is
//! deterministic. `replay_live` (ignored by default) puts the same pictures
//! to the real model `k` times: `REPLAY_LIVE=1 ANTHROPIC_API_KEY=...
//! cargo test -p worker replay::replay_live -- --ignored`.

use std::path::{Path, PathBuf};

use common::stop_judge::{self as judge, JudgeModel, Picture};
use serde::Deserialize;
use serde_json::{json, Value};

use crate::passes::stop_judge::Recorded;

/// One case file.
#[derive(Debug, Clone, Deserialize)]
struct Case {
    name: String,
    #[allow(dead_code)]
    about: String,
    case: String,
    /// Trials; each must pass (pass^k).
    #[serde(default)]
    k: Option<usize>,
    /// The model's recorded answers, one list per trial, in call order.
    #[serde(default)]
    replies: Vec<Vec<Value>>,
    #[serde(default)]
    input: Value,
    expect: Value,
}

impl Case {
    fn trials(&self) -> usize {
        self.k
            .unwrap_or(if self.replies.is_empty() { 1 } else { 3 })
    }
}

fn cases_dir() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("src/passes/replay/cases")
}

fn load() -> Vec<(String, Case)> {
    let mut out = Vec::new();
    let mut paths: Vec<PathBuf> = std::fs::read_dir(cases_dir())
        .expect("the replay cases folder")
        .flatten()
        .map(|e| e.path())
        .filter(|p| p.extension().is_some_and(|x| x == "json"))
        .collect();
    paths.sort();
    for p in paths {
        let file = p.file_name().unwrap().to_string_lossy().to_string();
        let text = std::fs::read_to_string(&p).unwrap();
        let case: Case =
            serde_json::from_str(&text).unwrap_or_else(|e| panic!("{file} doesn't read: {e}"));
        out.push((file, case));
    }
    out
}

fn block_on<F: std::future::Future>(f: F) -> F::Output {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(f)
}

fn s<'a>(v: &'a Value, k: &str) -> &'a str {
    v[k].as_str().unwrap_or("")
}

fn strings(v: &Value) -> Vec<String> {
    v.as_array()
        .map(|a| {
            a.iter()
                .filter_map(|x| x.as_str().map(str::to_string))
                .collect()
        })
        .unwrap_or_default()
}

/// The model a trial uses: its recorded answers, or (live) the real model.
enum Model {
    Recorded(Vec<Value>),
    #[allow(dead_code)]
    Live(LiveModel),
}

/// Runs the judge on a picture with this trial's model.
fn judged(model: &Model, picture: Picture) -> judge::Judged {
    match model {
        Model::Recorded(answers) => {
            block_on(judge::judge(&Recorded::new(answers.clone()), picture))
        }
        Model::Live(live) => block_on(judge::judge(live, picture)),
    }
}

// ── The cases ──────────────────────────────────────────────────────────────

fn want_verdict(expect: &Value, j: &judge::Judged) -> Result<(), String> {
    if let Some(v) = expect["verdict"].as_str() {
        if j.verdict().as_str() != v {
            return Err(format!(
                "verdict {} ({:?}), want {v}",
                j.verdict().as_str(),
                j.verdict()
            ));
        }
    }
    if expect["never_ask"].as_bool() == Some(true) && j.question().is_some() {
        return Err("asked a person".into());
    }
    Ok(())
}

fn run_stop_judge(c: &Case, model: &Model) -> Result<(), String> {
    let picture: Picture =
        serde_json::from_value(c.input["picture"].clone()).map_err(|e| format!("picture: {e}"))?;
    let j = judged(model, picture);
    want_verdict(&c.expect, &j)
}

fn run_ticket_route(c: &Case, model: &Model) -> Result<(), String> {
    use crate::passes::fix_location::{self, Route};
    use crate::passes::triage::{self, TicketIntent};
    let i = &c.input;
    let ticket_type = i["ticket_type"].as_str();
    let intent = triage::settle_intent(
        TicketIntent::parse(s(i, "model_intent")),
        s(i, "title"),
        s(i, "body"),
        ticket_type,
    );
    let tasks = s(i, "tasks");
    let decision = match fix_location::parse_detailed(s(i, "planner_answer")) {
        Ok(d) => Some(d),
        Err(problem) => fix_location::fallback(intent, tasks, &format!("{problem:?}")),
    };
    let mut route = fix_location::route_for_plan(decision.as_ref(), tasks);
    let mut asked = false;
    if route == Route::Ask {
        let mut p = Picture::new(
            judge::Kind::Ask,
            "fix_location",
            &format!(
                "the plan doesn't settle where the fix belongs: {}",
                decision.as_ref().map(|d| d.cause.as_str()).unwrap_or("")
            ),
        );
        p.ticket_title = s(i, "title").into();
        p.ticket_body = s(i, "body").into();
        p.plan = tasks.into();
        let j = judged(model, p);
        if j.proceeds() {
            route = Route::Code;
        } else {
            asked = true;
        }
    }
    let want_route = s(&c.expect, "route");
    let got = match route {
        Route::Code => "code",
        Route::CodeAndOutside => "code_and_outside",
        Route::OutsideOnly => "outside_only",
        Route::Ask => "ask",
    };
    if got != want_route {
        return Err(format!(
            "route {got}, want {want_route} (intent {})",
            intent.as_str()
        ));
    }
    if c.expect["asked"].as_bool() == Some(false) && asked {
        return Err("asked a person".into());
    }
    if let Some(want) = c.expect["intent"].as_str() {
        if intent.as_str() != want {
            return Err(format!("intent {}, want {want}", intent.as_str()));
        }
    }
    Ok(())
}

fn run_registration(c: &Case, _: &Model) -> Result<(), String> {
    use crate::passes::feature::registration::*;
    let i = &c.input;
    let tree = strings(&i["tree"]);
    let files: Vec<(String, String)> = i["files"]
        .as_object()
        .map(|o| {
            o.iter()
                .map(|(k, v)| (k.clone(), v.as_str().unwrap_or("").to_string()))
                .collect()
        })
        .unwrap_or_default();
    let added = s(i, "added");
    let added_text = s(i, "added_text");
    let items = new_items(&[added.to_string()], &tree);
    let Some(item) = items.first() else {
        // Not even a candidate item: nothing to register.
        return check_blocking(&c.expect, 0);
    };
    let sibs = siblings(item, &tree, None);
    let parent = added.rsplit_once('/').map(|(p, _)| p).unwrap_or("");
    let sib_files: Vec<(String, String)> = sibs
        .iter()
        .filter_map(|sib| {
            files
                .iter()
                .find(|(p, _)| {
                    p.rsplit_once('/').is_some_and(|(dir, name)| {
                        dir == parent && name.split('.').next() == Some(sib.as_str())
                    })
                })
                .cloned()
        })
        .collect();
    let registry_files: Vec<(String, String)> = files
        .iter()
        .filter(|(p, _)| !sib_files.iter().any(|(q, _)| q == p))
        .cloned()
        .collect();
    let keep = registration_places(item, &sibs, &registry_files);
    let places: Vec<(String, String, bool)> = registry_files
        .iter()
        .filter_map(|(p, t)| {
            keep.iter()
                .find(|(k, _)| k == p)
                .map(|(_, r)| (p.clone(), t.clone(), *r))
        })
        .collect();
    let registries: Vec<&str> = places
        .iter()
        .filter(|(_, _, r)| *r)
        .map(|(_, t, _)| t.as_str())
        .collect();
    let kind = kind_of(Some((added, added_text)), &sib_files, &registries, &sibs);
    let lookup = |p: &str| {
        registry_files
            .iter()
            .find(|(q, _)| q == p)
            .map(|(_, t)| t.clone())
    };
    let missing = judge(item, &sibs, &kind, &places, &lookup);
    check_blocking(&c.expect, blocking(&missing).len())
}

fn check_blocking(expect: &Value, n: usize) -> Result<(), String> {
    let want = expect["blocking"].as_u64().unwrap_or(0) as usize;
    if n != want {
        return Err(format!("{n} blocking registration item(s), want {want}"));
    }
    Ok(())
}

fn run_loop(c: &Case, model: &Model) -> Result<(), String> {
    use crate::passes::run_ceiling::Totals;
    use crate::passes::run_guard::{GuardState, Ledger, Progress, MAX_PROOF_FIX_ROUNDS};
    use crate::passes::stop_judge::CycleLicence;
    let i = &c.input;
    let gaps: Vec<usize> = i["gaps"]
        .as_array()
        .map(|a| {
            a.iter()
                .filter_map(|x| x.as_u64())
                .map(|n| n as usize)
                .collect()
        })
        .unwrap_or_default();
    let continuations = i["continuations"].as_u64().unwrap_or(11) as usize;
    let usd = i["usd_per_step"].as_f64().unwrap_or(4.0);
    let mut answers = match model {
        Model::Recorded(a) => a.clone().into_iter(),
        Model::Live(_) => Vec::new().into_iter(),
    };
    let mut guard = GuardState::default();
    let mut totals = Totals::default();
    let mut ledger = Ledger::default();
    guard.apply(&Progress::WorkDone);
    let mut pr_open_at: Option<usize> = None;
    let mut stopped_at: Option<usize> = None;
    let mut fix_rounds = 0u32;
    for step in 0..continuations {
        ledger.on_step_start();
        // Finished work opens its draft first; the checks run on it.
        if pr_open_at.is_none() {
            pr_open_at = Some(step);
            guard.apply(&Progress::PrOpen);
        }
        let open = gaps.get(step % gaps.len().max(1)).copied().unwrap_or(0);
        let head = format!("h{step}");
        if !ledger.proof.unchanged(&head) {
            ledger.proof.checked(&head, open);
            guard.apply(&Progress::Findings("proof", open));
        }
        if open > 0 && ledger.proof.may_fix(MAX_PROOF_FIX_ROUNDS) {
            let licence = match CycleLicence::first(ledger.proof.rounds) {
                Some(l) => Some(l),
                None => {
                    let mut p = Picture::new(
                        judge::Kind::ExtraCycle,
                        "proof_check",
                        &format!(
                            "the proof check still reports {open} gap(s) after {} cycle(s)",
                            ledger.proof.rounds
                        ),
                    );
                    p.evidence = (0..open)
                        .map(|n| judge::Evidence {
                            source: "proof check".into(),
                            finding: format!("gap {}", n + 1),
                            checked: true,
                            ..Default::default()
                        })
                        .collect();
                    p.budget.cycles = ledger.proof.rounds;
                    p.budget.cycle_cap = MAX_PROOF_FIX_ROUNDS;
                    let j = match model {
                        Model::Recorded(_) => {
                            let a: Vec<Value> = answers.next().into_iter().collect();
                            block_on(judge::judge(&Recorded::new(a), p))
                        }
                        Model::Live(live) => block_on(judge::judge(live, p)),
                    };
                    CycleLicence::judged(&j)
                }
            };
            if let Some(l) = licence {
                ledger.proof.start_fix(l);
                ledger.proof.end_fix();
                fix_rounds += 1;
            }
        }
        // The continuation names its target: the proof check's open items.
        guard.on_continuation_to(
            usd,
            &crate::passes::run_guard::Target {
                owed: false,
                unrun: 0,
                open: (0..open).map(|n| format!("gap {n}")).collect(),
            },
        );
        totals.continuations += 1;
        totals.spend_usd += usd;
        if guard.trip().is_some() || totals.over().is_some() {
            stopped_at = Some(step);
            break;
        }
    }
    let e = &c.expect;
    if e["draft_pr"].as_bool() == Some(true) && pr_open_at.is_none() {
        return Err("no draft pull request".into());
    }
    if let Some(max) = e["max_continuations"].as_u64() {
        let used = stopped_at.map(|s| s + 1).unwrap_or(continuations) as u64;
        if used > max {
            return Err(format!("{used} continuations, want at most {max}"));
        }
    }
    if let Some(max) = e["max_spend_usd"].as_f64() {
        if totals.spend_usd > max {
            return Err(format!(
                "spent ${:.2}, want at most ${max:.2}",
                totals.spend_usd
            ));
        }
    }
    if let Some(max) = e["max_fix_rounds"].as_u64() {
        if u64::from(fix_rounds) > max {
            return Err(format!("{fix_rounds} fix rounds, want at most {max}"));
        }
    }
    if e["stops"].as_bool() == Some(true) && stopped_at.is_none() {
        return Err("the run never stopped".into());
    }
    Ok(())
}

fn run_review_settled(c: &Case, _: &Model) -> Result<(), String> {
    use crate::passes::review_agent::thread_holds_merge;
    use crate::passes::review_policy::named_holding;
    use crate::passes::review_verdict::{self as rv, Context, Decision, Input, StandingReview};
    let i = &c.input;
    let head = s(i, "head");
    let open: Vec<(String, u64, String)> = i["threads"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|t| t["settled"].as_bool() != Some(true))
        .filter(|t| thread_holds_merge(s(t, "body")))
        .map(|t| {
            (
                s(t, "path").to_string(),
                t["line"].as_u64().unwrap_or(0),
                s(t, "body").to_string(),
            )
        })
        .collect();
    let verdict = rv::Verdict::from_holding(named_holding(&[], &open, &[], false, &[], &[]));
    let ctx = Context {
        standing: Some(StandingReview {
            verdict: s(i, "standing").to_string(),
            failed: false,
            head_sha: head.to_string(),
        }),
        self_authored: false,
    };
    let d = rv::decide(
        Input::Review {
            verdict: verdict.event(),
            has_news: false,
            explicit: false,
            already_answered: false,
        },
        &ctx,
    );
    let want = s(&c.expect, "event");
    match d {
        Decision::Post { event, .. } if event == want => {}
        other => return Err(format!("{other:?}, want a posted {want}")),
    }
    if !rv::may_post(want, &verdict, None) {
        return Err(format!("the chokepoint refuses {want}"));
    }
    Ok(())
}

fn run_blocker_comment(c: &Case, _: &Model) -> Result<(), String> {
    use crate::passes::review_agent::VerdictChange;
    use crate::passes::review_policy::verdict_stands_note;
    use crate::passes::review_verdict::{self as rv, Context, Decision, Input, StandingReview};
    let i = &c.input;
    let head = s(i, "head");
    let standing = s(i, "standing");
    let comment = s(i, "comment");
    let ctx = Context {
        standing: Some(StandingReview {
            verdict: standing.to_string(),
            failed: false,
            head_sha: head.to_string(),
        }),
        self_authored: false,
    };
    let change = match s(i, "reply_reads") {
        "block" => VerdictChange::Block,
        "clear" => VerdictChange::Clear,
        _ => VerdictChange::None,
    };
    let d = rv::decide(
        Input::Reply {
            change,
            more_than_words: false,
        },
        &ctx,
    );
    let e = &c.expect;
    if e["second_review"].as_bool() == Some(false) && matches!(d, Decision::Review) {
        return Err("a second paid review".into());
    }
    if e["answered"].as_bool() == Some(true) && s(i, "trigger") != "reply" {
        return Err("no answer".into());
    }
    // The answer is whole: fixed words from facts, never a person's words
    // spliced into a template.
    let answer = verdict_stands_note(head, standing);
    if e["no_spliced_text"].as_bool() == Some(true) {
        let snippet: String = comment.chars().take(24).collect();
        if !snippet.trim().is_empty() && answer.contains(snippet.trim()) {
            return Err(format!("the answer splices the comment: {answer}"));
        }
        if answer.trim().is_empty() {
            return Err("an empty answer".into());
        }
    }
    Ok(())
}

fn run_deploy_count(c: &Case, _: &Model) -> Result<(), String> {
    use common::deploy_stats::*;
    let i = &c.input;
    let bot = s(i, "bot_login");
    let default_branch = s(i, "default_branch");
    let setting = parse_deploy_workflows(s(i, "deploy_workflows"));
    let mut by_cause: std::collections::BTreeMap<String, u64> = Default::default();
    for run in i["runs"].as_array().into_iter().flatten() {
        if !started_by_coderhelm(run, bot) {
            continue;
        }
        let is_tag = run["is_tag"].as_bool().unwrap_or(false);
        let targets = run_targets(run, None, None, &setting);
        if targets.is_empty() {
            continue;
        }
        *by_cause
            .entry(cause_of(run, default_branch, is_tag).as_str().to_string())
            .or_default() += targets.len() as u64;
    }
    let want: std::collections::BTreeMap<String, u64> =
        serde_json::from_value(c.expect["by_cause"].clone()).map_err(|e| e.to_string())?;
    if by_cause != want {
        return Err(format!("deploys by cause {by_cause:?}, want {want:?}"));
    }
    Ok(())
}

/// What became of CoderHelm's review threads when a PR closed, through
/// `rewards::thread_events`: `expect.kinds` maps thread ids to the event
/// kind each must record; `expect.none` lists threads that record nothing.
fn run_learning_threads(c: &Case, _: &Model) -> Result<(), String> {
    use crate::clients::github::{BotReviewThread, ThreadReply};
    let i = &c.input;
    let threads: Vec<BotReviewThread> = i["threads"]
        .as_array()
        .into_iter()
        .flatten()
        .map(|t| BotReviewThread {
            root_id: 0,
            id: s(t, "id").to_string(),
            path: s(t, "path").to_string(),
            line: 1,
            outdated: t["outdated"].as_bool().unwrap_or(false),
            body: s(t, "body").to_string(),
            replies: if t["person_replied"].as_bool().unwrap_or(false) {
                vec![ThreadReply {
                    author: "a-person".into(),
                    by_bot: false,
                    body: "a reply".into(),
                }]
            } else {
                vec![]
            },
            resolved: t["resolved"].as_bool().unwrap_or(false),
            resolved_by_person: t["resolved_by_person"].as_bool().unwrap_or(false),
        })
        .collect();
    let events = crate::passes::rewards::thread_events(
        "TEAM#replay",
        "example/site",
        1,
        &threads,
        i["merged"].as_bool().unwrap_or(false),
        "2026-11-05T00:00:00Z",
        &None,
    );
    let got: std::collections::BTreeMap<String, String> = events
        .iter()
        .map(|e| {
            (
                e.dedup.split('#').nth(1).unwrap_or("").to_string(),
                e.kind.map(|k| k.key()).unwrap_or("").to_string(),
            )
        })
        .collect();
    for (id, want) in c.expect["kinds"].as_object().into_iter().flatten() {
        let want = want.as_str().unwrap_or("");
        match got.get(id) {
            Some(k) if k == want => {}
            other => return Err(format!("thread {id}: got {other:?}, want {want}")),
        }
    }
    for id in strings(&c.expect["none"]) {
        if let Some(k) = got.get(&id) {
            return Err(format!("thread {id} recorded {k}, want nothing"));
        }
    }
    Ok(())
}

/// What people changed on a merged PR, through `common::pr_outcome` and
/// `PeopleEdits::share`: `input.commits` as GitHub lists them, `input.lines`
/// each commit's own size by sha, `input.pr_lines` the PR's diff.
fn run_learning_edits(c: &Case, _: &Model) -> Result<(), String> {
    let i = &c.input;
    let commits: Vec<Value> = i["commits"].as_array().cloned().unwrap_or_default();
    let mine = common::pr_outcome::human_edit_commits(&commits);
    let lines: u64 = mine
        .iter()
        .map(|c| {
            i["lines"][c["sha"].as_str().unwrap_or("")]
                .as_u64()
                .unwrap_or(0)
        })
        .sum();
    let ed = common::rewards::mapping::PeopleEdits {
        commits: mine.len() as u64,
        lines,
        ..Default::default()
    };
    let share = ed.share(i["pr_lines"].as_u64().unwrap_or(0));
    let e = &c.expect;
    if let Some(n) = e["human_commits"].as_u64() {
        if ed.commits != n {
            return Err(format!("{} human commits, want {n}", ed.commits));
        }
    }
    if let Some(max) = e["share_at_most"].as_f64() {
        if share > max {
            return Err(format!("edit share {share:.2}, want at most {max}"));
        }
    }
    let setback = share >= common::rewards::lessons::SETBACK_EDIT_SHARE;
    if let Some(want) = e["setback"].as_bool() {
        if setback != want {
            return Err(format!("setback {setback}, want {want}"));
        }
    }
    Ok(())
}

/// The coder lesson an area's setbacks write, through
/// `lessons::coder_lesson_text`: it must contain `expect.contains` and none
/// of `expect.not_contains`.
fn run_learning_coder_lesson(c: &Case, _: &Model) -> Result<(), String> {
    use common::rewards::event::{RewardEvent, RewardKind, AGENT_CODER};
    let i = &c.input;
    let events: Vec<RewardEvent> = i["events"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|e| {
            let kind = RewardKind::from_key(s(e, "kind"))?;
            let pr = e["pr"].as_u64().unwrap_or(0);
            let mut ev = RewardEvent::new("T", kind, AGENT_CODER, s(e, "at"), &format!("{pr}"))
                .with_repo("example/site", pr)
                .with_value(e["value"].as_f64().unwrap_or(0.0));
            ev.area = s(i, "area").to_string();
            ev.files = strings(&e["files"]);
            ev.notes = strings(&e["notes"]);
            Some(ev)
        })
        .collect();
    let setbacks: Vec<RewardEvent> = events
        .into_iter()
        .filter(common::rewards::lessons::is_coder_setback)
        .collect();
    if !common::rewards::lessons::backed(&setbacks) {
        return Err("the setbacks don't back a lesson".into());
    }
    let text =
        common::rewards::lessons::coder_lesson_text(s(i, "area"), &setbacks).ok_or("no lesson")?;
    for want in strings(&c.expect["contains"]) {
        if !text.contains(&want) {
            return Err(format!("the lesson misses `{want}`: {text}"));
        }
    }
    for bad in strings(&c.expect["not_contains"]) {
        if text.contains(&bad) {
            return Err(format!("the lesson says `{bad}`: {text}"));
        }
    }
    Ok(())
}

/// The stop judge's memory of the outcome log, through
/// `decision_log::overturned_lines` and the judge's prompt.
fn run_decision_overturned(c: &Case, _: &Model) -> Result<(), String> {
    use common::decision_log::{Outcome, Record};
    let i = &c.input;
    let records: Vec<Record> = i["records"]
        .as_array()
        .into_iter()
        .flatten()
        .map(|r| Record {
            kind: s(r, "kind").into(),
            step: s(r, "step").into(),
            verdict: s(r, "verdict").into(),
            category: s(r, "category").into(),
            detail: s(r, "detail").into(),
            created_at: s(r, "created_at").into(),
            outcome: Outcome::parse(s(r, "outcome")),
            ..Default::default()
        })
        .collect();
    let lines = common::decision_log::overturned_lines(&records, s(i, "kind"), s(i, "step"));
    let e = &c.expect;
    if let Some(n) = e["lines"].as_u64() {
        if lines.len() as u64 != n {
            return Err(format!(
                "{} overturned lines, want {n}: {lines:?}",
                lines.len()
            ));
        }
    }
    let mut p = Picture::new(
        if s(i, "kind") == "block" {
            judge::Kind::Block
        } else {
            judge::Kind::Ask
        },
        s(i, "step"),
        "replay",
    );
    p.overturned = lines;
    let prompt = judge::prompt(&p.with_ids());
    for want in strings(&e["prompt_contains"]) {
        if !prompt.contains(&want) {
            return Err(format!("the judge's prompt misses `{want}`"));
        }
    }
    Ok(())
}

/// A pull request through the review's checks and its discipline rules,
/// graded on what holds the merge: `expect.blocking` titles must hold it,
/// `expect.notes` titles must be there and not hold it, `expect.absent`
/// titles must not be there at all.
fn run_review_checks(c: &Case, _: &Model) -> Result<(), String> {
    use crate::passes::{generators, review_acceptance, review_discipline, review_rules};
    let i = &c.input;
    let tree = strings(&i["tree"]);
    let diff: Vec<(String, String, String)> = i["files"]
        .as_array()
        .into_iter()
        .flatten()
        .map(|f| {
            (
                s(f, "path").into(),
                s(f, "status").into(),
                s(f, "patch").into(),
            )
        })
        .collect();
    let changed: Vec<String> = diff.iter().map(|(p, _, _)| p.clone()).collect();
    let ticket = s(i, "ticket");
    let mut findings = Vec::new();
    // The reviewer's read of what the change shows a person (`visible`),
    // as it made it with the thread's replies in front of it.
    let visible: Vec<crate::passes::review_visible::VisibleRead> =
        serde_json::from_value(i["visible"].clone()).unwrap_or_default();
    // The team's "Require tests" setting and written instructions
    // (`require_tests`, `instructions`): without the setting a missing
    // test, an end-to-end spec included, is a note.
    let require_tests = i["require_tests"].as_bool().unwrap_or(false);
    findings.extend(
        review_rules::e2e_judged(&changed, &tree, &diff, &visible)
            .map(|f| review_rules::e2e_under_policy(f, require_tests)),
    );
    findings.extend(review_rules::diff_check_findings(&diff, &[], ticket, false));
    // End-to-end code against another company's page: each changed spec's
    // text at the head (`head`, else its added lines), the probes the case
    // records (`probes`) and the team's own hosts (`own`), through the
    // probe gate (`common::e2e::probe::unprobed`).
    let suite = common::preview::e2e_suite(&tree);
    let specs: Vec<(String, String, String)> = i["files"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|f| s(f, "status") != "removed")
        .filter(|f| {
            suite
                .as_ref()
                .is_some_and(|st| common::preview::is_e2e_spec(s(f, "path"), st))
        })
        .map(|f| {
            let added: String = s(f, "patch")
                .lines()
                .filter(|l| l.starts_with('+') && !l.starts_with("+++"))
                .map(|l| &l[1..])
                .collect::<Vec<_>>()
                .join("\n");
            let head = match s(f, "head") {
                "" => added.clone(),
                h => h.to_string(),
            };
            (s(f, "path").to_string(), head, added)
        })
        .collect();
    let probes: Vec<common::e2e::probe::ProbeRecord> =
        serde_json::from_value(i["probes"].clone()).unwrap_or_default();
    let gaps = common::e2e::probe::unprobed(&specs, &probes, &strings(&i["own"]));
    findings.extend(review_rules::probe_findings(&gaps));
    let gens: Vec<generators::Generator> = i["generators"]
        .as_array()
        .into_iter()
        .flatten()
        .map(|g| generators::Generator {
            kind: generators::GenKind::Documented,
            name: s(g, "name").into(),
            command: s(g, "command").into(),
            inputs: strings(&g["inputs"]),
            outputs: strings(&g["outputs"]),
        })
        .collect();
    findings.extend(review_acceptance::hand_written_outputs(&gens, &diff));
    let reads: Vec<review_acceptance::AcceptanceRead> =
        serde_json::from_value(i["acceptance"].clone()).unwrap_or_default();
    let criteria = crate::passes::stop_judge::acceptance(ticket);
    let out_of_scope = crate::passes::review_directives::narrowed_lines(s(i, "description"));
    findings.extend(review_acceptance::findings_for(
        &reads,
        &criteria,
        &diff,
        &out_of_scope,
    ));
    // The reviewer's own findings of the case (`findings`), each with the
    // `directive` it tagged, through what people told CoderHelm on the pull
    // request (`review_directives`).
    let said: Vec<crate::passes::review_agent::Finding> =
        serde_json::from_value(i["findings"].clone()).unwrap_or_default();
    findings.extend(said);
    if i.get("require_tests").is_some() || i.get("instructions").is_some() {
        let policy = review_rules::Policy::new(require_tests, s(i, "instructions"));
        review_rules::apply(&mut findings, &policy, &changed);
    }
    if let Some(want) = c.expect["narrowed_lines"].as_u64() {
        let got = crate::passes::review_directives::narrowed_lines(s(i, "description")).len();
        if got as u64 != want {
            return Err(format!(
                "{got} narrowed lines in the description, want {want}"
            ));
        }
    }
    let said = format!(
        "{}\n{}",
        s(i, "description"),
        strings(&i["replies"]).join("\n")
    );
    crate::passes::review_directives::enforce(&mut findings, &said);
    // The code a finding quotes, read against each file's patch and its
    // text at the head (`head`) as the case records them (`review_quote`).
    let mut quotes = crate::passes::review_quote::Sources::default();
    for f in i["files"].as_array().into_iter().flatten() {
        quotes.add_patch(s(f, "path"), s(f, "patch"));
        if !s(f, "head").is_empty() {
            quotes.add_head(s(f, "path"), s(f, "head"));
        }
    }
    review_discipline::judge(
        &mut findings,
        &review_discipline::Facts {
            quotes: Some(&quotes),
            ..Default::default()
        },
    );
    // Rule 3: what the change didn't cause is a note.
    crate::passes::review_policy::apply_blocking_policy(&mut findings, &[]);
    let shown = || {
        findings
            .iter()
            .map(|f| format!("{} on `{}` (holds: {})", f.title, f.file, f.holds_merge()))
            .collect::<Vec<_>>()
            .join("; ")
    };
    let e = &c.expect;
    for want in strings(&e["blocking"]) {
        if !findings.iter().any(|f| f.title == want && f.holds_merge()) {
            return Err(format!("`{want}` doesn't hold the merge: {}", shown()));
        }
    }
    for want in strings(&e["notes"]) {
        let of: Vec<_> = findings.iter().filter(|f| f.title == want).collect();
        if of.is_empty() || of.iter().any(|f| f.holds_merge()) {
            return Err(format!("`{want}` isn't a note: {}", shown()));
        }
    }
    for bad in strings(&e["absent"]) {
        if findings.iter().any(|f| f.title == bad) {
            return Err(format!("`{bad}` was raised: {}", shown()));
        }
    }
    // A person's reply to a finding held by a required rule: the thread
    // settles when the review judged it `answered` and the reason holds.
    if let Some(want) = e["thread_settled"].as_bool() {
        let t = &i["thread"];
        let got = review_rules::settles(s(t, "body"), s(t, "status"));
        if got != want {
            return Err(format!("thread settled: {got}, want {want}"));
        }
    }
    if let Some(n) = e["holding"].as_u64() {
        let holding = findings.iter().filter(|f| f.holds_merge()).count() as u64;
        if holding != n {
            return Err(format!(
                "{holding} findings hold the merge, want {n}: {}",
                shown()
            ));
        }
    }
    Ok(())
}

/// The consistency gate (`review_standards::gate`,
/// `review_standards::reconcile_summary`): the review's own words and what
/// it holds on, through to the verdict it posts. `expect.verdict`,
/// `expect.holding` (names left), `expect.dropped` (holds taken out) and
/// `expect.summary_lacks` (sentences removed).
fn run_review_gate(c: &Case, _: &Model) -> Result<(), String> {
    use crate::passes::review_standards::{disagreements, gate, reconcile_summary};
    use crate::passes::review_verdict::{HoldKind, Holding, Verdict};
    let i = &c.input;
    let holding: Vec<Holding> = strings(&i["holding"])
        .into_iter()
        .map(|n| Holding::new(HoldKind::Required, n))
        .collect();
    let gated = gate(s(i, "summary"), holding);
    let verdict = Verdict::from_holding(gated.holding.clone());
    let (said, _) = reconcile_summary(verdict.event(), s(i, "summary"));
    let e = &c.expect;
    if let Some(want) = e["verdict"].as_str() {
        if verdict.event() != want {
            return Err(format!("verdict {}, want {want}", verdict.event()));
        }
    }
    if let Some(n) = e["holding"].as_u64() {
        if gated.holding.len() as u64 != n {
            return Err(format!("{} holds left, want {n}", gated.holding.len()));
        }
    }
    if let Some(n) = e["dropped"].as_u64() {
        if gated.dropped.len() as u64 != n {
            return Err(format!("{} holds taken out, want {n}", gated.dropped.len()));
        }
    }
    for bad in strings(&e["summary_lacks"]) {
        if said.contains(&bad) {
            return Err(format!("the summary still says `{bad}`: {said}"));
        }
    }
    // What is posted agrees with itself.
    let left = disagreements(verdict.event(), verdict.holding(), &said);
    if !left.is_empty() {
        return Err(format!("the review still disagrees with itself: {left:?}"));
    }
    Ok(())
}

/// One issue across runs (`review_standards::route`): each run's findings
/// are routed against the threads the earlier runs left, a new finding opens
/// one, a matching open thread is updated, a matching resolved thread or
/// the description's answer raises nothing. `expect.runs` lists, per run,
/// the `posted`, `updated` and `skipped` counts; `expect.threads` and
/// `expect.open` the threads at the end.
fn run_review_threads(c: &Case, _: &Model) -> Result<(), String> {
    use crate::passes::review_agent::Finding;
    use crate::passes::review_standards::{route, Route, ThreadView};
    let mut threads: Vec<ThreadView> = Vec::new();
    let description = s(&c.input, "description");
    let runs = c.input["runs"].as_array().cloned().unwrap_or_default();
    let want_runs = c.expect["runs"].as_array().cloned().unwrap_or_default();
    for (n, run) in runs.iter().enumerate() {
        let found: Vec<Finding> =
            serde_json::from_value(run["findings"].clone()).map_err(|e| e.to_string())?;
        let (mut posted, mut updated, mut skipped) = (0u64, 0u64, 0u64);
        for f in &found {
            match route(f, &threads, description) {
                Route::Post => {
                    posted += 1;
                    let mark = if f.holds_merge() {
                        ""
                    } else {
                        crate::passes::review_agent::NON_BLOCKING_MARK
                    };
                    threads.push(ThreadView {
                        path: f.file.clone(),
                        body: format!(
                            "\u{1f6d1} **Blocking: {}** ({})\n\nx\n\n{mark}",
                            f.title, f.category
                        ),
                        resolved: false,
                        said: Vec::new(),
                    });
                }
                Route::Update { .. } => updated += 1,
                Route::Skip(_) => skipped += 1,
            }
        }
        // The threads this run's review found fixed are resolved.
        for title in strings(&run["resolve"]) {
            for t in threads
                .iter_mut()
                .filter(|t| !t.resolved && t.body.contains(&title))
            {
                t.resolved = true;
            }
        }
        if let Some(w) = want_runs.get(n) {
            for (k, got) in [
                ("posted", posted),
                ("updated", updated),
                ("skipped", skipped),
            ] {
                if let Some(want) = w[k].as_u64() {
                    if want != got {
                        return Err(format!("run {}: {k} {got}, want {want}", n + 1));
                    }
                }
            }
        }
    }
    if let Some(n) = c.expect["threads"].as_u64() {
        if threads.len() as u64 != n {
            return Err(format!("{} threads, want {n}", threads.len()));
        }
    }
    if let Some(n) = c.expect["open"].as_u64() {
        let open = threads.iter().filter(|t| !t.resolved).count() as u64;
        if open != n {
            return Err(format!("{open} threads open, want {n}"));
        }
    }
    Ok(())
}

/// A pull request's verification run through the review's planner and
/// reader (`review_verify::plan`, `review_verify::judge`): the tree, the
/// manifests' text (`texts`), the workflows, the changed files and what
/// each failing step printed (`failures`, found by a part of its command).
/// Graded on the commands run (`expect.commands_include`,
/// `commands_exclude`) and whether the run holds the merge (`blocks`).
fn run_review_verify(c: &Case, _: &Model) -> Result<(), String> {
    use crate::passes::review_verify::{judge, plan, STEP_MARK};
    let i = &c.input;
    let tree = strings(&i["tree"]);
    let changed = strings(&i["changed"]);
    let map = |v: &Value| -> Vec<(String, String)> {
        v.as_object()
            .map(|o| {
                o.iter()
                    .map(|(k, t)| (k.clone(), t.as_str().unwrap_or("").to_string()))
                    .collect()
            })
            .unwrap_or_default()
    };
    let texts = map(&i["texts"]);
    let workflows = map(&i["workflows"]);
    let read = |p: &str| texts.iter().find(|(k, _)| k == p).map(|(_, t)| t.clone());
    let p = plan(&tree, &changed, &workflows, &read);
    let cmds: Vec<&str> = p.steps.iter().map(|s| s.cmd.as_str()).collect();
    let e = &c.expect;
    for want in strings(&e["commands_include"]) {
        if !cmds.contains(&want.as_str()) {
            return Err(format!("`{want}` isn't run: {cmds:?}"));
        }
    }
    for bad in strings(&e["commands_exclude"]) {
        if cmds.iter().any(|c| c.contains(&bad)) {
            return Err(format!("a command runs `{bad}`: {cmds:?}"));
        }
    }
    let failures: Vec<(usize, i64, String)> = i["failures"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|f| {
            let n = cmds.iter().position(|c| c.contains(s(f, "cmd_contains")))?;
            Some((
                n + 1,
                f["code"].as_i64().unwrap_or(1),
                s(f, "output").to_string(),
            ))
        })
        .collect();
    let mut out = String::new();
    for (n, _, text) in &failures {
        out.push_str(&format!("--- verify step {n} output ---\n{text}\n"));
    }
    for n in 1..=p.steps.len() {
        let code = failures.iter().find(|(k, _, _)| *k == n).map_or(0, |f| f.1);
        out.push_str(&format!("{STEP_MARK} {n} {code}\n"));
    }
    let v = judge(&p, &changed, &out);
    if let Some(want) = e["blocks"].as_bool() {
        if v.blocks() != want {
            return Err(format!("blocks: {}, want {want}: {}", v.blocks(), v.md));
        }
    }
    Ok(())
}

/// The prompt a reply to a finding is written from: the review it answers,
/// its holdings and its findings, quoted, never "I don't have it".
fn run_reply_context(c: &Case, _: &Model) -> Result<(), String> {
    use crate::passes::{review_sweep::ReviewRecord, review_thread_reply};
    let i = &c.input;
    let records: Vec<ReviewRecord> = i["records"]
        .as_array()
        .into_iter()
        .flatten()
        .map(|r| ReviewRecord {
            verdict: s(r, "verdict").into(),
            posted_as: s(r, "verdict").into(),
            head_sha: s(r, "head").into(),
            created_at: s(r, "at").into(),
            body: s(r, "body").into(),
            fingerprint: None,
            holding: strings(&r["holding"]),
            posted_body: String::new(),
            reviewer_build: String::new(),
        })
        .collect();
    let got = review_thread_reply::review_section(&records, s(i, "head"));
    for want in strings(&c.expect["contains"]) {
        if !got.contains(&want) {
            return Err(format!("the reply's prompt misses `{want}`: {got}"));
        }
    }
    for bad in strings(&c.expect["excludes"]) {
        if got.contains(&bad) {
            return Err(format!("the reply's prompt has `{bad}`: {got}"));
        }
    }
    Ok(())
}

fn run_one(c: &Case, model: &Model) -> Result<(), String> {
    match c.case.as_str() {
        "learning_threads" => run_learning_threads(c, model),
        "learning_edits" => run_learning_edits(c, model),
        "learning_coder_lesson" => run_learning_coder_lesson(c, model),
        "decision_overturned" => run_decision_overturned(c, model),
        "stop_judge" => run_stop_judge(c, model),
        "ticket_route" => run_ticket_route(c, model),
        "registration" => run_registration(c, model),
        "run_loop" => run_loop(c, model),
        "review_settled" => run_review_settled(c, model),
        "blocker_comment" => run_blocker_comment(c, model),
        "deploy_count" => run_deploy_count(c, model),
        "review_checks" => run_review_checks(c, model),
        "review_verify" => run_review_verify(c, model),
        "review_gate" => run_review_gate(c, model),
        "review_threads" => run_review_threads(c, model),
        "reply_context" => run_reply_context(c, model),
        other => Err(format!("unknown case kind `{other}`")),
    }
}

/// Every case, every trial (pass^k).
pub(crate) fn replay_all(live: Option<&LiveModel>) -> (usize, Vec<String>) {
    let mut failures = Vec::new();
    let mut trials = 0;
    for (file, c) in load() {
        let k = c.trials();
        for t in 0..k {
            trials += 1;
            let model = match live {
                Some(l) => Model::Live(l.clone()),
                None => Model::Recorded(c.replies.get(t).cloned().unwrap_or_default()),
            };
            if let Err(e) = run_one(&c, &model) {
                failures.push(format!("{file} ({}) trial {}/{k}: {e}", c.name, t + 1));
            }
        }
    }
    (trials, failures)
}

/// The real model, for the live mode.
#[derive(Clone)]
pub(crate) struct LiveModel {
    key: String,
    model: String,
}

impl JudgeModel for LiveModel {
    async fn answer(&self, system: &str, prompt: &str, schema: &Value) -> Result<Value, String> {
        let client = crate::agent::anthropic::AnthropicClient::new(
            self.key.clone(),
            common::usage::UsageMeter::memory("replay").0,
        );
        let mut usage = crate::models::TokenUsage::default();
        crate::agent::anthropic::converse_json(
            &client,
            &self.model,
            system,
            prompt,
            schema,
            true,
            judge::JUDGMENT_EFFORT,
            8_000,
            &mut usage,
        )
        .await
        .map_err(|e| e.to_string())
    }
}

#[test]
fn replay_every_incident_pass_k() {
    let (trials, failures) = replay_all(None);
    assert!(trials >= 6, "found the cases ({trials} trials)");
    assert!(
        failures.is_empty(),
        "replay failures:\n{}",
        failures.join("\n")
    );
}

#[test]
fn every_case_with_a_model_call_has_k_recorded_trials() {
    for (file, c) in load() {
        if !c.replies.is_empty() {
            assert!(c.trials() >= 3, "{file}: pass^k needs k >= 3");
            assert_eq!(
                c.replies.len(),
                c.trials(),
                "{file}: one recorded answer list per trial"
            );
        }
        assert!(!c.name.trim().is_empty(), "{file}: a name");
    }
}

#[test]
fn the_seed_incidents_are_all_here() {
    let kinds: Vec<String> = load().into_iter().map(|(_, c)| c.case).collect();
    for k in [
        "ticket_route",
        "registration",
        "run_loop",
        "review_settled",
        "blocker_comment",
        "deploy_count",
        "learning_threads",
        "learning_edits",
        "learning_coder_lesson",
        "decision_overturned",
    ] {
        assert!(kinds.iter().any(|x| x == k), "no `{k}` case");
    }
}

/// A case that would pass whatever the code did is no case: a wrong
/// expectation fails.
#[test]
fn a_wrong_expectation_fails() {
    for (file, mut c) in load() {
        if c.case != "ticket_route" {
            continue;
        }
        c.expect = json!({"route": "ask"});
        let model = Model::Recorded(c.replies.first().cloned().unwrap_or_default());
        assert!(run_one(&c, &model).is_err(), "{file}");
        return;
    }
    panic!("no ticket_route case");
}

/// The live mode: the real model on every picture, `k` times.
#[test]
#[ignore]
fn replay_live() {
    if std::env::var("REPLAY_LIVE").ok().as_deref() != Some("1") {
        return;
    }
    let key = std::env::var("ANTHROPIC_API_KEY").expect("ANTHROPIC_API_KEY");
    let model = std::env::var("REPLAY_MODEL").unwrap_or_else(|_| "claude-opus-5-5".into());
    let (trials, failures) = replay_all(Some(&LiveModel { key, model }));
    assert!(trials > 0);
    assert!(
        failures.is_empty(),
        "live replay failures:\n{}",
        failures.join("\n")
    );
}

/// An exported decision (`common::decision_log::fixture`) reads as a case,
/// and the suite tells a wrong one apart: its recorded answer held where
/// people's act says it should have gone on.
#[test]
fn an_exported_decision_reads_as_a_case() {
    let mut p = Picture::new(judge::Kind::Block, "review", "a nit");
    p.evidence = vec![judge::Evidence {
        id: "E1".into(),
        source: "review".into(),
        finding: "tests fail".into(),
        location: "src/a.rs:1".into(),
        checked: true,
    }];
    let hold = json!({"verdict":"hold","assumption":"","question":"","person_only":"",
        "tried":[],"options":[],"default":"","deadline_hours":0,"blocker":"tests fail",
        "evidence":["E1"],"category":"correctness","location":"src/a.rs:1"});
    let usage_free = vec![hold.clone()];
    let j = block_on(judge::judge(&Recorded::new(usage_free), p.clone()));
    let mut rec = common::decision_log::Record::new(
        &common::decision_log::Subject::Pr {
            repo: "acme/site".into(),
            number: 3,
        },
        &j,
        &p,
        "h1",
    );
    rec.outcome = Some(common::decision_log::Outcome::DismissedReview);
    let c: Case = serde_json::from_value(common::decision_log::fixture(&rec)).expect("reads");
    assert_eq!(c.case, "stop_judge");
    assert_eq!(c.trials(), 1);
    let model = Model::Recorded(c.replies[0].clone());
    // The recorded answer held: the exported case fails until the judge
    // decides it right and three trials are recorded.
    assert!(run_one(&c, &model).is_err());
}

/// Records the real model's answers for every case with a model call:
/// `REPLAY_RECORD=1 ANTHROPIC_API_KEY=... cargo test -p worker
/// replay::replay_record -- --ignored`. Each case's `replies` becomes `k`
/// fresh trials; review the diff before committing it.
#[test]
#[ignore]
fn replay_record() {
    if std::env::var("REPLAY_RECORD").ok().as_deref() != Some("1") {
        return;
    }
    let key = std::env::var("ANTHROPIC_API_KEY").expect("ANTHROPIC_API_KEY");
    let model = std::env::var("REPLAY_MODEL").unwrap_or_else(|_| "claude-opus-5-5".into());
    let live = LiveModel { key, model };
    for entry in std::fs::read_dir(cases_dir()).unwrap().flatten() {
        let path = entry.path();
        let text = std::fs::read_to_string(&path).unwrap();
        let mut v: Value = serde_json::from_str(&text).unwrap();
        if v["case"] != "stop_judge" {
            continue;
        }
        let c: Case = serde_json::from_value(v.clone()).unwrap();
        let picture: Picture = serde_json::from_value(c.input["picture"].clone()).unwrap();
        let k = c.trials().max(3);
        let mut trials = Vec::new();
        for _ in 0..k {
            let j = block_on(judge::judge(&live, picture.clone()));
            trials.push(Value::Array(j.replies().to_vec()));
        }
        v["replies"] = Value::Array(trials);
        v["k"] = json!(k);
        std::fs::write(&path, serde_json::to_string_pretty(&v).unwrap() + "\n").unwrap();
    }
}
