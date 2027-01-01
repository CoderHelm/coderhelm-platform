//! zz. A finished fix was held on a result that CoderHelm's own mistake had
//! made red. The next version read checks another way, and a held result was
//! no longer to be trusted: the fix had only to be checked again.
//!
//! Guarantee, replayed from the queue message on (an invented storefront;
//! nothing from a real run): a fix held on a result read an earlier way gets
//! its checks before anything else. Green, it is pushed with no coding model
//! asked; red, it stays held, and the coding model is shown what is red now.
//! A coding model that then changes nothing and runs no check leaves it held:
//! the red is never pushed as "no sandbox could run the checks". But one red
//! may be luck: before it stands for code nobody changed, the checks run once
//! more, with no model asked, and again after a person's Retry. Green, the fix
//! is pushed. A fix whose branch is gone has nothing to check: the coding
//! model makes it again. What GitHub didn't say is never "it changes
//! nothing". A check CI alone can run is named to the coding model as left to
//! CI.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;

use common::billing::store::{from_av, to_av};
use common::messages::{ResumeMessage, WorkerMessage};
use common::run_round::{self, Incomplete, Kind, Round};
use common::whose_failure::StepRun;
use serde_json::{json, Value};

use super::zz_b_retry_puts_the_fix_back::{commit, writes_code, Shop, Step, BRANCH, REPO};
use crate::passes::checks::{CheckKind, SUMMARY};
use crate::passes::held_fix::{to_record, HeldFix, Waiting};
use crate::passes::proof::{SandboxRecord, StepSeen};
use crate::passes::round::{fault_of, keeps_work};
use crate::replay_git::{Git, Pull};
use crate::replay_local::{asks_for_tools, deep, streamed};

pub(super) const CART: &str = "src/cart/summary.ts";
const OLD: &str = "export const summary = (c: Cart) => c.lines.map((l) => l.id);\n";
pub(super) const FIX: &str = "export const summary = (c: Cart) => c.lines.map((l) => l.name);\n";
pub(super) const RED: &str = "src/cart/summary.test.ts > names every line";

/// CI's own lint takes a value only CI has.
const LINT: &str = "name: lint\non: pull_request\njobs:\n  lint:\n    runs-on: ubuntu-latest\n    steps:\n      - uses: actions/checkout@v4\n      - run: npx eslint . --config \"${{ secrets.LINT_CONFIG }}\"\n";

/// What a check run prints: its tests fail when `red` says so.
fn printed(cmd: &str, red: bool) -> (i32, String) {
    let cmd = cmd.replace("'\\''", "'");
    let head = regex::Regex::new(r#"echo "--- (.+?) failed \(exit \$ch_s(\d+)\)"#).unwrap();
    let (mut said, mut ends) = (String::new(), String::new());
    let mut code = 0;
    for m in head.captures_iter(&cmd) {
        let failed = red && m[1].contains("tests");
        if failed {
            code = 1;
            said.push_str(&format!(
                "--- {} failed (exit 1), last output ---\n FAIL  {RED}\nAssertionError: expected 'a' to be 'b'\n\n",
                &m[1]
            ));
        }
        ends.push_str(&format!("CODERHELM_STEP {} {}\n", &m[2], i32::from(failed)));
    }
    (code, format!("{said}{SUMMARY}\n{ends}"))
}

fn branch(git: &mut Git, name: &str, at: &str) {
    let at = json!({"ref": format!("refs/heads/{name}"), "sha": at});
    git.answer(
        "POST",
        &format!("{REPO}/git/refs"),
        at.to_string().as_bytes(),
    );
}

/// The run waits on red checks, and its fix is on the round's branch, held
/// twice on the same failure by an earlier version when `held`.
async fn shop(held: bool, red: bool) -> Shop {
    shop_with(held, Arc::new(AtomicBool::new(red))).await
}

/// The same, its tests red while `red` says so.
pub(super) async fn shop_with(held: bool, red: Arc<AtomicBool>) -> Shop {
    let aws = crate::fake_aws::start().await;
    aws.store
        .run_builds(move |cmd| printed(cmd, red.load(Ordering::SeqCst)));
    let mut git = Git::new();
    let base = git.base.clone();
    let main = commit(
        &mut git,
        &base,
        "Lint",
        &[(".github/workflows/lint.yml", LINT)],
    );
    let to = json!({ "sha": main }).to_string();
    git.answer(
        "PATCH",
        &format!("{REPO}/git/refs/heads/main"),
        to.as_bytes(),
    );
    let built = commit(
        &mut git,
        &main,
        "SHOP-31: Summarise the cart",
        &[(CART, OLD)],
    );
    branch(&mut git, BRANCH, &built);
    if held {
        let fix = commit(&mut git, &built, "wip", &[(CART, FIX)]);
        branch(&mut git, &common::run_round::wip_branch(BRANCH), &fix);
    }
    git.pull = Some(Pull {
        title: "SHOP-31: Summarise the cart".into(),
        body: "The cart's lines by name.".into(),
        branch: BRANCH.into(),
        draft: true,
        merged: false,
    });
    let shop = Shop::on(aws, git, HashMap::from([(built, "failure")]), "awaiting_ci").await;
    if held {
        let was = json!({"repo": "fernway/shop", "why": "`npm test` failed on it",
            "failures": [RED], "same": 2});
        shop.waits(json!({(crate::passes::held_fix::FIELD): was.to_string()}));
    }
    shop
}

/// The run looks at its checks, and goes on from what it finds.
pub(super) async fn looks(r: &mut Shop) {
    r.time_passes();
    r.resume(r.look()).await;
    r.go_on(4).await;
}

/// Every request a coding model got before the branch first moved, and
/// whether it moved.
pub(super) fn before_the_push(r: &Shop) -> (Vec<String>, bool) {
    let steps = r.steps.lock().unwrap();
    let pushed = steps.iter().any(|s| matches!(s, Step::Push { .. }));
    let asked = steps
        .iter()
        .take_while(|s| !matches!(s, Step::Push { .. }))
        .filter_map(|s| match s {
            Step::Model(r) => Some(r.clone()),
            _ => None,
        })
        .filter(|r| serde_json::from_str::<Value>(r).is_ok_and(|r| writes_code(&r)))
        .collect();
    (asked, pushed)
}

/// The coding model writes the fix and sees its tests fail once (`red`). Asked
/// again, it finds nothing to change; the tests pass from then on when
/// `luck`.
fn writes_it_once(r: &Shop, red: &Arc<AtomicBool>, luck: bool) {
    let (red, asked) = (red.clone(), AtomicUsize::new(0));
    *r.coder.lock().unwrap() = Some(Box::new(move |req| {
        if req["messages"].to_string().contains("tool_result") {
            return streamed("The cart lists its lines by name.");
        }
        if asked.fetch_add(1, Ordering::SeqCst) > 0 {
            if luck {
                red.store(false, Ordering::SeqCst);
            }
            return streamed("I found nothing to change.");
        }
        red.store(true, Ordering::SeqCst);
        asks_for_tools(&[
            (
                "write_file",
                json!({"path": CART, "content": FIX, "message": "List the names",
                       "reason": "The test asks for the names."}),
            ),
            ("run_checks", json!({})),
        ])
    }));
}

/// The coding model writes the fix and runs its checks.
fn writes_it(r: &Shop) {
    *r.coder.lock().unwrap() = Some(Box::new(|req| {
        if req["messages"].to_string().contains("tool_result") {
            return streamed("The cart lists its lines by name.");
        }
        asks_for_tools(&[
            (
                "write_file",
                json!({"path": CART, "content": FIX, "message": "List the names",
                       "reason": "The test asks for the names."}),
            ),
            ("run_checks", json!({})),
        ])
    }));
}

/// The run's record, and the round Retry goes on with.
pub(super) fn ended_held(r: &Shop) -> (Value, Round) {
    let row = r.aws.store.rows("runs").remove(0);
    let inc = Incomplete::from_attr(&to_av(&row[run_round::INCOMPLETE_FIELD]));
    let inc = inc.unwrap_or_else(|| panic!("no held round on the run\n{}", r.story()));
    let status = row["status"].as_str().unwrap().to_string();
    assert!(run_round::may_resume_kept(&status, 1, &inc), "{status}");
    let round = inc.resume_round(chrono::Utc::now()).unwrap();
    assert_eq!(round.kind, Kind::CiFix);
    (row, round)
}

/// A person presses Retry on the run that ended with its fix held: what the
/// ending left on the record, the update the gateway makes on it, and the
/// message it sends (`resume_round` there).
async fn retry(r: &mut Shop) {
    press_retry(r).await;
    r.go_on(4).await;
}

/// The same, to the end of the first step.
async fn press_retry(r: &mut Shop) {
    let (mut row, round) = ended_held(r);
    for (k, v) in [
        ("ci_end", json!("fix_held")),
        ("last_error_sig", json!("names every line")),
        ("round_redrives", json!(3)),
        ("stall_count", json!(3)),
        ("auto_fix_pushes", json!(3)),
        ("last_fix_noop", json!(true)),
    ] {
        row[k] = v;
    }
    r.keep_row(&row);
    let text = |k: &str| row[k].as_str().unwrap().to_string();
    let (team, run) = (text("team_id"), text("run_id"));
    let now = chrono::Utc::now().to_rfc3339();
    let writes = run_round::retry_ci_fix(&run, &now, Some(&round));
    let mut update = r
        .state
        .dynamo
        .update_item()
        .table_name(&r.state.config.runs_table_name)
        .key("team_id", to_av(&json!(team)))
        .key("run_id", to_av(&json!(run)))
        .update_expression(writes.expression());
    for (k, field) in writes.names() {
        update = update.expression_attribute_names(k, field);
    }
    for (k, v) in writes.values() {
        update = update.expression_attribute_values(k, v);
    }
    update.send().await.unwrap();
    let row = r.aws.store.rows("runs").remove(0);
    assert_eq!(row["stall_count"], json!(0), "{row}");
    assert!(row["ci_end"].is_null(), "{row}");
    r.steps.lock().unwrap().clear();
    let installation = r.look().installation_id;
    let WorkerMessage::Resume(sent) = ResumeMessage::of_retry(&team, &run, installation) else {
        panic!("Retry sends no resume");
    };
    r.resume(sent).await;
}

/// The run's held fix, as its record has it.
fn held_of(r: &Shop) -> Value {
    let row = r.aws.store.rows("runs").remove(0);
    let held = row[crate::passes::held_fix::FIELD].as_str().unwrap_or("{}");
    serde_json::from_str(held).unwrap()
}

/// The held fix keeps its last result, to be compared, or with its checks
/// still `owed`.
fn still_waits(r: &Shop, owed: bool) {
    let (mut row, mut held) = (ended_held(r).0, held_of(r));
    assert!(!held["red_on"].is_null(), "{held}");
    held["waiting"] = held["red_on"].clone();
    held["checks_owed"] = json!(owed);
    row[crate::passes::held_fix::FIELD] = json!(held.to_string());
    r.keep_row(&row);
}

/// GitHub refuses each read of a path that ends so.
fn refused(path: String) -> Option<&'static str> {
    Some(Box::leak(path.into_boxed_str()))
}

fn is_pushed_unasked(r: &Shop) {
    let (asked, pushed) = before_the_push(r);
    assert!(pushed, "the fix never landed\n{}", r.story());
    assert!(asked.is_empty(), "a coding model was asked\n{}", r.story());
    let on = r.git.lock().unwrap().read(BRANCH, CART);
    assert_eq!(on.as_deref(), Some(FIX));
}

/// The fix isn't on the pull request's branch, and no push ever put it or
/// anything else there. (That branch may still move: a run that ends makes its
/// commits one, with the same files.)
pub(super) fn not_on_the_pull_request(r: &Shop) {
    let steps = r.steps.lock().unwrap().clone();
    for s in &steps {
        let Step::Push { head, message, .. } = s else {
            continue;
        };
        let pushed = r.git.lock().unwrap().read(head, CART);
        assert_eq!(pushed.as_deref(), Some(OLD), "{message:?} was pushed");
    }
    let on = r.git.lock().unwrap().read(BRANCH, CART);
    assert_eq!(
        on.as_deref(),
        Some(OLD),
        "a red fix was pushed\n{}",
        r.story()
    );
}

#[test]
fn a_green_fix_is_pushed_with_no_model_asked() {
    deep(|| async {
        let mut r = shop(true, false).await;
        looks(&mut r).await;
        let (asked, pushed) = before_the_push(&r);
        assert!(pushed, "the fix never landed\n{}", r.story());
        assert!(asked.is_empty(), "a coding model was asked\n{}", r.story());
        assert!(!r.aws.store.builds().is_empty(), "its checks never ran");
        let on = r.git.lock().unwrap().read(BRANCH, CART);
        assert_eq!(on.as_deref(), Some(FIX));
        // Nothing is held any more.
        let row = r.aws.store.rows("runs").remove(0);
        let held = row[crate::passes::held_fix::FIELD].as_str().unwrap_or("");
        let held: Value = serde_json::from_str(held).unwrap();
        assert_eq!(held["why"], "", "{held}");
    });
}

#[test]
fn a_red_fix_stays_held_and_the_coder_sees_the_red() {
    deep(|| async {
        let mut r = shop(true, true).await;
        *r.coder.lock().unwrap() = Some(Box::new(|_| streamed("I found nothing to change.")));
        looks(&mut r).await;
        let (asked, _) = before_the_push(&r);
        not_on_the_pull_request(&r);
        assert!(!r.aws.store.builds().is_empty(), "its checks never ran");
        assert!(!asked.is_empty(), "nobody worked on it\n{}", r.story());
        assert!(asked[0].contains(RED), "{}", asked[0]);
        let row = r.aws.store.rows("runs").remove(0);
        let held = row[crate::passes::held_fix::FIELD].as_str().unwrap_or("");
        let held: Value = serde_json::from_str(held).unwrap();
        assert!(
            held["why"].as_str().is_some_and(|w| !w.is_empty()),
            "{held}"
        );
        // Its work is still there for the next round.
        let wip = common::run_round::wip_branch(BRANCH);
        let on = r.git.lock().unwrap().read(&wip, CART);
        assert_eq!(on.as_deref(), Some(FIX));
    });
}

/// The same in a step of its own: a round goes on from a fix its last step
/// saw red, and the coding model neither changes it nor checks it.
#[test]
fn a_red_fix_nobody_changed_is_not_pushed_by_the_next_step() {
    for checked_twice in [false, true] {
        deep(move || async move {
            let mut r = shop(true, true).await;
            *r.coder.lock().unwrap() = Some(Box::new(|_| streamed("I found nothing to change.")));
            let wip = common::run_round::wip_branch(BRANCH);
            let (fix, base) = {
                let mut git = r.git.lock().unwrap();
                let at = format!("{REPO}/git/refs/heads/{wip}");
                let fix = git.answer("GET", &at, b"").1["object"]["sha"].clone();
                (fix.as_str().unwrap().to_string(), git.head())
            };
            let tests = StepSeen {
                kinds: vec![CheckKind::Tests],
                run: StepRun {
                    cmd: "npm test".into(),
                    code: 1,
                    failures: vec![RED.into()],
                    ..Default::default()
                },
            };
            let red = SandboxRecord {
                ran: vec![CheckKind::Tests],
                steps: vec![tests],
                ..Default::default()
            };
            let held = HeldFix {
                repo: "fernway/shop".into(),
                why: "`npm test` failed on it".into(),
                failures: vec![RED.into()],
                same: 1,
                again_head: if checked_twice {
                    fix.clone()
                } else {
                    String::new()
                },
                red_on: Some(Waiting {
                    head: fix,
                    sandbox: red,
                    ..Default::default()
                }),
                ..Default::default()
            };
            let now = chrono::Utc::now();
            r.waits(json!({
            (crate::passes::held_fix::FIELD): to_record(&held),
            (common::run_round::FIELD): {
                "kind": "ci_fix", "number": 1, "attempt": 2, "state": "pending",
                "started_at": now.to_rfc3339(),
                "deadline_at": (now + chrono::Duration::hours(1)).to_rfc3339(),
                "base_sha": base, "wip_branch": wip, "scoped": true,
                "feedback": "Fix the failing test."}}));
            looks(&mut r).await;
            let (asked, _) = before_the_push(&r);
            assert!(!asked.is_empty(), "nobody worked on it\n{}", r.story());
            not_on_the_pull_request(&r);
            let on = r.git.lock().unwrap().read(&wip, CART);
            assert_eq!(on.as_deref(), Some(FIX));
            if checked_twice {
                // A step that ran no check is no second failure.
                assert_eq!(held_of(&r)["same"], json!(1), "{}", r.story());
            }
        });
    }
}

/// Its tests failed once, by luck, and the coding model rightly changes
/// nothing: they run once more, and the fix is pushed. The first result is
/// kept for that code, and is not the answer to that.
#[test]
fn a_red_that_was_luck_is_checked_once_more() {
    deep(|| async {
        let red = Arc::new(AtomicBool::new(false));
        let mut r = shop_with(false, red.clone()).await;
        writes_it_once(&r, &red, true);
        looks(&mut r).await;
        let on = r.git.lock().unwrap().read(BRANCH, CART);
        assert_eq!(on.as_deref(), Some(FIX), "it never landed\n{}", r.story());
    });
}

/// Red twice on the same code, it is held. Retry runs its checks before
/// anything else, whatever result is kept: they pass now, and it is pushed.
#[test]
fn retry_checks_a_held_fix_again() {
    deep(|| async {
        let red = Arc::new(AtomicBool::new(false));
        let mut r = shop_with(false, red.clone()).await;
        writes_it_once(&r, &red, false);
        looks(&mut r).await;
        not_on_the_pull_request(&r);
        red.store(false, Ordering::SeqCst);
        retry(&mut r).await;
        is_pushed_unasked(&r);
    });
}

/// Its branch was deleted meanwhile: there is nothing to check. The coding
/// model makes the fix again, and the run never ends as if it were done. So
/// too when the last result was kept to be compared.
#[test]
fn retry_with_the_fix_gone_makes_it_again() {
    for waits in [false, true] {
        deep(move || async move {
            let red = Arc::new(AtomicBool::new(false));
            let mut r = shop_with(false, red.clone()).await;
            writes_it_once(&r, &red, false);
            looks(&mut r).await;
            not_on_the_pull_request(&r);
            if waits {
                still_waits(&r, false);
            }
            let wip = run_round::wip_branch(BRANCH);
            let at = format!("{REPO}/git/refs/heads/{wip}");
            r.git.lock().unwrap().answer("DELETE", &at, b"");
            assert!(r.git.lock().unwrap().read(&wip, CART).is_none());
            red.store(false, Ordering::SeqCst);
            writes_it(&r);
            retry(&mut r).await;
            let (asked, pushed) = before_the_push(&r);
            assert!(!asked.is_empty(), "nobody was asked\n{}", r.story());
            assert!(asked[0].contains("The fix is gone"), "{}", asked[0]);
            assert!(pushed, "the fix never landed\n{}", r.story());
            let on = r.git.lock().unwrap().read(BRANCH, CART);
            assert_eq!(on.as_deref(), Some(FIX));
            let row = r.aws.store.rows("runs").remove(0);
            assert_ne!(row["status"], "completed", "{}", r.story());
        });
    }
}

/// GitHub refuses to compare the round's branch every time: what it changes
/// is read from the two trees, as the landing reads it. A green fix lands, a
/// red one stays held.
#[test]
fn a_compare_github_refuses_holds_no_green_fix() {
    for still_red in [true, false] {
        deep(move || async move {
            let red = Arc::new(AtomicBool::new(false));
            let mut r = shop_with(false, red.clone()).await;
            writes_it_once(&r, &red, false);
            looks(&mut r).await;
            not_on_the_pull_request(&r);
            red.store(still_red, Ordering::SeqCst);
            let (_, round) = ended_held(&r);
            let read = format!("/compare/{}...{}", round.base_sha, round.wip_branch);
            r.git.lock().unwrap().refuses = refused(read);
            retry(&mut r).await;
            if still_red {
                not_on_the_pull_request(&r);
            } else {
                is_pushed_unasked(&r);
            }
        });
    }
}

/// GitHub didn't say at all what the round changes: that is never "nothing".
/// The result is kept and nothing goes out; read again, a green fix lands
/// without its checks run anew, and a red one stays held.
#[test]
fn a_failed_read_lets_no_red_fix_out() {
    for still_red in [true, false] {
        deep(move || async move {
            let red = Arc::new(AtomicBool::new(false));
            let mut r = shop_with(false, red.clone()).await;
            writes_it_once(&r, &red, false);
            looks(&mut r).await;
            not_on_the_pull_request(&r);
            red.store(still_red, Ordering::SeqCst);
            let (_, round) = ended_held(&r);
            {
                let mut git = r.git.lock().unwrap();
                let read = format!("/compare/{}...{}", round.base_sha, round.wip_branch);
                git.refuses = refused(read);
                let tree = format!("/git/trees/{}?recursive=1", round.base_sha);
                git.refuses_once = refused(tree);
            }
            press_retry(&mut r).await;
            not_on_the_pull_request(&r);
            let held = held_of(&r);
            assert!(!held["waiting"].is_null(), "{held}\n{}", r.story());
            assert_eq!(held["red_on"].is_null(), !still_red, "{held}");
            let ran = r.aws.store.builds().len();
            r.go_on(4).await;
            if still_red {
                not_on_the_pull_request(&r);
            } else {
                is_pushed_unasked(&r);
                assert_eq!(r.aws.store.builds().len(), ran, "its checks ran anew");
            }
        });
    }
}

/// The run looks at its checks and works until every attempt of a step met a
/// fault, and the round is to run again in a fresh one.
pub(super) async fn uses_its_attempts(r: &mut Shop) {
    r.time_passes();
    r.resume(r.look()).await;
    for _ in 0..4 {
        if r.aws.store.rows("runs")[0]["round_redrives"] == json!(1) {
            return;
        }
        r.go_on(1).await;
    }
    panic!("no step used its attempts\n{}", r.story());
}

/// GitHub refuses the landing until the attempts of this step are used: only
/// the landing failed, so the branch keeps the fix, and the next look lands it.
#[test]
fn a_fix_whose_landing_failed_is_kept() {
    deep(|| async {
        let mut r = shop(true, false).await;
        let wip = run_round::wip_branch(BRANCH);
        r.git.lock().unwrap().refuses = refused(format!("/git/refs/heads/{BRANCH}"));
        uses_its_attempts(&mut r).await;
        not_on_the_pull_request(&r);
        let on = r.git.lock().unwrap().read(&wip, CART);
        assert_eq!(on.as_deref(), Some(FIX), "{}", r.story());
        r.git.lock().unwrap().refuses = None;
        looks(&mut r).await;
        let on = r.git.lock().unwrap().read(BRANCH, CART);
        assert_eq!(on.as_deref(), Some(FIX), "it never landed\n{}", r.story());
    });
}

/// A round's branch that is there and only can't be opened stays.
#[test]
fn a_branch_that_cant_be_opened_stays() {
    deep(|| async {
        let mut r = shop(true, false).await;
        let wip = run_round::wip_branch(BRANCH);
        r.git.lock().unwrap().refuses = refused(format!("/git/ref/heads/{wip}"));
        uses_its_attempts(&mut r).await;
        let on = r.git.lock().unwrap().read(&wip, CART);
        assert_eq!(on.as_deref(), Some(FIX), "{}", r.story());
        not_on_the_pull_request(&r);
    });
}

/// The checks that had no time left run in a step of their own, and there
/// too the result kept for that code is no answer.
#[test]
fn checks_still_owed_are_run_anew() {
    deep(|| async {
        let red = Arc::new(AtomicBool::new(false));
        let mut r = shop_with(false, red.clone()).await;
        writes_it_once(&r, &red, false);
        looks(&mut r).await;
        not_on_the_pull_request(&r);
        still_waits(&r, true);
        red.store(false, Ordering::SeqCst);
        press_retry(&mut r).await;
        is_pushed_unasked(&r);
    });
}

/// `fix`, its result kept with no head read.
fn on_no_head(fix: &HeldFix) -> HeldFix {
    let mut result = fix.red_on.clone().unwrap();
    result.head = String::new();
    result.sandbox.on = "src-abc".into();
    fix.clone().read_again(result)
}

/// The second run had no time: the step that owes it runs it anew. One that
/// broke goes out with what held the fix before named beside it.
#[test]
fn a_second_run_that_gave_nothing_hides_no_red() {
    let red = SandboxRecord {
        ran: vec![CheckKind::Tests],
        steps: vec![StepSeen {
            kinds: vec![CheckKind::Tests],
            run: StepRun {
                cmd: "npm test".into(),
                code: 1,
                failures: vec![RED.into()],
                ..Default::default()
            },
        }],
        ..Default::default()
    };
    let on = Waiting {
        head: "abc".into(),
        sandbox: red,
        ..Default::default()
    };
    let fix = HeldFix {
        why: "`npm test` failed on it".into(),
        red_on: Some(on.clone()),
        ..Default::default()
    };
    let owes = fix.clone().owe_checks("no time", on.clone());
    assert!(!owes.checks_anew);
    let owes = fix.clone().run_again("abc", "").owe_checks("no time", on);
    assert!(owes.checks_anew && owes.checks_owed && owes.recheck.is_none());

    let mut broke = SandboxRecord {
        failure: Some("the sandbox gave no result".into()),
        ..Default::default()
    };
    assert_eq!(fix.held_before("def", &broke), None);
    assert_eq!(fix.held_before("abc", &SandboxRecord::default()), None);
    broke.held_before = fix.held_before("abc", &broke).unwrap();
    let gate = crate::passes::push_checks::decide(&broke, &[], &[CART.to_string()]);
    let crate::passes::push_checks::Gate::Push(Some(line)) = gate else {
        panic!("not pushed as unverified");
    };
    assert!(line.starts_with("Unverified: "), "{line}");
    assert!(line.contains("`npm test` failed"), "{line}");
    assert!(!line.contains("first run"), "{line}");
    // A result kept while GitHub didn't even say the branch's head is that of
    // the code its checks ran on, and of no other.
    let mut unread = on_no_head(&fix);
    assert!(unread.waiting.is_some() && unread.red_on.is_some());
    assert!(!unread.is_on("def", "src-def"));
    assert!(unread.is_on("abc", "src-abc"));
    assert_eq!(unread.red_on.as_ref().unwrap().head, "abc");
    // A step that ran nothing, kept the same way, is no fix to look for.
    let idle = HeldFix::default().read_again(Waiting::default());
    assert!(idle.waiting.is_some() && !idle.has_fix());
    assert!(unread.has_fix());
    assert!(unread.run_again("abc", "").waiting.is_none());
    use crate::passes::held_fix::{needed, GONE};
    assert!(!needed(GONE, "wip").contains("is kept"));
    // An earlier version kept only the words.
    let old = HeldFix {
        red_on: None,
        recheck: Some(String::new()),
        ..fix
    };
    let said = old.held_before("abc", &broke);
    assert_eq!(said.as_deref(), Some("`npm test` failed on it"));
}

/// A person changed a file of the held fix meanwhile: that is a clash, and
/// what they wrote stays.
#[test]
fn retry_writes_over_nobody() {
    deep(|| async {
        let red = Arc::new(AtomicBool::new(false));
        let mut r = shop_with(false, red.clone()).await;
        writes_it_once(&r, &red, false);
        looks(&mut r).await;
        not_on_the_pull_request(&r);
        {
            let mut git = r.git.lock().unwrap();
            let head = git.head();
            let theirs = commit(&mut git, &head, "Count the lines", &[(CART, THEIRS)]);
            let to = json!({ "sha": theirs }).to_string();
            let at = format!("{REPO}/git/refs/heads/{BRANCH}");
            git.answer("PATCH", &at, to.as_bytes());
        }
        red.store(false, Ordering::SeqCst);
        retry(&mut r).await;
        let on = r.git.lock().unwrap().read(BRANCH, CART);
        assert_eq!(on.as_deref(), Some(THEIRS), "{}", r.story());
    });
}

const THEIRS: &str = "export const summary = (c: Cart) => c.lines.length;\n";

/// Lands what the round left on `wip` on the pull request.
async fn lands(r: &Shop, wip: &str, base: &str) -> crate::passes::round::Landed {
    let secrets = &r.state.secrets;
    let github = crate::clients::github::GitHubClient::new(
        &secrets.github_app_id,
        &secrets.github_private_key,
        7,
        &r.state.http,
    )
    .unwrap();
    let pr = crate::passes::round::Pr {
        state: &r.state,
        run: ("", ""),
        github: &github,
        owner: "fernway",
        repo: "shop",
        branch: BRANCH,
    };
    crate::passes::round::land(&pr, wip, base, "Fix the test").await
}

/// A round's fix is written on the head it was compared with. A push that
/// comes while it is written is looked at like one before it: the same file is
/// a clash, another file stays and the fix lands beside it. So is a push of
/// more files than GitHub lists.
#[test]
fn a_push_while_the_fix_is_written_is_kept() {
    use crate::passes::round::Landed;
    const NOTES: &str = "docs/notes.md";
    for (when, theirs, lands_beside) in [
        ("/git/blobs", CART, false),
        ("/git/trees", CART, false),
        ("/git/blobs", NOTES, true),
        ("/git/trees", NOTES, true),
        ("many files", CART, false),
    ] {
        deep(move || async move {
            let red = Arc::new(AtomicBool::new(false));
            let mut r = shop_with(false, red.clone()).await;
            writes_it_once(&r, &red, false);
            looks(&mut r).await;
            let (_, round) = ended_held(&r);
            let (base, wip) = (round.base_sha.clone(), round.wip_branch.clone());
            {
                let mut git = r.git.lock().unwrap();
                let many: Vec<String> = (0..300).map(|n| format!("a/{n:03}.txt")).collect();
                let mut files = vec![(theirs, THEIRS)];
                if when == "many files" {
                    files.extend(many.iter().map(|p| (p.as_str(), "a\n")));
                }
                let push = commit(&mut git, &base, "Count the lines", &files);
                if when == "many files" {
                    git.refs.insert(format!("heads/{BRANCH}"), push);
                } else {
                    git.pushed_before = Some((when, BRANCH.to_string(), push));
                }
            }
            let landed = lands(&r, &wip, &base).await;
            let git = r.git.lock().unwrap();
            assert!(git.pushed_before.is_none(), "{when}: nothing was pushed");
            let on = |branch: &str, path: &str| git.read(branch, path);
            assert_eq!(on(BRANCH, theirs).as_deref(), Some(THEIRS), "{when}");
            if lands_beside {
                assert_eq!(landed, Landed::Pushed { files: 1 }, "{when}");
                assert_eq!(on(BRANCH, CART).as_deref(), Some(FIX), "{when}");
            } else {
                let Landed::Refused(why) = &landed else {
                    panic!("{when}: {landed:?}");
                };
                assert!(why.contains("changed the same files meanwhile"), "{why}");
                assert_eq!(on(&wip, CART).as_deref(), Some(FIX), "{when}");
            }
        });
    }
}

/// Somebody took the branch back to an older commit: the files that changed
/// with it are theirs, and the round's version isn't written over them.
#[test]
fn a_branch_taken_back_stays_so() {
    deep(|| async {
        let red = Arc::new(AtomicBool::new(false));
        let mut r = shop_with(false, red.clone()).await;
        writes_it_once(&r, &red, false);
        looks(&mut r).await;
        let (_, round) = ended_held(&r);
        let (began, wip) = (round.base_sha.clone(), round.wip_branch.clone());
        let older = {
            let mut git = r.git.lock().unwrap();
            let older = commit(&mut git, &began, "Count the lines", &[(CART, THEIRS)]);
            git.refs.insert(format!("heads/{BRANCH}"), older.clone());
            older
        };
        // The round began on a commit after it.
        let base = {
            let mut git = r.git.lock().unwrap();
            let base = commit(&mut git, &older, "Name the lines", &[(CART, OLD)]);
            let fix = commit(&mut git, &base, "Fix the test", &[(CART, FIX)]);
            git.refs.insert(format!("heads/{wip}"), fix);
            base
        };
        let landed = lands(&r, &wip, &base).await;
        let crate::passes::round::Landed::Refused(why) = &landed else {
            panic!("{landed:?}");
        };
        assert!(why.contains("changed the same files meanwhile"), "{why}");
        let on = r.git.lock().unwrap().read(BRANCH, CART);
        assert_eq!(on.as_deref(), Some(THEIRS));
    });
}

/// What the pull request changed since the round began, and GitHub refuses to
/// compare it: that is never "nobody changed anything". Read from the files it
/// is the clash it is, and while those can't be read either nothing lands.
#[test]
fn an_unread_change_of_a_person_is_never_written_over() {
    const THEIRS: &str = "export const summary = (c: Cart) => c.lines.length;\n";
    deep(|| async {
        let red = Arc::new(AtomicBool::new(false));
        let mut r = shop_with(false, red.clone()).await;
        writes_it_once(&r, &red, false);
        looks(&mut r).await;
        not_on_the_pull_request(&r);
        let (_, round) = ended_held(&r);
        let (base, wip) = (round.base_sha.clone(), round.wip_branch.clone());
        let compared = {
            let mut git = r.git.lock().unwrap();
            let theirs = commit(&mut git, &base, "Count the lines", &[(CART, THEIRS)]);
            let to = json!({ "sha": theirs }).to_string();
            let at = format!("{REPO}/git/refs/heads/{BRANCH}");
            git.answer("PATCH", &at, to.as_bytes());
            refused(format!("/compare/{base}...{theirs}"))
        };
        let on = |r: &Shop, branch: &str| r.git.lock().unwrap().read(branch, CART);

        {
            let mut git = r.git.lock().unwrap();
            git.refuses = Some("?recursive=1");
            git.refuses_once = compared;
        }
        let landed = lands(&r, &wip, &base).await;
        let crate::passes::round::Landed::Refused(why) = landed else {
            panic!("{landed:?}");
        };
        assert!(why.contains("couldn't be read"), "{why}");
        assert!(keeps_work(fault_of(&why)), "{why}");
        assert_eq!(on(&r, &wip).as_deref(), Some(FIX));
        assert_eq!(on(&r, BRANCH).as_deref(), Some(THEIRS));

        r.git.lock().unwrap().refuses = compared;
        red.store(false, Ordering::SeqCst);
        retry(&mut r).await;
        assert_eq!(on(&r, BRANCH).as_deref(), Some(THEIRS), "{}", r.story());
    });
}

/// A round that begins on red CI asks first whether an earlier one left its
/// fix. While GitHub doesn't say, nothing is counted, forgotten or reset, and
/// the look after its answer lands the fix as the first would have.
#[test]
fn looks_github_did_not_answer_count_for_nothing() {
    deep(|| async {
        let mut r = shop(true, false).await;
        let wip = run_round::wip_branch(BRANCH);
        let counts = |r: &Shop| {
            let row = r.aws.store.rows("runs").remove(0);
            [
                "stall_count",
                "last_error_sig",
                "auto_fix_pushes",
                "ci_cycle",
            ]
            .map(|k| row[k].clone())
        };
        let (was, before) = (held_of(&r), counts(&r));
        r.git.lock().unwrap().refuses = refused(format!("/compare/{BRANCH}...{wip}"));
        for _ in 0..3 {
            let commits = refused(format!("/commits?sha={wip}&per_page=100"));
            r.git.lock().unwrap().refuses_once = commits;
            // The first look only writes down that the checks failed; the
            // next one asks what is left.
            for _ in 0..3 {
                r.time_passes();
                r.resume(r.look()).await;
                if r.git.lock().unwrap().refuses_once.is_none() {
                    break;
                }
            }
            let left = r.git.lock().unwrap().refuses_once;
            assert!(left.is_none(), "nothing read it\n{}", r.story());
            assert_eq!(counts(&r), before, "{}", r.story());
            let held = held_of(&r);
            assert_eq!(held["why"], was["why"]);
            assert_eq!(held["failures"], was["failures"]);
            let on = r.git.lock().unwrap().read(&wip, CART);
            assert_eq!(on.as_deref(), Some(FIX), "{}", r.story());
        }
        r.git.lock().unwrap().refuses = None;
        looks(&mut r).await;
        is_pushed_unasked(&r);
    });
}

/// GitHub refuses that compare every time: the branch's own commits say that
/// it stands on the pull request's head, and its fix lands.
#[test]
fn a_kept_fix_lands_without_the_compare() {
    deep(|| async {
        let mut r = shop(true, false).await;
        let wip = run_round::wip_branch(BRANCH);
        r.git.lock().unwrap().refuses = refused(format!("/compare/{BRANCH}...{wip}"));
        looks(&mut r).await;
        is_pushed_unasked(&r);
    });
    use crate::passes::round::stands_on;
    let on = [json!({"sha": "fix"}), json!({"sha": "head"})];
    assert!(stands_on(&on, "head"));
    for head in ["fix", "newer", ""] {
        assert!(!stands_on(&on, head), "{head}");
    }
}

/// The same with a run an earlier version ended: its record says why the fix
/// was held and nothing newer.
#[test]
fn retry_pushes_a_fix_an_earlier_version_held() {
    deep(|| async {
        let mut r = shop(true, false).await;
        let wip = run_round::wip_branch(BRANCH);
        let (fix, base) = {
            let mut git = r.git.lock().unwrap();
            let at = format!("{REPO}/git/refs/heads/{wip}");
            let fix = git.answer("GET", &at, b"").1["object"]["sha"].clone();
            (fix, git.head())
        };
        let why = "it ran out of time before `npx eslint .`";
        let mut round = Round::start(
            Kind::CiFix,
            1,
            &base,
            "Fix the failing test.",
            true,
            chrono::Utc::now(),
        );
        round.wip_branch = wip;
        let held = Incomplete::held(&round, why, &chrono::Utc::now().to_rfc3339());
        let was = json!({"repo": "fernway/shop", "asked": [], "asked_known": false,
            "keys": [], "why": why, "failures": [], "same": 1, "waiting": null,
            "checks_owed": false, "check_steps": 1, "check_head": fix,
            "out_of_time": false, "learned": [], "red": "", "green": []});
        r.waits(json!({"status": "failed",
            (crate::passes::held_fix::FIELD): was.to_string(),
            (run_round::INCOMPLETE_FIELD): from_av(&held.to_attr())}));
        retry(&mut r).await;
        is_pushed_unasked(&r);
        assert!(!r.aws.store.builds().is_empty(), "its checks never ran");
    });
}

/// The counts behind it: a step that ran no check is no second time, and a
/// commit's red is run again once, and once more for each Retry.
#[test]
fn a_red_is_run_again_once_for_each_commit() {
    let fix = HeldFix {
        repo: "fernway/shop".into(),
        reading: common::whose_failure::READING,
        red_on: Some(Waiting {
            head: "abc".into(),
            notes: "Lists the names.".into(),
            ..Default::default()
        }),
        ..Default::default()
    };
    let once = fix.held("`npm test` failed", &[RED.into()], None);
    assert!(once.again_left("abc"));
    let ran = once.run_again("abc", "I found nothing to change.");
    assert_eq!(ran.recheck.as_deref(), Some("Lists the names."));
    assert!(!ran.again_left("abc") && ran.again_left("def"));
    let still = ran
        .still_held("`npm test` failed")
        .still_held("`npm test` failed");
    assert!(!still.stuck() && still.recheck.is_none());
    assert!(!still.again_left("abc"));
    let twice = still.held("`npm test` failed", &[RED.into()], None);
    assert!(twice.stuck());
    let retried = twice.retried();
    assert!(!retried.stuck() && retried.again_left("abc"));
    assert_eq!(retried.recheck.as_deref(), Some("Lists the names."));
}

#[test]
fn a_check_left_to_ci_is_named_to_the_coder() {
    deep(|| async {
        let mut r = shop(false, false).await;
        writes_it(&r);
        looks(&mut r).await;
        let steps = r.steps.lock().unwrap().clone();
        let told = steps.iter().any(|s| {
            matches!(s, Step::Model(r) if r.contains("tool_result")
                && r.contains("lint: not run here, CI runs it on the pull request"))
        });
        assert!(told, "{}", r.story());
    });
}
