//! zz. A plan for two repositories was checked as if every file were in the
//! first, so it was planned again; the budget was spent by the time the plan
//! was final, and the run ended with nothing built.
//!
//! Guarantee: a plan's files are looked up in the repository their tasks
//! are for; a file that comes with a change the task waits for is no
//! mistake; and the budget a run earned is for building, counted from the
//! end of its planning.

use std::collections::HashMap;
use std::sync::Arc;

use serde_json::json;

use crate::passes::earned::{self, BUILD_FROM};
use crate::passes::feature::plan_files::{check, planned_in, FileAction, Problem};
use crate::passes::run_ceiling::Totals;
use common::usage::{self, RunAllowance};

const TASKS: &str = "\
## acme/api
- [ ] src/mail/sender.ts: [modify] Send the member email
- [ ] src/mail/member.ts: [create] The member template

## acme/app
- [ ] src/screens/Book.tsx: [modify] Record the tap
- [ ] src/form/Note.tsx: [modify] After #12 is on `main`: change the label
";

fn there(paths: &[(&str, bool)]) -> HashMap<String, bool> {
    paths.iter().map(|(p, t)| (p.to_string(), *t)).collect()
}

#[test]
fn each_repositorys_files_are_looked_up_in_that_repository() {
    let paths = |repo: &str| -> Vec<String> {
        planned_in(TASKS, repo)
            .into_iter()
            .map(|f| f.path)
            .collect()
    };
    assert_eq!(
        paths("acme/app"),
        ["src/screens/Book.tsx", "src/form/Note.tsx"]
    );
    assert_eq!(
        paths("acme/api"),
        ["src/mail/sender.ts", "src/mail/member.ts"]
    );
    assert!(paths("acme/web").is_empty(), "none of it is this one's");
    // A plan for one repository has no such headings, and folder headings
    // are not repositories.
    let one = "## src/api\n- [ ] src/a.ts: [modify] x\n## Tests\n- [ ] t/a.ts: [create] y";
    assert_eq!(planned_in(one, "acme/app").len(), 2);
}

#[test]
fn a_file_that_comes_with_an_open_change_is_no_mistake_and_a_made_up_one_is() {
    let files = planned_in(TASKS, "acme/app");
    let seen = there(&[("src/screens/Book.tsx", true), ("src/form/Note.tsx", false)]);
    assert!(check(&files, &seen).is_empty());
    let seen = there(&[
        ("src/screens/Book.tsx", false),
        ("src/form/Note.tsx", false),
    ]);
    assert_eq!(
        check(&files, &seen),
        [Problem::Missing {
            path: "src/screens/Book.tsx".into(),
            action: FileAction::Modify
        }]
    );
    // One task on the file that waits for nothing: it must be there today.
    let both = "- [ ] a/b.ts: [modify] once #12 merges, x\n- [ ] a/b.ts: [modify] y";
    let files = planned_in(both, "acme/app");
    assert_eq!(check(&files, &there(&[("a/b.ts", false)])).len(), 1);
}

#[test]
fn work_after_a_change_is_on_main_waits_and_work_after_its_own_does_not() {
    use common::change_wait::task_waits;
    assert!(task_waits("After #12 is on `main`: change the label"));
    assert!(task_waits("once the hook is on main, import it"));
    assert!(!task_waits(
        "After this pull request is on `main`, turn it on"
    ));
    assert!(!task_waits("Keep what is on main"));
}

fn totals(row: serde_json::Value) -> Totals {
    use aws_sdk_dynamodb::types::AttributeValue as Av;
    let item = row
        .as_object()
        .unwrap()
        .iter()
        .map(|(k, v)| (k.clone(), Av::N(v.to_string())))
        .collect();
    Totals::from_item(&item, Default::default())
}

#[test]
fn a_long_plan_leaves_the_build_its_whole_budget() {
    // Planning alone used what the run had earned: it still builds.
    let run = totals(json!({"earned_tokens": 500, "tokens_in": 510}));
    assert_eq!(run.earned_over(), None);
    let run = totals(json!({"earned_tokens": 500, "tokens_in": 510, BUILD_FROM: 510}));
    assert_eq!(run.earned_over(), None);
    let run = totals(json!({"earned_tokens": 500, "tokens_in": 1009, BUILD_FROM: 510}));
    assert_eq!(run.earned_over(), None);
    let run = totals(json!({"earned_tokens": 500, "tokens_in": 1010, BUILD_FROM: 510}));
    assert!(run.earned_over().is_some(), "the build used its own");
    // Planning that never ends still ends.
    let run = totals(json!({"earned_tokens": 500, "tokens_in": 1000}));
    assert!(run.earned_over().is_some());
}

#[tokio::test]
async fn the_budget_starts_when_the_plan_is_final_and_only_once() {
    let f = crate::fake_aws::start().await;
    let state = crate::fake_aws_state::state(&f.url);
    let row = [
        ("team_id", json!("TEAM#a")),
        ("run_id", json!("r1")),
        ("earned_tokens", json!(500)),
    ];
    f.store.put("runs", &row);
    let from = || {
        let rows = f.store.rows("runs");
        rows[0][BUILD_FROM].as_u64()
    };
    let allowance = Arc::new(RunAllowance::new(100.0).for_run("r1"));
    usage::with_run_allowance(allowance, async {
        assert!(earned::bind_build_budget(500, 510, None));
        assert!(usage::earned_line().unwrap().contains("490 left"));
        earned::building_starts(&state, "TEAM#a", "r1").await;
        assert_eq!(from(), Some(510));
        assert!(usage::earned_line().unwrap().contains("500 left"));
        // A later step reads it back, and doesn't start it again.
        assert!(earned::bind_build_budget(500, 700, Some(510)));
        assert!(usage::earned_line().unwrap().contains("310 left"));
        earned::building_starts(&state, "TEAM#a", "r1").await;
        assert_eq!(from(), Some(510));
        assert!(usage::earned_line().unwrap().contains("310 left"));
    })
    .await;
}
