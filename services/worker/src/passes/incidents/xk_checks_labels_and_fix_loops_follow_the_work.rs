//! xk. Three things on one team's pnpm monorepo went wrong at once.
//!
//! The review's own verification said part of it "couldn't run": the root
//! workspace's type-check failed with a member's `node_modules missing`,
//! because the root was installed with `--ignore-workspace`. It also left
//! out four unit tests kept in the end-to-end package (`e2e/unit/*.test.ts`,
//! run by Vitest) as "an end-to-end spec: it runs against a preview",
//! because the package's dependencies named Playwright.
//!
//! The stale label stayed on pull requests that were active again: only the
//! hourly sweep took it off, never in "Preview only" mode, a push of commits
//! made before the label never counted, and a failed removal was a warning
//! nobody read.
//!
//! The CI fix loop ended on counts while its fixes still made progress: ten
//! cycles, eight pushes, two fixes per failing test, and its endings asked a
//! person to look at the check.
//!
//! Guarantee: a workspace root installs the whole workspace once, and the
//! runner whose config picks a test file up decides whether it runs in the
//! sandbox. CoderHelm's stale label comes off as soon as the pull request is
//! active again (the webhook, with the sweep as the backstop), in every mode,
//! idempotently; a person's label stays theirs; a failure is CoderHelm's own
//! alert. The CI fix loop goes on while it makes progress and ends typed.

use super::fixture::fn_src;
use crate::passes::review_verify::{plan, Kind};
use crate::passes::stale_prs::{on_activity, run_repo, Env, Inputs, LogEntry, Unstale};
use chrono::{DateTime, Utc};
use common::run_round::{ci_cycle_goes_on, ci_push_cap, test_cap_stops, MAX_IDLE_STEPS};
use common::stale_prs::{self as stale, StaleConfig};
use serde_json::{json, Value};
use std::collections::HashMap;
use std::sync::Mutex;

type Error = Box<dyn std::error::Error + Send + Sync>;

// ── The review's verification ───────────────────────────────────────

fn shop() -> (Vec<String>, HashMap<String, String>) {
    let files: &[(&str, &str)] = &[
        (
            "package.json",
            r#"{"name":"shop","private":true,"scripts":{"check-types":"turbo run check-types"}}"#,
        ),
        ("pnpm-workspace.yaml", "packages:\n  - apps/*\n  - e2e\n"),
        ("pnpm-lock.yaml", ""),
        ("turbo.json", ""),
        (
            "apps/web/package.json",
            r#"{"name":"web","scripts":{"check-types":"tsc --noEmit"}}"#,
        ),
        (
            "apps/cms/package.json",
            r#"{"name":"cms","scripts":{"check-types":"tsc --noEmit"}}"#,
        ),
        (
            "e2e/package.json",
            r#"{"name":"e2e","scripts":{"check-types":"tsc --noEmit","test":"playwright test","test:unit":"vitest run"},"devDependencies":{"@playwright/test":"1","vitest":"2"}}"#,
        ),
        (
            "e2e/playwright.config.ts",
            "export default defineConfig({\n  testDir: './tests',\n});\n",
        ),
        (
            "e2e/vitest.config.ts",
            "export default defineConfig({\n  test: { include: ['unit/**/*.test.ts'] },\n});\n",
        ),
        ("e2e/unit/banner-copy.test.ts", ""),
        ("e2e/unit/menu-order.test.ts", ""),
        ("e2e/tests/home/hero.spec.ts", ""),
    ];
    (
        files.iter().map(|(p, _)| p.to_string()).collect(),
        files
            .iter()
            .filter(|(_, t)| !t.is_empty())
            .map(|(p, t)| (p.to_string(), t.to_string()))
            .collect(),
    )
}

#[test]
fn the_workspace_installs_once_and_unit_tests_beside_the_specs_run() {
    let (tree, texts) = shop();
    let changed: Vec<String> = [
        "turbo.json",
        "e2e/unit/banner-copy.test.ts",
        "e2e/unit/menu-order.test.ts",
        "e2e/tests/home/hero.spec.ts",
    ]
    .iter()
    .map(|s| s.to_string())
    .collect();
    let p = plan(&tree, &changed, &[], &|f| texts.get(f).cloned());
    let installs: Vec<_> = p.steps.iter().filter(|s| s.kind == Kind::Install).collect();
    assert_eq!(installs.len(), 1);
    assert!(installs[0].cmd.ends_with("pnpm install --frozen-lockfile"));
    assert!(!installs[0].cmd.contains("--ignore-workspace"));
    let tests: Vec<&str> = p
        .steps
        .iter()
        .filter(|s| s.kind == Kind::Test)
        .map(|s| s.cmd.as_str())
        .collect();
    assert_eq!(tests.len(), 2, "{tests:?}");
    assert!(tests.iter().all(|t| t.contains("vitest run unit/")));
    // Only the spec Playwright's config picks up waits for a preview.
    assert_eq!(p.left_out.len(), 1);
    assert!(p.left_out[0].contains("e2e/tests/home/hero.spec.ts"));
    assert!(!p.left_out.iter().any(|l| l.contains("e2e/unit/")));
}

// ── The stale label ─────────────────────────────────────────────────

#[derive(Default)]
struct Repo {
    pulls: Vec<Value>,
    timelines: HashMap<u64, Vec<Value>>,
    writes: Mutex<Vec<String>>,
    own: Mutex<Vec<String>>,
    /// What taking the label off answers: `None` is success.
    remove_fails: Option<&'static str>,
}

#[async_trait::async_trait]
impl Env for Repo {
    async fn open_pulls(&self) -> Result<Vec<Value>, Error> {
        Ok(self.pulls.clone())
    }
    async fn pull(&self, pr: u64) -> Result<Value, Error> {
        self.pulls
            .iter()
            .find(|p| p["number"].as_u64() == Some(pr))
            .cloned()
            .ok_or_else(|| "404 Not Found".into())
    }
    async fn timeline(&self, pr: u64) -> Result<Vec<Value>, Error> {
        Ok(self.timelines.get(&pr).cloned().unwrap_or_default())
    }
    async fn held(&self, _pr: &Value) -> Option<String> {
        None
    }
    async fn add_label(&self, pr: u64, label: &str) -> Result<(), Error> {
        self.writes
            .lock()
            .unwrap()
            .push(format!("label #{pr} {label}"));
        Ok(())
    }
    async fn remove_label(&self, pr: u64, label: &str) -> Result<(), Error> {
        if let Some(e) = self.remove_fails {
            return Err(e.into());
        }
        self.writes
            .lock()
            .unwrap()
            .push(format!("unlabel #{pr} {label}"));
        Ok(())
    }
    async fn comment(&self, pr: u64, body: &str) -> Result<(), Error> {
        self.writes
            .lock()
            .unwrap()
            .push(format!("comment #{pr} {body}"));
        Ok(())
    }
    async fn close(&self, pr: u64) -> Result<(), Error> {
        self.writes.lock().unwrap().push(format!("close #{pr}"));
        Ok(())
    }
    async fn delete_branch(&self, _branch: &str) -> Result<(), Error> {
        Ok(())
    }
    async fn end_run(&self, _pr: u64, _reason: &str) -> Option<String> {
        None
    }
    async fn log(&self, _e: LogEntry) {}
    async fn first_time(&self, _key: &str) -> bool {
        true
    }
    fn budget_low(&self) -> bool {
        false
    }
    async fn pause(&self) {}
    async fn own_problem(&self, pr: u64, text: &str) {
        self.own.lock().unwrap().push(format!("#{pr}: {text}"));
    }
}

impl Repo {
    fn writes(&self) -> Vec<String> {
        self.writes.lock().unwrap().clone()
    }
}

const HEAD_AT_MARK: &str = "aaa111";
const HEAD_NOW: &str = "bbb222";

fn now() -> DateTime<Utc> {
    "2026-11-20T12:00:00Z".parse().unwrap()
}

fn pr(n: u64, labels: &[&str], head: &str) -> Value {
    json!({
        "number": n, "state": "open", "title": format!("Menu tweak {n}"),
        "html_url": format!("https://github.com/acme/shop/pull/{n}"),
        "created_at": "2026-10-01T00:00:00Z", "draft": false,
        "user": {"login": "lena", "type": "User"},
        "labels": labels.iter().map(|l| json!({"name": l})).collect::<Vec<_>>(),
        "head": {"ref": format!("menu-{n}"), "sha": head, "repo": {"full_name": "acme/shop", "fork": false}},
        "base": {"ref": "main", "repo": {"full_name": "acme/shop", "default_branch": "main"}}
    })
}

fn labeled(by: &str, kind: &str, at: &str) -> Value {
    json!({"event": "labeled", "actor": {"login": by, "type": kind}, "label": {"name": "stale"}, "created_at": at})
}

fn ours(at: &str) -> Value {
    labeled("coderhelm[bot]", "Bot", at)
}

/// CoderHelm's warning, recording the head it was posted at.
fn warning(at: &str) -> Value {
    json!({"event": "commented", "actor": {"login": "coderhelm[bot]", "type": "Bot"},
           "created_at": at, "body": StaleConfig::default().warn_comment_at(HEAD_AT_MARK)})
}

fn inputs(act: bool) -> Inputs {
    Inputs {
        cfg: StaleConfig {
            enabled: true,
            dry_run: !act,
            ..Default::default()
        },
        now: now(),
        kept_open: HashMap::new(),
        cursor: 0,
        act,
        tidy: true,
    }
}

#[tokio::test]
async fn a_commit_after_the_label_takes_it_off() {
    let mut r = Repo {
        pulls: vec![pr(1, &["Stale"], HEAD_NOW)],
        ..Default::default()
    };
    r.timelines.insert(
        1,
        vec![
            ours("2026-11-15T00:00:00Z"),
            warning("2026-11-15T00:00:01Z"),
            json!({"event": "committed", "author": {"name": "Lena", "date": "2026-11-18T09:00:00Z"},
                   "committer": {"name": "Lena", "date": "2026-11-18T09:00:00Z"}}),
        ],
    );
    run_repo(&r, &inputs(true)).await.unwrap();
    // Taken off as the pull request spells it.
    assert_eq!(r.writes(), ["unlabel #1 Stale"]);
}

#[tokio::test]
async fn commits_made_before_the_label_but_pushed_after_take_it_off() {
    let mut r = Repo {
        pulls: vec![pr(2, &["stale"], HEAD_NOW)],
        ..Default::default()
    };
    r.timelines.insert(
        2,
        vec![
            json!({"event": "committed", "author": {"name": "Lena", "date": "2026-11-01T09:00:00Z"},
                   "committer": {"name": "Lena", "date": "2026-11-01T09:00:00Z"}}),
            ours("2026-11-15T00:00:00Z"),
            warning("2026-11-15T00:00:01Z"),
        ],
    );
    run_repo(&r, &inputs(true)).await.unwrap();
    assert_eq!(r.writes(), ["unlabel #2 stale"]);
    // The head the warning recorded: no push since, the label stays.
    let mut quiet = Repo {
        pulls: vec![pr(2, &["stale"], HEAD_AT_MARK)],
        ..Default::default()
    };
    quiet.timelines = r.timelines.clone();
    run_repo(&quiet, &inputs(true)).await.unwrap();
    assert!(quiet.writes().is_empty());
}

#[tokio::test]
async fn a_review_after_the_label_takes_it_off_from_the_webhook_and_the_sweep() {
    let review = json!({
        "action": "submitted",
        "sender": {"login": "omar", "type": "User"},
        "repository": {"full_name": "acme/shop"},
        "pull_request": {"number": 3, "labels": [{"name": "stale"}]}
    });
    let a = stale::webhook_activity("pull_request_review", &review).unwrap();
    assert_eq!(
        (a.repo.as_str(), a.pr, a.what.as_str()),
        ("acme/shop", 3, "a review")
    );
    let mut r = Repo {
        pulls: vec![pr(3, &["stale"], HEAD_AT_MARK)],
        ..Default::default()
    };
    r.timelines.insert(
        3,
        vec![
            ours("2026-11-15T00:00:00Z"),
            json!({"event": "reviewed", "user": {"login": "omar", "type": "User"}, "submitted_at": "2026-11-19T00:00:00Z"}),
        ],
    );
    assert_eq!(
        on_activity(&r, &StaleConfig::default(), 3, &a.what).await,
        Unstale::Removed
    );
    assert_eq!(r.writes(), ["unlabel #3 stale"]);
    // The sweep is the backstop for a webhook that never arrived.
    let backstop = Repo {
        pulls: r.pulls.clone(),
        timelines: r.timelines.clone(),
        ..Default::default()
    };
    run_repo(&backstop, &inputs(true)).await.unwrap();
    assert_eq!(backstop.writes(), ["unlabel #3 stale"]);
    // Every kind of activity the webhook hears, and never CoderHelm's own
    // comment (its warning would take its own label off).
    let push = json!({"action": "synchronize", "sender": {"login": "lena", "type": "User"},
        "repository": {"full_name": "acme/shop"}, "pull_request": {"number": 3, "labels": []}});
    assert!(stale::webhook_activity("pull_request", &push).is_some());
    let ready = json!({"action": "ready_for_review", "sender": {"login": "lena", "type": "User"},
        "repository": {"full_name": "acme/shop"}, "pull_request": {"number": 3, "labels": []}});
    assert!(stale::webhook_activity("pull_request", &ready).is_some());
    // A new title is activity the sweep reads too (`renamed`); a body edit
    // leaves no timeline event, so it never takes the label off.
    let retitled = json!({"action": "edited", "changes": {"title": {"from": "Menu"}},
        "sender": {"login": "lena", "type": "User"},
        "repository": {"full_name": "acme/shop"}, "pull_request": {"number": 3, "labels": []}});
    assert!(stale::webhook_activity("pull_request", &retitled).is_some());
    let body_only = json!({"action": "edited", "changes": {"body": {"from": "x"}},
        "sender": {"login": "lena", "type": "User"},
        "repository": {"full_name": "acme/shop"}, "pull_request": {"number": 3, "labels": []}});
    assert!(stale::webhook_activity("pull_request", &body_only).is_none());
    let own = json!({"action": "created", "sender": {"login": "coderhelm[bot]", "type": "Bot"},
        "repository": {"full_name": "acme/shop"}, "issue": {"number": 3, "pull_request": {}, "labels": []}});
    assert!(stale::webhook_activity("issue_comment", &own).is_none());
    let person = json!({"action": "created", "sender": {"login": "lena", "type": "User"},
        "repository": {"full_name": "acme/shop"}, "issue": {"number": 3, "pull_request": {}, "labels": []}});
    assert!(stale::webhook_activity("issue_comment", &person).is_some());
}

#[tokio::test]
async fn a_persons_re_add_is_respected() {
    let mut r = Repo {
        pulls: vec![pr(4, &["stale"], HEAD_AT_MARK)],
        ..Default::default()
    };
    r.timelines.insert(
        4,
        vec![
            ours("2026-11-10T00:00:00Z"),
            json!({"event": "unlabeled", "actor": {"login": "coderhelm[bot]", "type": "Bot"}, "label": {"name": "stale"}, "created_at": "2026-11-12T00:00:00Z"}),
            labeled("lena", "User", "2026-11-13T00:00:00Z"),
            json!({"event": "commented", "actor": {"login": "omar", "type": "User"}, "created_at": "2026-11-19T00:00:00Z"}),
        ],
    );
    run_repo(&r, &inputs(true)).await.unwrap();
    assert!(r.writes().is_empty(), "{:?}", r.writes());
    assert_eq!(
        on_activity(&r, &StaleConfig::default(), 4, "a comment").await,
        Unstale::Left("a person put the label on".into())
    );
    assert!(r.writes().is_empty());
}

#[tokio::test]
async fn preview_only_never_adds_but_still_takes_its_own_label_off() {
    let mut r = Repo {
        pulls: vec![pr(5, &[], HEAD_AT_MARK), pr(6, &["stale"], HEAD_AT_MARK)],
        ..Default::default()
    };
    r.timelines.insert(
        6,
        vec![
            ours("2026-11-10T00:00:00Z"),
            json!({"event": "commented", "actor": {"login": "lena", "type": "User"}, "created_at": "2026-11-19T00:00:00Z"}),
        ],
    );
    let out = run_repo(&r, &inputs(false)).await.unwrap();
    assert_eq!(r.writes(), ["unlabel #6 stale"]);
    assert!(out.items.iter().any(|i| i.pr == 5 && i.action == "mark"));
    // The dashboard's preview changes nothing at all.
    let preview = Repo {
        pulls: r.pulls.clone(),
        timelines: r.timelines.clone(),
        ..Default::default()
    };
    let mut inp = inputs(false);
    inp.tidy = false;
    run_repo(&preview, &inp).await.unwrap();
    assert!(preview.writes().is_empty());
}

#[tokio::test]
async fn removal_is_idempotent_and_a_failure_is_coderhelms_own_alert() {
    let mut gone = Repo {
        pulls: vec![pr(7, &["stale"], HEAD_AT_MARK)],
        remove_fails: Some(
            "HTTP status client error (404 Not Found) for url (https://api.github.com/repos/acme/shop/issues/7/labels/stale): {\"message\":\"Label does not exist\"}",
        ),
        ..Default::default()
    };
    gone.timelines.insert(7, vec![ours("2026-11-10T00:00:00Z")]);
    assert_eq!(
        on_activity(&gone, &StaleConfig::default(), 7, "a comment").await,
        Unstale::Removed
    );
    assert!(gone.own.lock().unwrap().is_empty());
    let broken = Repo {
        pulls: gone.pulls.clone(),
        timelines: gone.timelines.clone(),
        remove_fails: Some("HTTP status server error (500 Internal Server Error) for url (https://api.github.com/repos/acme/shop/issues/7/labels/stale)"),
        ..Default::default()
    };
    assert!(matches!(
        on_activity(&broken, &StaleConfig::default(), 7, "a comment").await,
        Unstale::Failed(_)
    ));
    assert_eq!(broken.own.lock().unwrap().len(), 1);
    // A failure on a pull request numbered 404 (its URL and body carry the
    // digits) is still a failure, never a label already gone.
    let mut numbered = Repo {
        pulls: vec![pr(404, &["stale"], HEAD_AT_MARK)],
        remove_fails: Some("HTTP status client error (403 Forbidden) for url (https://api.github.com/repos/acme/shop/issues/404/labels/stale): {\"message\":\"Resource not accessible by integration\"}"),
        ..Default::default()
    };
    numbered
        .timelines
        .insert(404, vec![ours("2026-11-10T00:00:00Z")]);
    assert!(matches!(
        on_activity(&numbered, &StaleConfig::default(), 404, "a comment").await,
        Unstale::Failed(_)
    ));
    assert_eq!(numbered.own.lock().unwrap().len(), 1);
    // No label on it: nothing to do.
    let clean = Repo {
        pulls: vec![pr(8, &[], HEAD_AT_MARK)],
        ..Default::default()
    };
    assert_eq!(
        on_activity(&clean, &StaleConfig::default(), 8, "a comment").await,
        Unstale::Left("no stale label".into())
    );
}

#[test]
fn the_webhook_and_the_worker_are_wired() {
    let hook = include_str!("../../../../gateway/src/routes/github_webhook.rs");
    assert!(hook.contains("super::stale_prs::on_webhook(state, event_type, payload, team_id)"));
    let main = include_str!("../../main.rs");
    assert!(main.contains("passes::stale_prs::activity(&state, &msg)"));
    let sweep = include_str!("../stale_prs.rs");
    assert!(fn_src(sweep, "async fn sweep_one(").contains("tidy: !preview"));
}

// ── The CI fix loop ─────────────────────────────────────────────────

#[test]
fn the_fix_loop_goes_on_while_it_makes_progress_and_ends_typed() {
    // Under the usual count it always goes on; past it while the failure
    // keeps changing, up to twice; never after two cycles without progress.
    assert!(ci_cycle_goes_on(9, 10, 1));
    assert!(ci_cycle_goes_on(14, 10, 0));
    assert!(!ci_cycle_goes_on(14, 10, 1));
    assert!(!ci_cycle_goes_on(20, 10, 0));
    assert!(!ci_cycle_goes_on(3, 10, MAX_IDLE_STEPS));
    assert_eq!(ci_push_cap(8, 0), 16);
    assert_eq!(ci_push_cap(8, 1), 8);
    // One test still red after its fixes stops the loop only when nothing
    // else moved.
    assert!(!test_cap_stops(0));
    assert!(test_cap_stops(1));
    // Every ending of CoderHelm's own is typed and alerted, never a
    // person's to-do.
    use crate::passes::GaveUp;
    use common::person_only::OwnSubject;
    for (g, s) in [
        (GaveUp::Budget, OwnSubject::Budget),
        (GaveUp::Stalled, OwnSubject::Unnamed),
        (GaveUp::NoChange, OwnSubject::Unnamed),
        (GaveUp::NoProgress, OwnSubject::Unnamed),
        (GaveUp::FixError, OwnSubject::Tooling),
    ] {
        assert_eq!(g.own_problem("x").unwrap().subject, s);
    }
    assert!(GaveUp::NeedsPermission.own_problem("x").is_none());
    let src = include_str!("../resume.rs");
    assert!(
        src.contains("run_round::ci_cycle_goes_on(cycle as u32, MAX_CI_FIX_CYCLES as u32, idle)")
    );
    assert!(src.contains(".filter(|_| run_round::test_cap_stops(idle))"));
    assert!(fn_src(src, "async fn hand_off_red_ci(").contains("why.own_problem(needed)"));
    assert!(!src.contains("A person looks at the failing check"));
}
