//! A test's repeat proof as a plan with routes, tried in order, each
//! recorded with its own result.
//!
//! A test fix's own review asked for one thing: the test passing a set
//! number of times in a row with retries off. The round ran it in the sandbox against the
//! staging site and the preview; both were refused by the sandbox's
//! network, and the round stopped there: it called a repeat on CI "a CI
//! change outside this ticket" and asked a person to run the command. The
//! pull request waited on its own review for a week.
//!
//! Proving the fix is the ticket. "This test passes N times" has four
//! routes ([`Route`]), tried in this order until one gives a result:
//!
//! 1. the sandbox against the pull request's preview;
//! 2. the sandbox against the staging site;
//! 3. the sandbox against the app started inside the sandbox from the
//!    repository's own dev or start script, so no outside page host is
//!    needed ([`local_app`]);
//! 4. CI: the end-to-end workflow on the head, with its repeat input when it
//!    has one, else started once per run needed, else its run re-run, and
//!    the results read from its runs ([`CiWay`], [`ci_step`]).
//!
//! A route that ran the test gives the result, pass or fail: a real failure
//! is a result, never a reason to try another host. A route that couldn't
//! run it (no address, refused by the network, no start script) records why
//! and the next one is tried. The plan says it couldn't only when every
//! route failed, with each route's own reason ([`Verdict::Exhausted`]).

use serde::{Deserialize, Serialize};
use serde_json::Value;

/// One way to run the repeat proof, in the order they are tried.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Route {
    Preview,
    Staging,
    LocalApp,
    Ci,
}

/// Every route, in order.
pub const ORDER: [Route; 4] = [Route::Preview, Route::Staging, Route::LocalApp, Route::Ci];

impl Route {
    pub fn words(self) -> &'static str {
        match self {
            Route::Preview => "the sandbox against the pull request's preview",
            Route::Staging => "the sandbox against the staging site",
            Route::LocalApp => {
                "the sandbox against the app started from the repository's own script"
            }
            Route::Ci => "the repository's end-to-end workflow on CI",
        }
    }
}

/// What one route gave.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Outcome {
    /// The test ran `runs` times and passed every time.
    Passed { runs: u32 },
    /// The test ran and failed: a result.
    Failed {
        passed: u32,
        failed: u32,
        error: String,
    },
    /// The route couldn't run the test, and why.
    Unavailable { why: String },
    /// Started on CI: its runs are read on the next look.
    Started { at: String },
}

impl Outcome {
    /// The test ran on this route (a pass or a real failure).
    pub fn ran(&self) -> bool {
        matches!(self, Outcome::Passed { .. } | Outcome::Failed { .. })
    }
}

/// One route tried.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Attempt {
    pub route: Route,
    pub outcome: Outcome,
    #[serde(default)]
    pub at: String,
}

/// The repeat proof of `tests` on one head.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct Plan {
    pub head: String,
    /// `spec › title` (or a spec file alone).
    pub tests: Vec<String>,
    pub repeat: u32,
    pub attempts: Vec<Attempt>,
    /// The CI route in flight.
    pub ci: Option<CiRun>,
    /// The result was handed to the review of this head.
    pub reported: bool,
}

/// Run-record field holding the plan, as JSON.
pub const FIELD: &str = "proof_routes";

/// Where the plan stands.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Verdict {
    /// A route ran the test `runs` times, all passed.
    Proven { route: Route, runs: u32 },
    /// A route ran the test and it failed: the fix doesn't hold.
    Disproven {
        route: Route,
        passed: u32,
        failed: u32,
    },
    /// CI is running it.
    Pending,
    /// Routes are left to try.
    Open,
    /// Every route failed to run it, each with its reason.
    Exhausted(Vec<(Route, String)>),
}

impl Plan {
    pub fn new(head: &str, tests: &[String], repeat: u32) -> Plan {
        Plan {
            head: head.to_string(),
            tests: tests.to_vec(),
            repeat: repeat.max(1),
            ..Default::default()
        }
    }

    pub fn of_json(json: &str) -> Option<Plan> {
        serde_json::from_str(json).ok()
    }

    pub fn to_json(&self) -> String {
        serde_json::to_string(self).unwrap_or_default()
    }

    fn last(&self, route: Route) -> Option<&Outcome> {
        self.attempts
            .iter()
            .rev()
            .find(|a| a.route == route)
            .map(|a| &a.outcome)
    }

    /// Records what `route` gave; a later result replaces a `Started`.
    pub fn record(&mut self, route: Route, outcome: Outcome, at: &str) {
        self.attempts
            .retain(|a| !(a.route == route && matches!(a.outcome, Outcome::Started { .. })));
        self.attempts.push(Attempt {
            route,
            outcome,
            at: at.to_string(),
        });
    }

    pub fn verdict(&self) -> Verdict {
        for route in ORDER {
            match self.last(route) {
                Some(Outcome::Passed { runs }) if *runs >= self.repeat => {
                    return Verdict::Proven { route, runs: *runs }
                }
                // Fewer runs than asked: not the proof, and not a failure.
                Some(Outcome::Passed { .. }) => {}
                Some(Outcome::Failed { passed, failed, .. }) => {
                    return Verdict::Disproven {
                        route,
                        passed: *passed,
                        failed: *failed,
                    }
                }
                Some(Outcome::Started { .. }) => return Verdict::Pending,
                _ => {}
            }
        }
        if ORDER.iter().all(|r| self.last(*r).is_some()) {
            return Verdict::Exhausted(
                ORDER
                    .iter()
                    .map(|r| {
                        let why = match self.last(*r) {
                            Some(Outcome::Unavailable { why }) => why.clone(),
                            Some(Outcome::Passed { runs }) => {
                                format!("it ran {runs} of the {} times asked", self.repeat)
                            }
                            _ => String::new(),
                        };
                        (*r, why)
                    })
                    .collect(),
            );
        }
        Verdict::Open
    }

    /// The next route to try: the first not tried yet, while nothing has
    /// given a result.
    pub fn next(&self) -> Option<Route> {
        match self.verdict() {
            Verdict::Open => ORDER.into_iter().find(|r| self.last(*r).is_none()),
            _ => None,
        }
    }

    /// The account the next review of the head reads: the result, or every
    /// route with its own reason.
    pub fn account(&self) -> String {
        let what = if self.tests.is_empty() {
            "the affected test".to_string()
        } else {
            self.tests
                .iter()
                .map(|t| format!("`{t}`"))
                .collect::<Vec<_>>()
                .join(", ")
        };
        let short = self.head.get(..7).unwrap_or(&self.head);
        let tried = self
            .attempts
            .iter()
            .map(|a| {
                let r = match &a.outcome {
                    Outcome::Passed { runs } => format!("passed {runs} of {runs}"),
                    Outcome::Failed {
                        passed,
                        failed,
                        error,
                    } => {
                        let e = if error.is_empty() {
                            String::new()
                        } else {
                            format!(" ({})", crate::truncate_str(error, 200))
                        };
                        format!("failed {failed} of {}{e}", passed + failed)
                    }
                    Outcome::Unavailable { why } => format!("couldn't run: {why}"),
                    Outcome::Started { .. } => "running".to_string(),
                };
                format!("- {}: {r}", a.route.words())
            })
            .collect::<Vec<_>>()
            .join("\n");
        let head = match self.verdict() {
            Verdict::Proven { route, runs } => format!(
                "Repeat proof on `{short}`: {what} passed {runs} of {runs} runs with retries off, on {}.",
                route.words()
            ),
            Verdict::Disproven {
                route,
                passed,
                failed,
            } => format!(
                "Repeat proof on `{short}`: {what} failed {failed} of {} runs with retries off, on {}. The fix doesn't hold yet.",
                passed + failed,
                route.words()
            ),
            Verdict::Pending => format!(
                "Repeat proof on `{short}`: {what} is running {} times on CI.",
                self.repeat
            ),
            Verdict::Open => format!("Repeat proof on `{short}`: {what}, routes still to try."),
            Verdict::Exhausted(_) => format!(
                "Repeat proof on `{short}`: no route could run {what}; each route's reason is below."
            ),
        };
        if tried.is_empty() {
            head
        } else {
            format!("{head}\n{tried}")
        }
    }
}

/// Most repeat runs one proof asks for.
pub const MAX_REPEAT: u32 = 300;

/// How many runs the proof asks for: the count measured from the test's
/// own failure rate when the run has one (`e2e::fix_evidence`'s
/// `repeats_for`, which floors and caps it), else what the review asked
/// (`asked`). The one place the plan's count is chosen, so the measured
/// count and the routes never disagree.
pub fn repeat_count(asked: u32, measured: Option<u32>) -> u32 {
    measured.unwrap_or(asked).clamp(1, MAX_REPEAT)
}

/// The plan's runs as counts for the test's evidence: runs that passed or
/// failed on the page, and routes that never reached it (refused by the
/// network, no address, no start script), which are never failures.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Tally {
    pub passed: u32,
    pub failed: u32,
    pub not_reached: u32,
}

impl Plan {
    pub fn tally(&self) -> Tally {
        let mut t = Tally::default();
        for a in &self.attempts {
            match &a.outcome {
                Outcome::Passed { runs } => t.passed += runs,
                Outcome::Failed { passed, failed, .. } => {
                    t.passed += passed;
                    t.failed += failed;
                }
                Outcome::Unavailable { .. } => t.not_reached += 1,
                Outcome::Started { .. } => {}
            }
        }
        t
    }
}

/// A sandbox route's output as an outcome: refused by the network or never
/// started is the route being unavailable; counts are a result.
pub fn outcome_of(output: &str, repeat: u32) -> Outcome {
    use crate::stop_rules::tooling;
    let hosts = tooling::blocked_hosts(output);
    if !hosts.is_empty() {
        return Outcome::Unavailable {
            why: format!("the sandbox's network refused {}", hosts.join(", ")),
        };
    }
    if let Some(why) = tooling::runner_never_started(output) {
        return Outcome::Unavailable {
            why: crate::truncate_str(&why, 300).to_string(),
        };
    }
    let leg = crate::ci_repro::leg_of("", output);
    if !leg.ran {
        return Outcome::Unavailable {
            why: if leg.note.is_empty() {
                "the test didn't run".into()
            } else {
                leg.note
            },
        };
    }
    if leg.failed > 0 {
        return Outcome::Failed {
            passed: leg.passed,
            failed: leg.failed,
            error: leg.note,
        };
    }
    if leg.passed >= repeat {
        Outcome::Passed { runs: leg.passed }
    } else {
        Outcome::Unavailable {
            why: format!("only {} of {repeat} runs reported", leg.passed),
        }
    }
}

/// The repeat count a finding asks for (`--repeat-each=20`, "20 repeat
/// runs", "20 times"), else `default`.
pub fn repeat_asked(text: &str, default: u32) -> u32 {
    let low = text.to_ascii_lowercase();
    if let Some(i) = low.find("repeat-each=") {
        let n: String = low[i + 12..]
            .chars()
            .take_while(|c| c.is_ascii_digit())
            .collect();
        if let Ok(n) = n.parse::<u32>() {
            return n.clamp(1, 200);
        }
    }
    let words: Vec<&str> = low.split_whitespace().collect();
    for w in words.windows(2) {
        if let Ok(n) = w[0]
            .trim_matches(|c: char| !c.is_ascii_digit())
            .parse::<u32>()
        {
            if w[1].starts_with("repeat") || w[1].starts_with("times") || w[1].starts_with("runs") {
                return n.clamp(1, 200);
            }
        }
    }
    default
}

/// Whether a review finding asks for a repeat run of a test.
pub fn asks_repeat(text: &str) -> bool {
    let low = text.to_ascii_lowercase();
    low.contains("repeat-each") || low.contains("repeat run") || low.contains("runs in a row")
}

// ── the sandbox routes' commands ─────────────────────────────────────────

/// The command that runs `spec` (its `title` when given) `repeat` times,
/// retries off, against `target`, in the package at `dir`. `prelude` runs
/// first (the local app's start). `None` when a part can't be quoted.
pub fn repeat_cmd(
    dir: &str,
    spec: &str,
    title: &str,
    target: &str,
    repeat: u32,
    prelude: &str,
) -> Option<String> {
    use crate::ci_repro::{grep_of, quote};
    let dir = quote(if dir.is_empty() { "." } else { dir })?;
    let spec = quote(spec)?;
    let t = quote(target)?;
    let grep = if title.trim().is_empty() {
        String::new()
    } else {
        format!(" --grep {}", quote(&grep_of(title.trim()))?)
    };
    Some(format!(
        "cd {dir} && {install}; {prelude}\
         BASE_URL={t} PLAYWRIGHT_BASE_URL={t} PLAYWRIGHT_TEST_BASE_URL={t} E2E_BASE_URL={t} \
         npx --no-install playwright test {spec}{grep} --repeat-each={repeat} --retries=0 --workers=1 --reporter=line",
        install = crate::e2e::test_package::BROWSER_INSTALL
    ))
}

/// The app started inside the sandbox: the repository's own script and the
/// port it serves on.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LocalApp {
    pub script: String,
    pub port: u16,
}

/// Scripts that serve the app, preferred first: one written for end-to-end
/// runs, then the dev server (no build needed), then start and preview.
const SERVE_SCRIPTS: &[&str] = &[
    "e2e:serve",
    "serve:e2e",
    "start:e2e",
    "dev",
    "start",
    "preview",
    "serve",
];

fn port_in(text: &str) -> Option<u16> {
    let low = text.to_ascii_lowercase();
    for key in [
        "--port=",
        "--port ",
        "-p ",
        "port=",
        "port: ",
        "localhost:",
        "127.0.0.1:",
    ] {
        if let Some(i) = low.find(key) {
            let n: String = low[i + key.len()..]
                .trim_start()
                .chars()
                .take_while(|c| c.is_ascii_digit())
                .collect();
            if let Ok(p) = n.parse::<u16>() {
                if p >= 80 {
                    return Some(p);
                }
            }
        }
    }
    None
}

/// The local app from a package's `package.json` (and its Playwright
/// config's `webServer`, which names the port the tests expect). `None`
/// when the package has no script that serves it.
pub fn local_app(package_json: &str, playwright_config: Option<&str>) -> Option<LocalApp> {
    let v: Value = serde_json::from_str(package_json).ok()?;
    let scripts = v.get("scripts")?.as_object()?;
    let (name, body) = SERVE_SCRIPTS
        .iter()
        .find_map(|s| scripts.get(*s).and_then(|b| b.as_str()).map(|b| (*s, b)))?;
    let web_server =
        playwright_config.and_then(|c| c.find("webServer").map(|i| &c[i..c.len().min(i + 400)]));
    let port = port_in(body)
        .or_else(|| web_server.and_then(port_in))
        .unwrap_or_else(|| {
            let b = body.to_ascii_lowercase();
            if b.contains("vite") {
                5173
            } else if b.contains("astro") {
                4321
            } else if b.contains("ng serve") {
                4200
            } else {
                3000
            }
        });
    Some(LocalApp {
        script: name.to_string(),
        port,
    })
}

/// The prelude that starts the local app with the package's own manager
/// and waits (up to three minutes) for its port.
pub fn local_prelude(app: &LocalApp, runner: &str) -> Option<String> {
    let script = crate::ci_repro::quote(&app.script)?;
    Some(format!(
        "({runner} run {script} > /tmp/ch-local-app.log 2>&1 &); i=0; until curl -s -o /dev/null http://127.0.0.1:{port}; do i=$((i+1)); if [ $i -gt 90 ]; then echo 'the app did not start'; tail -c 1500 /tmp/ch-local-app.log; break; fi; sleep 2; done; ",
        port = app.port
    ))
}

// ── the CI route ─────────────────────────────────────────────────────────

/// How the end-to-end workflow repeats the test on CI.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum CiWay {
    /// Started by hand with its repeat input (and a filter, when it has one):
    /// one run does every repeat.
    Inputs {
        repeat_input: String,
        #[serde(default)]
        grep_input: Option<String>,
    },
    /// Started by hand once per run needed (with its filter input when it
    /// has one): each run runs the test once.
    Dispatches {
        #[serde(default)]
        grep_input: Option<String>,
    },
    /// No manual start: its run on the head is re-run until enough runs
    /// passed.
    Reruns,
}

/// The input names a workflow's manual start takes.
fn dispatch_inputs(yaml: &str) -> Option<Vec<String>> {
    let v: serde_yaml::Value = serde_yaml::from_str(yaml).ok()?;
    let on = v
        .get("on")
        .or_else(|| v.get(serde_yaml::Value::Bool(true)))?;
    let d = match on {
        serde_yaml::Value::Mapping(m) => m.get("workflow_dispatch").map(Some)?,
        serde_yaml::Value::Sequence(s) => s
            .iter()
            .any(|e| e.as_str() == Some("workflow_dispatch"))
            .then_some(None)?,
        serde_yaml::Value::String(s) if s == "workflow_dispatch" => None,
        _ => return None,
    };
    Some(
        d.and_then(|d| d.get("inputs"))
            .and_then(|i| i.as_mapping())
            .map(|m| {
                m.keys()
                    .filter_map(|k| k.as_str().map(str::to_string))
                    .collect()
            })
            .unwrap_or_default(),
    )
}

/// How the workflow at `yaml` repeats a test.
pub fn ci_way(yaml: &str) -> CiWay {
    let Some(names) = dispatch_inputs(yaml) else {
        return CiWay::Reruns;
    };
    let pick = |wanted: &[&str]| {
        names
            .iter()
            .find(|n| wanted.contains(&n.to_lowercase().replace('-', "_").as_str()))
            .cloned()
    };
    let grep_input = pick(&[
        "grep",
        "test_grep",
        "filter",
        "test_filter",
        "grep_pattern",
        "spec",
        "tests",
    ]);
    match pick(&["repeat_each", "repeat", "repeats", "repeat_count"]) {
        Some(repeat_input) => CiWay::Inputs {
            repeat_input,
            grep_input,
        },
        None => CiWay::Dispatches { grep_input },
    }
}

/// The CI route in flight.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct CiRun {
    /// The workflow's file (`.github/workflows/e2e.yml`).
    pub workflow: String,
    pub way: Option<CiWay>,
    /// When it was started (RFC 3339): runs before it aren't this proof's.
    pub started_at: String,
    /// Manual starts made.
    pub dispatched: u32,
    /// For [`CiWay::Reruns`]: the run re-run, and each attempt's result.
    pub run_id: u64,
    pub attempts: Vec<(u32, bool)>,
}

/// Manual starts in flight at once: CI isn't flooded.
pub const CI_IN_FLIGHT: u32 = 4;

/// What the CI route does next.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CiNext {
    /// Start the workflow this many more times.
    Dispatch(u32),
    /// Re-run this run.
    Rerun(u64),
    Wait,
    Done(Outcome),
}

/// The CI route's next step from the workflow's runs (`runs`: its runs on
/// the head, newest first; for [`CiWay::Reruns`], the one run re-run) and
/// `repeat`. Records a finished re-run attempt on `ci`.
pub fn ci_step(ci: &mut CiRun, head: &str, runs: &[Value], repeat: u32) -> CiNext {
    let repeat = repeat.max(1);
    match ci.way.clone() {
        None => CiNext::Done(Outcome::Unavailable {
            why: "no end-to-end workflow was found to run it".into(),
        }),
        Some(CiWay::Reruns) => {
            let Some(r) = runs.iter().find(|r| r["id"].as_u64() == Some(ci.run_id)) else {
                return CiNext::Wait;
            };
            if r["status"].as_str() != Some("completed") {
                return CiNext::Wait;
            }
            let attempt = r["run_attempt"].as_u64().unwrap_or(1) as u32;
            if !ci.attempts.iter().any(|(a, _)| *a == attempt) {
                ci.attempts
                    .push((attempt, r["conclusion"].as_str() == Some("success")));
            }
            let passed = ci.attempts.iter().filter(|(_, ok)| *ok).count() as u32;
            let failed = ci.attempts.len() as u32 - passed;
            if failed > 0 {
                return CiNext::Done(Outcome::Failed {
                    passed,
                    failed,
                    error: "the end-to-end workflow failed on a re-run".into(),
                });
            }
            if passed >= repeat {
                return CiNext::Done(Outcome::Passed { runs: passed });
            }
            CiNext::Rerun(ci.run_id)
        }
        Some(way) => {
            let ours: Vec<&Value> = runs
                .iter()
                .filter(|r| {
                    r["event"].as_str() == Some("workflow_dispatch")
                        && r["head_sha"].as_str() == Some(head)
                        && r["created_at"].as_str().unwrap_or("") >= ci.started_at.as_str()
                })
                .collect();
            let done: Vec<&&Value> = ours
                .iter()
                .filter(|r| r["status"].as_str() == Some("completed"))
                .collect();
            let passed = done
                .iter()
                .filter(|r| r["conclusion"].as_str() == Some("success"))
                .count() as u32;
            let failed = done.len() as u32 - passed;
            let running = ours.len() as u32 - done.len() as u32;
            let (wanted, per_run) = match way {
                CiWay::Inputs { .. } => (1, repeat),
                _ => (repeat, 1),
            };
            if failed > 0 {
                return CiNext::Done(Outcome::Failed {
                    passed: passed * per_run,
                    failed: failed * per_run,
                    error: "the end-to-end workflow failed on CI".into(),
                });
            }
            if passed >= wanted {
                return CiNext::Done(Outcome::Passed {
                    runs: passed * per_run,
                });
            }
            let left = wanted.saturating_sub(ci.dispatched);
            let room = CI_IN_FLIGHT
                .saturating_sub(running.max(ci.dispatched.saturating_sub(passed + failed)));
            if left > 0 && room > 0 {
                CiNext::Dispatch(left.min(room))
            } else {
                CiNext::Wait
            }
        }
    }
}

/// The inputs one manual start sends.
pub fn ci_inputs(way: &CiWay, tests: &[String], repeat: u32) -> serde_json::Map<String, Value> {
    let mut m = serde_json::Map::new();
    let titles: Vec<String> = tests
        .iter()
        .map(|t| t.rsplit(" › ").next().unwrap_or(t).to_string())
        .collect();
    let grep = titles
        .iter()
        .map(|t| crate::ci_repro::grep_of(t))
        .collect::<Vec<_>>()
        .join("|");
    match way {
        CiWay::Inputs {
            repeat_input,
            grep_input,
        } => {
            m.insert(repeat_input.clone(), Value::String(repeat.to_string()));
            if let Some(g) = grep_input.as_ref().filter(|_| !grep.is_empty()) {
                m.insert(g.clone(), Value::String(grep.clone()));
            }
        }
        CiWay::Dispatches { grep_input } => {
            if let Some(g) = grep_input.as_ref().filter(|_| !grep.is_empty()) {
                m.insert(g.clone(), Value::String(grep));
            }
        }
        CiWay::Reruns => {}
    }
    m
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    const TEST: &str = "e2e/checkout.spec.ts › adds a book to the cart";

    #[test]
    fn a_route_the_network_refused_hands_on_to_the_next_and_a_result_ends_the_plan() {
        let mut p = Plan::new("abc1234def", &[TEST.to_string()], 20);
        assert_eq!(p.next(), Some(Route::Preview));
        let refused = "Error: page.goto: net::ERR_TUNNEL_CONNECTION_FAILED at https://pr-7.preview-web.acme-books.example/\n  20 failed\nCODERHELM_EGRESS_BLOCKED pr-7.preview-web.acme-books.example\n";
        p.record(Route::Preview, outcome_of(refused, 20), "t1");
        assert_eq!(p.next(), Some(Route::Staging));
        p.record(
            Route::Staging,
            Outcome::Unavailable {
                why: "no staging address".into(),
            },
            "t2",
        );
        assert_eq!(p.next(), Some(Route::LocalApp));
        p.record(
            Route::LocalApp,
            outcome_of("  20 passed (1.2m)\n", 20),
            "t3",
        );
        assert_eq!(
            p.verdict(),
            Verdict::Proven {
                route: Route::LocalApp,
                runs: 20
            }
        );
        assert_eq!(p.next(), None);
        let a = p.account();
        assert!(a.contains("passed 20 of 20 runs with retries off"));
        assert!(a.contains("couldn't run: the sandbox's network refused"));
    }

    #[test]
    fn a_real_failure_is_the_result_never_a_reason_to_try_elsewhere() {
        let mut p = Plan::new("abc1234def", &[TEST.to_string()], 20);
        p.record(
            Route::Preview,
            outcome_of(
                "  1) checkout.spec.ts › adds\n  3 failed\n  17 passed\n",
                20,
            ),
            "t",
        );
        assert!(matches!(p.verdict(), Verdict::Disproven { failed: 3, .. }));
        assert_eq!(p.next(), None);
    }

    #[test]
    fn it_says_it_couldnt_only_after_every_route_with_each_reason() {
        let mut p = Plan::new("abc1234def", &[], 20);
        for r in ORDER {
            assert!(!matches!(p.verdict(), Verdict::Exhausted(_)));
            p.record(
                r,
                Outcome::Unavailable {
                    why: format!("{r:?} reason"),
                },
                "t",
            );
        }
        let Verdict::Exhausted(why) = p.verdict() else {
            panic!("exhausted")
        };
        assert_eq!(why.len(), 4);
        assert!(why.iter().all(|(r, w)| w == &format!("{r:?} reason")));
    }

    #[test]
    fn the_ci_way_follows_the_workflow_inputs() {
        let inputs = "on:\n  pull_request:\n  workflow_dispatch:\n    inputs:\n      grep:\n        type: string\n      repeat-each:\n        default: '1'\njobs: {}\n";
        assert_eq!(
            ci_way(inputs),
            CiWay::Inputs {
                repeat_input: "repeat-each".into(),
                grep_input: Some("grep".into())
            }
        );
        let bare = "on:\n  pull_request:\n  workflow_dispatch:\njobs: {}\n";
        assert_eq!(ci_way(bare), CiWay::Dispatches { grep_input: None });
        let none = "on: [pull_request]\njobs: {}\n";
        assert_eq!(ci_way(none), CiWay::Reruns);
    }

    fn run(id: u64, status: &str, conclusion: &str) -> Value {
        json!({"id": id, "event": "workflow_dispatch", "head_sha": "abc", "created_at": "2026-11-30T10:00:00Z", "status": status, "conclusion": conclusion})
    }

    #[test]
    fn ci_without_a_repeat_input_is_started_once_per_run_needed_a_few_at_a_time() {
        let mut ci = CiRun {
            workflow: ".github/workflows/e2e.yml".into(),
            way: Some(CiWay::Dispatches { grep_input: None }),
            started_at: "2026-11-30T09:00:00Z".into(),
            ..Default::default()
        };
        assert_eq!(
            ci_step(&mut ci, "abc", &[], 20),
            CiNext::Dispatch(CI_IN_FLIGHT)
        );
        ci.dispatched = 4;
        let runs: Vec<Value> = (0..4).map(|i| run(i, "in_progress", "")).collect();
        assert_eq!(ci_step(&mut ci, "abc", &runs, 20), CiNext::Wait);
        let runs: Vec<Value> = (0..4).map(|i| run(i, "completed", "success")).collect();
        assert_eq!(ci_step(&mut ci, "abc", &runs, 20), CiNext::Dispatch(4));
        ci.dispatched = 20;
        let runs: Vec<Value> = (0..20).map(|i| run(i, "completed", "success")).collect();
        assert_eq!(
            ci_step(&mut ci, "abc", &runs, 20),
            CiNext::Done(Outcome::Passed { runs: 20 })
        );
        let mut red = runs.clone();
        red[3] = run(3, "completed", "failure");
        assert!(matches!(
            ci_step(&mut ci, "abc", &red, 20),
            CiNext::Done(Outcome::Failed { failed: 1, .. })
        ));
    }

    #[test]
    fn ci_with_no_manual_start_reruns_the_heads_run() {
        let mut ci = CiRun {
            way: Some(CiWay::Reruns),
            run_id: 77,
            ..Default::default()
        };
        let r = |attempt: u64| json!({"id": 77, "status": "completed", "conclusion": "success", "run_attempt": attempt});
        for a in 1..3u64 {
            assert_eq!(ci_step(&mut ci, "abc", &[r(a)], 3), CiNext::Rerun(77));
        }
        assert_eq!(
            ci_step(&mut ci, "abc", &[r(3)], 3),
            CiNext::Done(Outcome::Passed { runs: 3 })
        );
    }

    #[test]
    fn the_local_app_comes_from_the_repositorys_own_script() {
        let pkg = r#"{"scripts": {"build": "next build", "dev": "next dev -p 4000", "test:e2e": "playwright test"}}"#;
        assert_eq!(
            local_app(pkg, None),
            Some(LocalApp {
                script: "dev".into(),
                port: 4000
            })
        );
        let vite = r#"{"scripts": {"dev": "vite"}}"#;
        assert_eq!(local_app(vite, None).map(|a| a.port), Some(5173));
        let cfg = "webServer: { command: 'npm run dev', url: 'http://localhost:8080' }";
        // The port the tests' own web server names wins over a default.
        assert_eq!(local_app(vite, Some(cfg)).map(|a| a.port), Some(8080));
        let plain = r#"{"scripts": {"start": "node server.js"}}"#;
        assert_eq!(local_app(plain, Some(cfg)).map(|a| a.port), Some(8080));
        assert_eq!(
            local_app(r#"{"scripts": {"lint": "eslint ."}}"#, None),
            None
        );
        let pre = local_prelude(&local_app(pkg, None).unwrap(), "npm").unwrap();
        assert!(pre.contains("npm run 'dev'") && pre.contains("127.0.0.1:4000"));
    }

    #[test]
    fn the_measured_count_wins_and_routes_that_never_reached_the_page_are_not_failures() {
        assert_eq!(repeat_count(20, None), 20);
        assert_eq!(repeat_count(20, Some(45)), 45);
        assert_eq!(repeat_count(20, Some(5000)), MAX_REPEAT);
        let mut p = Plan::new("abc1234def", &[TEST.to_string()], 20);
        p.record(
            Route::Preview,
            outcome_of(
                "CODERHELM_EGRESS_BLOCKED pr-7.preview-web.acme-books.example\n  20 failed\n",
                20,
            ),
            "t",
        );
        p.record(Route::Staging, outcome_of("  20 passed (40s)\n", 20), "t");
        assert_eq!(
            p.tally(),
            Tally {
                passed: 20,
                failed: 0,
                not_reached: 1
            }
        );
    }

    #[test]
    fn the_repeat_asked_is_read_from_the_finding() {
        assert_eq!(
            repeat_asked("Prove it with `--repeat-each=20 --retries=0`", 5),
            20
        );
        assert_eq!(repeat_asked("needs 30 repeat runs", 5), 30);
        assert_eq!(repeat_asked("prove it", 5), 5);
        assert!(asks_repeat("run it with --repeat-each=20"));
        let cmd = repeat_cmd(
            "e2e",
            "checkout.spec.ts",
            "adds a book",
            "https://staging.acme-books.example",
            20,
            "",
        )
        .unwrap();
        assert!(cmd.contains("--repeat-each=20 --retries=0"));
    }
}
