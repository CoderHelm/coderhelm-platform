//! Every model call CoderHelm makes is metered and asks the team's token
//! limit first: this test fails the build when one doesn't.
//!
//! It scans `services/**/*.rs`, `lambda/**/*.py` and every JavaScript or
//! TypeScript source in the repository for the ways a model is called (the
//! Anthropic Messages endpoint, Bedrock `invoke_model` / `converse` /
//! `converse_stream`, `InvokeModel`, the Bedrock runtime client, the
//! Anthropic SDKs). Each match must be in one of the metered helper files
//! below, and the function it sits in must both record the call (one of
//! that language's meter calls) and ask the limit before it (one of the
//! admit calls). A new raw call anywhere else, or a helper whose meter or
//! limit check is removed, fails here. Test modules (`#[cfg(test)]` to the
//! end of a Rust file, `tests` directories, `*.test.*` files) talk to local
//! fake servers and are not scanned.

use std::path::{Path, PathBuf};

/// The only files allowed to call a model, each a metered helper.
const METERED_HELPERS: &[&str] = &[
    // The one streamed, metered, limit-checked path for the Anthropic API
    // and Bedrock: `send_metered`, `open_metered`, `send_bedrock_metered`,
    // `open_bedrock_metered`. Defines `MESSAGES_URL`.
    "services/common/src/model_stream.rs",
    // The worker's Anthropic client (every run, review and agent call).
    "services/worker/src/agent/anthropic.rs",
    // The gateway's plan chat, brain chat and setup probe calls.
    "services/gateway/src/model_call.rs",
    // Titan embeddings (CoderHelm's own cost).
    "services/common/src/embed.rs",
    // The log analyzer lambda's Anthropic and Bedrock calls.
    "lambda/log-analyzer/usage.py",
];

/// Helpers whose calls are billed to CoderHelm, never to a team, so no
/// team limit applies (they are still metered, under `coderhelm#`).
const UNGATED_HELPERS: &[&str] = &["services/common/src/embed.rs"];

/// Model calls that are not CoderHelm's and have nothing to meter into:
/// file, and why.
const NOT_METERED: &[(&str, &str)] = &[
    (
        "installer/lib/checks.mjs",
        "the installer's one-token key and Bedrock checks, run on the installing \
         admin's machine with the admin's own key or AWS login, before the \
         install (and its analytics table) exists",
    ),
    (
        "services/worker/src/replay_local.rs",
        "test code only: the local stand-in a replayed run's model calls reach, \
         which counts them and calls no model",
    ),
];

/// What a model call looks like in source.
const RUST_CALLS: &[&str] = &[
    "/v1/messages",
    "MESSAGES_URL",
    ".invoke_model(",
    ".invoke_model_with_response_stream(",
    ".converse(",
    ".converse_stream(",
    "InvokeModel",
];
const PY_CALLS: &[&str] = &[
    "/v1/messages",
    ".invoke_model(",
    ".invoke_model_with_response_stream(",
    ".converse(",
    ".converse_stream(",
    "InvokeModel",
    "bedrock-runtime",
    "import anthropic",
    "from anthropic",
];
const JS_CALLS: &[&str] = &[
    "/v1/messages",
    "bedrock-runtime",
    "InvokeModelCommand",
    "InvokeModelWithResponseStreamCommand",
    "ConverseCommand",
    "ConverseStreamCommand",
    // The Anthropic SDKs (not MCP servers that happen to be published
    // under the same scope).
    "@anthropic-ai/sdk",
    "@anthropic-ai/bedrock-sdk",
    "@anthropic-ai/vertex-sdk",
    "@anthropic-ai/foundry-sdk",
    "@anthropic-ai/claude-agent-sdk",
    "@anthropic-ai/claude-code",
];

/// What recording a call looks like, per language.
const RUST_METERS: &[&str] = &[
    "send_metered(",
    "open_metered(",
    "send_bedrock_metered(",
    "open_bedrock_metered(",
    "InFlight::new(",
    ".record_call(",
    "meter.record(",
];
const PY_METERS: &[&str] = &["record_call(", "_record_attempt("];

/// What asking the limit looks like (the metered senders ask it themselves).
const RUST_ADMITS: &[&str] = &[
    ".admit(",
    "send_metered(",
    "open_metered(",
    "send_bedrock_metered(",
    "open_bedrock_metered(",
];
const PY_ADMITS: &[&str] = &["admit("];

fn root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../..")
}

fn walk(dir: &Path, ext: &str, out: &mut Vec<PathBuf>) {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return;
    };
    for e in entries.flatten() {
        let p = e.path();
        let name = p.file_name().and_then(|n| n.to_str()).unwrap_or("");
        if p.is_dir() {
            if matches!(
                name,
                "target" | "node_modules" | "__pycache__" | "tests" | "test" | ".git" | "cdk.out"
            ) {
                continue;
            }
            walk(&p, ext, out);
        } else if p.extension().is_some_and(|x| x == ext) && !name.contains(".test.") {
            out.push(p);
        }
    }
}

/// True when `line` starts a function in this language.
fn starts_fn(line: &str, py: bool) -> bool {
    let t = line.trim_start();
    if py {
        return t.starts_with("def ") || t.starts_with("async def ");
    }
    let t = t
        .trim_start_matches("pub(crate) ")
        .trim_start_matches("pub ")
        .trim_start_matches("async ");
    t.starts_with("fn ")
}

/// The language of a source file by its name.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Lang {
    Rust,
    Py,
    Js,
}

fn lang_of(rel: &str) -> Lang {
    if rel.ends_with(".rs") {
        Lang::Rust
    } else if rel.ends_with(".py") {
        Lang::Py
    } else {
        Lang::Js
    }
}

/// Problems in one file's source: a model call outside a metered helper, or
/// a call in a helper whose function records nothing or never asks the
/// limit.
pub fn check_source(rel: &str, src: &str) -> Vec<String> {
    let lang = lang_of(rel);
    let py = lang == Lang::Py;
    let (calls, meters, admits) = match lang {
        Lang::Rust => (RUST_CALLS, RUST_METERS, RUST_ADMITS),
        Lang::Py => (PY_CALLS, PY_METERS, PY_ADMITS),
        Lang::Js => (JS_CALLS, &[][..], &[][..]),
    };
    if NOT_METERED.iter().any(|(f, _)| *f == rel) {
        return Vec::new();
    }
    let allowed = METERED_HELPERS.contains(&rel);
    let gated = !UNGATED_HELPERS.contains(&rel);
    let mut lines: Vec<&str> = src.lines().collect();
    // A Rust file's test module runs against local fake servers.
    if lang == Lang::Rust {
        if let Some(t) = lines.iter().position(|l| l.trim() == "#[cfg(test)]") {
            lines.truncate(t);
        }
    }
    let mut problems = Vec::new();
    for (i, line) in lines.iter().enumerate() {
        let code = line.trim_start();
        if code.starts_with("//") || code.starts_with('#') || code.starts_with('*') {
            continue;
        }
        // Naming the endpoint constant in an import is not a call.
        if lang == Lang::Rust && code.starts_with("use ") {
            continue;
        }
        let Some(pat) = calls.iter().find(|p| line.contains(*p)) else {
            continue;
        };
        if !allowed || lang == Lang::Js {
            problems.push(format!(
                "{rel}:{}: `{pat}` is a model call outside a metered helper; call the helper instead",
                i + 1
            ));
            continue;
        }
        // The endpoint's one definition.
        if rel == "services/common/src/model_stream.rs"
            && code.starts_with("pub const MESSAGES_URL")
        {
            continue;
        }
        let start = (0..=i).rev().find(|&j| starts_fn(lines[j], py));
        let Some(start) = start else {
            problems.push(format!(
                "{rel}:{}: `{pat}` sits outside any function; use it inside the metered function",
                i + 1
            ));
            continue;
        };
        let end = (i + 1..lines.len())
            .find(|&j| starts_fn(lines[j], py))
            .unwrap_or(lines.len());
        let body = lines[start..end].join("\n");
        if !meters.iter().any(|m| body.contains(m)) {
            problems.push(format!(
                "{rel}:{}: `{pat}` in `{}` records nothing (expected one of {meters:?})",
                i + 1,
                lines[start].trim()
            ));
        }
        if gated && !admits.iter().any(|m| body.contains(m)) {
            problems.push(format!(
                "{rel}:{}: `{pat}` in `{}` never asks the token limit (expected one of {admits:?})",
                i + 1,
                lines[start].trim()
            ));
        }
    }
    problems
}

#[test]
fn every_model_call_is_in_a_metered_helper_that_records_it() {
    let root = root();
    let mut files = Vec::new();
    walk(&root.join("services"), "rs", &mut files);
    walk(&root.join("lambda"), "py", &mut files);
    let rust_and_py = files.len();
    for ext in ["js", "mjs", "cjs", "ts", "tsx"] {
        walk(&root, ext, &mut files);
    }
    assert!(rust_and_py > 50, "found the sources ({rust_and_py})");
    assert!(files.len() > rust_and_py + 20, "found the JS/TS sources");
    let mut problems = Vec::new();
    let mut seen_helpers = Vec::new();
    for f in files {
        let rel = f
            .strip_prefix(&root)
            .unwrap()
            .to_string_lossy()
            .replace('\\', "/");
        if rel == "services/common/src/model_call_sites.rs" {
            continue;
        }
        if METERED_HELPERS.contains(&rel.as_str()) {
            seen_helpers.push(rel.clone());
        }
        let src = std::fs::read_to_string(&f).unwrap();
        problems.extend(check_source(&rel, &src));
    }
    for (f, _) in NOT_METERED {
        assert!(root.join(f).exists(), "{f} is gone; update the list");
    }
    for h in METERED_HELPERS {
        assert!(
            seen_helpers.iter().any(|s| s == h),
            "{h} is gone; update the list"
        );
    }
    assert!(
        problems.is_empty(),
        "unmetered model calls:\n{}",
        problems.join("\n")
    );
}

/// Files that may build a call record or write the usage counters: the one
/// recorder (`usage.rs`), the stream that fills a record from a reply, and
/// Titan's record. Everything else records through them, so every call is
/// counted under a feature and, when it has one, a run or subject. That the
/// feature is never `other` is held by the tests at the end of this file.
const RECORDER_FILES: &[&str] = &[
    "services/common/src/usage.rs",
    "services/common/src/model_stream.rs",
    "services/common/src/embed.rs",
    "services/common/src/token_watch.rs",
];

/// Problems in one file: it writes the usage counters or builds a call
/// record on its own, outside the recorder.
pub fn check_recorder(rel: &str, src: &str) -> Vec<String> {
    // The incident cases are test code from their first line.
    if RECORDER_FILES.contains(&rel)
        || rel == "services/common/src/model_call_sites.rs"
        || rel.contains("/passes/incidents/")
    {
        return Vec::new();
    }
    let mut lines: Vec<&str> = src.lines().collect();
    if let Some(t) = lines.iter().position(|l| l.trim() == "#[cfg(test)]") {
        lines.truncate(t);
    }
    let mut problems = Vec::new();
    for (i, line) in lines.iter().enumerate() {
        let code = line.trim_start();
        if code.starts_with("//") {
            continue;
        }
        for pat in [
            "usage::add_expression(",
            "usage::record_expression(",
            "usage::hour_expression(",
            "usage::own_add_expression(",
            "CallRecord {",
        ] {
            if line.contains(pat) {
                problems.push(format!(
                    "{rel}:{}: `{pat}` writes or builds usage outside the recorder; call `UsageMeter::record` / `record_call`",
                    i + 1
                ));
            }
        }
    }
    problems
}

#[test]
fn every_call_is_counted_by_the_one_recorder_under_a_feature() {
    let root = root();
    let mut files = Vec::new();
    walk(&root.join("services"), "rs", &mut files);
    let mut problems = Vec::new();
    for f in files {
        let rel = f
            .strip_prefix(&root)
            .unwrap()
            .to_string_lossy()
            .replace('\\', "/");
        let src = std::fs::read_to_string(&f).unwrap();
        problems.extend(check_recorder(&rel, &src));
    }
    assert!(
        problems.is_empty(),
        "usage written outside the recorder:\n{}",
        problems.join("\n")
    );
    // The recorder itself: a call with no feature is still counted, and
    // counted as unattributed; every call lands on its hour row with its
    // subject; the call's feature is always a field of the record.
    let usage = std::fs::read_to_string(root.join("services/common/src/usage.rs")).unwrap();
    for needle in [
        "UNATTRIBUTED_COST",
        "hour_expression(rec, recovered)",
        "pub feature: String,",
        "pub subject: String,",
    ] {
        assert!(usage.contains(needle), "the recorder lost `{needle}`");
    }
}

#[test]
fn usage_written_outside_the_recorder_fails() {
    let src = "fn f() {\n    let r = CallRecord { call_id: String::new() };\n}\n";
    assert_eq!(
        check_recorder("services/worker/src/x.rs", src).len(),
        1,
        "a hand-built record is refused"
    );
    assert!(check_recorder("services/common/src/usage.rs", src).is_empty());
}

#[test]
fn a_raw_call_outside_the_helpers_fails() {
    let src =
        "async fn sneaky(c: &Client) {\n    c.invoke_model().model_id(\"x\").send().await;\n}\n";
    assert_eq!(
        check_source("services/worker/src/passes/x.rs", src).len(),
        1
    );
    let src = "def f():\n    urlopen('https://api.anthropic.com/v1/messages')\n";
    assert_eq!(check_source("lambda/log-analyzer/handler.py", src).len(), 1);
}

#[test]
fn a_helper_whose_meter_call_is_removed_fails() {
    let metered = "pub async fn embed(c: &Client, meter: &UsageMeter) {\n    let out = c.invoke_model().send().await;\n    meter.record_call(rec).await;\n}\n";
    assert!(check_source("services/common/src/embed.rs", metered).is_empty());
    let unmetered = metered.replace("    meter.record_call(rec).await;\n", "");
    assert_eq!(
        check_source("services/common/src/embed.rs", &unmetered).len(),
        1
    );
}

#[test]
fn a_team_call_that_never_asks_the_limit_fails() {
    let ok = "async fn start(c: &Client, meter: &UsageMeter) {\n    meter.admit().await?;\n    c.invoke_model_with_response_stream().send().await;\n    let f = InFlight::new(meter, m, None, 0);\n}\n";
    let rel = "services/common/src/model_stream.rs";
    assert!(check_source(rel, ok).is_empty());
    let unchecked = ok.replace("    meter.admit().await?;\n", "");
    let p = check_source(rel, &unchecked);
    assert_eq!(p.len(), 1, "{p:?}");
    assert!(p[0].contains("never asks the token limit"));
    // A Python helper the same way.
    let py = "def call(client):\n    admit(client, t, team)\n    urlopen('https://api.anthropic.com/v1/messages')\n    _record_attempt(client)\n";
    assert!(check_source("lambda/log-analyzer/usage.py", py).is_empty());
    let py = py.replace("    admit(client, t, team)\n", "");
    assert_eq!(check_source("lambda/log-analyzer/usage.py", &py).len(), 1);
}

#[test]
fn any_messages_url_or_sdk_counts_as_a_call() {
    // A URL built from a base, not the literal host.
    let src = "async fn f(base: &str) {\n    http.post(format!(\"{base}/v1/messages\"));\n}\n";
    assert_eq!(
        check_source("services/worker/src/passes/x.rs", src).len(),
        1
    );
    let src = "async fn f() {\n    http.post(common::model_stream::MESSAGES_URL);\n}\n";
    assert_eq!(
        check_source("services/gateway/src/routes/x.rs", src).len(),
        1
    );
    let py = "import anthropic\n";
    assert_eq!(check_source("lambda/updater/handler.py", py).len(), 1);
    let js = "import Anthropic from \"@anthropic-ai/sdk\";\n";
    assert_eq!(check_source("plugins/x/handler.mjs", js).len(), 1);
    let js = "await sh(\"aws\", [\"bedrock-runtime\", \"converse\"]);\n";
    assert_eq!(check_source("selfhost/launch/x.mjs", js).len(), 1);
    // A test module's fake server is not a call.
    let src = "fn real() {}\n#[cfg(test)]\nmod tests {\n    fn t() { let u = format!(\"http://{a}/v1/messages\"); }\n}\n";
    assert!(check_source("services/common/src/model_retry.rs", src).is_empty());
}

// ── Every call has a feature ───────────────────────────────────────────────
//
// A call with no feature shows as "Other" on the usage page, which tells a
// person nothing. The feature is set where work enters: a queued message
// (`WorkerMessage::usage_feature`), a direct call of the worker
// (`handle_event`), each gateway call (its `feature_tag`). A spawned task
// leaves that scope, so one that calls a model must set its own.

/// Files whose spawned tasks call no model, and what they do instead.
const SPAWNS_WITHOUT_A_CALL: &[(&str, &str)] = &[
    (
        "services/worker/src/passes/run_stop.rs",
        "reads the run's status and cancel epoch every few seconds; the work it stops runs outside the spawn",
    ),
    (
        "services/worker/src/passes/plan_wake.rs",
        "sends the refused model key email off the run's path",
    ),
    (
        "services/common/src/billing/counter.rs",
        "counts a finished build's seconds",
    ),
    (
        "services/common/src/billing/gate.rs",
        "counts a run or review and records a GitHub account link",
    ),
    (
        "services/common/src/model_stream.rs",
        "writes a dropped call's record",
    ),
    (
        "services/common/src/repo_reach.rs",
        "writes what was read of a repository",
    ),
    (
        "services/common/src/app_map_use.rs",
        "writes one use of the app map",
    ),
    (
        "services/worker/src/passes/implement.rs",
        "writes a run's progress notes",
    ),
    (
        "services/worker/src/passes/review_activity.rs",
        "writes a review's live steps",
    ),
    (
        "services/worker/src/passes/mod.rs",
        "frees a run's writer slot",
    ),
    (
        "services/worker/src/replay_local.rs",
        "test code only: the local servers a replayed run talks to",
    ),
];

/// The source without its test module.
fn shipped(src: &str) -> Vec<&str> {
    let mut lines: Vec<&str> = src.lines().collect();
    if let Some(t) = lines.iter().position(|l| l.trim() == "#[cfg(test)]") {
        lines.truncate(t);
    }
    lines
}

/// Problems in one Rust file: work it names `other`, or a spawned task that
/// leaves its feature behind and is not known to call no model.
pub fn check_features(rel: &str, src: &str) -> Vec<String> {
    // Where `other` is defined and read back, and this file.
    const READERS: &[&str] = &[
        "services/common/src/usage.rs",
        "services/common/src/token_watch.rs",
        "services/common/src/model_stream.rs",
        "services/common/src/spend_view.rs",
        "services/common/src/model_call_sites.rs",
        "services/gateway/src/routes/usage_where.rs",
    ];
    let test_code = ["/passes/incidents/", "/tests/", "/tests.rs", "/fake_aws.rs"];
    if test_code.iter().any(|t| rel.contains(t)) {
        return Vec::new();
    }
    let lines = shipped(src);
    let mut problems = Vec::new();
    for (i, line) in lines.iter().enumerate() {
        let code = line.trim_start();
        if code.starts_with("//") {
            continue;
        }
        if !READERS.contains(&rel) && (line.contains("feature::OTHER") || line.contains("f::OTHER"))
        {
            // `work_kind::OTHER` is a group on a chart, not a feature.
            problems.push(format!(
                "{rel}:{}: names the feature `other`; give the work its own feature",
                i + 1
            ));
        }
        // The gateway passes the feature with every call (below).
        if rel.starts_with("services/gateway/") {
            continue;
        }
        let spawns = ["tokio::spawn(", "rt.spawn(", "JoinSet", "spawn_local("]
            .iter()
            .any(|p| line.contains(p));
        if !spawns || SPAWNS_WITHOUT_A_CALL.iter().any(|(f, _)| *f == rel) {
            continue;
        }
        let end = (i + 15).min(lines.len());
        if !lines[i..end].iter().any(|l| l.contains("with_feature(")) {
            problems.push(format!(
                "{rel}:{}: a spawned task loses its feature; wrap its work in `usage::with_feature`, \
                 or list the file in SPAWNS_WITHOUT_A_CALL if it calls no model",
                i + 1
            ));
        }
    }
    problems
}

/// Problems in the worker's entry point: a kind of direct call whose work
/// runs outside any feature.
pub fn check_entry(src: &str) -> Vec<String> {
    let Some(body) = src
        .split("async fn handle_event(")
        .nth(1)
        .and_then(|s| s.split("\nasync fn ").next())
    else {
        return vec!["worker main.rs: no `handle_event`".into()];
    };
    body.split("payload.get(\"")
        .skip(1)
        .filter_map(|branch| {
            let name = branch.split('"').next().unwrap_or("");
            // `health` sends an empty batch: nothing runs.
            (name != "health" && !branch.contains("with_feature(")).then(|| {
                format!("worker main.rs: `{name}` runs outside any feature (`usage::with_feature`)")
            })
        })
        .collect()
}

#[test]
fn no_model_call_is_made_without_a_feature() {
    let root = root();
    let mut files = Vec::new();
    walk(&root.join("services"), "rs", &mut files);
    let mut problems = Vec::new();
    for f in &files {
        let rel = f
            .strip_prefix(&root)
            .unwrap()
            .to_string_lossy()
            .replace('\\', "/");
        let src = std::fs::read_to_string(f).unwrap();
        problems.extend(check_features(&rel, &src));
    }
    let main = std::fs::read_to_string(root.join("services/worker/src/main.rs")).unwrap();
    problems.extend(check_entry(&main));
    assert!(
        main.contains("let feature = message.usage_feature();"),
        "a queued message is no longer handled under its feature"
    );
    // Every function of the gateway that sends a call sets its feature.
    let gw = std::fs::read_to_string(root.join("services/gateway/src/model_call.rs")).unwrap();
    for (i, chunk) in gw
        .split("async fn ")
        .enumerate()
        .filter(|(_, c)| c.contains("_metered("))
    {
        if i > 0 && !chunk.contains("with_feature(") {
            let name = chunk.split('(').next().unwrap_or("");
            problems.push(format!("gateway model_call.rs: `{name}` sets no feature"));
        }
    }
    for (f, _) in SPAWNS_WITHOUT_A_CALL {
        assert!(root.join(f).exists(), "{f} is gone; update the list");
    }
    assert!(
        problems.is_empty(),
        "model calls with no feature:\n{}",
        problems.join("\n")
    );
}

/// Every message the queues carry names a feature that has a label.
#[test]
fn every_queued_message_names_a_feature() {
    use crate::usage::feature;
    let contract: serde_json::Value =
        serde_json::from_str(include_str!("../contract/worker_messages.json")).unwrap();
    let mut seen = 0;
    for (from, samples) in contract.as_object().unwrap() {
        let Some(samples) = samples.as_object() else {
            continue;
        };
        for (name, sample) in samples {
            let Ok(m) = serde_json::from_value::<crate::messages::WorkerMessage>(sample.clone())
            else {
                continue;
            };
            seen += 1;
            let f = m.usage_feature();
            assert_ne!(f, feature::OTHER, "{from}.{name} names no feature");
            assert!(
                feature::LABELS.iter().any(|(k, _)| *k == f),
                "{from}.{name}: feature `{f}` has no label"
            );
        }
    }
    assert!(seen > 40, "read the sample messages ({seen})");
}

/// A feature added to `usage::feature` without a name people can read fails.
#[test]
fn every_feature_has_a_label() {
    use crate::usage::feature;
    let usage = std::fs::read_to_string(root().join("services/common/src/usage.rs")).unwrap();
    let module = usage
        .split("pub mod feature {")
        .nth(1)
        .and_then(|m| m.split("\n}").next())
        .unwrap();
    let keys: Vec<&str> = module
        .lines()
        .filter(|l| l.trim_start().starts_with("pub const ") && l.contains(": &str = "))
        .filter_map(|l| l.split('"').nth(1))
        .collect();
    assert!(keys.len() > 20, "found the features ({})", keys.len());
    for k in &keys {
        assert!(
            feature::LABELS.iter().any(|(f, _)| f == k),
            "feature `{k}` has no label in usage::feature::LABELS"
        );
    }
    assert_eq!(feature::LABELS.len(), keys.len());
    for (k, label) in feature::LABELS {
        assert!(
            label.starts_with(|c: char| c.is_uppercase()) && !label.contains('_'),
            "{k}: `{label}`"
        );
    }
    assert_eq!(feature::label("reward_judge"), "Reward judge");
    // A newer build's feature still reads as words.
    assert_eq!(feature::label("new_thing"), "New thing");
}

#[test]
fn a_call_site_with_no_feature_fails_the_check() {
    let rel = "services/worker/src/passes/x.rs";
    let spawned = "fn f() {\n    tokio::spawn(async move { converse().await });\n}\n";
    assert_eq!(check_features(rel, spawned).len(), 1);
    let named = "fn f() {\n    tokio::spawn(with_feature(feature::RUN, converse()));\n}\n";
    assert!(check_features(rel, named).is_empty());
    let other = "fn f() {\n    with_feature(feature::OTHER, converse());\n}\n";
    assert_eq!(check_features(rel, other).len(), 1);
    let entry = "async fn handle_event() {\n    if payload.get(\"health\").is_some() {\n    } else if let Some(r) = payload.get(\"model_check\") {\n        run(r).await\n    }\n}\n\nasync fn health() {}\n";
    let p = check_entry(entry);
    assert_eq!(p.len(), 1, "{p:?}");
    assert!(p[0].contains("model_check"));
}
