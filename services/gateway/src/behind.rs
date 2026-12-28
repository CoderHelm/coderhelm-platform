//! Work behind a request, kept inside its invocation.
//!
//! On Lambda the process is frozen as soon as the answer is out. A task
//! left running then (a `tokio::spawn` nobody waits for) sits frozen until
//! some later invocation thaws it, and everything it had in flight fails
//! then: calls time out, signatures are too old, and a failure read that
//! way once started the broker's wait and left Chat without GitHub. So
//! nothing a route starts outlives its request.
//!
//! A route that answers from a kept read and renews it behind the answer
//! hands the renewal to [`start`] (or [`start_once`], one at a time per
//! key). It starts at once, alongside the route. The request's [`scope`]
//! (the deadline middleware) answers when the route is done, after giving
//! what is still behind it up to [`BUDGET`] (never past the invocation's
//! own deadline) to finish. What doesn't finish in time is dropped there,
//! whole, never frozen: its kept read says it is old, and the next look
//! renews it again.
//!
//! Outside a request (a test, a tool) there is nothing to freeze: the work
//! runs on its own. On Lambda outside a request, it is dropped and said.

use std::collections::HashSet;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, LazyLock, Mutex};
use std::time::Duration;

use futures::stream::{FuturesUnordered, StreamExt};
use tokio::sync::Notify;

/// How long a request's answer may wait for the work still behind it once
/// the route is done: the kept reads' own budget for a live read.
pub const BUDGET: Duration = Duration::from_secs(12);

type Work = Pin<Box<dyn Future<Output = ()> + Send + 'static>>;

/// The work started behind one request.
#[derive(Default)]
struct Behind {
    inbox: Mutex<Vec<Work>>,
    woken: Notify,
}

impl Behind {
    fn take(&self) -> Vec<Work> {
        self.inbox
            .lock()
            .map(|mut v| std::mem::take(&mut *v))
            .unwrap_or_default()
    }
}

tokio::task_local! {
    static CURRENT: Arc<Behind>;
}

/// Whether this process is a Lambda function (frozen between invocations).
fn on_lambda() -> bool {
    std::env::var_os("AWS_LAMBDA_FUNCTION_NAME").is_some()
}

/// Runs `route` (one request) with the work started behind it: that work
/// runs alongside the route, and once the route is done it gets up to
/// `after` more to finish before the answer goes out, never past `latest`
/// (the invocation's own deadline, when there is one). What is left then is
/// dropped. Returns the route's answer.
pub async fn scope<F: Future>(
    after: Duration,
    latest: Option<tokio::time::Instant>,
    route: F,
) -> F::Output {
    let behind = Arc::new(Behind::default());
    CURRENT
        .scope(behind.clone(), async move {
            let mut running: FuturesUnordered<Work> = FuturesUnordered::new();
            let mut route = std::pin::pin!(route);
            let out = loop {
                running.extend(behind.take());
                tokio::select! {
                    biased;
                    out = &mut route => break out,
                    _ = running.next(), if !running.is_empty() => {}
                    _ = behind.woken.notified() => {}
                }
            };
            let until = (tokio::time::Instant::now() + after).min(
                latest.unwrap_or_else(|| tokio::time::Instant::now() + after),
            );
            loop {
                running.extend(behind.take());
                if running.is_empty() {
                    break;
                }
                tokio::select! {
                    biased;
                    _ = running.next() => {}
                    _ = behind.woken.notified() => {}
                    _ = tokio::time::sleep_until(until) => {
                        tracing::info!(
                            left = running.len(),
                            budget_ms = after.as_millis() as u64,
                            "Work behind the request did not finish in its budget; dropped, renewed by the next look"
                        );
                        break;
                    }
                }
            }
            out
        })
        .await
}

/// The future `make` gives, on the heap. A function that waits for another
/// holds the other's whole future, and a debug build keeps copies of it on
/// the stack, so a deep read made of large ones can use up a thread's 2 MiB.
/// `Box::pin(f())` still puts the future on the caller's stack first; here
/// only this short call ever has it there.
pub fn on_heap<F: Future>(make: impl FnOnce() -> F) -> Pin<Box<F>> {
    Box::pin(make())
}

/// Starts `work` behind the current request ([`scope`]). Outside a request
/// it runs on its own, except on Lambda, where it is dropped and said.
pub fn start<F>(work: F)
where
    F: Future<Output = ()> + Send + 'static,
{
    let mut work: Option<Work> = Some(Box::pin(work));
    let _ = CURRENT.try_with(|b| {
        if let (Ok(mut inbox), Some(w)) = (b.inbox.lock(), work.take()) {
            inbox.push(w);
            b.woken.notify_one();
        }
    });
    let Some(work) = work else {
        return;
    };
    if on_lambda() {
        tracing::warn!("Work started outside a request on Lambda would be frozen; dropped");
        return;
    }
    // Not on Lambda: nothing freezes the process, so it may run on its own.
    tokio::spawn(work);
}

/// The keys whose work is running on this instance.
static RUNNING: LazyLock<Mutex<HashSet<String>>> = LazyLock::new(Default::default);

/// Releases a key when its work ends, finished or dropped.
struct Held(String);

impl Drop for Held {
    fn drop(&mut self) {
        if let Ok(mut r) = RUNNING.lock() {
            r.remove(&self.0);
        }
    }
}

/// [`start`], unless the same `key` is already running on this instance.
/// Returns whether it started.
pub fn start_once<F>(key: String, work: F) -> bool
where
    F: Future<Output = ()> + Send + 'static,
{
    let started = RUNNING
        .lock()
        .map(|mut r| r.insert(key.clone()))
        .unwrap_or(false);
    if started {
        let held = Held(key);
        start(async move {
            let _held = held;
            work.await;
        });
    }
    started
}

/// Starts `work` behind the request and gives a way to wait for its
/// answer: a route that waits only briefly for a first read gets it if it
/// comes in time, and the read goes on behind the answer otherwise.
pub fn start_for<T, F>(work: F) -> tokio::sync::oneshot::Receiver<T>
where
    T: Send + 'static,
    F: Future<Output = T> + Send + 'static,
{
    let (tx, rx) = tokio::sync::oneshot::channel();
    start(async move {
        let _ = tx.send(work.await);
    });
    rx
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicU32, Ordering};

    /// Work started behind a request finishes before the request answers,
    /// alongside the route, never after it.
    #[tokio::test]
    async fn work_behind_a_request_finishes_inside_it() {
        let done = Arc::new(AtomicU32::new(0));
        let d = done.clone();
        let answer = scope(Duration::from_secs(2), None, async move {
            start(async move {
                tokio::time::sleep(Duration::from_millis(50)).await;
                d.fetch_add(1, Ordering::SeqCst);
            });
            "answered"
        })
        .await;
        assert_eq!(answer, "answered");
        assert_eq!(done.load(Ordering::SeqCst), 1, "finished before the answer");
    }

    /// Work runs alongside the route: a route slower than its work takes
    /// no longer for it.
    #[tokio::test]
    async fn work_runs_alongside_the_route() {
        let started = tokio::time::Instant::now();
        scope(Duration::from_secs(2), None, async {
            start(tokio::time::sleep(Duration::from_millis(200)));
            tokio::time::sleep(Duration::from_millis(200)).await;
        })
        .await;
        assert!(
            started.elapsed() < Duration::from_millis(380),
            "{:?}",
            started.elapsed()
        );
    }

    /// Past its budget the work is dropped whole, and its key is free for
    /// the next look; nothing is left running after the answer.
    #[tokio::test]
    async fn work_past_its_budget_is_dropped_never_left_running() {
        let done = Arc::new(AtomicU32::new(0));
        let d = done.clone();
        let key = "slow#fernway".to_string();
        let k = key.clone();
        scope(Duration::from_millis(50), None, async move {
            assert!(start_once(k.clone(), async move {
                tokio::time::sleep(Duration::from_secs(5)).await;
                d.fetch_add(1, Ordering::SeqCst);
            }));
            // One at a time per key.
            assert!(!start_once(k, async {}));
        })
        .await;
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(done.load(Ordering::SeqCst), 0);
        assert!(
            start_once(key, async {}),
            "the key was released when dropped"
        );
    }

    /// Work started by work behind the request is kept inside it too.
    #[tokio::test]
    async fn work_started_behind_work_is_kept_inside_the_request() {
        let done = Arc::new(AtomicU32::new(0));
        let d = done.clone();
        scope(Duration::from_secs(2), None, async move {
            start(async move {
                tokio::time::sleep(Duration::from_millis(20)).await;
                start(async move {
                    tokio::time::sleep(Duration::from_millis(20)).await;
                    d.fetch_add(1, Ordering::SeqCst);
                });
            });
        })
        .await;
        assert_eq!(done.load(Ordering::SeqCst), 1);
    }

    /// The invocation's deadline comes first: the answer never waits past
    /// it for work behind it.
    #[tokio::test]
    async fn the_invocations_deadline_bounds_the_wait() {
        let started = tokio::time::Instant::now();
        scope(
            Duration::from_secs(5),
            Some(started + Duration::from_millis(60)),
            async {
                start(tokio::time::sleep(Duration::from_secs(5)));
            },
        )
        .await;
        assert!(
            started.elapsed() < Duration::from_millis(500),
            "{:?}",
            started.elapsed()
        );
    }

    /// Every place in the gateway's own code (tests aside) that starts a
    /// task on its own, with why it can: work behind a request goes through
    /// this module, and a streamed answer's writer ends with its body.
    const ALLOWED: &[(&str, usize, &str)] = &[
        ("behind.rs", 1, "outside a request and off Lambda only"),
        (
            "routes/plans.rs",
            1,
            "writes the streamed answer; the body ends with it",
        ),
        (
            "routes/brain.rs",
            1,
            "writes the streamed answer; the body ends with it",
        ),
    ];

    /// The ways to start a task nobody waits for.
    const SPAWNS: &[&str] = &[
        "tokio::spawn(",
        "tokio::task::spawn(",
        "task::spawn(",
        "std::thread::spawn(",
        "thread::spawn(",
    ];

    /// The source with comments, string and char literals blanked (same
    /// length), so braces and words in them count for nothing.
    fn code_only(src: &str) -> Vec<u8> {
        let b = src.as_bytes();
        let mut out = b.to_vec();
        let mut i = 0;
        let blank = |out: &mut Vec<u8>, from: usize, to: usize| {
            for c in &mut out[from..to.min(b.len())] {
                if *c != b'\n' {
                    *c = b' ';
                }
            }
        };
        while i < b.len() {
            match b[i] {
                b'/' if b.get(i + 1) == Some(&b'/') => {
                    let end = src[i..].find('\n').map_or(b.len(), |n| i + n);
                    blank(&mut out, i, end);
                    i = end;
                }
                b'/' if b.get(i + 1) == Some(&b'*') => {
                    let end = src[i + 2..].find("*/").map_or(b.len(), |n| i + 2 + n + 2);
                    blank(&mut out, i, end);
                    i = end;
                }
                b'r' if matches!(b.get(i + 1), Some(b'"') | Some(b'#'))
                    && (i == 0 || !(b[i - 1].is_ascii_alphanumeric() || b[i - 1] == b'_')) =>
                {
                    let hashes = b[i + 1..].iter().take_while(|c| **c == b'#').count();
                    if b.get(i + 1 + hashes) != Some(&b'"') {
                        i += 1;
                        continue;
                    }
                    let close = format!("\"{}", "#".repeat(hashes));
                    let body = i + 2 + hashes;
                    let end = src[body..]
                        .find(&close)
                        .map_or(b.len(), |n| body + n + close.len());
                    blank(&mut out, i, end);
                    i = end;
                }
                b'"' => {
                    let mut j = i + 1;
                    while j < b.len() && b[j] != b'"' {
                        j += if b[j] == b'\\' { 2 } else { 1 };
                    }
                    blank(&mut out, i, j + 1);
                    i = j + 1;
                }
                // A char literal ('{', '\''), never a lifetime ('a).
                b'\'' if b.get(i + 2) == Some(&b'\'') => {
                    blank(&mut out, i, i + 3);
                    i += 3;
                }
                b'\'' if b.get(i + 1) == Some(&b'\\') => {
                    let end = src[i + 2..].find('\'').map_or(b.len(), |n| i + 2 + n + 1);
                    blank(&mut out, i, end);
                    i = end;
                }
                _ => i += 1,
            }
        }
        out
    }

    /// The code with every `#[cfg(test)]` item taken out, and the names of
    /// the modules declared test only (`#[cfg(test)] mod name;`).
    fn without_tests(src: &str) -> (String, Vec<String>) {
        let code = code_only(src);
        let text = String::from_utf8_lossy(&code).to_string();
        let mut out = text.clone().into_bytes();
        let mut test_mods = Vec::new();
        let mut from = 0;
        while let Some(at) = text[from..].find("#[cfg(test)]").map(|n| from + n) {
            let rest = &text[at..];
            let semi = rest.find(';');
            let brace = rest.find('{');
            let end = match (semi, brace) {
                (Some(sm), br) if br.is_none_or(|br| sm < br) => {
                    let decl = rest[..sm].trim_start_matches("#[cfg(test)]").trim();
                    if let Some(name) = decl
                        .split_whitespace()
                        .last()
                        .filter(|_| decl.contains("mod "))
                    {
                        test_mods.push(name.to_string());
                    }
                    at + sm + 1
                }
                (_, Some(br)) => {
                    let mut depth = 0usize;
                    let mut j = at + br;
                    let bytes = text.as_bytes();
                    while j < bytes.len() {
                        match bytes[j] {
                            b'{' => depth += 1,
                            b'}' => {
                                depth -= 1;
                                if depth == 0 {
                                    break;
                                }
                            }
                            _ => {}
                        }
                        j += 1;
                    }
                    j + 1
                }
                _ => text.len(),
            };
            for c in &mut out[at..end.min(text.len())] {
                if *c != b'\n' {
                    *c = b' ';
                }
            }
            from = end.min(text.len());
        }
        (String::from_utf8_lossy(&out).to_string(), test_mods)
    }

    fn rust_files(dir: &std::path::Path, out: &mut Vec<std::path::PathBuf>) {
        for e in std::fs::read_dir(dir).unwrap().flatten() {
            let p = e.path();
            if p.is_dir() {
                rust_files(&p, out);
            } else if p.extension().is_some_and(|x| x == "rs") {
                out.push(p);
            }
        }
    }

    /// A route that starts work nobody waits for leaves it to be frozen
    /// with the Lambda once the answer is out, and fail when it thaws. This
    /// fails on any such start in the gateway's own code that isn't one of
    /// [`ALLOWED`].
    #[test]
    fn no_gateway_route_starts_work_left_behind_its_answer() {
        let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
        let mut files = Vec::new();
        rust_files(&root, &mut files);
        files.sort();
        // Modules declared test only, as the paths they are read from.
        let mut test_only: Vec<std::path::PathBuf> = Vec::new();
        let mut kept: Vec<(String, String)> = Vec::new();
        for f in &files {
            let src = std::fs::read_to_string(f).unwrap();
            let (code, mods) = without_tests(&src);
            let stem = f.file_stem().unwrap().to_string_lossy().to_string();
            let dir = if stem == "main" || stem == "mod" {
                f.parent().unwrap().to_path_buf()
            } else {
                f.parent().unwrap().join(&stem)
            };
            for m in mods {
                test_only.push(dir.join(format!("{m}.rs")));
                test_only.push(dir.join(&m));
            }
            let rel = f
                .strip_prefix(&root)
                .unwrap()
                .to_string_lossy()
                .replace('\\', "/");
            kept.push((rel, code));
        }
        let is_test = |rel: &str| {
            let p = root.join(rel);
            test_only.iter().any(|t| p == *t || p.starts_with(t))
        };
        assert!(is_test("fake_aws.rs"), "test-only modules are found");
        let mut found: Vec<(String, usize)> = Vec::new();
        let mut where_: Vec<String> = Vec::new();
        for (rel, code) in &kept {
            if is_test(rel) {
                continue;
            }
            let mut n = 0;
            for (line_no, line) in code.lines().enumerate() {
                for sp in SPAWNS {
                    let mut at = 0;
                    while let Some(k) = line[at..].find(sp) {
                        let pos = at + k;
                        // `tokio::spawn(` also holds `::spawn(`: counted once,
                        // at its longest name.
                        let longer = SPAWNS.iter().any(|o| {
                            o.len() > sp.len()
                                && o.ends_with(sp)
                                && pos >= o.len() - sp.len()
                                && line.get(pos - (o.len() - sp.len())..pos + sp.len()) == Some(*o)
                        });
                        if !longer {
                            n += 1;
                            where_.push(format!("{rel}:{}", line_no + 1));
                        }
                        at = pos + sp.len();
                    }
                }
            }
            if n > 0 {
                found.push((rel.clone(), n));
            }
        }
        let mut allowed: Vec<(String, usize)> = ALLOWED
            .iter()
            .map(|(f, n, _)| (f.to_string(), *n))
            .collect();
        allowed.sort();
        found.sort();
        assert_eq!(
            found,
            allowed,
            "work started with nobody waiting for it ({}): start it behind the request \
             with `behind::start` (or `start_once`, `start_for`) so it finishes inside it",
            where_.join(", ")
        );
    }

    #[test]
    fn the_scan_reads_code_never_comments_or_strings() {
        let src = "fn a() { let s = \"tokio::spawn( { \"; // tokio::spawn(\n let c = '{'; }\n\
                   #[cfg(test)]\nmod t { fn b() { tokio::spawn(async {}); } }\n\
                   #[cfg(test)]\nmod flows;\nfn c() { tokio::spawn(x); }\n";
        let (code, mods) = without_tests(src);
        assert_eq!(mods, vec!["flows".to_string()]);
        let (_, only_decls) = without_tests("#[cfg(test)]\nmod a_flows;\npub mod b;\n");
        assert_eq!(only_decls, vec!["a_flows".to_string()]);
        assert_eq!(code.matches("tokio::spawn(").count(), 1);
        assert!(code.contains("fn c()"));
    }

    /// A route that waits briefly for a first read gets it in time.
    #[tokio::test]
    async fn a_brief_wait_gets_the_read_when_it_comes_in_time() {
        let got = scope(Duration::from_secs(1), None, async {
            let rx = start_for(async {
                tokio::time::sleep(Duration::from_millis(10)).await;
                7
            });
            tokio::time::timeout(Duration::from_secs(1), rx).await
        })
        .await;
        assert_eq!(got.ok().and_then(Result::ok), Some(7));
    }
}
