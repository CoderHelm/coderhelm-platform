//! What For you keeps between loads, in the settings table, so every
//! gateway instance sees it (a page load reaches several instances at once,
//! and most of them had never read anything before).
//!
//! A kept read carries when it was made. A read newer than [`FRESH_SECS`] is
//! used as it is. An older one, up to [`USABLE_SECS`], is still shown at
//! once with its age, and the page asks again for a fresh read right after
//! (`?fresh=1`): nothing waits on Jira or on Navigator to paint. A read a
//! webhook has touched is marked `dirty` and counts as older than fresh
//! until it is made again; one nobody could make again stays shown with its
//! age, never passed off as new.
//!
//! [`KeptHttp`] puts this under the Jira app's answers (the person's sprint
//! and the tickets that mention them): the reads that decide how long the
//! page takes. A call that doesn't answer within [`LIVE_BUDGET`] gives way to
//! the kept answer, or to an error the page words ("Jira didn't answer in
//! time").

use std::sync::Mutex;
use std::time::Duration;

use aws_sdk_dynamodb::types::AttributeValue;
use common::mcp_remote::http::{Http, HttpError, HttpRequest, HttpResponse};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use tracing::warn;

use crate::AppState;

/// Settings-table sort keys: `FYCACHE#<kind>#<name>`.
pub const PREFIX: &str = "FYCACHE#";
/// A kept read this young is used without asking again.
pub const FRESH_SECS: i64 = 45;
/// A kept read this young may still be shown (with its age).
pub const USABLE_SECS: i64 = 1800;
/// How long one outside call may take before the page goes on without it.
pub const LIVE_BUDGET: Duration = Duration::from_millis(2500);
/// The most a kept answer may weigh (a row is 400 KB at most).
const MAX_DOC_BYTES: usize = 250_000;
/// A kept row is deleted by the table this long after it was made.
const EXPIRE_SECS: i64 = 6 * 3600;
/// The longest a store call may take: a slow table never holds the page.
const STORE_BUDGET: Duration = Duration::from_millis(1500);

/// The kinds of kept reads.
pub const KIND_HTTP: &str = "http";
pub const KIND_STUCK: &str = "stuck";
/// Navigator's own finished answers, kept so every instance serves them.
pub const KIND_NAV: &str = "nav";
/// A person's signals (the team's red branches, deploys, owners, asks), made
/// in the background and only read by a page load.
pub const KIND_SIG: &str = "sig";
/// A person's whole For you page, with its version.
pub const KIND_PAGE: &str = "page";
/// The team's Jira boards (Navigator's board list).
pub const KIND_BOARDS: &str = "boards";

fn now() -> i64 {
    chrono::Utc::now().timestamp()
}

fn sk(kind: &str, name: &str) -> String {
    format!("{PREFIX}{kind}#{name}")
}

/// One kept read.
#[derive(Debug, Clone)]
pub struct Kept {
    pub doc: Value,
    /// When it was made (unix seconds).
    pub at: i64,
    /// A webhook touched what it rests on since.
    pub dirty: bool,
}

impl Kept {
    pub fn age(&self, t: i64) -> i64 {
        (t - self.at).max(0)
    }
    pub fn fresh(&self, t: i64) -> bool {
        !self.dirty && self.age(t) < FRESH_SECS
    }
    pub fn usable(&self, t: i64) -> bool {
        self.age(t) < USABLE_SECS
    }
}

/// The kept read of `kind` for `name` (a person, or a request's hash).
pub async fn get(state: &AppState, team: &str, kind: &str, name: &str) -> Option<Kept> {
    let r = tokio::time::timeout(
        STORE_BUDGET,
        state
            .dynamo
            .get_item()
            .table_name(&state.config.settings_table_name)
            .key("pk", AttributeValue::S(team.into()))
            .key("sk", AttributeValue::S(sk(kind, name)))
            .send(),
    )
    .await
    .ok()?
    .ok()?;
    let item = r.item?;
    let doc = item
        .get("doc")
        .and_then(|d| d.as_s().ok())
        .and_then(|d| serde_json::from_str(d).ok())?;
    let at = item
        .get("at")
        .and_then(|n| n.as_n().ok())
        .and_then(|n| n.parse().ok())?;
    let dirty = item
        .get("dirty")
        .and_then(|b| b.as_bool().ok())
        .copied()
        .unwrap_or(false);
    Some(Kept { doc, at, dirty })
}

/// Keeps a read, made now. A failure only costs the next load a fresh read.
pub async fn put(state: &AppState, team: &str, kind: &str, name: &str, doc: &Value) {
    let Ok(text) = serde_json::to_string(doc) else {
        return;
    };
    if text.len() > MAX_DOC_BYTES {
        return;
    }
    let t = now();
    let sent = tokio::time::timeout(
        STORE_BUDGET,
        state
            .dynamo
            .put_item()
            .table_name(&state.config.settings_table_name)
            .item("pk", AttributeValue::S(team.into()))
            .item("sk", AttributeValue::S(sk(kind, name)))
            .item("doc", AttributeValue::S(text))
            .item("at", AttributeValue::N(t.to_string()))
            .item("ttl", AttributeValue::N((t + EXPIRE_SECS).to_string()))
            .send(),
    )
    .await;
    if !matches!(sent, Ok(Ok(_))) {
        warn!(kind, "For you: a read wasn't kept");
    }
}

/// Marks the kept reads of `kinds` as touched, or drops them (`purge`): the
/// whole team's (`person` is `None`, for a webhook), or one person's (for
/// what that person just did, which their next read must show; everyone
/// else's reads stay). A touched read still shows with its age and the next
/// page load asks again.
pub async fn touch(
    state: &AppState,
    team: &str,
    kinds: &[&str],
    person: Option<&str>,
    purge: bool,
) {
    let wanted = |sk: &str| {
        kinds.iter().any(|kind| {
            let own = format!("{PREFIX}{kind}#");
            match (sk.strip_prefix(&own), person) {
                (Some(_), None) => true,
                // `<person>` alone (the stuck slice) or `<person>#<hash>`.
                (Some(rest), Some(who)) => {
                    rest == who || rest.strip_prefix(who).is_some_and(|r| r.starts_with('#'))
                }
                (None, _) => false,
            }
        })
    };
    let work = async {
        let mut start = None;
        loop {
            let page = state
                .dynamo
                .query()
                .table_name(&state.config.settings_table_name)
                .key_condition_expression("pk = :pk AND begins_with(sk, :p)")
                .expression_attribute_values(":pk", AttributeValue::S(team.into()))
                .expression_attribute_values(":p", AttributeValue::S(PREFIX.into()))
                .projection_expression("sk")
                .set_exclusive_start_key(start)
                .send()
                .await
                .ok()?;
            let touches = page
                .items()
                .iter()
                .filter_map(|i| i.get("sk").and_then(|v| v.as_s().ok()))
                .filter(|k| wanted(k))
                .map(|k| async move {
                    if purge {
                        state
                            .dynamo
                            .delete_item()
                            .table_name(&state.config.settings_table_name)
                            .key("pk", AttributeValue::S(team.into()))
                            .key("sk", AttributeValue::S(k.clone()))
                            .send()
                            .await
                            .is_ok()
                    } else {
                        state
                            .dynamo
                            .update_item()
                            .table_name(&state.config.settings_table_name)
                            .key("pk", AttributeValue::S(team.into()))
                            .key("sk", AttributeValue::S(k.clone()))
                            .update_expression("SET dirty = :t")
                            .condition_expression("attribute_exists(sk)")
                            .expression_attribute_values(":t", AttributeValue::Bool(true))
                            .send()
                            .await
                            .is_ok()
                    }
                })
                .collect::<Vec<_>>();
            futures::future::join_all(touches).await;
            start = page.last_evaluated_key().cloned();
            if start.is_none() {
                return Some(());
            }
        }
    };
    let _ = tokio::time::timeout(STORE_BUDGET * 2, work).await;
}

/// What a webhook means for the kept reads: a pull request, a check or a
/// run moved (Navigator's stuck work and the page's rows rest on them).
pub async fn on_github_event(state: &AppState, team: &str, event_type: &str) {
    if matches!(
        event_type,
        "pull_request"
            | "pull_request_review"
            | "check_run"
            | "check_suite"
            | "status"
            | "workflow_run"
            | "deployment_status"
    ) {
        touch(
            state,
            team,
            &[KIND_STUCK, KIND_NAV, KIND_SIG, KIND_PAGE],
            None,
            false,
        )
        .await;
    }
}

/// Runs `work` in the background unless the same `key` is already running
/// (one refresh at a time per kept read, on this instance). Returns whether
/// it started.
pub fn spawn_once<F>(key: String, work: F) -> bool
where
    F: std::future::Future<Output = ()> + Send + 'static,
{
    static RUNNING: std::sync::LazyLock<Mutex<std::collections::HashSet<String>>> =
        std::sync::LazyLock::new(Default::default);
    let started = RUNNING
        .lock()
        .map(|mut r| r.insert(key.clone()))
        .unwrap_or(false);
    if started {
        tokio::spawn(async move {
            work.await;
            if let Ok(mut r) = RUNNING.lock() {
                r.remove(&key);
            }
        });
    }
    started
}

/// A Jira event: the sprint and the tickets moved.
pub async fn on_jira_event(state: &AppState, team: &str) {
    touch(
        state,
        team,
        &[KIND_HTTP, KIND_STUCK, KIND_NAV, KIND_PAGE, KIND_BOARDS],
        None,
        false,
    )
    .await;
}

/// What a [`KeptHttp`] answered from a kept read.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Served {
    /// The oldest kept answer used (unix seconds).
    pub oldest: Option<i64>,
    /// An answer older than fresh was used: the page asks again.
    pub stale: bool,
}

/// The Jira app's transport with kept answers under it (see the module).
pub struct KeptHttp<'a> {
    pub state: &'a AppState,
    pub team: &'a str,
    /// Whose answers these are: kept under their name, so what they do
    /// drops theirs and no one else's.
    pub owner: &'a str,
    /// Always make the call (the page asked for a fresh read); the kept
    /// answer still stands in when the call fails.
    pub fresh: bool,
    pub inner: &'a dyn Http,
    served: Mutex<Served>,
}

impl<'a> KeptHttp<'a> {
    pub fn new(
        state: &'a AppState,
        team: &'a str,
        owner: &'a str,
        fresh: bool,
        inner: &'a dyn Http,
    ) -> Self {
        Self {
            state,
            team,
            owner,
            fresh,
            inner,
            served: Mutex::new(Served::default()),
        }
    }

    /// What was answered from kept reads so far.
    pub fn served(&self) -> Served {
        self.served.lock().map(|s| *s).unwrap_or_default()
    }

    fn note(&self, k: &Kept, t: i64, stale: bool) {
        if let Ok(mut s) = self.served.lock() {
            s.oldest = Some(s.oldest.map_or(k.at, |o| o.min(k.at)));
            s.stale |= stale || !k.fresh(t);
        }
    }
}

fn request_name(owner: &str, req: &HttpRequest) -> String {
    let mut h = Sha256::new();
    h.update(req.url.as_bytes());
    h.update([0]);
    h.update(req.body.as_deref().unwrap_or_default());
    format!("{owner}#{}", &hex::encode(h.finalize())[..40])
}

fn response_of(k: &Kept) -> Option<HttpResponse> {
    Some(HttpResponse {
        status: k.doc["status"].as_u64()? as u16,
        headers: Vec::new(),
        body: k.doc["body"].as_str()?.as_bytes().to_vec(),
    })
}

#[async_trait::async_trait]
impl Http for KeptHttp<'_> {
    async fn send(&self, req: HttpRequest) -> Result<HttpResponse, HttpError> {
        let name = request_name(self.owner, &req);
        let kept = get(self.state, self.team, KIND_HTTP, &name).await;
        let t = now();
        let usable = kept.as_ref().filter(|k| k.usable(t));
        if !self.fresh {
            if let Some(k) = usable {
                if let Some(r) = response_of(k) {
                    self.note(k, t, false);
                    return Ok(r);
                }
            }
        }
        let live = tokio::time::timeout(LIVE_BUDGET, self.inner.send(req)).await;
        match live {
            Ok(Ok(r)) if r.status == 200 => {
                put(
                    self.state,
                    self.team,
                    KIND_HTTP,
                    &name,
                    &json!({"status": r.status, "body": r.text()}),
                )
                .await;
                Ok(r)
            }
            other => {
                // The call failed or took too long: a kept answer stands in,
                // with its age; without one the caller says why.
                if let Some(r) = usable.and_then(|k| response_of(k).map(|r| (k, r))) {
                    self.note(r.0, t, true);
                    return Ok(r.1);
                }
                match other {
                    Ok(r) => r,
                    Err(_) => Err(HttpError::Unreachable("it didn't answer in time".into())),
                }
            }
        }
    }
}
