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
//! [`KeptHttp`] puts this under the Jira app's per-person answers (the
//! tickets that mention a person). A request never waits on Jira for them: a
//! kept answer of any age is shown with its age while a new one is read in
//! the background, and a person nothing was kept for yet sees the page
//! without that part, marked as being read. The team's sprint is not here: it
//! is one read for everyone (`team_jira`).

use std::sync::{Arc, Mutex};
use std::time::Duration;

use aws_sdk_dynamodb::types::AttributeValue;
use common::mcp_remote::http::{Http, HttpError, HttpRequest, HttpResponse};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::io::{Read as _, Write as _};
use tracing::warn;

use crate::AppState;

/// Settings-table sort keys: `FYCACHE#<kind>#<name>`.
pub const PREFIX: &str = "FYCACHE#";
/// A kept read this young is used without asking again.
pub const FRESH_SECS: i64 = 45;
/// A kept read this young may still be shown (with its age).
pub const USABLE_SECS: i64 = 1800;
/// How long a background call to an outside system may take.
pub const LIVE_BUDGET: Duration = Duration::from_secs(12);
/// A kept answer weighing more than this is packed (a row is 400 KB at most).
const MAX_DOC_BYTES: usize = 250_000;
/// The most a packed answer may weigh, as text.
const MAX_PACKED_BYTES: usize = 380_000;
/// A kept row is deleted by the table this long after it was made.
const EXPIRE_SECS: i64 = 6 * 3600;
/// The team's sprint and its pace live longer: they are the same for everyone,
/// are shown with their age and are read again behind whoever looks first.
pub const LONG_EXPIRE_SECS: i64 = 4 * 24 * 3600;
/// The longest a store call may take: a slow table never holds the page.
const STORE_BUDGET: Duration = Duration::from_millis(1500);
/// How old a read may be for its write to be sent a second time.
const RESAVE_SECS: i64 = 15;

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
/// The team's sprint, read once for everyone (`team_jira`).
pub const KIND_TEAM: &str = "team";
/// What the team finished in its last sprints (Navigator's pace).
pub const KIND_PACE: &str = "pace";
/// What a repository holds for tests (`foryou_tests`).
pub const KIND_TESTS: &str = "tests";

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
    let doc = match item.get("doc").and_then(|d| d.as_s().ok()) {
        Some(d) => serde_json::from_str(d).ok()?,
        None => unpack(item.get("gz").and_then(|d| d.as_s().ok())?)?,
    };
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
    let (field, body) = if text.len() > MAX_DOC_BYTES {
        match pack(&text) {
            Some(p) if p.len() <= MAX_PACKED_BYTES => ("gz", p),
            _ => return,
        }
    } else {
        ("doc", text)
    };
    let t = now();
    let expire = match kind {
        KIND_TEAM | KIND_PACE => LONG_EXPIRE_SECS,
        _ => EXPIRE_SECS,
    };
    let item = state
        .dynamo
        .put_item()
        .table_name(&state.config.settings_table_name)
        .item("pk", AttributeValue::S(team.into()))
        .item("sk", AttributeValue::S(sk(kind, name)))
        .item(field, AttributeValue::S(body))
        .item("at", AttributeValue::N(t.to_string()))
        .item("ttl", AttributeValue::N((t + expire).to_string()));
    let saved = saved_within(
        STORE_BUDGET,
        || now() - t <= RESAVE_SECS,
        || item.clone().send(),
    )
    .await;
    if !saved {
        warn!(kind, "For you: a read wasn't kept");
    }
}

/// Sends a write, and once more when its time ran out or it failed. The
/// process is frozen between requests: a write under way at that moment finds
/// its time gone when the process runs again, though nothing is wrong with
/// the table. `still_new` says whether what is written is recent enough to
/// send again (an older one could cover what another instance kept since).
async fn saved_within<F, T, E>(
    budget: Duration,
    still_new: impl Fn() -> bool,
    send: impl Fn() -> F,
) -> bool
where
    F: std::future::Future<Output = Result<T, E>>,
{
    if matches!(tokio::time::timeout(budget, send()).await, Ok(Ok(_))) {
        return true;
    }
    still_new() && matches!(tokio::time::timeout(budget, send()).await, Ok(Ok(_)))
}

/// A big answer as gzip in base64 text.
fn pack(text: &str) -> Option<String> {
    use base64::Engine as _;
    let mut z = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
    z.write_all(text.as_bytes()).ok()?;
    let bytes = z.finish().ok()?;
    Some(base64::engine::general_purpose::STANDARD.encode(bytes))
}

fn unpack(text: &str) -> Option<Value> {
    use base64::Engine as _;
    let bytes = base64::engine::general_purpose::STANDARD
        .decode(text)
        .ok()?;
    let mut out = String::new();
    flate2::read::GzDecoder::new(bytes.as_slice())
        .read_to_string(&mut out)
        .ok()?;
    serde_json::from_str(&out).ok()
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
    // A push or a CI run can change what a repository holds for tests: its
    // kept read is read again behind the next page.
    if matches!(event_type, "push" | "workflow_run") {
        touch(state, team, &[KIND_TESTS], None, false).await;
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

/// A Jira event: the sprint and the tickets moved. What was kept is marked;
/// the team's sprint is read again at once, in the background, by whoever
/// has the app (`team_jira::refresh_after_event`).
pub async fn on_jira_event(state: &AppState, team: &str) {
    touch(
        state,
        team,
        &[
            KIND_HTTP,
            KIND_STUCK,
            KIND_NAV,
            KIND_PAGE,
            KIND_BOARDS,
            KIND_TEAM,
        ],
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
    /// A read is running in the background for something this answer lacks or
    /// shows old: the page looks again in a moment.
    pub updating: bool,
    /// Something was never read for this person yet (nothing to show of it).
    pub pending: bool,
}

impl Served {
    /// What two sets of kept reads say together.
    pub fn join(self, other: Served) -> Served {
        Served {
            oldest: match (self.oldest, other.oldest) {
                (Some(a), Some(b)) => Some(a.min(b)),
                (a, b) => a.or(b),
            },
            stale: self.stale || other.stale,
            updating: self.updating || other.updating,
            pending: self.pending || other.pending,
        }
    }
}

/// The Jira app's per-person answers with kept ones under them (see the
/// module). It never calls Jira on the request's path.
pub struct KeptHttp {
    state: Arc<AppState>,
    team: String,
    /// Whose answers these are: kept under their name, so what they do
    /// drops theirs and no one else's.
    owner: String,
    /// The page asked for a fresh read: the kept answer is shown and a new
    /// one is read behind it.
    fresh: bool,
    served: Mutex<Served>,
}

impl KeptHttp {
    pub fn new(state: &Arc<AppState>, team: &str, owner: &str, fresh: bool) -> Self {
        Self {
            state: state.clone(),
            team: team.to_string(),
            owner: owner.to_string(),
            fresh,
            served: Mutex::new(Served::default()),
        }
    }

    /// What was answered from kept reads so far.
    pub fn served(&self) -> Served {
        self.served.lock().map(|s| *s).unwrap_or_default()
    }

    fn note(&self, f: impl FnOnce(&mut Served)) {
        if let Ok(mut s) = self.served.lock() {
            f(&mut s);
        }
    }

    /// Reads `req` again in the background and keeps it; the person's page is
    /// marked so the next look makes it again from what landed.
    fn refresh(&self, name: &str, req: HttpRequest, before: Option<String>) {
        let (state, team, owner, name) = (
            self.state.clone(),
            self.team.clone(),
            self.owner.clone(),
            name.to_string(),
        );
        spawn_once(format!("http#{team}#{name}"), async move {
            let inner = super::team_jira::http_for(&team);
            let live = tokio::time::timeout(LIVE_BUDGET, inner.send(req)).await;
            let Ok(Ok(r)) = live else {
                return;
            };
            if r.status != 200 {
                return;
            }
            let body = r.text();
            put(
                &state,
                &team,
                KIND_HTTP,
                &name,
                &json!({"status": r.status, "body": body}),
            )
            .await;
            if before.as_deref() != Some(body.as_str()) {
                touch(&state, &team, &[KIND_PAGE], Some(&owner), false).await;
            }
        });
    }
}

pub(super) fn request_name(owner: &str, req: &HttpRequest) -> String {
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
impl Http for KeptHttp {
    async fn send(&self, req: HttpRequest) -> Result<HttpResponse, HttpError> {
        let name = request_name(&self.owner, &req);
        let kept = get(&self.state, &self.team, KIND_HTTP, &name).await;
        let t = now();
        // A kept answer of any age is shown (the table drops one after hours)
        // and a newer one is read behind it.
        if let Some((k, r)) = kept.as_ref().and_then(|k| response_of(k).map(|r| (k, r))) {
            let stale = self.fresh || !k.fresh(t);
            if stale {
                self.refresh(&name, req, k.doc["body"].as_str().map(str::to_string));
            }
            self.note(|s| {
                s.oldest = Some(s.oldest.map_or(k.at, |o| o.min(k.at)));
                s.stale |= stale;
                s.updating |= stale;
            });
            return Ok(r);
        }
        // Never read for this person: it is read behind the page, which shows
        // without it and says so.
        self.refresh(&name, req, None);
        self.note(|s| {
            s.stale = true;
            s.updating = true;
            s.pending = true;
        });
        Err(HttpError::Unreachable(
            "it is being read for you now".into(),
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};

    /// A write whose first `lost` sends never end (the process was frozen
    /// under them). Returns whether it was saved and how often it was sent.
    async fn save(lost: usize, still_new: bool) -> (bool, usize) {
        let sends = AtomicUsize::new(0);
        let saved = saved_within(
            Duration::from_millis(20),
            || still_new,
            || {
                let n = sends.fetch_add(1, SeqCst);
                async move {
                    if n < lost {
                        std::future::pending::<()>().await;
                    }
                    Ok::<_, ()>(())
                }
            },
        )
        .await;
        (saved, sends.load(SeqCst))
    }

    #[tokio::test]
    async fn a_write_whose_time_ran_out_is_sent_once_more() {
        assert_eq!(save(0, true).await, (true, 1));
        assert_eq!(save(1, true).await, (true, 2));
        assert_eq!(save(9, true).await, (false, 2), "never a third time");
    }

    #[tokio::test]
    async fn an_old_read_is_not_sent_again() {
        // Another instance may have kept a newer one, or the person's own
        // change may have dropped it, since.
        assert_eq!(save(1, false).await, (false, 1));
    }
}
