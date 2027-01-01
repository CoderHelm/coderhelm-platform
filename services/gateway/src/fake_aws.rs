//! A small in-process stand-in for the AWS services sign-in calls (DynamoDB,
//! Cognito and KMS) and the App map's (SQS messages it records, and S3
//! objects kept in memory: put, get, head, delete and list by key, with their content type,
//! encoding, time and a new ETag for each put, and puts that name one; SES emails, kept as a mail sink), so tests run the real handlers end to end against
//! records they set up. It speaks the services' JSON protocols on a local
//! port; the SDK clients are pointed at it with an endpoint override.
//!
//! What it understands is what the sign-in code sends: items by key,
//! queries on a key (and `begins_with` on the sort key), scans of a whole table, the update and
//! condition expressions those paths write (`SET`, `REMOVE`, `ADD`,
//! `if_not_exists`, `list_append`, `attribute_exists`, `attribute_not_exists`,
//! `size`, `=`, `<>`, `<`, `>`, `<=`, `>=`, `AND`, `OR`, brackets) and transactions that write nothing when any
//! condition fails. A projection DynamoDB refuses (two paths that
//! overlap) is refused the same way. Anything it doesn't understand (an operation, a
//! condition, an expression) is recorded, answered with an error, and fails
//! the test when the stand-in is dropped: a test can't pass on a fake laxer
//! than DynamoDB. Reads of chosen keys can be made to fail
//! ([`Store::fail_reads`]), to check that callers refuse.

use axum::{
    body::Bytes,
    extract::State,
    http::{HeaderMap, Method, StatusCode, Uri},
    response::{IntoResponse, Response},
    Router,
};
use base64::Engine;
use serde_json::{json, Map, Value};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};

type Obj = Map<String, Value>;

/// A password account.
#[derive(Clone, Debug, Default)]
pub struct User {
    pub sub: String,
    pub email: String,
    pub password: String,
    /// Cognito's own authenticator code is on (its code is `123456`).
    pub mfa: bool,
}

/// What the worker does when it is asked to put kept work on a branch.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Puts {
    #[default]
    No,
    Yes,
    /// It is busy, and answers when nobody waits any more.
    Late,
    /// It ends before it is done.
    Dies,
}

/// What the command of a sandbox build ends with and prints.
type Runs = dyn Fn(&str) -> (i32, String) + Send + Sync;

/// The log group of the builds a test runs.
const BUILD_LOGS: &str = "/aws/codebuild/sandbox";

/// CBOR as far as the calls to CodeBuild need it.
mod cbor {
    use serde_json::{Map, Value};

    fn head(major: u8, n: u64, out: &mut Vec<u8>) {
        let m = major << 5;
        match n {
            0..=23 => out.push(m | n as u8),
            24..=0xff => out.extend([m | 24, n as u8]),
            0x100..=0xffff => {
                out.push(m | 25);
                out.extend((n as u16).to_be_bytes());
            }
            _ => {
                out.push(m | 26);
                out.extend((n as u32).to_be_bytes());
            }
        }
    }

    pub fn write(v: &Value, out: &mut Vec<u8>) {
        match v {
            Value::Null => out.push(0xf6),
            Value::Bool(b) => out.push(0xf4 + u8::from(*b)),
            Value::Number(n) => head(0, n.as_u64().unwrap_or_default(), out),
            Value::String(s) => {
                head(3, s.len() as u64, out);
                out.extend(s.as_bytes());
            }
            Value::Array(a) => {
                head(4, a.len() as u64, out);
                a.iter().for_each(|v| write(v, out));
            }
            Value::Object(o) => {
                head(5, o.len() as u64, out);
                for (k, v) in o {
                    write(&Value::String(k.clone()), out);
                    write(v, out);
                }
            }
        }
    }

    /// The next value of `b`; `None` when it isn't one this knows.
    pub fn read(b: &mut &[u8]) -> Option<Value> {
        let first = take(b, 1)?[0];
        let (major, short) = (first >> 5, first & 31);
        // No length: the parts go on until a break.
        let open = short == 31;
        let n = match short {
            0..=23 => u64::from(short),
            24..=27 => take(b, 1 << (short - 24))?
                .iter()
                .fold(0, |n, x| (n << 8) | u64::from(*x)),
            31 => u64::MAX,
            _ => return None,
        };
        let mut left = n;
        let mut more = |b: &mut &[u8]| {
            if open && b.first() == Some(&0xff) {
                *b = &b[1..];
                return false;
            }
            let more = left > 0;
            left = left.saturating_sub(1);
            more && !b.is_empty()
        };
        Some(match major {
            0 => n.into(),
            2 | 3 if open => {
                let mut s = String::new();
                while more(b) {
                    s.push_str(read(b)?.as_str()?);
                }
                s.into()
            }
            2 | 3 => String::from_utf8_lossy(take(b, n as usize)?).into(),
            4 => {
                let mut a = Vec::new();
                while more(b) {
                    a.push(read(b)?);
                }
                a.into()
            }
            5 => {
                let mut o = Map::new();
                while more(b) {
                    let key = read(b)?.as_str()?.to_string();
                    o.insert(key, read(b)?);
                }
                o.into()
            }
            6 => read(b)?,
            7 if short == 20 || short == 21 => (short == 21).into(),
            7 => Value::Null,
            _ => return None,
        })
    }

    fn take<'a>(b: &mut &'a [u8], n: usize) -> Option<&'a [u8]> {
        let (one, rest) = (b.get(..n)?, b.get(n..)?);
        *b = rest;
        Some(one)
    }
}

#[derive(Default)]
pub struct Store {
    tables: Mutex<HashMap<String, Vec<Obj>>>,
    users: Mutex<Vec<User>>,
    /// What a test asked the stand-in that it doesn't understand.
    unsupported: Mutex<Vec<String>>,
    /// `(table, pk)` whose reads answer a server error.
    failing: Mutex<Vec<(String, String)>>,
    /// Every transaction is cancelled (as when another write changed an
    /// item it checks in between).
    cancel_transactions: std::sync::atomic::AtomicBool,
    /// SQS messages sent: `(queue url, body)`.
    sent: Mutex<Vec<(String, String)>>,
    /// SES (v2) emails sent: each `SendEmail` request as sent.
    emails: Mutex<Vec<Value>>,
    /// S3 objects by path (`/bucket/key`).
    objects: Mutex<HashMap<String, S3Object>>,
    /// What a put replaced, oldest first (the bucket keeps versions).
    replaced: Mutex<Vec<(String, S3Object)>>,
    /// Puts so far: each object's ETag is the number of its put.
    puts: std::sync::atomic::AtomicUsize,
    /// Keys whose puts fail (a server error).
    failing_puts: Mutex<Vec<(String, StatusCode)>>,
    /// Every DynamoDB call as IAM authorizes it: `(action, resource)`, the
    /// resource being the table's name, or `table/index/name` for a query of
    /// an index (a transaction is one action per item it writes).
    dynamo_calls: Mutex<Vec<(String, String)>>,
    /// Sandbox builds asked for (CodeBuild `StartBuild` requests).
    builds: Mutex<Vec<Value>>,
    /// What a sandbox build's command prints, once a test runs builds
    /// (`run_builds`), and each build's log in the order they started.
    runs_builds: Mutex<Option<Arc<Runs>>>,
    build_logs: Mutex<Vec<String>>,
    /// Milliseconds every AWS call is held before it is answered (0: none),
    /// and how many calls were waiting at once at most: lets a test pin that
    /// reads which don't depend on each other are made together.
    hold_ms: std::sync::atomic::AtomicU64,
    /// Items DynamoDB read (gets, batch gets, every item a query looked
    /// at): lets a test pin that a read stays bounded.
    rows_read: std::sync::atomic::AtomicUsize,
    waiting: std::sync::atomic::AtomicUsize,
    most_waiting: std::sync::atomic::AtomicUsize,
    /// What the worker's health answer says it takes (`set_worker_takes`).
    worker_takes: Mutex<Vec<String>>,
    /// Whether the worker puts kept work on a branch, and what it was asked
    /// to put (`set_puts_kept`, `asked_to_put`).
    puts_kept: Mutex<(Puts, Vec<Value>)>,
    /// The next update that writes this string waits here (`stop_update`).
    stopped: Mutex<Option<(String, Arc<Stopped>)>>,
    /// The next `PutItem` that writes this string waits here (`stop_put`).
    stopped_put: Mutex<Option<(String, Arc<Stopped>)>>,
    /// The next read of an object to hold, by the end of its key.
    stopped_read: Mutex<Option<(String, Arc<Stopped>)>>,
    /// The same for a write of an object.
    stopped_write: Mutex<Option<(String, Arc<Stopped>)>>,
    /// The next update that writes this string is done, and answered with an
    /// error (`lose_answer`).
    unanswered: Mutex<Option<String>>,
    /// Messages with one of these in them are refused (`refuse_sends`).
    refused_sends: Mutex<Vec<String>>,
}

/// An update held between what its caller read and what it writes.
#[derive(Default)]
pub struct Stopped {
    /// The update is here.
    pub came: tokio::sync::Notify,
    /// Lets it through.
    pub go: tokio::sync::Notify,
}

/// Whether a value to write is the string `text`, or has it in a list or map.
fn writes(value: &Value, text: &str) -> bool {
    let list = value["L"].as_array().into_iter().flatten();
    let map = value["M"].as_object().into_iter().flat_map(|m| m.values());
    value["S"] == text || list.chain(map).any(|v| writes(v, text))
}

/// One call being held; counted out when the call is answered.
struct Waiting<'a>(&'a Store);

impl Drop for Waiting<'_> {
    fn drop(&mut self) {
        self.0
            .waiting
            .fetch_sub(1, std::sync::atomic::Ordering::SeqCst);
    }
}

/// An object kept by the S3 stand-in.
#[derive(Clone, Debug, Default)]
pub struct S3Object {
    pub body: Vec<u8>,
    pub content_type: String,
    pub content_encoding: String,
    pub etag: String,
    /// The version the bucket gave this put.
    pub version: String,
    /// When it was written (unix seconds).
    pub at: i64,
}

impl Store {
    /// Holds every call for `ms` before answering it, from now on.
    pub fn hold_calls(&self, ms: u64) {
        self.hold_ms.store(ms, std::sync::atomic::Ordering::SeqCst);
    }

    /// What the worker does with kept work, from now on.
    pub fn set_puts_kept(&self, puts: Puts) {
        self.puts_kept.lock().unwrap().0 = puts;
    }

    pub fn asked_to_put(&self) -> Vec<Value> {
        self.puts_kept.lock().unwrap().1.clone()
    }

    /// What the worker says it takes, from now on.
    #[allow(dead_code)] // the worker's replays don't ask
    pub fn set_worker_takes(&self, words: &[&str]) {
        *self.worker_takes.lock().unwrap() = words.iter().map(|w| w.to_string()).collect();
    }

    /// Holds the next `UpdateItem` that writes the string `value`, until the
    /// test lets it go: another call can come in between.
    pub fn stop_update(&self, value: &str) -> Arc<Stopped> {
        let s = Arc::new(Stopped::default());
        *self.stopped.lock().unwrap() = Some((value.to_string(), s.clone()));
        s
    }

    /// The same for the next `PutItem`.
    #[allow(dead_code)] // the worker's replays ask
    pub fn stop_put(&self, value: &str) -> Arc<Stopped> {
        let s = Arc::new(Stopped::default());
        *self.stopped_put.lock().unwrap() = Some((value.to_string(), s.clone()));
        s
    }

    /// The same for the next write of an object whose key ends with `key`.
    #[allow(dead_code)] // the worker shares this file
    pub fn stop_object_write(&self, key: &str) -> Arc<Stopped> {
        let s = Arc::new(Stopped::default());
        *self.stopped_write.lock().unwrap() = Some((key.to_string(), s.clone()));
        s
    }

    /// The same for the next read of an object whose key ends with `key`.
    #[allow(dead_code)] // the worker shares this file
    pub fn stop_object_read(&self, key: &str) -> Arc<Stopped> {
        let s = Arc::new(Stopped::default());
        *self.stopped_read.lock().unwrap() = Some((key.to_string(), s.clone()));
        s
    }

    /// The next `UpdateItem` that writes the string `value` is done, but its
    /// caller hears of an error. A `PutItem`'s caller hears of a server
    /// error, so its client sends it again.
    #[allow(dead_code)]
    pub fn lose_answer(&self, value: &str) {
        *self.unanswered.lock().unwrap() = Some(value.to_string());
    }

    /// The queue refuses every message with `text` in it, from now on.
    #[allow(dead_code)]
    pub fn refuse_sends(&self, text: &str) {
        self.refused_sends.lock().unwrap().push(text.to_string());
    }

    /// Items DynamoDB read so far.
    pub fn rows_read(&self) -> usize {
        self.rows_read.load(std::sync::atomic::Ordering::SeqCst)
    }

    /// The most calls that were waiting for their answer at the same moment.
    pub fn most_calls_at_once(&self) -> usize {
        self.most_waiting.load(std::sync::atomic::Ordering::SeqCst)
    }

    /// Keeps an object in the S3 stand-in, as a put would.
    pub fn put_object(&self, bucket: &str, key: &str, body: Vec<u8>) {
        let (etag, version) = self.next_put();
        let path = format!("/{bucket}/{key}");
        let was = self.objects.lock().unwrap().insert(
            path.clone(),
            S3Object {
                body,
                etag,
                version,
                at: chrono::Utc::now().timestamp(),
                ..Default::default()
            },
        );
        self.keep(path, was);
    }

    fn keep(&self, path: String, was: Option<S3Object>) {
        let was = was.map(|o| (path, o));
        self.replaced.lock().unwrap().extend(was);
    }

    /// The bucket no longer has what puts replaced.
    #[allow(dead_code)]
    pub fn drop_versions(&self) {
        self.replaced.lock().unwrap().clear();
    }

    /// `GET /bucket?versions&prefix=...`: each key's versions, newest first.
    fn list_versions(&self, bucket: &str, prefix: &str) -> Response {
        let at = format!("{bucket}/");
        let now = self.objects.lock().unwrap();
        let old = self.replaced.lock().unwrap();
        let all = now.iter().map(|(k, o)| (k, o, true));
        let all = all.chain(old.iter().rev().map(|(k, o)| (k, o, false)));
        let mut found: Vec<_> = all
            .filter_map(|(k, o, latest)| Some((k.strip_prefix(&at)?, o, latest)))
            .filter(|(k, _, _)| k.starts_with(prefix))
            .collect();
        found.sort_by_key(|(k, _, _)| *k);
        let rows: String = found
            .iter()
            .map(|(k, o, latest)| {
                let at = chrono::DateTime::from_timestamp(o.at, 0).unwrap_or_default();
                format!(
                    "<Version><Key>{k}</Key><VersionId>{}</VersionId><IsLatest>{latest}</IsLatest><LastModified>{}</LastModified></Version>",
                    o.version,
                    at.format("%Y-%m-%dT%H:%M:%SZ")
                )
            })
            .collect();
        let body = format!(
            "<ListVersionsResult><IsTruncated>false</IsTruncated>{rows}</ListVersionsResult>"
        );
        (StatusCode::OK, [("content-type", "application/xml")], body).into_response()
    }

    /// The ETag and the version of the next put.
    fn next_put(&self) -> (String, String) {
        let n = self.puts.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        (format!("\"{n}\""), format!("v{n}"))
    }

    /// Makes an object as old as if it was written at `at` (unix seconds).
    #[allow(dead_code)]
    pub fn date_object(&self, bucket: &str, key: &str, at: i64) {
        if let Some(o) = self
            .objects
            .lock()
            .unwrap()
            .get_mut(&format!("/{bucket}/{key}"))
        {
            o.at = at;
        }
    }

    /// Makes every put of an object whose key ends with `key` fail (a server
    /// error), or none again.
    #[allow(dead_code)]
    pub fn fail_puts(&self, key: Option<&str>) {
        let k = key.map(|k| (k.to_string(), StatusCode::NOT_IMPLEMENTED));
        *self.failing_puts.lock().unwrap() = k.into_iter().collect();
    }

    /// The same for as long as S3 has no time for them.
    #[allow(dead_code)]
    pub fn slow_down_puts(&self, key: &str) {
        let k = (key.to_string(), StatusCode::SERVICE_UNAVAILABLE);
        *self.failing_puts.lock().unwrap() = vec![k];
    }

    /// `GET /bucket?list-type=2&prefix=...`: every object, one page.
    fn list_objects(&self, bucket: &str, prefix: &str) -> Response {
        let at = format!("{bucket}/");
        let mut found: Vec<(String, i64)> = self
            .objects
            .lock()
            .unwrap()
            .iter()
            .filter_map(|(k, o)| Some((k.strip_prefix(&at)?.to_string(), o.at)))
            .filter(|(k, _)| k.starts_with(prefix))
            .collect();
        found.sort();
        let rows: String = found
            .iter()
            .map(|(k, at)| {
                let at = chrono::DateTime::from_timestamp(*at, 0).unwrap_or_default();
                format!(
                    "<Contents><Key>{k}</Key><LastModified>{}</LastModified></Contents>",
                    at.format("%Y-%m-%dT%H:%M:%SZ")
                )
            })
            .collect();
        let body =
            format!("<ListBucketResult><IsTruncated>false</IsTruncated>{rows}</ListBucketResult>");
        (StatusCode::OK, [("content-type", "application/xml")], body).into_response()
    }

    /// The JSON of every object whose key holds `part`.
    pub fn objects(&self, part: &str) -> Vec<Value> {
        let all = self.objects.lock().unwrap();
        let has = all.iter().filter(|(k, _)| k.contains(part));
        has.filter_map(|(_, o)| serde_json::from_slice(&o.body).ok())
            .collect()
    }

    /// An object in the S3 stand-in.
    pub fn object(&self, bucket: &str, key: &str) -> Option<S3Object> {
        self.objects
            .lock()
            .unwrap()
            .get(&format!("/{bucket}/{key}"))
            .cloned()
    }

    /// The SES `SendEmail` requests made so far (the mail sink).
    pub fn emails(&self) -> Vec<Value> {
        self.emails.lock().unwrap().clone()
    }

    /// The bodies of the SQS messages sent so far.
    pub fn sent(&self) -> Vec<String> {
        self.sent
            .lock()
            .unwrap()
            .iter()
            .map(|(_, b)| b.clone())
            .collect()
    }

    /// Sandbox builds end at once with what `prints` says their command
    /// does. Without this every build is refused.
    #[allow(dead_code)]
    pub fn run_builds(&self, prints: impl Fn(&str) -> (i32, String) + Send + Sync + 'static) {
        *self.runs_builds.lock().unwrap() = Some(Arc::new(prints));
    }

    /// Runs the build `req` asks for, when a test runs builds.
    fn build(&self, req: &Value) {
        let Some(runs) = self.runs_builds.lock().unwrap().clone() else {
            return;
        };
        let env = req["environmentVariablesOverride"].as_array();
        let cmd = env
            .into_iter()
            .flatten()
            .find(|v| v["name"] == json!("CHECKS_CMD"))
            .and_then(|v| v["value"].as_str());
        let (code, said) = runs(cmd.unwrap_or_default());
        self.build_logs.lock().unwrap().push(format!(
            "===CODERHELM_CHECKS_START===\n{said}\n===CODERHELM_CHECKS_END exit={code}==="
        ));
    }

    /// The sandbox builds asked for so far, each as it was sent. Refused
    /// unless a test runs them (`run_builds`).
    #[allow(dead_code)]
    pub fn builds(&self) -> Vec<Value> {
        self.builds.lock().unwrap().clone()
    }

    /// The DynamoDB calls made so far, as `(action, resource)` (see
    /// `dynamo_calls`), each once.
    pub fn dynamo_calls(&self) -> std::collections::BTreeSet<(String, String)> {
        self.dynamo_calls.lock().unwrap().iter().cloned().collect()
    }

    /// Cancels every transaction from now on.
    pub fn cancel_transactions(&self) {
        self.cancel_transactions
            .store(true, std::sync::atomic::Ordering::SeqCst);
    }

    /// Makes every read of `pk` in `table` fail (a server error).
    pub fn fail_reads(&self, table: &str, pk: &str) {
        self.failing
            .lock()
            .unwrap()
            .push((table.to_string(), pk.to_string()));
    }

    /// Makes every get of `pk` that asks for its `field` by name fail (a
    /// server error).
    #[allow(dead_code)]
    pub fn fail_field_reads(&self, table: &str, pk: &str, field: &str) {
        self.fail_reads(table, &format!("{pk}#{field}"));
    }

    /// The reads that failed work again.
    #[allow(dead_code)]
    pub fn reads_work_again(&self) {
        self.failing.lock().unwrap().clear();
    }

    /// Makes a query of `pk` in `table` for sort keys beginning with
    /// `prefix` fail (a server error); other reads of `pk` work.
    pub fn fail_prefix_queries(&self, table: &str, pk: &str, prefix: &str) {
        self.fail_reads(table, &format!("{pk}|{prefix}"));
    }

    /// Makes every query of `index` of `table` fail (a server error).
    #[allow(dead_code)]
    pub fn fail_index(&self, table: &str, index: &str) {
        self.fail_reads(table, &format!("index {index}"));
    }

    /// Makes every read of an object whose key ends with `key` fail (a server
    /// error).
    #[allow(dead_code)]
    pub fn fail_object_reads(&self, key: &str) {
        self.fail_reads(OBJECTS, key);
    }

    /// What was made to fail works again.
    #[allow(dead_code)]
    pub fn works_again(&self) {
        self.failing.lock().unwrap().clear();
    }

    /// Makes every update that writes `field` in `table` fail (a server
    /// error).
    #[allow(dead_code)]
    pub fn fail_updates_of(&self, table: &str, field: &str) {
        self.fail_reads(table, &format!("update {field}"));
    }

    /// The same for the updates that write `field` and no other named one.
    #[allow(dead_code)]
    pub fn fail_updates_of_only(&self, table: &str, field: &str) {
        self.fail_reads(table, &format!("update only {field}"));
    }

    /// Makes every put of an item into `table` fail (a server error).
    #[allow(dead_code)]
    pub fn fail_items(&self, table: &str) {
        self.fail_reads(table, "put");
    }

    /// Makes the queue refuse every message.
    #[allow(dead_code)]
    pub fn fail_sends(&self) {
        self.fail_reads("sqs", "send");
    }

    fn update_fails(&self, req: &Value) -> bool {
        let table = req["TableName"].as_str().unwrap_or("");
        let names = req["ExpressionAttributeNames"].as_object();
        names.is_some_and(|o| {
            let mut fields = o.values().filter_map(Value::as_str);
            fields.any(|f| {
                self.read_fails(table, Some(&format!("update {f}")))
                    || (o.len() == 1 && self.read_fails(table, Some(&format!("update only {f}"))))
            })
        })
    }

    fn read_fails(&self, table: &str, pk: Option<&str>) -> bool {
        let pk = pk.unwrap_or("");
        self.failing
            .lock()
            .unwrap()
            .iter()
            .any(|(t, p)| t == table && p == pk)
    }

    fn unsupported(&self, what: String) -> Response {
        self.unsupported
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push(what.clone());
        error("UnsupportedByStandIn", &what)
    }

    /// Puts an item (plain strings, numbers and booleans) into `table`. A set
    /// that is read from here is null, and stays as it is when that is put back.
    pub fn put(&self, table: &str, item: &[(&str, Value)]) {
        let mut obj: Obj = item.iter().map(|(k, v)| (k.to_string(), wire(v))).collect();
        let mut t = self
            .tables
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let rows = t.entry(table.to_string()).or_default();
        if let Some(was) = rows.iter().find(|r| same_key(r, &obj)) {
            for (k, v) in was.iter().filter(|(_, v)| v.get("SS").is_some()) {
                if obj.get(k).is_some_and(|now| now.get("NULL").is_some()) {
                    obj.insert(k.clone(), v.clone());
                }
            }
        }
        rows.retain(|r| !same_key(r, &obj));
        rows.push(obj);
    }

    /// Puts an item known to be new (no check for one with its key): seeds
    /// thousands of rows fast.
    pub fn put_new(&self, table: &str, item: &[(&str, Value)]) {
        let obj: Obj = item.iter().map(|(k, v)| (k.to_string(), wire(v))).collect();
        self.tables
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .entry(table.to_string())
            .or_default()
            .push(obj);
    }

    /// The items of `table` whose `pk` is `pk`, as plain JSON.
    pub fn items(&self, table: &str, pk: &str) -> Vec<Value> {
        self.tables
            .lock()
            .unwrap()
            .get(table)
            .map(|rows| {
                rows.iter()
                    .filter(|r| r.get("pk").and_then(|v| v["S"].as_str()) == Some(pk))
                    .map(plain)
                    .collect()
            })
            .unwrap_or_default()
    }

    /// Takes the rows with `value` as their sort key out of `table`.
    #[allow(dead_code)] // the worker's replays ask
    pub fn remove(&self, table: &str, value: &str) {
        let mut t = self.tables.lock().unwrap();
        if let Some(rows) = t.get_mut(table) {
            rows.retain(|r| plain(r)["sk"] != value);
        }
    }

    /// Every item of `table`, as plain JSON (for tables not keyed by `pk`,
    /// such as runs: `team_id` and `run_id`).
    pub fn rows(&self, table: &str) -> Vec<Value> {
        self.tables
            .lock()
            .unwrap()
            .get(table)
            .map(|rows| rows.iter().map(plain).collect())
            .unwrap_or_default()
    }

    /// One item by `pk` and `sk`, as plain JSON.
    pub fn get(&self, table: &str, pk: &str, sk: &str) -> Option<Value> {
        self.items(table, pk)
            .into_iter()
            .find(|i| i["sk"].as_str() == Some(sk))
    }

    pub fn add_user(&self, u: User) {
        self.users
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push(u);
    }

    fn user_by_email(&self, email: &str) -> Option<User> {
        self.users
            .lock()
            .unwrap()
            .iter()
            .find(|u| u.email.eq_ignore_ascii_case(email))
            .cloned()
    }
}

/// A plain JSON value in DynamoDB's wire form.
fn wire(v: &Value) -> Value {
    match v {
        Value::String(s) => json!({ "S": s }),
        Value::Number(n) => json!({ "N": n.to_string() }),
        Value::Bool(b) => json!({ "BOOL": b }),
        Value::Array(a) => json!({ "L": a.iter().map(wire).collect::<Vec<_>>() }),
        Value::Object(o) => {
            json!({ "M": o.iter().map(|(k, v)| (k.clone(), wire(v))).collect::<Obj>() })
        }
        Value::Null => json!({ "NULL": true }),
    }
}

/// A wire-form item as plain JSON.
fn plain(o: &Obj) -> Value {
    fn one(v: &Value) -> Value {
        if let Some(s) = v.get("S") {
            return s.clone();
        }
        if let Some(n) = v.get("N").and_then(|n| n.as_str()) {
            return n
                .parse::<i64>()
                .map(Value::from)
                .unwrap_or_else(|_| Value::from(n));
        }
        if let Some(b) = v.get("BOOL") {
            return b.clone();
        }
        if let Some(l) = v.get("L").and_then(|l| l.as_array()) {
            return Value::Array(l.iter().map(one).collect());
        }
        if let Some(m) = v.get("M").and_then(|m| m.as_object()) {
            return Value::Object(m.iter().map(|(k, v)| (k.clone(), one(v))).collect());
        }
        Value::Null
    }
    Value::Object(o.iter().map(|(k, v)| (k.clone(), one(v))).collect())
}

fn key_names(o: &Obj) -> &'static [&'static str] {
    if o.contains_key("pk") {
        &["pk", "sk"]
    } else if o.contains_key("run_id") && !o.contains_key("sk") {
        // The runs table.
        &["team_id", "run_id"]
    } else if o.contains_key("event_id") && !o.contains_key("sk") {
        // The Jira events table.
        &["team_id", "event_id"]
    } else if o.contains_key("period") && !o.contains_key("sk") {
        // The analytics table: a team's months, and its counting markers.
        &["team_id", "period"]
    } else if o.contains_key("sk") {
        // The teams table: a ticket's claim holds a run's id, which is no
        // part of its key.
        &["team_id", "sk"]
    } else {
        // The runs table's sort key is `run_id`: two runs of a team are
        // two items.
        &["team_id", "sk", "run_id"]
    }
}

fn same_key(a: &Obj, b: &Obj) -> bool {
    key_names(b).iter().all(|k| a.get(*k) == b.get(*k))
}

/// The running stand-in.
pub struct Fake {
    pub url: String,
    pub store: Arc<Store>,
}

impl Drop for Fake {
    fn drop(&mut self) {
        let asked = self
            .store
            .unsupported
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone();
        if !asked.is_empty() && !std::thread::panicking() {
            panic!("the AWS stand-in was asked what it doesn't support: {asked:?}");
        }
    }
}

pub async fn start() -> Fake {
    let store = Arc::new(Store::default());
    let app = Router::new().fallback(handle).with_state(store.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    Fake {
        url: format!("http://{addr}"),
        store,
    }
}

fn error(kind: &str, message: &str) -> Response {
    (
        StatusCode::BAD_REQUEST,
        [("content-type", "application/x-amz-json-1.0")],
        json!({ "__type": kind, "message": message }).to_string(),
    )
        .into_response()
}

fn ok(v: Value) -> Response {
    (
        StatusCode::OK,
        [("content-type", "application/x-amz-json-1.1")],
        v.to_string(),
    )
        .into_response()
}

async fn handle(
    State(store): State<Arc<Store>>,
    method: Method,
    uri: Uri,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let target = headers
        .get("x-amz-target")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
        .to_string();
    let hold = store.hold_ms.load(std::sync::atomic::Ordering::SeqCst);
    let _waiting = if hold > 0 {
        use std::sync::atomic::Ordering::SeqCst;
        let now = store.waiting.fetch_add(1, SeqCst) + 1;
        store.most_waiting.fetch_max(now, SeqCst);
        let w = Waiting(&store);
        tokio::time::sleep(std::time::Duration::from_millis(hold)).await;
        Some(w)
    } else {
        None
    };
    // CodeBuild: a build is counted, and refused.
    // Newer clients name the call in the path, with a CBOR body.
    let path = uri.path();
    if target.starts_with("CodeBuild_") || path.contains("CodeBuild_") {
        if target.ends_with(".StartBuild") || path.ends_with("/StartBuild") {
            let req = serde_json::from_slice(&body)
                .ok()
                .or_else(|| cbor::read(&mut &body[..]))
                .unwrap_or(Value::Null);
            store.builds.lock().unwrap().push(req.clone());
            store.build(&req);
        }
        let ran = store.build_logs.lock().unwrap().len();
        if ran > 0 {
            let ended = |n: usize| {
                json!({"id": format!("sandbox:{n}"), "buildStatus": "SUCCEEDED",
                       "logs": {"groupName": BUILD_LOGS, "streamName": n.to_string()}})
            };
            let out = match path.rsplit('/').next().unwrap_or_default() {
                "StartBuild" => json!({ "build": ended(ran - 1) }),
                "BatchGetBuilds" => {
                    let req = cbor::read(&mut &body[..]).unwrap_or(Value::Null);
                    let of = |id: &Value| id.as_str()?.strip_prefix("sandbox:")?.parse().ok();
                    let ids = req["ids"].as_array().into_iter().flatten();
                    json!({ "builds": ids.filter_map(of).map(ended).collect::<Vec<Value>>() })
                }
                _ => json!({}),
            };
            let mut body = Vec::new();
            cbor::write(&out, &mut body);
            let kind = [
                ("content-type", "application/cbor"),
                ("smithy-protocol", "rpc-v2-cbor"),
            ];
            return (StatusCode::OK, kind, body).into_response();
        }
        return (
            StatusCode::BAD_REQUEST,
            [("content-type", "application/x-amz-json-1.1")],
            json!({"__type": "InvalidInputException", "message": "no builds here"}).to_string(),
        )
            .into_response();
    }
    // Lambda: the worker's health answer, once a test says what it takes.
    if path.contains("/functions/") && path.ends_with("/invocations") {
        let req: Value = serde_json::from_slice(&body).unwrap_or(Value::Null);
        if let Some(ask) = req.get(common::local_runs::given::PUT_KEPT) {
            let puts = {
                let mut kept = store.puts_kept.lock().unwrap();
                kept.1.push(ask.clone());
                kept.0
            };
            let on = |on: bool| (StatusCode::OK, json!({ "on": on }).to_string());
            return match puts {
                Puts::No => on(false).into_response(),
                Puts::Yes => on(true).into_response(),
                Puts::Late => {
                    tokio::time::sleep(std::time::Duration::from_secs(20)).await;
                    on(true).into_response()
                }
                Puts::Dies => {
                    let died = [("x-amz-function-error", "Unhandled")];
                    (StatusCode::OK, died, json!({ "on": true }).to_string()).into_response()
                }
            };
        }
        let takes = store.worker_takes.lock().unwrap().clone();
        let body = json!({"ok": true, "takes": takes}).to_string();
        return (StatusCode::OK, body).into_response();
    }
    // SES v2: every email is kept, none goes anywhere.
    if target.is_empty() && method == Method::POST && uri.path() == "/v2/email/outbound-emails" {
        let req: Value = serde_json::from_slice(&body).unwrap_or(Value::Null);
        let mut emails = store.emails.lock().unwrap();
        emails.push(req);
        return (
            StatusCode::OK,
            [("content-type", "application/json")],
            json!({ "MessageId": format!("e-{}", emails.len()) }).to_string(),
        )
            .into_response();
    }
    // S3: objects by path, kept in memory; a read of one not there is not found.
    // Keys are kept as written (`TEAM#acme/...`), whatever the request encoded.
    let s3_path = urlencoding::decode(uri.path())
        .map(|p| p.into_owned())
        .unwrap_or_else(|_| uri.path().to_string());
    if target.is_empty() && method == Method::PUT {
        let h = |k: &str| {
            headers
                .get(k)
                .and_then(|v| v.to_str().ok())
                .unwrap_or("")
                .to_string()
        };
        let asked_for = |(k, _): &mut (String, Arc<Stopped>)| s3_path.ends_with(k.as_str());
        let held = store.stopped_write.lock().unwrap().take_if(asked_for);
        if let Some((_, held)) = held {
            held.came.notify_one();
            held.go.notified().await;
        }
        let failing = store.failing_puts.lock().unwrap().clone();
        if let Some((_, status)) = failing.iter().find(|(k, _)| s3_path.ends_with(k)) {
            return status.into_response();
        }
        let mut objects = store.objects.lock().unwrap();
        // A put that names what it replaces is refused when that isn't there.
        let there = objects.get(&s3_path).map(|o| o.etag.clone());
        let refused = match (h("if-none-match").as_str(), h("if-match").as_str()) {
            ("*", _) => there.is_some(),
            (_, "") => false,
            (_, named) => there.as_deref() != Some(named),
        };
        if refused {
            return (
                StatusCode::PRECONDITION_FAILED,
                [("content-type", "application/xml")],
                "<Error><Code>PreconditionFailed</Code></Error>",
            )
                .into_response();
        }
        let (etag, version) = store.next_put();
        let was = objects.insert(
            s3_path.clone(),
            S3Object {
                body: body.to_vec(),
                content_type: h("content-type"),
                content_encoding: h("content-encoding"),
                etag: etag.clone(),
                version: version.clone(),
                at: chrono::Utc::now().timestamp(),
            },
        );
        store.keep(s3_path.clone(), was);
        let hs = [("etag", etag), ("x-amz-version-id", version)];
        return (StatusCode::OK, hs, "").into_response();
    }
    if target.is_empty() && method == Method::DELETE {
        store.objects.lock().unwrap().remove(&s3_path);
        return StatusCode::NO_CONTENT.into_response();
    }
    let asked: HashMap<String, String> = uri
        .query()
        .map(|q| {
            url::form_urlencoded::parse(q.as_bytes())
                .into_owned()
                .collect()
        })
        .unwrap_or_default();
    if target.is_empty() && method == Method::GET && asked.contains_key("list-type") {
        let prefix = asked.get("prefix").map_or("", String::as_str);
        return store.list_objects(s3_path.trim_end_matches('/'), prefix);
    }
    if target.is_empty() && method == Method::GET && asked.contains_key("versions") {
        let prefix = asked.get("prefix").map_or("", String::as_str);
        return store.list_versions(s3_path.trim_end_matches('/'), prefix);
    }
    if target.is_empty() && matches!(method, Method::GET | Method::HEAD) {
        let asked_for = |(k, _): &mut (String, Arc<Stopped>)| s3_path.ends_with(k.as_str());
        let held = store.stopped_read.lock().unwrap().take_if(asked_for);
        if let Some((_, held)) = held {
            held.came.notify_one();
            held.go.notified().await;
        }
        let fails = |(t, k): &(String, String)| t == OBJECTS && s3_path.ends_with(k.as_str());
        if store.failing.lock().unwrap().iter().any(fails) {
            // One the client doesn't try again by itself.
            return StatusCode::NOT_IMPLEMENTED.into_response();
        }
        let now = store.objects.lock().unwrap().get(&s3_path).cloned();
        let there = match asked.get("versionId") {
            Some(v) => {
                let old = store.replaced.lock().unwrap();
                let old = old.iter().find(|(k, o)| *k == s3_path && o.version == *v);
                now.filter(|o| o.version == *v)
                    .or_else(|| old.map(|(_, o)| o.clone()))
            }
            None => now,
        };
        let Some(o) = there else {
            return (
                StatusCode::NOT_FOUND,
                [("content-type", "application/xml")],
                format!(
                    "<Error><Code>NoSuchKey</Code><Message>no {}</Message></Error>",
                    uri.path()
                ),
            )
                .into_response();
        };
        let modified = chrono::DateTime::from_timestamp(o.at, 0)
            .unwrap_or_default()
            .format("%a, %d %b %Y %H:%M:%S GMT")
            .to_string();
        let mut r = if method == Method::HEAD {
            StatusCode::OK.into_response()
        } else {
            (StatusCode::OK, o.body.clone()).into_response()
        };
        let hs = r.headers_mut();
        hs.insert("last-modified", modified.parse().unwrap());
        hs.insert("content-length", o.body.len().to_string().parse().unwrap());
        if !o.etag.is_empty() {
            hs.insert("etag", o.etag.parse().unwrap());
        }
        if !o.version.is_empty() {
            hs.insert("x-amz-version-id", o.version.parse().unwrap());
        }
        if !o.content_type.is_empty() {
            hs.insert("content-type", o.content_type.parse().unwrap());
        }
        if !o.content_encoding.is_empty() {
            hs.insert("content-encoding", o.content_encoding.parse().unwrap());
        }
        return r;
    }
    let req: Value = serde_json::from_slice(&body).unwrap_or(Value::Null);
    let (service, op) = target.split_once('.').unwrap_or(("", ""));
    if op == "GetLogEvents" && req["logGroupName"] == json!(BUILD_LOGS) {
        let log = req["logStreamName"].as_str().and_then(|n| {
            store
                .build_logs
                .lock()
                .unwrap()
                .get(n.parse::<usize>().ok()?)
                .cloned()
        });
        let events: Vec<Value> = log
            .iter()
            .flat_map(|l| l.lines())
            .map(|l| json!({ "message": l, "timestamp": 1, "ingestionTime": 1 }))
            .collect();
        // CloudWatch gives the same token again at the end of a log.
        let events = if req["nextToken"].is_null() {
            events
        } else {
            Vec::new()
        };
        return ok(json!({ "events": events, "nextForwardToken": "end" }));
    }
    if op == "UpdateItem" || op == "TransactWriteItems" {
        let held = store.stopped.lock().unwrap().take_if(|(v, _)| {
            let given = |w: &Value| {
                w["ExpressionAttributeValues"]
                    .as_object()
                    .is_some_and(|o| o.values().any(|x| writes(x, v)))
            };
            let mut writes = req["TransactItems"].as_array().into_iter().flatten();
            given(&req) || writes.any(|w| given(&w["Update"]))
        });
        if let Some((_, held)) = held {
            held.came.notify_one();
            held.go.notified().await;
        }
    }
    if op == "PutItem" {
        let held = store.stopped_put.lock().unwrap().take_if(|(v, _)| {
            let item = req["Item"].as_object();
            item.is_some_and(|i| i.values().any(|x| writes(x, v)))
        });
        if let Some((_, held)) = held {
            held.came.notify_one();
            held.go.notified().await;
        }
    }
    let sets = match op {
        "UpdateItem" => &req["ExpressionAttributeValues"],
        "PutItem" => &req["Item"],
        _ => &Value::Null,
    };
    let unanswered = !sets.is_null()
        && store
            .unanswered
            .lock()
            .unwrap()
            .take_if(|v| {
                sets.as_object()
                    .is_some_and(|o| o.values().any(|x| writes(x, v)))
            })
            .is_some();
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| match service {
        "DynamoDB_20120810" => dynamo(&store, op, &req),
        "AWSCognitoIdentityProviderService" => cognito(&store, op, &req),
        "TrentService" => kms(&store, op, &req),
        "AmazonSQS" if op == "SendMessage" && store.read_fails("sqs", Some("send")) => {
            error("AccessDenied", "the queue refuses the message")
        }
        "AmazonSQS" if op == "SendMessage" => {
            let text = req["MessageBody"].as_str().unwrap_or("");
            let mut refused = store.refused_sends.lock().unwrap().clone().into_iter();
            if refused.any(|r| text.contains(&r)) {
                return error("InvalidMessageContents", "stand-in refused the message");
            }
            let mut sent = store.sent.lock().unwrap();
            sent.push((
                req["QueueUrl"].as_str().unwrap_or("").to_string(),
                req["MessageBody"].as_str().unwrap_or("").to_string(),
            ));
            let body = req["MessageBody"].as_str().unwrap_or("");
            ok(json!({
                "MessageId": format!("m-{}", sent.len()),
                "MD5OfMessageBody": format!("{:x}", md5::compute(body.as_bytes())),
            }))
        }
        // Services without a JSON target (SES's REST API: the emails a flow
        // sends) are accepted and not checked.
        "" => ok(json!({ "MessageId": "stand-in" })),
        other => store.unsupported(format!("service {other}")),
    }));
    match result {
        Ok(_) if unanswered && op == "PutItem" => internal_error(),
        Ok(_) if unanswered => error("ValidationException", "stand-in lost the answer"),
        Ok(r) => r,
        Err(p) => {
            let what = p
                .downcast_ref::<String>()
                .cloned()
                .or_else(|| p.downcast_ref::<&str>().map(|s| s.to_string()))
                .unwrap_or_else(|| "a panic".into());
            store.unsupported(format!("{target}: {what}"))
        }
    }
}

// ── DynamoDB ────────────────────────────────────────────────────────

/// Notes what IAM would authorize for one call: the action on its table (or
/// the index it queries); a batch or a transaction, each table it names.
fn record_call(store: &Store, op: &str, req: &Value) {
    let mut calls = store
        .dynamo_calls
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let mut note = |action: &str, resource: String| {
        calls.push((format!("dynamodb:{action}"), resource));
    };
    match op {
        "TransactWriteItems" | "TransactGetItems" => {
            for t in req["TransactItems"].as_array().into_iter().flatten() {
                if let Some((kind, w)) = t.as_object().and_then(|o| o.iter().next()) {
                    let action = match kind.as_str() {
                        "ConditionCheck" => "ConditionCheckItem".to_string(),
                        k => format!("{k}Item"),
                    };
                    note(&action, w["TableName"].as_str().unwrap_or("").to_string());
                }
            }
        }
        "BatchGetItem" | "BatchWriteItem" => {
            for t in req["RequestItems"].as_object().into_iter().flatten() {
                note(op, t.0.clone());
            }
        }
        _ => {
            let table = req["TableName"].as_str().unwrap_or("").to_string();
            match req["IndexName"].as_str() {
                Some(i) => note(op, format!("{table}/index/{i}")),
                None => note(op, table),
            }
        }
    }
}

struct Ctx<'a> {
    names: &'a Value,
    values: &'a Value,
}

impl Ctx<'_> {
    fn name(&self, n: &str) -> String {
        let n = n.trim();
        if n.starts_with('#') {
            self.names[n].as_str().unwrap_or(n).to_string()
        } else {
            n.to_string()
        }
    }
    fn value(&self, v: &str) -> Value {
        self.values[v.trim()].clone()
    }
}

/// Splits on `sep` outside brackets.
fn split_top(s: &str, sep: &str) -> Vec<String> {
    let mut out = Vec::new();
    let (mut depth, mut start, bytes) = (0i32, 0usize, s.as_bytes());
    let mut i = 0;
    while i < s.len() {
        match bytes[i] {
            b'(' => depth += 1,
            b')' => depth -= 1,
            _ => {}
        }
        if depth == 0 && s[i..].starts_with(sep) {
            out.push(s[start..i].to_string());
            i += sep.len();
            start = i;
            continue;
        }
        i += 1;
    }
    out.push(s[start..].to_string());
    out
}

fn num(v: &Value) -> f64 {
    v["N"].as_str().and_then(|n| n.parse().ok()).unwrap_or(0.0)
}

/// The terms of an expression joined by AND. `x BETWEEN :a AND :b` holds its
/// own AND: its two halves stay one term.
fn split_terms(e: &str) -> Vec<String> {
    let mut out: Vec<String> = Vec::new();
    for part in split_top(e, " AND ") {
        match out.last_mut() {
            Some(last) if last.contains(" BETWEEN ") && !last.contains(" AND ") => {
                last.push_str(" AND ");
                last.push_str(part.trim());
            }
            _ => out.push(part.trim().to_string()),
        }
    }
    out
}

/// A condition expression against an item (absent: an empty one).
fn holds(expr: &str, item: Option<&Obj>, c: &Ctx) -> bool {
    let e = expr.trim();
    if e.is_empty() {
        return true;
    }
    let ors = split_top(e, " OR ");
    if ors.len() > 1 {
        return ors.iter().any(|p| holds(p, item, c));
    }
    let ands = split_terms(e);
    if ands.len() > 1 {
        return ands.iter().all(|p| holds(p, item, c));
    }
    if let Some(not) = e.strip_prefix("NOT ") {
        return !holds(not, item, c);
    }
    if let Some((l, r)) = e.split_once(" BETWEEN ") {
        let (lo, hi) = r.split_once(" AND ").expect("BETWEEN has two bounds");
        let have = item.and_then(|i| i.get(&c.name(l.trim())).cloned());
        let (lo, hi) = (c.value(lo.trim()), c.value(hi.trim()));
        return have.is_some_and(
            |h| match (h["S"].as_str(), lo["S"].as_str(), hi["S"].as_str()) {
                (Some(h), Some(lo), Some(hi)) => lo <= h && h <= hi,
                _ => num(&lo) <= num(&h) && num(&h) <= num(&hi),
            },
        );
    }
    if e.starts_with('(') && e.ends_with(')') {
        return holds(&e[1..e.len() - 1], item, c);
    }
    if let Some((l, r)) = e.split_once(" IN (") {
        let have = item.and_then(|i| at(i, l.trim(), c));
        let r = r.strip_suffix(')').expect("IN has a list");
        return have.is_some_and(|h| r.split(',').any(|v| c.value(v.trim()) == h));
    }
    let attr = |n: &str| item.and_then(|i| at(i, n, c));
    if let Some(args) = e
        .strip_prefix("contains(")
        .and_then(|r| r.strip_suffix(')'))
    {
        let (a, b) = args.split_once(',').unwrap_or((args, ""));
        let have = item.and_then(|i| i.get(&c.name(a.trim())).cloned());
        let want = c.value(b.trim());
        if let Some(list) = have.as_ref().and_then(|h| h["L"].as_array()) {
            return list.contains(&want);
        }
        return match (
            have.as_ref().and_then(|h| h["S"].as_str()),
            want["S"].as_str(),
        ) {
            (Some(h), Some(w)) => h.contains(w),
            _ => false,
        };
    }
    if let Some(n) = e
        .strip_prefix("attribute_exists(")
        .and_then(|r| r.strip_suffix(')'))
    {
        return attr(n).is_some();
    }
    if let Some(n) = e
        .strip_prefix("attribute_not_exists(")
        .and_then(|r| r.strip_suffix(')'))
    {
        return attr(n).is_none();
    }
    // `size(name) < :v`: a list's, set's or string's length.
    if let Some(rest) = e.strip_prefix("size(") {
        if let Some((n, cmp)) = rest.split_once(')') {
            let len = attr(n.trim()).map_or(0.0, |v| {
                v.get("L")
                    .and_then(|l| l.as_array().map(|a| a.len()))
                    .or_else(|| v.get("SS").and_then(|l| l.as_array().map(|a| a.len())))
                    .or_else(|| v.get("S").and_then(|s| s.as_str().map(str::len)))
                    .unwrap_or(0) as f64
            });
            for op in [">=", "<=", ">", "<", "="] {
                if let Some(r) = cmp.trim().strip_prefix(op) {
                    let want = num(&c.value(r.trim()));
                    return match op {
                        ">=" => len >= want,
                        "<=" => len <= want,
                        ">" => len > want,
                        "<" => len < want,
                        _ => len == want,
                    };
                }
            }
        }
    }
    for op in ["<>", ">=", "<=", ">", "<", "="] {
        if let Some((l, r)) = e.split_once(op) {
            let (l, r) = (l.trim(), r.trim());
            let plain_name = |n: &str| {
                !n.is_empty()
                    && n.chars()
                        .all(|ch| ch.is_alphanumeric() || "_#[].".contains(ch))
            };
            let known = |n: &str| match n.starts_with(':') {
                true => c.values.get(n).is_some(),
                // Another attribute, which has to be there.
                false => plain_name(n) && attr(n).is_some(),
            };
            if !plain_name(l) || !known(r) {
                panic!("unsupported condition term {e:?}");
            }
            let want = match r.starts_with(':') {
                true => c.value(r),
                false => attr(r).unwrap_or_default(),
            };
            let have = attr(l);
            return match op {
                "<>" => have.as_ref() != Some(&want),
                ">=" | "<=" | "<" | ">" => have.is_some_and(|h| {
                    // Strings compare as strings (sort keys), numbers as numbers.
                    let ord = match (h["S"].as_str(), want["S"].as_str()) {
                        (Some(a), Some(b)) => a.cmp(b),
                        _ => num(&h)
                            .partial_cmp(&num(&want))
                            .unwrap_or(std::cmp::Ordering::Equal),
                    };
                    match op {
                        ">=" => ord.is_ge(),
                        "<=" => ord.is_le(),
                        "<" => ord.is_lt(),
                        _ => ord.is_gt(),
                    }
                }),
                _ => have.as_ref() == Some(&want),
            };
        }
    }
    panic!("unsupported condition term {e:?}")
}

/// What a `SET` gives an attribute: a value, `if_not_exists(..)`,
/// `#l[2]` as its list's name and the place in it.
fn place<'a>(part: &'a str, c: &Ctx) -> Option<(String, &'a str)> {
    let (list, i) = part.trim().strip_suffix(']')?.split_once('[')?;
    Some((c.name(list), i))
}

/// What a path such as `#l[2].#r` names in an item.
fn at(item: &Obj, path: &str, c: &Ctx) -> Option<Value> {
    let mut here = json!({ "M": item });
    for part in path.split('.') {
        here = match place(part, c) {
            Some((list, i)) => here["M"].get(list)?["L"]
                .get(i.parse::<usize>().ok()?)?
                .clone(),
            None => here["M"].get(c.name(part))?.clone(),
        };
    }
    Some(here)
}

/// `list_append(..)`, or the sum or difference of two of them.
fn set_value(item: &Obj, r: &str, c: &Ctx) -> Value {
    let r = r.trim();
    for op in [" + ", " - "] {
        if let [l, more] = split_top(r, op).as_slice() {
            let (l, more) = (num(&set_value(item, l, c)), num(&set_value(item, more, c)));
            let n = if op == " + " { l + more } else { l - more };
            return json!({ "N": n.to_string() });
        }
    }
    let args = |f: &str| {
        let inner = r.strip_prefix(f)?.strip_suffix(')')?;
        match split_top(inner, ",").as_slice() {
            [a, b] => Some((a.trim().to_string(), b.trim().to_string())),
            _ => panic!("unsupported update value {r:?}"),
        }
    };
    if let Some((a, b)) = args("list_append(") {
        let list = |e: &str| {
            set_value(item, e, c)["L"]
                .as_array()
                .cloned()
                .unwrap_or_default()
        };
        let all = [list(&a), list(&b)].concat();
        return json!({ "L": all });
    }
    if let Some((a, b)) = args("if_not_exists(") {
        return item
            .get(&c.name(&a))
            .cloned()
            .unwrap_or_else(|| set_value(item, &b, c));
    }
    if r.starts_with(':') {
        if c.values.get(r).is_some() {
            return c.value(r);
        }
        panic!("unsupported update value {r:?}");
    }
    let plain = r
        .chars()
        .all(|ch| ch.is_alphanumeric() || ch == '_' || ch == '#');
    if !plain {
        panic!("unsupported update value {r:?}");
    }
    item.get(&c.name(r)).cloned().unwrap_or(Value::Null)
}

/// Applies an update expression to an item.
fn update(item: &mut Obj, expr: &str, c: &Ctx) {
    let mut clauses: Vec<(String, String)> = Vec::new();
    let mut rest = expr.trim().to_string();
    let kw = ["SET ", "REMOVE ", "ADD ", "DELETE "];
    while !rest.is_empty() {
        let Some(k) = kw.iter().find(|k| rest.starts_with(**k)) else {
            panic!("unsupported update expression {expr:?}");
        };
        let body = &rest[k.len()..];
        let next = kw
            .iter()
            .filter_map(|n| body.find(&format!(" {}", n)))
            .min()
            .unwrap_or(body.len());
        clauses.push((k.trim().to_string(), body[..next].trim().to_string()));
        rest = body[next..].trim().to_string();
    }
    for (k, body) in clauses {
        for part in split_top(&body, ",") {
            let part = part.trim();
            match k.as_str() {
                "SET" => {
                    let Some((l, r)) = part.split_once('=') else {
                        continue;
                    };
                    let v = set_value(item, r.trim(), c);
                    match place(l, c) {
                        Some((list, i)) => {
                            let i: usize = i.parse().expect("a place in a list");
                            let all = item.get_mut(&list).and_then(|l| l["L"].as_array_mut());
                            let all = all.expect("the update names a list");
                            match all.get_mut(i) {
                                Some(old) => *old = v,
                                None => all.push(v),
                            }
                        }
                        // `#m.field`: a field of a map that is there.
                        None => match l.trim().split_once('.') {
                            Some((map, field)) => {
                                let map = item.get_mut(&c.name(map));
                                let map = map.and_then(|m| m["M"].as_object_mut());
                                let map = map.expect("the update names a map");
                                map.insert(c.name(field), v);
                            }
                            None => {
                                item.insert(c.name(l), v);
                            }
                        },
                    }
                }
                "REMOVE" => {
                    item.remove(&c.name(part));
                }
                "ADD" => {
                    let (l, r) = part.split_once(' ').unwrap_or((part, ""));
                    let name = c.name(l);
                    if let Some(more) = c.value(r)["SS"].as_array() {
                        let all = item.entry(name).or_insert_with(|| json!({ "SS": [] }));
                        let all = all["SS"].as_array_mut().expect("a set of strings");
                        for v in more {
                            if !all.contains(v) {
                                all.push(v.clone());
                            }
                        }
                        continue;
                    }
                    let have = item.get(&name).map(num).unwrap_or(0.0);
                    let add = num(&c.value(r));
                    item.insert(name, json!({ "N": (have + add).to_string() }));
                }
                "DELETE" => {
                    let (l, r) = part.split_once(' ').unwrap_or((part, ""));
                    let name = c.name(l);
                    let gone = c.value(r)["SS"].as_array().cloned().unwrap_or_default();
                    let left = item.get_mut(&name).and_then(|v| v["SS"].as_array_mut());
                    let empty = left.is_some_and(|all| {
                        all.retain(|v| !gone.contains(v));
                        all.is_empty()
                    });
                    // As DynamoDB: a set is never empty.
                    if empty {
                        item.remove(&name);
                    }
                }
                other => panic!("unsupported update clause {other}"),
            }
        }
    }
}

fn find<'a>(rows: &'a mut [Obj], key: &Obj) -> Option<&'a mut Obj> {
    rows.iter_mut().find(|r| same_key(r, key))
}

/// One write of a transaction (or on its own): whether its condition holds.
fn write_holds(rows: &[Obj], w: &Value, kind: &str) -> bool {
    let key: Obj = match kind {
        "Put" => w["Item"].as_object().cloned().unwrap_or_default(),
        "Update" | "Delete" | "ConditionCheck" => w["Key"].as_object().cloned().unwrap_or_default(),
        other => panic!("unsupported write {other}"),
    };
    let c = Ctx {
        names: &w["ExpressionAttributeNames"],
        values: &w["ExpressionAttributeValues"],
    };
    let current = rows.iter().find(|r| same_key(r, &key));
    holds(w["ConditionExpression"].as_str().unwrap_or(""), current, &c)
}

fn apply(rows: &mut Vec<Obj>, w: &Value, kind: &str) -> Obj {
    let c = Ctx {
        names: &w["ExpressionAttributeNames"],
        values: &w["ExpressionAttributeValues"],
    };
    match kind {
        "Put" => {
            let item = w["Item"].as_object().cloned().unwrap_or_default();
            rows.retain(|r| !same_key(r, &item));
            rows.push(item.clone());
            item
        }
        "Delete" => {
            // The removed item, as `ReturnValues: ALL_OLD` gives it back.
            let key = w["Key"].as_object().cloned().unwrap_or_default();
            let old = rows.iter().find(|r| same_key(r, &key)).cloned();
            rows.retain(|r| !same_key(r, &key));
            old.unwrap_or_default()
        }
        "Update" => {
            let key = w["Key"].as_object().cloned().unwrap_or_default();
            if find(rows, &key).is_none() {
                rows.push(key.clone());
            }
            let item = find(rows, &key).unwrap();
            update(item, w["UpdateExpression"].as_str().unwrap_or(""), &c);
            item.clone()
        }
        "ConditionCheck" => Obj::new(),
        other => panic!("unsupported write {other}"),
    }
}

/// Only the attributes a projection names (DynamoDB returns nothing else).
fn project(item: &Obj, req: &Value) -> Obj {
    let Some(p) = req["ProjectionExpression"].as_str() else {
        return item.clone();
    };
    let c = Ctx {
        names: &req["ExpressionAttributeNames"],
        values: &Value::Null,
    };
    let keep: Vec<String> = p.split(',').map(|n| c.name(n)).collect();
    item.iter()
        .filter(|(k, _)| keep.contains(k))
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect()
}

/// DynamoDB's refusal of a request's projection, if it refuses it
/// (`common::dynamo_projection::check`).
fn projection_refused(req: &Value) -> Option<String> {
    let p = req["ProjectionExpression"].as_str()?;
    let names: HashMap<String, String> = req["ExpressionAttributeNames"]
        .as_object()
        .into_iter()
        .flatten()
        .filter_map(|(k, v)| Some((k.clone(), v.as_str()?.to_string())))
        .collect();
    common::dynamo_projection::check(p, &names).err()
}

/// DynamoDB refuses an expression that uses a `#name` or `:value` it wasn't
/// given, and a request that gives one no expression uses: so does this.
fn placeholders_match(w: &Value) {
    let mut used_names = std::collections::BTreeSet::new();
    let mut used_values = std::collections::BTreeSet::new();
    for key in [
        "ConditionExpression",
        "UpdateExpression",
        "KeyConditionExpression",
        "FilterExpression",
        "ProjectionExpression",
    ] {
        let Some(e) = w[key].as_str() else { continue };
        let b = e.as_bytes();
        let mut i = 0;
        while i < b.len() {
            if b[i] == b'#' || b[i] == b':' {
                let start = i;
                i += 1;
                while i < b.len() && (b[i].is_ascii_alphanumeric() || b[i] == b'_') {
                    i += 1;
                }
                let tok = e[start..i].to_string();
                if b[start] == b'#' {
                    used_names.insert(tok);
                } else {
                    used_values.insert(tok);
                }
                continue;
            }
            i += 1;
        }
    }
    let given = |k: &str| -> std::collections::BTreeSet<String> {
        w[k].as_object()
            .map(|o| o.keys().cloned().collect())
            .unwrap_or_default()
    };
    let (names, values) = (
        given("ExpressionAttributeNames"),
        given("ExpressionAttributeValues"),
    );
    if names != used_names {
        panic!("expression names don't match: given {names:?}, used {used_names:?}");
    }
    if values != used_values {
        panic!("expression values don't match: given {values:?}, used {used_values:?}");
    }
}

fn dynamo(store: &Store, op: &str, req: &Value) -> Response {
    let table = req["TableName"].as_str().unwrap_or("").to_string();
    record_call(store, op, req);
    if op == "TransactWriteItems" {
        for t in req["TransactItems"].as_array().into_iter().flatten() {
            if let Some((_, w)) = t.as_object().and_then(|o| o.iter().next()) {
                placeholders_match(w);
            }
        }
    } else {
        placeholders_match(req);
    }
    // DynamoDB refuses a projection whose paths overlap (an attribute named
    // twice) before it reads anything: so does this.
    let mut projections = vec![req];
    for want in req["RequestItems"]
        .as_object()
        .into_iter()
        .flat_map(|o| o.values())
    {
        projections.push(want);
    }
    for r in projections {
        if let Some(e) = projection_refused(r) {
            return error("com.amazonaws.dynamodb.v20120810#ValidationException", &e);
        }
    }
    let mut tables = store
        .tables
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    match op {
        "BatchGetItem" => {
            let mut responses = Map::new();
            for (name, want) in req["RequestItems"].as_object().into_iter().flatten() {
                let rows = tables.entry(name.clone()).or_default();
                let found: Vec<Value> = want["Keys"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .filter_map(|k| {
                        let key = k.as_object()?;
                        let hit = rows.iter().find(|r| same_key(r, key)).map(|i| json!(i));
                        store
                            .rows_read
                            .fetch_add(hit.is_some() as usize, std::sync::atomic::Ordering::SeqCst);
                        hit
                    })
                    .collect();
                responses.insert(name.clone(), Value::Array(found));
            }
            ok(json!({ "Responses": responses, "UnprocessedKeys": {} }))
        }
        "GetItem" => {
            let key = req["Key"].as_object().cloned().unwrap_or_default();
            let pk = key
                .get("pk")
                // The runs table's key.
                .or_else(|| key.get("team_id"))
                .and_then(|v| v["S"].as_str())
                .map(str::to_string);
            let one = req["ExpressionAttributeNames"].as_object();
            let field_fails = one.into_iter().flatten().any(|(_, f)| {
                let k = format!(
                    "{}#{}",
                    pk.as_deref().unwrap_or(""),
                    f.as_str().unwrap_or("")
                );
                store.read_fails(&table, Some(&k))
            });
            if field_fails || store.read_fails(&table, pk.as_deref()) {
                return internal_error();
            }
            let rows = tables.entry(table).or_default();
            store
                .rows_read
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            match rows.iter().find(|r| same_key(r, &key)) {
                Some(i) => ok(json!({ "Item": project(i, req) })),
                None => ok(json!({})),
            }
        }
        "PutItem" | "DeleteItem" | "UpdateItem" => {
            let kind = &op[..op.len() - 4];
            if (kind == "Update" && store.update_fails(req))
                || (kind == "Put" && store.read_fails(&table, Some("put")))
            {
                return internal_error();
            }
            let rows = tables.entry(table).or_default();
            if !write_holds(rows, req, kind) {
                return error(
                    "com.amazonaws.dynamodb.v20120810#ConditionalCheckFailedException",
                    "The conditional request failed",
                );
            }
            // `ALL_OLD` on an update gives back the item as it was.
            let old =
                (kind == "Update" && req["ReturnValues"].as_str() == Some("ALL_OLD")).then(|| {
                    let key = req["Key"].as_object().cloned().unwrap_or_default();
                    rows.iter()
                        .find(|r| same_key(r, &key))
                        .cloned()
                        .unwrap_or_default()
                });
            let item = apply(rows, req, kind);
            let item = old.unwrap_or(item);
            if req["ReturnValues"].as_str().is_some_and(|v| v != "NONE") {
                ok(json!({ "Attributes": item }))
            } else {
                ok(json!({}))
            }
        }
        "TransactWriteItems" => {
            let writes: Vec<(String, String, Value)> = req["TransactItems"]
                .as_array()
                .cloned()
                .unwrap_or_default()
                .into_iter()
                .filter_map(|t| {
                    let (kind, w) = t.as_object()?.iter().next()?;
                    Some((
                        w["TableName"].as_str().unwrap_or("").to_string(),
                        kind.clone(),
                        w.clone(),
                    ))
                })
                .collect();
            // DynamoDB refuses a transaction that touches one item twice.
            let mut seen: Vec<(String, Obj)> = Vec::new();
            for (t, kind, w) in &writes {
                let key: Obj = if kind == "Put" {
                    let item = w["Item"].as_object().cloned().unwrap_or_default();
                    key_names(&item)
                        .iter()
                        .filter_map(|k| item.get(*k).map(|v| (k.to_string(), v.clone())))
                        .collect()
                } else {
                    w["Key"].as_object().cloned().unwrap_or_default()
                };
                if seen.iter().any(|(st, sk)| st == t && sk == &key) {
                    return error(
                        "com.amazonaws.dynamodb.v20120810#ValidationException",
                        "Transaction request cannot include multiple operations on one item",
                    );
                }
                seen.push((t.clone(), key));
            }
            let kind = "com.amazonaws.dynamodb.v20120810#TransactionCanceledException";
            let message = "Transaction cancelled, please refer cancellation reasons for specific reasons [ConditionalCheckFailed]";
            if store
                .cancel_transactions
                .load(std::sync::atomic::Ordering::SeqCst)
            {
                return error(kind, message);
            }
            // Which of the writes didn't hold, in their order.
            let holds: Vec<bool> = writes
                .iter()
                .map(|(t, kind, w)| {
                    let rows = tables.get(t).cloned().unwrap_or_default();
                    write_holds(&rows, w, kind)
                })
                .collect();
            if holds.contains(&false) {
                let reasons: Vec<Value> = holds
                    .iter()
                    .map(|h| match h {
                        true => json!({ "Code": "None" }),
                        false => json!({ "Code": "ConditionalCheckFailed" }),
                    })
                    .collect();
                return (
                    StatusCode::BAD_REQUEST,
                    [("content-type", "application/x-amz-json-1.0")],
                    json!({ "__type": kind, "message": message, "CancellationReasons": reasons })
                        .to_string(),
                )
                    .into_response();
            }
            for (t, kind, w) in &writes {
                apply(tables.entry(t.clone()).or_default(), w, kind);
            }
            ok(json!({}))
        }
        "Query" => {
            let c = Ctx {
                names: &req["ExpressionAttributeNames"],
                values: &req["ExpressionAttributeValues"],
            };
            let cond = req["KeyConditionExpression"].as_str().unwrap_or("");
            let parts = split_terms(cond);
            let first_value = parts
                .first()
                .and_then(|p| p.split_once('='))
                .map(|(_, v)| c.value(v))
                .and_then(|v| v["S"].as_str().map(str::to_string));
            if req["IndexName"].is_null() && store.read_fails(&table, first_value.as_deref()) {
                return internal_error();
            }
            if let Some(index) = req["IndexName"].as_str() {
                if store.read_fails(&table, Some(&format!("index {index}"))) {
                    return internal_error();
                }
            }
            let prefix = parts
                .get(1)
                .and_then(|p| p.trim().strip_prefix("begins_with("))
                .and_then(|p| p.trim_end_matches(')').split_once(','))
                .map(|(_, v)| c.value(v.trim()))
                .and_then(|v| v["S"].as_str().map(str::to_string));
            if let (Some(pk), Some(prefix)) = (first_value.as_deref(), prefix.as_deref()) {
                if req["IndexName"].is_null()
                    && store.read_fails(&table, Some(&format!("{pk}|{prefix}")))
                {
                    return internal_error();
                }
            }
            let filter = req["FilterExpression"].as_str().map(str::to_string);
            let filter_ctx = Ctx {
                names: &req["ExpressionAttributeNames"],
                values: &req["ExpressionAttributeValues"],
            };
            let mut sort = "sk".to_string();
            // The partition first, by a plain look at its key: a table of
            // thousands of rows answers as fast as DynamoDB's own lookup.
            let pk_of = |r: &Obj| -> Option<String> {
                key_names(r)
                    .first()
                    .and_then(|k| r.get(*k))
                    .and_then(|v| v["S"].as_str())
                    .map(str::to_string)
            };
            let mut rows: Vec<&Obj> = tables
                .entry(table)
                .or_default()
                .iter()
                .filter(|r| {
                    if !req["IndexName"].is_null() {
                        return true;
                    }
                    let sk_ok = prefix.as_deref().is_none_or(|p| {
                        r.get("sk")
                            .and_then(|v| v["S"].as_str())
                            .is_some_and(|sk| sk.starts_with(p))
                    });
                    sk_ok && (first_value.is_none() || pk_of(r) == first_value)
                })
                .filter(|r| {
                    parts.iter().all(|p| {
                        let p = p.trim();
                        if let Some(args) = p
                            .strip_prefix("begins_with(")
                            .and_then(|a| a.strip_suffix(')'))
                        {
                            let (a, b) = args.split_once(',').unwrap_or((args, ""));
                            let have = r.get(&c.name(a)).and_then(|v| v["S"].as_str());
                            let want = c.value(b);
                            return have
                                .is_some_and(|h| h.starts_with(want["S"].as_str().unwrap_or("")));
                        }
                        holds(p, Some(r), &c)
                    })
                })
                .collect();
            if parts.len() > 1 {
                let second = parts[1].trim();
                let name = second
                    .strip_prefix("begins_with(")
                    .and_then(|a| a.split_once(','))
                    .map(|(a, _)| a)
                    .unwrap_or_else(|| second.split(['=', '<', '>']).next().unwrap_or("sk"));
                sort = c.name(name);
            } else if let Some(idx) = req["IndexName"].as_str() {
                sort = format!("{idx}sk");
            }
            rows.sort_by_cached_key(|o| {
                o.get(&sort)
                    .and_then(|v| v["S"].as_str().map(str::to_string))
            });
            if req["ScanIndexForward"] == json!(false) {
                rows.reverse();
            }
            // As DynamoDB: start after `ExclusiveStartKey`, read at most
            // `Limit` rows, say where it stopped, and filter what was read.
            if let Some(start) = req["ExclusiveStartKey"].as_object() {
                if let Some(at) = rows.iter().position(|r| same_key(r, start)) {
                    rows.drain(..=at);
                } else {
                    let k = start
                        .get(&sort)
                        .and_then(|v| v["S"].as_str())
                        .unwrap_or("")
                        .to_string();
                    let back = req["ScanIndexForward"] == json!(false);
                    rows.retain(|r| {
                        let have = r.get(&sort).and_then(|v| v["S"].as_str()).unwrap_or("");
                        if back {
                            have < k.as_str()
                        } else {
                            have > k.as_str()
                        }
                    });
                }
            }
            let mut last: Option<Value> = None;
            if let Some(n) = req["Limit"].as_u64() {
                if rows.len() > n as usize {
                    rows.truncate(n as usize);
                    last = rows.last().map(|r| {
                        let keys: Obj = r
                            .iter()
                            .filter(|(k, _)| key_names(r).contains(&k.as_str()))
                            .map(|(k, v)| (k.clone(), v.clone()))
                            .collect();
                        json!(keys)
                    });
                }
            }
            let scanned = rows.len();
            store
                .rows_read
                .fetch_add(scanned, std::sync::atomic::Ordering::SeqCst);
            let rows: Vec<Obj> = rows
                .iter()
                .filter(|r| {
                    filter
                        .as_deref()
                        .is_none_or(|f| holds(f, Some(**r), &filter_ctx))
                })
                .map(|r| project(r, req))
                .collect();
            let mut out = json!({ "Items": rows, "Count": rows.len(), "ScannedCount": scanned });
            if let Some(k) = last {
                out["LastEvaluatedKey"] = k;
            }
            ok(out)
        }
        // A whole table on one page, filtered.
        "Scan" if req["Limit"].is_null() && req["ExclusiveStartKey"].is_null() => {
            let c = Ctx {
                names: &req["ExpressionAttributeNames"],
                values: &req["ExpressionAttributeValues"],
            };
            let filter = req["FilterExpression"].as_str().unwrap_or("");
            let all = tables.entry(table).or_default();
            store
                .rows_read
                .fetch_add(all.len(), std::sync::atomic::Ordering::SeqCst);
            let rows: Vec<Obj> = all
                .iter()
                .filter(|r| holds(filter, Some(r), &c))
                .map(|r| project(r, req))
                .collect();
            ok(json!({ "Items": rows, "Count": rows.len(), "ScannedCount": all.len() }))
        }
        other => {
            drop(tables);
            store.unsupported(format!("DynamoDB {other}"))
        }
    }
}

fn internal_error() -> Response {
    (
        StatusCode::INTERNAL_SERVER_ERROR,
        [("content-type", "application/x-amz-json-1.0")],
        json!({ "__type": "com.amazonaws.dynamodb.v20120810#InternalServerError", "message": "stand-in read failure" }).to_string(),
    )
        .into_response()
}

// ── Cognito ─────────────────────────────────────────────────────────

const MFA_CODE: &str = "123456";
/// Names the stored objects among the tables whose reads fail.
const OBJECTS: &str = "objects";

fn auth_result(u: &User) -> Value {
    json!({
        "AuthenticationResult": {
            "AccessToken": format!("at-{}", u.email),
            "IdToken": "id",
            "RefreshToken": "rt",
            "ExpiresIn": 3600,
            "TokenType": "Bearer",
        },
        "ChallengeParameters": {},
    })
}

fn attrs(u: &User) -> Value {
    json!([
        { "Name": "email", "Value": u.email },
        { "Name": "sub", "Value": u.sub },
    ])
}

fn cognito(store: &Store, op: &str, req: &Value) -> Response {
    let not_found = || error("UserNotFoundException", "User does not exist.");
    match op {
        "InitiateAuth" => {
            let email = req["AuthParameters"]["USERNAME"].as_str().unwrap_or("");
            let pw = req["AuthParameters"]["PASSWORD"].as_str().unwrap_or("");
            let Some(u) = store.user_by_email(email) else {
                return error("NotAuthorizedException", "Incorrect username or password.");
            };
            if u.password != pw {
                return error("NotAuthorizedException", "Incorrect username or password.");
            }
            if u.mfa {
                return ok(json!({
                    "ChallengeName": "SOFTWARE_TOKEN_MFA",
                    "Session": format!("session-{}", u.email),
                    "ChallengeParameters": {},
                }));
            }
            ok(auth_result(&u))
        }
        "RespondToAuthChallenge" => {
            let email = req["ChallengeResponses"]["USERNAME"].as_str().unwrap_or("");
            let code = req["ChallengeResponses"]["SOFTWARE_TOKEN_MFA_CODE"]
                .as_str()
                .unwrap_or("");
            match store.user_by_email(email) {
                Some(u) if code == MFA_CODE => ok(auth_result(&u)),
                Some(_) => error("CodeMismatchException", "Invalid code."),
                None => not_found(),
            }
        }
        "GetUser" => {
            let token = req["AccessToken"].as_str().unwrap_or("");
            match token
                .strip_prefix("at-")
                .and_then(|e| store.user_by_email(e))
            {
                Some(u) => ok(json!({ "Username": u.sub, "UserAttributes": attrs(&u) })),
                None => error("NotAuthorizedException", "Invalid access token."),
            }
        }
        "AdminGetUser" => {
            let email = req["Username"].as_str().unwrap_or("");
            match store.user_by_email(email) {
                Some(u) => ok(json!({
                    "Username": u.sub,
                    "UserAttributes": attrs(&u),
                    "UserMFASettingList": if u.mfa { json!(["SOFTWARE_TOKEN_MFA"]) } else { json!([]) },
                    "Enabled": true,
                    "UserStatus": "CONFIRMED",
                })),
                None => not_found(),
            }
        }
        "ListUsers" => {
            let filter = req["Filter"].as_str().unwrap_or("");
            let email = filter.split('"').nth(1).unwrap_or("").to_string();
            let users: Vec<Value> = store
                .user_by_email(&email)
                .map(|u| json!({ "Username": u.sub, "Attributes": attrs(&u) }))
                .into_iter()
                .collect();
            ok(json!({ "Users": users }))
        }
        other => store.unsupported(format!("Cognito {other}")),
    }
}

// ── KMS ─────────────────────────────────────────────────────────────

/// Data keys and blobs pass through as they are: enough for sealing and
/// opening to round-trip in a test.
fn kms(store: &Store, op: &str, req: &Value) -> Response {
    let b64 = |b: &[u8]| base64::engine::general_purpose::STANDARD.encode(b);
    match op {
        "GenerateDataKey" => {
            let key = b64(&[7u8; 32]);
            ok(json!({ "KeyId": "fake", "Plaintext": key, "CiphertextBlob": key }))
        }
        "Decrypt" => ok(json!({ "KeyId": "fake", "Plaintext": req["CiphertextBlob"] })),
        "Encrypt" => ok(json!({ "KeyId": "fake", "CiphertextBlob": req["Plaintext"] })),
        other => store.unsupported(format!("KMS {other}")),
    }
}

pub use crate::fake_aws_state::*;

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn the_stand_in_keeps_items_and_checks_conditions() {
        let f = start().await;
        let s = state(&f.url);
        use aws_sdk_dynamodb::types::AttributeValue as A;
        s.dynamo
            .put_item()
            .table_name("users")
            .item("pk", A::S("T".into()))
            .item("sk", A::S("USER#1".into()))
            .item("role", A::S("owner".into()))
            .send()
            .await
            .unwrap();
        // A second put on the same key under attribute_not_exists fails.
        let again = s
            .dynamo
            .put_item()
            .table_name("users")
            .item("pk", A::S("T".into()))
            .item("sk", A::S("USER#1".into()))
            .condition_expression("attribute_not_exists(pk)")
            .send()
            .await;
        assert!(again.is_err());
        s.dynamo
            .update_item()
            .table_name("users")
            .key("pk", A::S("T".into()))
            .key("sk", A::S("USER#1".into()))
            .update_expression("SET #r = :r REMOVE gone ADD n :one")
            .condition_expression("attribute_exists(pk)")
            .expression_attribute_names("#r", "role")
            .expression_attribute_values(":r", A::S("admin".into()))
            .expression_attribute_values(":one", A::N("1".into()))
            .send()
            .await
            .unwrap();
        let got = f.store.get("users", "T", "USER#1").unwrap();
        assert_eq!(got["role"], "admin");
        assert_eq!(got["n"], 1);
        let q = s
            .dynamo
            .query()
            .table_name("users")
            .key_condition_expression("pk = :pk AND begins_with(sk, :u)")
            .expression_attribute_values(":pk", A::S("T".into()))
            .expression_attribute_values(":u", A::S("USER#".into()))
            .send()
            .await
            .unwrap();
        assert_eq!(q.count(), 1);
    }
}
