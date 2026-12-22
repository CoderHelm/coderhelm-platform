//! The team's Jira sprint, read once for everybody and kept.
//!
//! Navigator, For you and For you's stuck work all rest on the same read of
//! the team's open sprint (the enabled projects' tickets, with who each is
//! assigned to). It is kept in this instance's memory and in the settings
//! table, so every instance serves it, and it is read again in the
//! background: when a Jira webhook says a ticket moved ([`refresh_after_event`]),
//! and whenever a request finds it older than [`FRESH_SECS`] (or touched by a
//! webhook). A request never waits for that read. It gets the kept board
//! with its age, and the page looks again in a moment.
//!
//! The one wait left is the very first read of a team (nothing was ever kept
//! anywhere): it is made once, up to [`COLD_WAIT`], and every later person
//! gets it kept.
//!
//! A person's own view of the sprint (their tickets, for For you's Mine and
//! Navigator's Mine) is a filter over the kept board, made in memory
//! ([`tickets_of`]); it needs no Jira call, so linking an account, picking one,
//! changing it or saying "Not me" shows the right tickets on the very next
//! read.
//!
//! The open sprint's read holds only unfinished tickets. One sprint read by
//! its id holds the finished ones too, so Navigator's "done" comes from that
//! second kept board ([`peek`]), which no request ever waits for.
//!
//! When a read lands and what it holds differs from what was kept, what is
//! built from it (Navigator's answers, For you's pages and stuck work) is
//! marked, so the next look builds them again from the new board.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, LazyLock, Mutex};
use std::time::Duration;

use common::mcp_remote::http::{GuardedHttps, Http, HttpRequest, Limit};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use tracing::warn;

use super::chat_work_tickets::JiraApp;
use super::foryou_cache as store;
use crate::AppState;

/// A kept board this young is used without a new read behind it.
pub const FRESH_SECS: i64 = 30;
/// The first read of a team, when nothing is kept anywhere, may take this long.
pub const COLD_WAIT: Duration = Duration::from_secs(6);
/// The longest one call to the Jira app may take (it runs in the background).
const CALL_BUDGET: Duration = Duration::from_secs(12);
/// A kept board older than this is not shown (the table drops it too). Long
/// enough for a weekend: the first person on Monday gets Friday's board at
/// once, with its age, and the new one a moment later, instead of a wait.
const SHOWN_SECS: i64 = store::LONG_EXPIRE_SECS - 120;
/// After a read failed, how long until a page stops saying it is being read.
const FAILED_QUIET_SECS: i64 = 300;

/// The team's sprint as the Jira app sent it.
#[derive(Debug, Clone, PartialEq)]
pub struct Board {
    pub issues: Vec<Value>,
    /// `scrum` or `kanban`.
    pub kind: String,
    pub sprint: Option<Value>,
    /// The sprint has more tickets than one read returns.
    pub truncated: bool,
    /// When it was read (unix seconds).
    pub at: i64,
    /// A webhook touched it since.
    pub dirty: bool,
}

impl Board {
    fn doc(&self) -> Value {
        json!({
            "issues": self.issues,
            "kind": self.kind,
            "sprint": self.sprint,
            "truncated": self.truncated,
        })
    }

    fn of(k: &store::Kept) -> Option<Board> {
        Some(Board {
            issues: k.doc["issues"].as_array()?.clone(),
            kind: k.doc["kind"].as_str().unwrap_or("scrum").to_string(),
            sprint: k.doc["sprint"].is_object().then(|| k.doc["sprint"].clone()),
            truncated: k.doc["truncated"] == true,
            at: k.at,
            dirty: k.dirty,
        })
    }

    /// What the board says, without when it was read.
    fn digest(&self) -> String {
        let mut h = Sha256::new();
        h.update(serde_json::to_vec(&self.doc()).unwrap_or_default());
        hex::encode(h.finalize())
    }
}

/// Why there is no board.
#[derive(Debug, Clone, PartialEq)]
pub enum Missing {
    /// The site runs a Jira app from before the team sprint read.
    Old,
    /// It couldn't be read (why, in words for the person).
    Failed(String),
}

/// A kept board and how it stands.
#[derive(Debug, Clone)]
pub struct Served {
    pub board: Arc<Board>,
    /// Seconds since it was read.
    pub age: i64,
    /// A newer read is running behind it.
    pub updating: bool,
}

fn now() -> i64 {
    chrono::Utc::now().timestamp()
}

static MEM: LazyLock<Mutex<HashMap<String, Arc<Board>>>> = LazyLock::new(Default::default);
/// When a background read last failed, by its key.
static FAILED: LazyLock<Mutex<HashMap<String, i64>>> = LazyLock::new(Default::default);
/// Refreshes asked for while one was running: the running one goes again.
static AGAIN: LazyLock<Mutex<HashSet<String>>> = LazyLock::new(Default::default);

/// The Jira app's transport. A test puts its own in for a team.
pub fn http_for(team: &str) -> Arc<dyn Http> {
    #[cfg(test)]
    if let Some(h) = tests_http().lock().ok().and_then(|m| m.get(team).cloned()) {
        return h;
    }
    let _ = team;
    Arc::new(GuardedHttps)
}

#[cfg(test)]
fn tests_http() -> &'static Mutex<HashMap<String, Arc<dyn Http>>> {
    static H: LazyLock<Mutex<HashMap<String, Arc<dyn Http>>>> = LazyLock::new(Default::default);
    &H
}

/// Tests only: the transport `team`'s Jira reads go through.
#[cfg(test)]
pub fn use_http(team: &str, http: Arc<dyn Http>) {
    if let Ok(mut m) = tests_http().lock() {
        m.insert(team.to_string(), http);
    }
}

/// The key of one read: the projects and the sprint.
pub fn read_key(projects: &[String], sprint: Option<&str>) -> String {
    format!("{}|{}", projects.join(","), sprint.unwrap_or("active"))
}

/// The row name the table keeps it under.
fn row_name(key: &str) -> String {
    hex::encode(&Sha256::digest(key.as_bytes())[..12])
}

fn mem_key(team: &str, key: &str) -> String {
    format!("{team}|{key}")
}

/// The newest kept board of `key`, from this instance or from the table.
async fn newest(state: &AppState, team: &str, key: &str) -> Option<Arc<Board>> {
    let mk = mem_key(team, key);
    let local = MEM.lock().ok().and_then(|m| m.get(&mk).cloned());
    if let Some(b) = local.as_ref().filter(|b| !b.dirty && now() - b.at < 3) {
        return Some(b.clone());
    }
    let shared = store::get(state, team, store::KIND_TEAM, &row_name(key))
        .await
        .and_then(|k| Board::of(&k))
        .map(Arc::new);
    let pick = match (local, shared) {
        (Some(l), Some(r)) => Some(if r.at >= l.at { r } else { l }),
        (l, r) => l.or(r),
    };
    if let Some(b) = &pick {
        if let Ok(mut m) = MEM.lock() {
            m.insert(mk, b.clone());
        }
    }
    pick
}

/// What the Jira app said, as a board (not yet kept).
async fn fetch(
    team: &str,
    app: &JiraApp,
    projects: &[String],
    sprint: Option<&str>,
) -> Result<Board, Missing> {
    let mut ts = json!({ "projects": projects });
    if let Some(id) = sprint {
        ts["sprint_id"] = json!(id);
        ts["kind"] = json!("scrum");
    }
    let body = json!({ "forge_secret": app.secret, "team_sprint": ts });
    let http = http_for(team);
    let r = match tokio::time::timeout(
        CALL_BUDGET,
        http.send(HttpRequest::json(&app.issues_url, &body, Limit::Metadata)),
    )
    .await
    {
        Ok(Ok(r)) => r,
        Ok(Err(e)) => return Err(Missing::Failed(format!("Jira couldn't be reached: {e}"))),
        Err(_) => return Err(Missing::Failed("Jira didn't answer in time".into())),
    };
    if r.status != 200 {
        return Err(Missing::Failed(format!("Jira's app answered {}", r.status)));
    }
    let v: Value = r
        .json()
        .ok_or_else(|| Missing::Failed("Jira's app sent something unreadable".into()))?;
    if !v["team_sprint"].is_object() {
        return Err(Missing::Old);
    }
    if v["team_sprint"]["found"] != true {
        return Err(Missing::Failed(
            v["team_sprint"]["why"]
                .as_str()
                .unwrap_or("the sprint couldn't be read")
                .to_string(),
        ));
    }
    Ok(Board {
        issues: v["issues"].as_array().cloned().unwrap_or_default(),
        kind: v["team_sprint"]["kind"]
            .as_str()
            .unwrap_or("scrum")
            .to_string(),
        sprint: v["team_sprint"]["sprint"]
            .is_object()
            .then(|| v["team_sprint"]["sprint"].clone()),
        truncated: v["team_sprint"]["truncated"] == true,
        at: now(),
        dirty: false,
    })
}

/// Reads the board from Jira and keeps it (here and in the table). When what
/// it holds differs from what was kept, what is built from it is marked.
async fn refresh_now(
    state: &Arc<AppState>,
    team: &str,
    app: &JiraApp,
    projects: &[String],
    sprint: Option<&str>,
) -> Result<Arc<Board>, Missing> {
    let key = read_key(projects, sprint);
    let before = newest(state, team, &key).await;
    let board = Arc::new(fetch(team, app, projects, sprint).await?);
    if let Ok(mut m) = MEM.lock() {
        m.insert(mem_key(team, &key), board.clone());
    }
    store::put(state, team, store::KIND_TEAM, &row_name(&key), &board.doc()).await;
    let changed = before.as_ref().is_none_or(|b| b.digest() != board.digest());
    if changed {
        // What Navigator and For you built from the old board is built again
        // by the next look.
        store::touch(
            state,
            team,
            &[store::KIND_NAV, store::KIND_STUCK, store::KIND_PAGE],
            None,
            false,
        )
        .await;
    }
    Ok(board)
}

/// Reads the board again behind the request. One at a time per read on this
/// instance; a call that comes while one runs makes it go once more.
pub fn refresh_in_background(
    state: &Arc<AppState>,
    team: &str,
    app: &JiraApp,
    projects: &[String],
    sprint: Option<&str>,
) -> bool {
    let key = mem_key(team, &read_key(projects, sprint));
    let (state, team, app, projects, sprint) = (
        state.clone(),
        team.to_string(),
        app.clone(),
        projects.to_vec(),
        sprint.map(str::to_string),
    );
    let again_key = key.clone();
    let started = store::spawn_once(format!("team-board#{key}"), async move {
        loop {
            let read = refresh_now(&state, &team, &app, &projects, sprint.as_deref()).await;
            if let Ok(mut f) = FAILED.lock() {
                match &read {
                    Ok(_) => f.remove(&again_key),
                    Err(_) => f.insert(again_key.clone(), now()),
                };
            }
            if let Err(Missing::Failed(why)) = read {
                warn!(
                    team = team.as_str(),
                    why = why.as_str(),
                    "team sprint not read"
                );
            }
            let again = AGAIN
                .lock()
                .map(|mut a| a.remove(&again_key))
                .unwrap_or(false);
            if !again {
                break;
            }
        }
    });
    if !started {
        if let Ok(mut a) = AGAIN.lock() {
            a.insert(key);
        }
    }
    started
}

/// The team's board for a request. A kept board is served at once, with its
/// age, and read again behind the request when it is old, touched by a
/// webhook or `force`d (the page's own refresh). With nothing kept anywhere
/// the first read is waited for, up to [`COLD_WAIT`].
pub async fn read(
    state: &Arc<AppState>,
    team: &str,
    app: &JiraApp,
    projects: &[String],
    sprint: Option<&str>,
    force: bool,
) -> Result<Served, Missing> {
    let key = read_key(projects, sprint);
    let t = now();
    if let Some(b) = newest(state, team, &key)
        .await
        .filter(|b| t - b.at < SHOWN_SECS)
    {
        let age = (t - b.at).max(0);
        let stale = force || b.dirty || age >= FRESH_SECS;
        if stale {
            refresh_in_background(state, team, app, projects, sprint);
        }
        return Ok(Served {
            board: b,
            age,
            updating: stale,
        });
    }
    // Nothing was ever kept: this read is the team's first.
    let (st, team_s, app_s, projects_s, sprint_s) = (
        state.clone(),
        team.to_string(),
        app.clone(),
        projects.to_vec(),
        sprint.map(str::to_string),
    );
    // The first read goes on behind the answer when it takes longer than
    // the wait, inside the request (`behind`).
    let task = crate::behind::start_for(async move {
        refresh_now(&st, &team_s, &app_s, &projects_s, sprint_s.as_deref()).await
    });
    match tokio::time::timeout(COLD_WAIT, task).await {
        Ok(Ok(Ok(board))) => Ok(Served {
            board,
            age: 0,
            updating: false,
        }),
        Ok(Ok(Err(e))) => Err(e),
        _ => Err(Missing::Failed(
            "Jira didn't answer in time. The rest of CoderHelm is fine; reload in a moment.".into(),
        )),
    }
}

/// The kept board of one sprint by its id, and whether a first read of it is
/// on its way. Never waits: with nothing kept it starts the read and says so,
/// and the page looks again. A read that keeps failing is not "on its way".
pub async fn peek(
    state: &Arc<AppState>,
    team: &str,
    app: &JiraApp,
    projects: &[String],
    sprint: &str,
    force: bool,
) -> (Option<Arc<Board>>, bool) {
    let key = read_key(projects, Some(sprint));
    let t = now();
    let board = newest(state, team, &key)
        .await
        .filter(|b| t - b.at < SHOWN_SECS);
    if force
        || board
            .as_ref()
            .is_none_or(|b| b.dirty || t - b.at >= FRESH_SECS)
    {
        refresh_in_background(state, team, app, projects, Some(sprint));
    }
    let failed = FAILED
        .lock()
        .ok()
        .and_then(|f| f.get(&mem_key(team, &key)).copied())
        .is_some_and(|at| t - at < FAILED_QUIET_SECS);
    let reading = board.is_none() && !failed;
    (board, reading)
}

/// A Jira event: the team's sprint is read again now, in the background, for
/// every project the team enabled.
pub async fn refresh_after_event(state: &Arc<AppState>, team: &str) {
    let (jira, projects) = tokio::join!(
        super::chat_work_tickets::load(state, team),
        super::course::team_projects(state, team),
    );
    let Some(app) = jira.app else {
        return;
    };
    let keys: Vec<String> = projects.into_iter().map(|(k, _)| k).collect();
    if keys.is_empty() {
        return;
    }
    refresh_in_background(state, team, &app, &keys, None);
}

/// One person's tickets of the kept board: the unfinished ones assigned to
/// `account`, in board order. A filter over what is kept: no Jira call.
pub fn tickets_of(board: &Board, account: &str) -> Vec<Value> {
    board
        .issues
        .iter()
        .filter(|i| i["assignee_id"].as_str() == Some(account))
        .filter(|i| i["status_category"].as_str() != Some("done"))
        .cloned()
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn board(issues: Vec<Value>) -> Board {
        Board {
            issues,
            kind: "scrum".into(),
            sprint: None,
            truncated: false,
            at: 1,
            dirty: false,
        }
    }

    #[test]
    fn a_person_gets_their_unfinished_tickets_in_board_order() {
        let b = board(vec![
            json!({"key": "ACME-1", "assignee_id": "acct-dana", "status_category": "indeterminate"}),
            json!({"key": "ACME-2", "assignee_id": "acct-sam", "status_category": "new"}),
            json!({"key": "ACME-3", "assignee_id": "acct-dana", "status_category": "done"}),
            json!({"key": "ACME-4", "assignee_id": "acct-dana", "status_category": "new"}),
        ]);
        let mine = tickets_of(&b, "acct-dana");
        let keys: Vec<&str> = mine.iter().filter_map(|i| i["key"].as_str()).collect();
        assert_eq!(keys, ["ACME-1", "ACME-4"]);
        assert!(tickets_of(&b, "acct-nobody").is_empty());
    }

    #[test]
    fn the_digest_ignores_when_it_was_read() {
        let a = board(vec![json!({"key": "ACME-1"})]);
        let mut b = a.clone();
        b.at = 99;
        b.dirty = true;
        assert_eq!(a.digest(), b.digest());
        let c = board(vec![json!({"key": "ACME-2"})]);
        assert_ne!(a.digest(), c.digest());
    }

    #[test]
    fn a_read_is_named_by_its_projects_and_sprint() {
        let p = vec!["ACME".to_string(), "BOOK".to_string()];
        assert_ne!(read_key(&p, None), read_key(&p, Some("41")));
        assert_ne!(read_key(&p, None), read_key(&p[..1], None));
        assert_eq!(row_name(&read_key(&p, None)).len(), 24);
    }
}
