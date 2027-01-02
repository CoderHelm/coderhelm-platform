//! `GET /api/foryou`: one person's own page, read for the session's user
//! only. No route here takes a user: every read and write is keyed by the
//! session's team and the session's user.
//!
//! What it joins, all of it already read elsewhere (nothing forked):
//!
//! - **Pull requests** from the records `GET /api/prs` reads
//!   (`prs::read_all`, `common::pr_view::rows`), grouped by whose turn it is
//!   (`common::foryou::pr_group`): reviews asked of you, your pull requests
//!   returned to you, and yours waiting on someone else.
//! - **CoderHelm's runs, held tool calls and Jira** from
//!   `chat_work_needs::gather`, the same function Chat's "what needs me"
//!   uses, with the person's linked Jira account (never an email match).
//! - **The open sprint** from the team's Jira app (`sprint` read, the
//!   account id written into the JQL), with a fit band per ticket
//!   (`common::foryou::fit`).
//! - **Private stats**: what waits on you, your pull requests waiting on
//!   others, and your median review turnaround from the pull request
//!   history, with the whole team's median beside it. Nobody is named,
//!   ranked or compared.
//! - **Plans and security findings** that wait on a person
//!   (`foryou_decisions`).
//! - **Suggestions**, one per row, with their lifecycle
//!   (`common::foryou::reconcile`).
//!
//! The heavy reads are kept for 30 seconds per installation, team and user
//! ([`READS`]); the person's own settings are read fresh on every call.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::{Arc, LazyLock};
use std::time::{Duration, Instant};

use aws_sdk_dynamodb::types::AttributeValue;
use axum::{extract::State, http::StatusCode, Extension, Json};
use common::foryou::{self, Band, Evidence, Mark, Prefs, Standing, Suggestion, TicketFacts};
use common::foryou_signals;
use common::pr_history::History;
use common::pr_view::Row;
use serde::Deserialize;
use serde_json::{json, Value};
use tracing::warn;

use super::chat_work_needs as needs;
use super::foryou_cache;
use super::foryou_link::user_of;
use super::foryou_turns;
use super::run_checks::{read_key, TtlCache};
use crate::behind::on_heap;
use crate::models::Claims;
use crate::AppState;

pub type Item = HashMap<String, AttributeValue>;

/// How long one person's heavy reads are reused.
const READ_TTL: Duration = Duration::from_secs(30);
/// How long For you waits on any one outside read (Jira, GitHub) before it
/// goes on without it and says so. The page is never held longer.
pub const FOR_YOU_BUDGET: Duration = Duration::from_millis(3_000);
/// How far the history is read: expertise for review suggestions.
const HISTORY_DAYS: i64 = 90;

/// One person's heavy reads, keyed by
/// `read_key(installation_id, "foryou#<team>#<user>")`: never shared
/// between people or teams.
static READS: LazyLock<TtlCache<Arc<Reads>>> = LazyLock::new(TtlCache::new);

/// What the Jira app said about the person's open sprint.
#[derive(Debug, Clone, PartialEq)]
pub enum Sprint {
    Ok(Vec<Value>),
    /// The person hasn't linked a Jira account.
    NotLinked,
    /// The team's Jira isn't connected (why).
    NotConnected(String),
    /// The site runs an app from before the sprint read.
    Old,
    Failed(String),
}

/// Everything read for one person, besides their settings.
#[derive(Debug, Clone)]
pub struct Reads {
    pub report: needs::Report,
    pub runs: Vec<Item>,
    pub sprint: Sprint,
    pub history: Vec<History>,
    pub given: BTreeMap<String, foryou::Given>,
    pub seen_users: Vec<foryou::SeenJiraUser>,
    pub sources: Vec<Value>,
    pub site: String,
    pub read_at: i64,
    /// What came from kept Jira answers (their age; whether the page should
    /// ask again).
    pub kept: foryou_cache::Served,
}

/// Longest text of one item's reason; the page cuts it at a word with a
/// "More" link, and the rest is on the run.
const WHY_MAX: usize = 1_200;

fn now() -> i64 {
    chrono::Utc::now().timestamp()
}

fn st<'a>(item: &'a Item, k: &str) -> &'a str {
    item.get(k)
        .and_then(|v| v.as_s().ok())
        .map(String::as_str)
        .unwrap_or("")
}

fn parse_time(s: &str) -> i64 {
    needs::parse_time(s).map(|t| t.timestamp()).unwrap_or(0)
}

fn iso(t: i64) -> Option<String> {
    common::pr_view::rfc3339(t)
}

// ── The person's settings ───────────────────────────────────────────────────

/// The person's settings, or the defaults.
pub async fn read_prefs(state: &AppState, team: &str, user: &str) -> (Prefs, Option<i64>) {
    let r = state
        .dynamo
        .get_item()
        .table_name(&state.config.settings_table_name)
        .key("pk", AttributeValue::S(team.into()))
        .key("sk", AttributeValue::S(foryou::user_sk(user)))
        .consistent_read(true)
        .send()
        .await;
    let Ok(Some(item)) = r.map(|o| o.item) else {
        return (Prefs::default(), None);
    };
    let v = item
        .get("v")
        .and_then(|v| v.as_n().ok())
        .and_then(|n| n.parse().ok());
    let prefs = item
        .get("doc")
        .and_then(|d| d.as_s().ok())
        .and_then(|d| serde_json::from_str(d).ok())
        .unwrap_or_default();
    (prefs, v)
}

/// Writes the settings with a version check; `false` when someone else
/// wrote first (the caller reads again).
async fn write_prefs(
    state: &AppState,
    team: &str,
    user: &str,
    prefs: &Prefs,
    v: Option<i64>,
) -> Result<bool, StatusCode> {
    let doc = serde_json::to_string(prefs).map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    let next = v.unwrap_or(0) + 1;
    let mut put = state
        .dynamo
        .put_item()
        .table_name(&state.config.settings_table_name)
        .item("pk", AttributeValue::S(team.into()))
        .item("sk", AttributeValue::S(foryou::user_sk(user)))
        .item("doc", AttributeValue::S(doc))
        .item("v", AttributeValue::N(next.to_string()));
    put = match v {
        Some(old) => put
            .condition_expression("v = :old")
            .expression_attribute_values(":old", AttributeValue::N(old.to_string())),
        None => put.condition_expression("attribute_not_exists(sk)"),
    };
    match put.send().await {
        Ok(_) => Ok(true),
        Err(e)
            if e.as_service_error()
                .is_some_and(|x| x.is_conditional_check_failed_exception()) =>
        {
            Ok(false)
        }
        Err(e) => {
            warn!(error = %e, "For you: settings not written");
            Err(StatusCode::INTERNAL_SERVER_ERROR)
        }
    }
}

/// Changes the session user's settings: read, change, write with a version
/// check, a few tries.
pub async fn update_prefs<T>(
    state: &AppState,
    claims: &Claims,
    mut change: impl FnMut(&mut Prefs) -> Result<T, String>,
) -> Result<(Prefs, T), StatusCode> {
    let user = user_of(claims);
    for _ in 0..4 {
        let (mut prefs, v) = read_prefs(state, &claims.team_id, &user).await;
        let out = change(&mut prefs).map_err(|_| StatusCode::BAD_REQUEST)?;
        prefs.tidy(now());
        if write_prefs(state, &claims.team_id, &user, &prefs, v).await? {
            return Ok((prefs, out));
        }
    }
    Err(StatusCode::CONFLICT)
}

// ── Reads ───────────────────────────────────────────────────────────────────

/// `gather`'s store with the runs already read (the page reads them once,
/// for its own lists too).
struct Prefetched<'a> {
    runs: Result<Vec<Item>, String>,
    inner: needs::Dynamo<'a>,
}

#[async_trait::async_trait]
impl needs::Store for Prefetched<'_> {
    async fn runs(&self, _team: &str) -> Result<Vec<Item>, String> {
        self.runs.clone()
    }
    async fn approvals(&self, team: &str) -> Result<Vec<Value>, String> {
        self.inner.approvals(team).await
    }
    async fn jira_link(&self, _team: &str, _user: &str) -> Option<String> {
        // The caller passes the link it read; nothing is looked up here.
        None
    }
}

/// The person's open sprint, from the team's kept sprint (`team_jira`): a
/// filter over what is kept, with no Jira call on the request's path. Says
/// how old the board is and whether a new read runs behind it.
pub async fn sprint_of(
    state: &Arc<AppState>,
    team: &str,
    app: &super::chat_work_tickets::JiraApp,
    account: &str,
    fresh: bool,
) -> (Sprint, foryou_cache::Served) {
    use super::team_jira::{self, Missing};
    let projects: Vec<String> = super::course::team_projects(state, team)
        .await
        .into_iter()
        .map(|(k, _)| k)
        .collect();
    if projects.is_empty() {
        return (
            Sprint::NotConnected(
                "no Jira project is enabled for CoderHelm yet (Settings, Integrations)".into(),
            ),
            foryou_cache::Served::default(),
        );
    }
    match team_jira::read(state, team, app, &projects, None, fresh).await {
        Ok(s) => (
            Sprint::Ok(team_jira::tickets_of(&s.board, account)),
            foryou_cache::Served {
                oldest: Some(s.board.at),
                stale: s.updating,
                updating: s.updating,
                pending: false,
            },
        ),
        Err(Missing::Old) => (Sprint::Old, foryou_cache::Served::default()),
        Err(Missing::Failed(e)) => (Sprint::Failed(e), foryou_cache::Served::default()),
    }
}

async fn given_rows(state: &AppState, team: &str) -> BTreeMap<String, foryou::Given> {
    let mut out = BTreeMap::new();
    let Ok(r) = state
        .dynamo
        .query()
        .table_name(&state.config.settings_table_name)
        .key_condition_expression("pk = :p AND begins_with(sk, :s)")
        .expression_attribute_values(":p", AttributeValue::S(team.into()))
        .expression_attribute_values(":s", AttributeValue::S(foryou::GIVE_PREFIX.into()))
        .send()
        .await
    else {
        return out;
    };
    for i in r.items() {
        if let Some(g) = i
            .get("doc")
            .and_then(|d| d.as_s().ok())
            .and_then(|d| serde_json::from_str::<foryou::Given>(d).ok())
        {
            out.insert(g.ticket.clone(), g);
        }
    }
    out
}

/// The heavy reads for one person, from the short cache or fresh.
pub async fn reads(
    state: &Arc<AppState>,
    claims: &Claims,
    jira_account: Option<&str>,
    fresh: bool,
) -> Arc<Reads> {
    let installation = super::api::get_team_installation_id(state, &claims.team_id)
        .await
        .unwrap_or(0);
    let user = user_of(claims);
    let key = read_key(installation, &format!("foryou#{}#{user}", claims.team_id));
    let at = Instant::now();
    if !fresh {
        if let Some(hit) = READS.get(&key, at) {
            return hit;
        }
    }
    let team = claims.team_id.as_str();
    let holder = super::roles::holder_for(state, claims).await;
    let open = {
        let auds = crate::bases::audiences(state, team).await;
        let who = crate::bases::Asker {
            holder: &holder,
            email: &claims.email,
        };
        crate::bases::decide_all(&who, &auds, None)
    };
    let readable = crate::bases::readable_kinds(&holder, &open);
    let dynamo = needs::Dynamo { state };
    let (runs, jira) = tokio::join!(
        async {
            if readable.contains(&"runs") {
                needs::Store::runs(&dynamo, team).await
            } else {
                Ok(Vec::new())
            }
        },
        super::chat_work_tickets::load(state, team),
    );
    let store = Prefetched {
        runs: runs.clone(),
        inner: needs::Dynamo { state },
    };
    // The Jira app's per-person answers come through the kept ones: Jira is
    // never called on the page's path (see `foryou_cache`).
    let http = foryou_cache::KeptHttp::new(state, team, &user, fresh);
    let src = needs::Sources {
        team,
        store: &store,
        http: &http,
        jira: jira.app.as_ref(),
        jira_off: jira.off_words(),
        // Pull requests come from the records, which cost no GitHub calls.
        github: None,
        repos: &[],
        readable: &readable,
        budget: FOR_YOU_BUDGET,
    };
    let me = needs::Me {
        user: claims.sub.clone(),
        email: claims.email.trim().to_string(),
        github: claims.github_login.clone().filter(|g| !g.trim().is_empty()),
        jira_id: jira_account.map(str::to_string),
        is_admin: matches!(claims.role.as_str(), "admin" | "owner"),
    };
    let t = now();
    let sprint_fut = async {
        let none = foryou_cache::Served::default();
        if !readable.contains(&"tickets") {
            return (
                Sprint::NotConnected("your role can't see tickets".into()),
                none,
            );
        }
        let Some(app) = jira.app.as_ref() else {
            return (Sprint::NotConnected(jira.off_words().to_string()), none);
        };
        let Some(account) = jira_account else {
            return (Sprint::NotLinked, none);
        };
        sprint_of(state, team, app, account, fresh).await
    };
    let (report, (sprint, board), (history, history_failed), given, seen_users) = tokio::join!(
        Box::pin(needs::gather(&src, me, chrono::Utc::now())),
        sprint_fut,
        async {
            let read = common::pr_history::all_since(
                &state.dynamo,
                &state.config.settings_table_name,
                team,
                t - HISTORY_DAYS * 86_400,
            );
            match tokio::time::timeout(FOR_YOU_BUDGET, read).await {
                Ok(Ok(h)) => (h, None),
                Ok(Err(e)) => {
                    warn!(error = %e, "For you: history not read");
                    (Vec::new(), Some("it couldn't be read".to_string()))
                }
                Err(_) => {
                    warn!("For you: history not read in time");
                    (Vec::new(), Some("it didn't answer in time".to_string()))
                }
            }
        },
        given_rows(state, team),
        async {
            if jira_account.is_none() {
                super::foryou_link::seen_jira_users(state, team).await
            } else {
                Vec::new()
            }
        },
    );
    let mut sources: Vec<Value> = report
        .sources
        .iter()
        .filter(|s| s.name != "GitHub")
        .map(|s| match &s.read {
            needs::Read::Ok(_) => json!({"name": s.name, "read": "ok", "detail": ""}),
            needs::Read::Failed(e) => json!({"name": s.name, "read": "failed", "detail": e}),
            needs::Read::Off(w) => json!({"name": s.name, "read": "off", "detail": w}),
        })
        .collect();
    if let Some(why) = history_failed {
        sources.push(json!({"name": "Review history", "read": "failed", "detail": why}));
    }
    sources.push(match &sprint {
        Sprint::Ok(_) => json!({"name": "Sprint", "read": "ok", "detail": ""}),
        Sprint::NotLinked => json!({"name": "Sprint", "read": "off", "detail": needs::NOT_LINKED}),
        Sprint::NotConnected(w) => json!({"name": "Sprint", "read": "off", "detail": w}),
        Sprint::Old => json!({"name": "Sprint", "read": "old", "detail": "the team's Jira app is an older version that can't read a sprint; an admin updates it in Atlassian Administration"}),
        Sprint::Failed(e) => json!({"name": "Sprint", "read": "failed", "detail": e}),
    });
    let kept = http.served().join(board);
    // What is still being read for this person for the first time is not a
    // failure: the page shows without it and looks again.
    if http.served().pending {
        sources.retain(|s| s["name"] != "Jira" || s["read"] == "ok");
    }
    let v = Arc::new(Reads {
        report,
        runs: runs.unwrap_or_default(),
        sprint,
        history,
        given,
        seen_users,
        sources,
        site: jira
            .app
            .as_ref()
            .map(|a| a.site.clone())
            .unwrap_or_default(),
        read_at: t,
        kept,
    });
    // A read that leaned on an old kept answer isn't kept here: the page's
    // next ask makes it again.
    if !v.kept.stale {
        READS.put(key, v.clone(), READ_TTL, at);
    }
    v
}

/// Forgets one person's reads (after they give a ticket, link or change their
/// Jira account), so the next read shows it. Nothing here waits on Jira: the
/// person's answers are dropped, and their next read is built again from the
/// team's kept sprint, which holds their tickets already. Their kept per-person
/// Jira answers stay, marked old, and are read again behind it.
pub async fn forget(state: &AppState, claims: &Claims) {
    forget_user(state, &claims.team_id, &user_of(claims)).await;
}

/// The same for a person known by team and user id (a link made from Jira).
pub async fn forget_user(state: &AppState, team: &str, user: &str) {
    let user = user.strip_prefix("USER#").unwrap_or(user);
    let installation = super::api::get_team_installation_id(state, team)
        .await
        .unwrap_or(0);
    let key = read_key(installation, &format!("foryou#{team}#{user}"));
    READS.put(key, Arc::new(empty_reads()), Duration::ZERO, Instant::now());
    super::course::forget_person(team, user);
    tokio::join!(
        foryou_cache::touch(state, team, &[foryou_cache::KIND_HTTP], Some(user), false),
        foryou_cache::touch(
            state,
            team,
            &[
                foryou_cache::KIND_STUCK,
                foryou_cache::KIND_PAGE,
                foryou_cache::KIND_NAV,
            ],
            Some(user),
            true,
        ),
    );
}

/// What a person's own change (a link, a pick, Change, Not me, a give) means
/// for what they see: their answers are dropped ([`forget`]) and their page
/// and Navigator's Mine are built again at once, right behind the request,
/// from the kept team sprint. The next read already has their tickets. Call it
/// after the change is written; it never waits on Jira.
pub async fn person_changed(state: &Arc<AppState>, claims: &Claims) {
    forget(state, claims).await;
    let (state, claims) = (state.clone(), claims.clone());
    let key = format!("changed#{}#{}", claims.team_id, user_of(&claims));
    foryou_cache::spawn_once(key, async move {
        let params = super::course::Params {
            view: Some("mine".into()),
            ..Default::default()
        };
        let page = on_heap(|| compute_page(&state, &claims, false));
        let mine = on_heap(|| super::course::overview_value(&state, &claims, &params));
        let _ = tokio::join!(page, mine);
    });
}

fn empty_reads() -> Reads {
    Reads {
        report: needs::Report::default(),
        runs: Vec::new(),
        sprint: Sprint::NotLinked,
        history: Vec::new(),
        given: BTreeMap::new(),
        seen_users: Vec::new(),
        sources: Vec::new(),
        site: String::new(),
        read_at: 0,
        kept: foryou_cache::Served::default(),
    }
}

/// Whose a run's question is.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RunOwner {
    /// The viewer started it, is its ticket's assignee, or owns or was
    /// given it.
    Mine,
    /// Another person's.
    Other,
    /// Nobody can be named; why.
    Unowned(&'static str),
}

/// Whose run this is, for the viewer: matched by the CoderHelm user id, the
/// linked or matched GitHub and Jira identity (`needs::run_is_mine`), the
/// ticket's assignee (`tickets`, the viewer's own sprint tickets) and the
/// person it was given to. A run nobody started and nobody owns is
/// unowned, never everyone's.
pub fn run_owner(
    run: Option<&Item>,
    v: &Viewer,
    me: &needs::Me,
    tickets: &[String],
    given: Option<&foryou::Given>,
) -> RunOwner {
    if let Some(g) = given.filter(|g| !g.owner.is_empty()) {
        return if g.owner == v.user {
            RunOwner::Mine
        } else {
            RunOwner::Other
        };
    }
    let Some(run) = run else {
        return RunOwner::Unowned("its run is not among the team's recent runs");
    };
    if needs::run_is_mine(run, me, tickets) {
        return RunOwner::Mine;
    }
    let by = st(run, "requester_name").trim();
    if !by.is_empty() && !v.name.trim().is_empty() && by.eq_ignore_ascii_case(v.name.trim()) {
        return RunOwner::Mine;
    }
    match common::requester::Requester::from_run(
        st(run, "requester_key"),
        by,
        st(run, "requester_email"),
        st(run, "sender"),
    ) {
        None => RunOwner::Unowned(
            "nobody is recorded as having started it, and its ticket has no owner",
        ),
        Some(r) if r.is_coderhelm() => {
            RunOwner::Unowned("CoderHelm started it on its own, and its ticket has no owner")
        }
        Some(r) => {
            // An older run recorded only the free-text `sender`; the
            // requester read from it is matched like the recorded key.
            let key = r.key.to_lowercase();
            let mut mine = [
                (!v.email.is_empty()).then(|| format!("email:{}", v.email.to_lowercase())),
                v.github
                    .as_ref()
                    .map(|g| format!("github:{}", g.to_lowercase())),
                v.proven_jira()
                    .map(|j| format!("jira:{}", j.to_lowercase())),
            ]
            .into_iter()
            .flatten();
            if mine.any(|k| k == key)
                || (!r.email.is_empty() && r.email.eq_ignore_ascii_case(&v.email))
                || (!r.name.is_empty() && r.name.eq_ignore_ascii_case(v.name.trim()))
            {
                RunOwner::Mine
            } else {
                RunOwner::Other
            }
        }
    }
}

// ── The page, pure ──────────────────────────────────────────────────────────

/// Who the page is for.
#[derive(Debug, Clone, Default)]
pub struct Viewer {
    pub user: String,
    pub name: String,
    pub email: String,
    pub github: Option<String>,
    pub jira: Option<String>,
    pub jira_name: String,
    /// How the Jira link was made (`code`, `manual`, `email`, `name`).
    /// How the shown account was found (`code`, `manual`, `email`…), for
    /// the words only; whether it is enough to act is `jira_state`.
    pub jira_how: String,
    /// The person's Jira identity (`crate::identity`): only Linked acts.
    pub jira_state: crate::identity::JiraState,
    /// A Jira user that fits this person and another one: both are asked
    /// "Is this you?" and nobody is linked.
    pub jira_conflict: Option<(String, String)>,
    /// A team admin or owner: sees the runs nobody owns, never other
    /// people's questions.
    pub is_admin: bool,
}

impl Viewer {
    /// The Jira account only a signed code proved is theirs. A match or a
    /// pick shows a sprint list; whose runs and questions a person owns, and
    /// what they may start, ask for this.
    pub fn proven_jira(&self) -> Option<&String> {
        self.jira
            .as_ref()
            .filter(|_| self.jira_state == crate::identity::JiraState::Linked)
    }
}

/// One sprint ticket, read from the Jira app.
#[derive(Debug, Clone, Default)]
pub struct SprintTicket {
    pub key: String,
    pub title: String,
    pub status: String,
    pub category: String,
    pub priority: String,
    pub issue_type: String,
    pub labels: Vec<String>,
    pub components: Vec<String>,
    pub points: Option<f64>,
    pub description: String,
    pub sprint_name: String,
    pub sprint_end: String,
}

pub fn sprint_ticket(v: &Value) -> SprintTicket {
    let s = |k: &str| v[k].as_str().unwrap_or("").to_string();
    let list = |k: &str| -> Vec<String> {
        v[k].as_array()
            .into_iter()
            .flatten()
            .filter_map(|x| x.as_str().map(str::to_string))
            .collect()
    };
    SprintTicket {
        key: s("key"),
        title: s("summary"),
        status: s("status"),
        category: s("status_category"),
        priority: s("priority"),
        issue_type: s("type"),
        labels: list("labels"),
        components: list("components"),
        points: v["points"].as_f64(),
        description: s("description"),
        sprint_name: v["sprint"]["name"].as_str().unwrap_or("").to_string(),
        sprint_end: v["sprint"]["end_date"].as_str().unwrap_or("").to_string(),
    }
}

/// The repositories a ticket would change, and how that is known: a
/// `coderhelm:<owner/repo>` label, the ticket naming a repository, or where
/// this project's earlier runs went.
pub fn repo_hints(
    t: &SprintTicket,
    team_repos: &[String],
    runs: &[Item],
) -> (Vec<String>, &'static str) {
    let pinned: Vec<String> = t
        .labels
        .iter()
        .filter_map(|l| l.split_once(':'))
        .filter(|(p, r)| p.eq_ignore_ascii_case("coderhelm") && r.contains('/'))
        .map(|(_, r)| r.to_string())
        .collect();
    if !pinned.is_empty() {
        return (pinned, "label");
    }
    let text = format!("{} {}", t.title, t.description).to_ascii_lowercase();
    let named: Vec<String> = team_repos
        .iter()
        .filter(|r| {
            let r = r.to_ascii_lowercase();
            text.contains(&r)
        })
        .cloned()
        .collect();
    if !named.is_empty() {
        return (named, "ticket");
    }
    let project = t.key.split('-').next().unwrap_or("");
    let mut counts: BTreeMap<String, usize> = BTreeMap::new();
    for r in runs {
        let tk = st(r, "ticket_id");
        let repo = st(r, "repo");
        if !project.is_empty() && !repo.is_empty() && tk.starts_with(&format!("{project}-")) {
            *counts.entry(repo.to_string()).or_default() += 1;
        }
    }
    let mut best: Vec<(usize, String)> = counts.into_iter().map(|(r, n)| (n, r)).collect();
    best.sort_by(|a, b| b.0.cmp(&a.0).then(a.1.cmp(&b.1)));
    match best.first() {
        Some((n, r)) if *n >= 2 => (vec![r.clone()], "history"),
        _ => (Vec::new(), ""),
    }
}

/// What a run that hasn't started coding waits for.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct Waiting {
    /// To follow "Waiting for": "ACME-9 to merge".
    pub what: String,
    /// Held by the team's order, which a person can change; `false` when the
    /// plan found the change it builds on isn't there yet.
    pub by_order: bool,
}

/// What `item` waits for, when it waits for another ticket.
pub fn waiting_of(item: &Item) -> Option<Waiting> {
    if st(item, "status") != common::run_status::AWAITING_CHANGE {
        return None;
    }
    let dep = common::change_wait::Dependency::from_json(st(item, common::change_wait::FIELD))
        .unwrap_or_default();
    Some(Waiting {
        what: dep.waiting_for(),
        by_order: !dep.rule_id.is_empty(),
    })
}

fn waiting_label(w: &Waiting) -> String {
    format!("Waiting for {}", w.what)
}

/// A run's stage on the page's bar.
pub fn stage_of(item: &Item) -> (&'static str, String) {
    let status = st(item, "status");
    if status == common::run_status::NEEDS_INPUT {
        return ("waiting", "Waiting on you".into());
    }
    match st(item, "current_pass") {
        "" | "triage" | "plan" => ("planning", "Planning".into()),
        "ci" | "ci_fix" | "fix_ci" => ("ci", "CI".into()),
        "feedback" | "fix_round" => ("coding", "Addressing review".into()),
        _ => ("coding", "Coding".into()),
    }
}

/// Whether the row's pull request can be nudged, and the nudge already sent.
fn nudge_of(row: &Row, v: &Viewer, nudges: &BTreeMap<String, foryou::Nudged>) -> Value {
    let me = v.github.as_deref().unwrap_or_default();
    let to = foryou::nudge_target(&row.turn, &row.next.from, me);
    let key = format!("{}#{}", row.repo.to_ascii_lowercase(), row.number);
    let sent = nudges.get(&key).map(|n| {
        json!({
            "to": n.to,
            "by": n.by_login,
            "at": n.at,
            "mine": n.by_user == v.user,
            "comment_url": n.comment_url,
            "until": n.at + foryou::NUDGE_SECS as i64,
        })
    });
    json!({"to": to, "sent": sent})
}

fn first_person(from: &[String]) -> Option<String> {
    from.iter()
        .find_map(|f| f.strip_prefix("person:"))
        .map(str::to_string)
}

/// What a pull request on this page is called and its one action. A review
/// says what it asks of you; everything else is the pull request's own
/// plain status, the same words as on the pull requests page.
fn pr_label(row: &Row) -> (&str, &'static str) {
    match row.state.as_str() {
        "needs_review" => ("Review requested", "Review"),
        // Its author's move: nobody is asked yet, which is done on GitHub.
        "needs_reviewer" => ("No reviewer yet", "Ask a reviewer"),
        "re_review" => ("Review again", "Review"),
        "needs_code_owner" => ("Code owner review", "Review"),
        "checks_failing" => (&row.state_label, "Open checks"),
        "changes_requested" => (&row.state_label, "See comments"),
        "conflicts" => (&row.state_label, "Resolve"),
        "open_threads" => (&row.state_label, "Reply"),
        "ready_to_merge" | "ready_auto_merge" => (&row.state_label, "Merge"),
        "needs_decision" => (&row.state_label, "Decide"),
        _ => ("Your turn", "Open"),
    }
}

fn pr_href(row: &Row, action: &str) -> String {
    match action {
        "Review" | "Merge" | "Decide" => {
            let q = format!(
                "repo={}&number={}",
                urlencoding::encode(&row.repo),
                row.number
            );
            match row.coderhelm.as_ref().and_then(|c| c.run_id.clone()) {
                Some(run) => format!("/foryou/pr?{q}&run={}", urlencoding::encode(&run)),
                None => format!("/foryou/pr?{q}"),
            }
        }
        "Open checks" => format!("{}/checks", row.url),
        _ => row.url.clone(),
    }
}

fn since_of(row: &Row) -> String {
    row.waiting_since
        .clone()
        .or_else(|| row.next.since.clone())
        .or_else(|| row.updated_at.clone())
        .unwrap_or_default()
}

/// A ticket key at the start of a need's "what" ("BOOK-101 Store ...").
fn key_of(what: &str) -> Option<String> {
    let w = what.split_whitespace().next()?;
    super::chat_work_tickets::valid_key(w).then(|| w.to_string())
}

/// Pure: one review suggestion per pull request, and none for a pull request
/// another row of the page already carries (`carried`, item keys
/// `pr:owner/name#n`). The suggested row and the suggestion go together.
pub fn dedupe_suggested(
    visible: &mut Vec<Suggestion>,
    rows: &mut Vec<Value>,
    carried: &BTreeSet<String>,
) {
    let mut seen = BTreeSet::new();
    visible.retain(|s| {
        if s.kind != "review" {
            return true;
        }
        let target = s.target.clone().unwrap_or_default();
        !carried.contains(&target) && seen.insert(target)
    });
    let mut seen_rows = BTreeSet::new();
    rows.retain(|r| {
        let k = r["key"].as_str().unwrap_or("").to_string();
        seen.contains(&k) && seen_rows.insert(k)
    });
}

/// Everything the page builds from, read and pure.
pub struct Input<'a> {
    pub viewer: &'a Viewer,
    pub rows: &'a [Row],
    pub records: &'a [common::pr_record::PrRecord],
    pub reads: &'a Reads,
    pub team_repos: &'a [String],
    pub layout: foryou::Layout,
    pub now: i64,
    /// What each sprint ticket's repository holds for tests, read from it
    /// (`foryou_tests`).
    pub repo_tests: &'a BTreeMap<String, foryou::RepoTests>,
    /// Live nudges by `repo#number` (`foryou_nudge`).
    pub nudges: &'a BTreeMap<String, foryou::Nudged>,
    /// What the signals read (`foryou_signals::gather`); `None` for a page
    /// built without them (an older read, a test).
    pub gathered: Option<&'a super::foryou_signals::Gathered>,
    /// Plans and security findings that wait on a person
    /// (`foryou_decisions`).
    pub decisions: &'a [Value],
}

/// What a run's row waits on: the code of its pull request's standing when
/// that asks a person, else the run's status. A question or a plan is asked
/// by the run itself, whatever its pull request waits on.
fn ask_code(kind: &str, run: &Item) -> String {
    let standing =
        common::merge_standing::Standing::from_json(st(run, common::merge_standing::FIELD));
    match standing {
        Some(s) if kind == "wait" && s.needs_person => s.code,
        _ => st(run, "status").to_string(),
    }
}

/// The page, for one person, from what was read. Changes `prefs` only in
/// what the suggestions' lifecycle keeps (`shown`, re-shown dismissals).
pub fn build(input: &Input, prefs: &mut Prefs) -> Value {
    let v = input.viewer;
    let now = input.now;
    let login = v.github.clone().unwrap_or_default();
    let reads = input.reads;
    let mut needs_out: BTreeMap<&str, Vec<Value>> = BTreeMap::new();
    let mut waiting: Vec<Value> = Vec::new();
    let mut later: Vec<Value> = Vec::new();

    let mut place = |group: &'static str, item: Value, since: &str, later: &mut Vec<Value>| {
        let key = item["key"].as_str().unwrap_or("").to_string();
        match foryou::standing(prefs.marks.get(&key), since, now) {
            Standing::Open => match group {
                "waiting" => waiting.push(item),
                g => needs_out.entry(g).or_default().push(item),
            },
            Standing::Snoozed(until) => {
                let mut it = item;
                it["snoozed_until"] = json!(iso(until));
                it["later"] = json!("snoozed");
                later.push(it);
            }
            Standing::Done => {}
        }
    };

    // Pull requests.
    for row in input.rows {
        let Some(g) = foryou::pr_group(row, &login) else {
            continue;
        };
        let since = since_of(row);
        let key = format!("pr:{}#{}", row.repo, row.number);
        let by_coderhelm = row.author.coderhelm;
        match g {
            foryou::PrGroup::Reviews | foryou::PrGroup::Returned => {
                let (label, action) = pr_label(row);
                let who = if g == foryou::PrGroup::Reviews {
                    Some(row.author.login.clone())
                } else {
                    row.reviews
                        .changes_requested_by
                        .first()
                        .cloned()
                        .or_else(|| first_person(&row.next.from))
                        .filter(|p| !p.eq_ignore_ascii_case(&login))
                };
                // How much there is to read, for a pull request you review.
                let lines = row.size.as_ref().map_or(0, |s| s.additions + s.deletions);
                let size = (g == foryou::PrGroup::Reviews && lines > 0)
                    .then(|| json!({"lines": lines, "minutes": foryou::review_minutes(lines)}));
                let item = json!({
                    "size": size,
                    "key": key,
                    "group": if g == foryou::PrGroup::Reviews { "reviews" } else { "returned" },
                    "kind": row.state,
                    "code": row.next.code,
                    "label": label,
                    "where": format!("{}#{}", row.repo, row.number),
                    "title": row.title,
                    "why": row.next.text,
                    "since": since,
                    "who": who,
                    "by_coderhelm": by_coderhelm,
                    "action": {"label": action, "href": pr_href(row, action)},
                    "href": row.url,
                    "pr": {"repo": row.repo, "number": row.number},
                    "run_id": row.coderhelm.as_ref().and_then(|c| c.run_id.clone()),
                });
                let group = if g == foryou::PrGroup::Reviews {
                    "reviews"
                } else {
                    "returned"
                };
                place(group, item, &since, &mut later);
            }
            foryou::PrGroup::Waiting => {
                let next_who = first_person(&row.next.from);
                let item = json!({
                    "key": key,
                    "where": format!("{}#{}", row.repo, row.number),
                    "title": row.title,
                    "next": {
                        "who": next_who,
                        "what": common::pr_needs::inline(&row.state_label),
                        "text": row.next.text,
                        "turn": row.turn,
                    },
                    "since": since,
                    "by_coderhelm": by_coderhelm,
                    "href": row.url,
                    "nudge_href": row.url,
                    "nudge": nudge_of(row, v, input.nudges),
                    "pr": {"repo": row.repo, "number": row.number},
                });
                place("waiting", item, &since, &mut later);
            }
        }
    }

    // CoderHelm asks you (from gather), and Jira's FYI.
    let mut sprint_keys: BTreeSet<String> = BTreeSet::new();
    let tickets: Vec<SprintTicket> = match &reads.sprint {
        Sprint::Ok(list) => list.iter().map(sprint_ticket).collect(),
        _ => Vec::new(),
    };
    for t in &tickets {
        sprint_keys.insert(t.key.clone());
    }
    let me_ask = needs::Me {
        user: v.user.clone(),
        email: v.email.clone(),
        github: v.github.clone(),
        jira_id: v.proven_jira().cloned(),
        is_admin: v.is_admin,
    };
    let ask_tickets: Vec<String> = sprint_keys.iter().cloned().collect();
    let mut unowned: Vec<Value> = Vec::new();
    // The runs that ask this person something: the list of work in progress
    // says "waiting on you" for these and no other, so the two never differ.
    let mut asked: BTreeSet<String> = BTreeSet::new();
    for n in &reads.report.needs {
        if !n.urgency.is_need() {
            continue;
        }
        match n.kind {
            "run" => {
                let run_id = n
                    .link
                    .split("id=")
                    .nth(1)
                    .map(|s| s.split('&').next().unwrap_or(s).to_string())
                    .unwrap_or_default();
                // CoderHelm's own failure is CoderHelm's to mend, never a
                // question for a person.
                if common::rendered::is_own_failure(&n.detail)
                    || common::rendered::is_own_failure(&n.action)
                {
                    continue;
                }
                let run = reads.runs.iter().find(|r| st(r, "run_id") == run_id);
                let ticket_id = run.map_or("", |r| st(r, "ticket_id"));
                let ticket_key = key_of(&n.what).unwrap_or_default();
                let given = reads
                    .given
                    .get(ticket_id)
                    .or_else(|| reads.given.get(&ticket_key));
                match run_owner(run, v, &me_ask, &ask_tickets, given) {
                    RunOwner::Mine => {}
                    RunOwner::Other => continue,
                    RunOwner::Unowned(reason) => {
                        if v.is_admin {
                            unowned.push(json!({
                                "key": format!("unowned:{run_id}"),
                                "title": n.what,
                                "where": n.loc,
                                "reason": reason,
                                "since": n.since,
                                "href": n.link,
                            }));
                        }
                        continue;
                    }
                }
                asked.insert(run_id.clone());
                let is_plan = n.detail.contains(foryou::PLAN_QUESTION);
                let clean = common::rendered::strip_ansi(&n.detail);
                let question = clean
                    .lines()
                    .find(|l| !l.trim().is_empty())
                    .unwrap_or("")
                    .trim()
                    .trim_start_matches(['-', '1', '.', ' '])
                    .to_string();
                let label = if is_plan {
                    "Plan to approve"
                } else if n.action.starts_with("Answer") {
                    "Question"
                } else {
                    "Waiting on you"
                };
                let ticket = key_of(&n.what);
                let title = match &ticket {
                    Some(k) => n.what.trim_start_matches(k.as_str()).trim().to_string(),
                    None => n.what.clone(),
                };
                let where_ = [ticket.clone().unwrap_or_default(), n.loc.clone()]
                    .into_iter()
                    .filter(|x| !x.is_empty())
                    .collect::<Vec<_>>()
                    .join(" \u{b7} ");
                let kind = if is_plan {
                    "plan"
                } else if label == "Question" {
                    "question"
                } else {
                    "wait"
                };
                let why = if question.is_empty() {
                    n.action.clone()
                } else if is_plan {
                    "CoderHelm wrote the plan and waits for your OK before coding.".to_string()
                } else {
                    format!(
                        "CoderHelm asks: {}",
                        common::rendered::clip(&question, WHY_MAX)
                    )
                };
                let action = match kind {
                    "plan" => "Review plan",
                    "question" => "Answer",
                    _ => "Open",
                };
                let href = if run_id.is_empty() {
                    n.link.clone()
                } else {
                    format!("/foryou/answer?run={}", urlencoding::encode(&run_id))
                };
                let item = json!({
                    "key": format!("run:{run_id}"),
                    "group": "asks",
                    "kind": kind,
                    "code": run.map(|r| ask_code(kind, r)),
                    "label": label,
                    "where": where_,
                    "title": title,
                    "why": why,
                    "since": n.since,
                    "who": Value::Null,
                    "by_coderhelm": true,
                    "action": {"label": action, "href": href},
                    "href": n.link,
                    "run_id": run_id,
                    "ticket": ticket,
                });
                place("asks", item, &n.since.clone(), &mut later);
            }
            "record" => {
                let why = if n.detail.is_empty() {
                    n.action.clone()
                } else {
                    format!("CoderHelm asks to {}", n.detail.trim_end_matches('.'))
                };
                let item = json!({
                    "key": format!("approval:{}:{}", n.what, n.since),
                    "group": "asks",
                    "kind": "approval",
                    "label": "Approval",
                    "where": n.loc,
                    "title": n.what,
                    "why": why,
                    "since": n.since,
                    "who": Value::Null,
                    "by_coderhelm": true,
                    "action": {"label": "Review and approve", "href": n.link},
                    "href": n.link,
                });
                place("asks", item, &n.since.clone(), &mut later);
            }
            "ticket" => {
                let key = key_of(&n.what).unwrap_or_default();
                if sprint_keys.contains(&key) && !n.action.starts_with("Reply") {
                    continue;
                }
                let fyi = n.action.starts_with("Reply");
                later.push(json!({
                    "key": format!("jira:{key}"),
                    "later": if fyi { "fyi" } else { "not_in_sprint" },
                    "title": n.what.trim_start_matches(key.as_str()).trim(),
                    "where": key,
                    "why": n.action,
                    "since": n.since,
                    "href": n.link,
                }));
            }
            _ => {}
        }
    }

    for d in input.decisions {
        let since = d["since"].as_str().unwrap_or("").to_string();
        place("asks", d.clone(), &since, &mut later);
    }

    // CoderHelm working for you.
    let me_needs = needs::Me {
        user: v.user.clone(),
        email: v.email.clone(),
        github: v.github.clone(),
        jira_id: v.proven_jira().cloned(),
        is_admin: false,
    };
    let mine: Vec<String> = sprint_keys.iter().cloned().collect();
    let mut working: Vec<Value> = Vec::new();
    let mut runs_by_ticket: BTreeMap<String, &Item> = BTreeMap::new();
    for r in &reads.runs {
        let tk = st(r, "ticket_id");
        if !tk.is_empty() {
            let newer = runs_by_ticket
                .get(tk)
                .is_none_or(|o| st(o, "created_at") < st(r, "created_at"));
            if newer {
                runs_by_ticket.insert(tk.to_string(), r);
            }
        }
        let status = st(r, "status");
        let waits = waiting_of(r);
        let active = common::pr_view::RUN_ACTIVE.contains(&status)
            || status == common::run_status::NEEDS_INPUT
            || waits.is_some();
        let given_to_me = reads.given.get(tk).is_some_and(|g| g.owner == v.user);
        if !active || !(needs::run_is_mine(r, &me_needs, &mine) || given_to_me) {
            continue;
        }
        let (stage, mut stage_label) = stage_of(r);
        let id = st(r, "run_id");
        let on_you = stage == "waiting" && asked.contains(id);
        let mut note = format!(
            "CoderHelm is {}.",
            common::pr_view::what_of(st(r, "current_pass"))
        );
        if stage == "waiting" && !on_you {
            stage_label = "Paused".into();
            note = if super::api::pause_of(r).is_some() {
                "The team's token limit is reached. It goes on by itself.".into()
            } else {
                "It has no question for you. Open the run to see why it stopped.".into()
            };
        }
        if let Some(w) = &waits {
            stage_label = waiting_label(w);
            note = "It starts by itself then. There is nothing to do.".into();
        }
        let pr = st(r, "pr_url");
        working.push(json!({
            "run_id": id,
            "ticket": (!tk.is_empty()).then(|| tk.to_string()),
            "repo": st(r, "repo"),
            "title": st(r, "title"),
            "started_at": st(r, "created_at"),
            "stage": stage,
            "stage_label": stage_label,
            "note": note,
            "waiting_for": waits,
            "waiting_on_you": on_you,
            "plan_first": reads.given.get(tk).is_some_and(|g| g.plan_first),
            "owner": "you",
            "delegate": "CoderHelm",
            "pr": (!pr.is_empty()).then(|| json!({"url": pr, "number": st(r, "pr_number")})),
            "href": format!("/runs/detail?id={}", urlencoding::encode(id)),
        }));
    }

    // The sprint, with a fit per ticket.
    let mut sprint_tickets: Vec<Value> = Vec::new();
    let mut facts: Vec<(SprintTicket, foryou::Fit, TicketFacts)> = Vec::new();
    for t in &tickets {
        let (repos, source) = repo_hints(t, input.team_repos, &reads.runs);
        let run = runs_by_ticket.get(&t.key);
        let given = reads.given.get(&t.key);
        let delegated = run.map(|r| {
            let (stage, label) = stage_of(r);
            let status = st(r, "status");
            let waits = waiting_of(r);
            let done = !common::pr_view::RUN_ACTIVE.contains(&status)
                && status != common::run_status::NEEDS_INPUT
                && waits.is_none();
            let on_you = stage == "waiting" && asked.contains(st(r, "run_id"));
            let label = if let Some(w) = &waits {
                waiting_label(w)
            } else if stage == "waiting" && !on_you {
                "Paused".to_string()
            } else {
                label
            };
            json!({
                "run_id": st(r, "run_id"),
                "status": status,
                "stage": if done { "done" } else { stage },
                "label": if done { status.replace('_', " ") } else { label },
                "waiting_for": waits,
                "waiting_on_you": on_you,
                "plan_first": given.is_some_and(|g| g.plan_first),
            })
        });
        // Given here, and no run yet: starting, or not started after a while.
        let starting = given
            .filter(|g| run.is_none_or(|r| parse_time(st(r, "created_at")) < g.given_at))
            .map(|g| {
                let late = now - g.given_at > 180;
                // Given to start after another ticket: said from the give on,
                // before there is a run to say it.
                let waits = (!late && !g.waits_for.is_empty()).then(|| Waiting {
                    what: g.waits_for.clone(),
                    by_order: true,
                });
                json!({
                    "run_id": Value::Null,
                    "status": if late { "not_started" } else { "starting" },
                    "stage": if late { "not_started" } else { "starting" },
                    "label": match &waits {
                        Some(w) => waiting_label(w),
                        None if late => "Not started yet".to_string(),
                        None => "Starting".to_string(),
                    },
                    "waiting_for": waits,
                    "waiting_on_you": false,
                    "plan_first": g.plan_first,
                })
            });
        let active_run = run.is_some_and(|r| {
            let s = st(r, "status");
            common::pr_view::RUN_ACTIVE.contains(&s)
                || s == common::run_status::NEEDS_INPUT
                || s == common::run_status::AWAITING_CHANGE
        });
        let delegated = if starting.is_some() && !active_run {
            starting
        } else if active_run {
            delegated
        } else {
            None
        };
        let tf = TicketFacts {
            key: t.key.clone(),
            title: t.title.clone(),
            description: t.description.clone(),
            issue_type: t.issue_type.clone(),
            labels: t.labels.clone(),
            components: t.components.clone(),
            priority: t.priority.clone(),
            points: t.points,
            repos: repos.clone(),
            repo_source: source.into(),
            tests: None,
            tests_why: String::new(),
        };
        let mut tf = tf;
        if repos.len() == 1 {
            let named = foryou::named_files(&t.description);
            let (has, why) =
                foryou::tests_signal(&repos[0], input.repo_tests.get(&repos[0]), &named);
            tf.tests = has;
            tf.tests_why = why;
        }
        let fit = (t.category == "new" && delegated.is_none()).then(|| foryou::fit(&tf));
        let its_prs: Vec<&Row> = input
            .rows
            .iter()
            .filter(|r| {
                common::course_state::keys_of_pr(&r.title, &r.head)
                    .iter()
                    .any(|k| k.eq_ignore_ascii_case(&t.key))
            })
            .collect();
        let pr_is = |state: &str| its_prs.iter().any(|r| r.state == state);
        // The stage Navigator gives it too, so the two pages agree.
        let newest = run.map(|r| st(r, "status"));
        let stage = common::ticket_stage::stage_of(
            &t.category,
            &t.status,
            common::ticket_stage::Work {
                pr_open: its_prs.iter().any(|r| r.status.is_some() && !r.draft),
                pr_draft: its_prs.iter().any(|r| r.status.is_some() && r.draft),
                pr_merged: pr_is("merged") || run.is_some_and(|r| st(r, "pr_outcome") == "merged"),
                in_production: false,
                run_ready: newest == Some("awaiting_change"),
                run_active: newest.is_some_and(common::ticket_stage::run_is_active),
            },
        );
        // One closed without merging says nothing of where the ticket is.
        let pr_note = its_prs.iter().find(|r| r.state != "closed").map(|r| {
            match first_person(&r.next.from) {
                Some(p) if r.turn != "you" => format!("{}#{} waits on @{p}", r.repo, r.number),
                _ => format!(
                    "{}#{} {}",
                    r.repo,
                    r.number,
                    common::pr_needs::inline(&r.state_label)
                ),
            }
        });
        let note =
            pr_note.or_else(|| (t.category == "indeterminate").then(|| "In progress".to_string()));
        sprint_tickets.push(json!({
            "key": t.key,
            "title": t.title,
            "url": if reads.site.is_empty() { Value::Null } else { json!(format!("{}/browse/{}", reads.site.trim_end_matches('/'), t.key)) },
            "status": t.status,
            "status_category": t.category,
            "stage": stage.as_str(),
            "points": t.points,
            "type": t.issue_type,
            "repos": repos,
            "repo_source": source,
            "fit": fit,
            "delegated": delegated,
            "note": note,
        }));
        if let Some(f) = fit {
            facts.push((t.clone(), f, tf));
        }
    }
    let sprint_meta = {
        let mut names: BTreeMap<&str, usize> = BTreeMap::new();
        for t in &tickets {
            if !t.sprint_name.is_empty() {
                *names.entry(t.sprint_name.as_str()).or_default() += 1;
            }
        }
        let name = names
            .iter()
            .max_by_key(|(_, n)| **n)
            .map(|(k, _)| k.to_string());
        let end = tickets
            .iter()
            .find(|t| Some(&t.sprint_name) == name.as_ref())
            .map(|t| t.sprint_end.clone())
            .filter(|e| !e.is_empty());
        let points: f64 = tickets.iter().filter_map(|t| t.points).sum();
        let project = tickets
            .first()
            .and_then(|t| t.key.split('-').next())
            .map(str::to_string);
        let end_at = end.as_deref().map(parse_time).unwrap_or(0);
        json!({
            "name": name,
            "project": project,
            "end_date": end,
            "days_left": (end_at > 0).then(|| ((end_at - now) as f64 / 86_400.0).ceil().max(0.0) as i64),
            "points": points,
        })
    };
    let sprint_end_at = sprint_meta["end_date"]
        .as_str()
        .map(parse_time)
        .unwrap_or(0);
    let sprint_out = match &reads.sprint {
        Sprint::Ok(_) => {
            json!({"state": "ok", "detail": "", "meta": sprint_meta, "tickets": sprint_tickets})
        }
        Sprint::NotLinked => {
            json!({"state": "not_linked", "detail": needs::NOT_LINKED, "meta": Value::Null, "tickets": []})
        }
        Sprint::NotConnected(w) => {
            json!({"state": "not_connected", "detail": w, "meta": Value::Null, "tickets": []})
        }
        Sprint::Old => {
            json!({"state": "app_old", "detail": "Your Jira site runs an older CoderHelm app that can't read a sprint. An admin updates it in Atlassian Administration.", "meta": Value::Null, "tickets": []})
        }
        Sprint::Failed(e) => {
            json!({"state": "failed", "detail": e, "meta": Value::Null, "tickets": []})
        }
    };

    // Suggestions.
    let as_of = iso(reads.read_at.max(1)).unwrap_or_default();
    let weekday = |t: i64| {
        chrono::DateTime::from_timestamp(t, 0)
            .map(|d| d.format("%A").to_string())
            .unwrap_or_default()
    };
    let mut computed: Vec<Suggestion> = Vec::new();
    let mut gone: BTreeMap<String, String> = BTreeMap::new();
    let durations: BTreeMap<String, i64> = {
        let mut by: BTreeMap<String, Vec<i64>> = BTreeMap::new();
        for r in &reads.runs {
            if [common::run_status::COMPLETED, common::run_status::SUCCESS]
                .contains(&st(r, "status"))
            {
                if let Some(d) = r
                    .get("duration_s")
                    .and_then(|v| v.as_n().ok())
                    .and_then(|n| n.parse::<f64>().ok())
                {
                    by.entry(st(r, "repo").to_string())
                        .or_default()
                        .push(d as i64);
                }
            }
        }
        by.into_iter()
            .filter(|(_, v)| v.len() >= 3)
            .filter_map(|(k, v)| common::pr_history::percentile(&v, 50).map(|m| (k, m)))
            .collect()
    };
    for (t, fit, tf) in &facts {
        if fit.band != Band::Good {
            continue;
        }
        let repo = tf.repos.first().cloned().unwrap_or_default();
        let mut evidence: Vec<Evidence> = fit
            .why
            .iter()
            .map(|w| Evidence {
                text: w.clone(),
                href: None,
            })
            .collect();
        if !t.sprint_name.is_empty() {
            evidence.push(Evidence {
                text: format!(
                    "In your open sprint ({}), assigned to you, not started",
                    t.sprint_name
                ),
                href: None,
            });
        }
        let reason = {
            let mut bits: Vec<String> = Vec::new();
            if fit.why.iter().any(|w| w.starts_with("Acceptance")) {
                bits.push("Acceptance criteria".into());
            }
            if fit.why.iter().any(|w| w.starts_with("Names the files")) {
                bits.push("the files are named".into());
            } else if fit.why.iter().any(|w| w.starts_with("Names the area")) {
                bits.push("the area is named".into());
            }
            let mut r = bits.join(" and ");
            if let Some(p) = t.points {
                r.push_str(&format!(
                    "; {} {}",
                    p,
                    if p == 1.0 { "point" } else { "points" }
                ));
            }
            r
        };
        let effort = match durations.get(&repo) {
            Some(secs) => format!(
                "~{} min for CoderHelm, then one PR for you to review",
                (secs / 60).max(1)
            ),
            None => "One PR for you to review".into(),
        };
        computed.push(Suggestion {
            key: format!("give:{}", t.key),
            kind: "give".into(),
            target: Some(format!("ticket:{}", t.key)),
            text: format!("Give {} to CoderHelm", t.key),
            action: "Give to CoderHelm".into(),
            href: None,
            reason,
            evidence,
            effect: "Opens a preview first. Nothing starts until you confirm. CoderHelm opens one draft pull request, and the ticket stays yours.".into(),
            effort,
            deadline: (sprint_end_at > now).then(|| format!("Sprint ends {}", weekday(sprint_end_at))),
            as_of: as_of.clone(),
            kind_words: fit.kind.clone(),
            dismiss_reasons: foryou::dismiss_reasons(&fit.kind),
            back_because: None,
            basis: foryou::basis_of(&[
                &t.key,
                &t.title,
                &t.description,
                &t.points.map(|p| p.to_string()).unwrap_or_default(),
                &t.category,
                &tf.repos.join(","),
            ]),
            basis_words: format!("{} changed (its text, estimate, status or repository)", t.key),
        });
    }
    // Review suggestions: pull requests nobody was asked to review, in files
    // you changed in your own merged pull requests.
    let my_merged: Vec<&History> = reads
        .history
        .iter()
        .filter(|h| h.merged && !login.is_empty() && h.author.eq_ignore_ascii_case(&login))
        .collect();
    let mut by_rec: BTreeMap<String, &common::pr_record::PrRecord> = BTreeMap::new();
    for r in input.records {
        by_rec.insert(format!("{}#{}", r.repo, r.number), r);
    }
    for row in input.rows {
        let k = format!("{}#{}", row.repo, row.number);
        let open_for_review = row.status.as_deref() == Some("review")
            && matches!(row.approval.by.as_str(), "nobody" | "unknown")
            && !row.draft
            && row.reviews.requested.is_empty()
            && row.reviews.approvals == 0
            && row.reviews.changes_requested_by.is_empty()
            && !row.author.login.eq_ignore_ascii_case(&login)
            && row.turn != "you";
        let Some(rec) = by_rec.get(&k) else { continue };
        if !open_for_review || !rec.requested_teams.is_empty() || my_merged.is_empty() {
            if prefs.shown.contains_key(&format!("review:{k}")) {
                let who = row.reviews.requested.first().cloned().or_else(|| {
                    rec.review_log
                        .iter()
                        .rev()
                        .find(|r| r.human)
                        .map(|r| r.who.clone())
                });
                gone.insert(
                    format!("review:{k}"),
                    match who {
                        Some(w) => {
                            format!("Someone else picked it up: @{w} took the review of {k}")
                        }
                        None => format!("It no longer needs a reviewer: {k} moved on"),
                    },
                );
            }
            continue;
        }
        let mut best: Option<(&str, usize)> = None;
        for f in &rec.files {
            let n = my_merged
                .iter()
                .filter(|h| h.files.iter().any(|x| x == f))
                .count();
            if n >= 2 && best.is_none_or(|(_, b)| n > b) {
                best = Some((f.as_str(), n));
            }
        }
        let Some((file, n)) = best else { continue };
        let lines = row
            .size
            .as_ref()
            .map(|s| s.additions + s.deletions)
            .unwrap_or(0);
        let opened = row
            .ready_at
            .clone()
            .or(row.created_at.clone())
            .unwrap_or_default();
        let key = format!("review:{k}");
        computed.push(Suggestion {
            key: key.clone(),
            kind: "review".into(),
            target: Some(format!("pr:{k}")),
            text: if sprint_end_at > now {
                format!("Review {k} before {}", weekday(sprint_end_at))
            } else {
                format!("Review {k}")
            },
            action: "Add to my reviews".into(),
            href: Some(row.url.clone()),
            reason: format!(
                "You changed {file} in {n} of your {} merged pull requests here; no reviewer yet",
                my_merged.len()
            ),
            evidence: vec![
                Evidence {
                    text: format!("{k} changes {file}"),
                    href: Some(row.url.clone()),
                },
                Evidence {
                    text: format!(
                        "You changed {file} in {n} of your {} merged pull requests in the last {HISTORY_DAYS} days",
                        my_merged.len()
                    ),
                    href: None,
                },
                Evidence {
                    text: format!("Opened by @{}; nobody has been asked to review it", row.author.login),
                    href: None,
                },
            ],
            effect: "Adds you as a reviewer on GitHub. No comment is posted.".into(),
            effort: if lines > 0 {
                foryou::review_effort(lines)
            } else {
                "A first review".into()
            },
            deadline: (sprint_end_at > now).then(|| format!("Before {} (sprint end)", weekday(sprint_end_at))),
            as_of: as_of.clone(),
            kind_words: "review suggestions".into(),
            dismiss_reasons: foryou::dismiss_reasons("review suggestions"),
            back_because: None,
            basis: foryou::basis_of(&[&k, file, &row.state, &opened]),
            basis_words: format!("{k} changed"),
        });
    }
    // Give suggestions shown before and gone now: say why.
    for (k, _) in prefs.shown.iter().filter(|(k, _)| k.starts_with("give:")) {
        let key = k.trim_start_matches("give:");
        let reason = match tickets.iter().find(|t| t.key == key) {
            None => format!("{key} left your sprint"),
            Some(t) if t.category != "new" => format!("{key} was started"),
            Some(_) if runs_by_ticket.contains_key(key) || reads.given.contains_key(key) => {
                format!("{key} is already with CoderHelm")
            }
            Some(_) => format!("{key} is no longer a good fit"),
        };
        gone.insert(k.clone(), reason);
    }
    let (mut visible, withdrawn) = foryou::reconcile(computed, prefs, &gone, now);

    // A suggested review sits in the reviews group as its own row.
    for s in visible.iter().filter(|s| s.kind == "review") {
        let k = s.target.as_deref().unwrap_or("").trim_start_matches("pr:");
        if let Some(row) = input
            .rows
            .iter()
            .find(|r| format!("{}#{}", r.repo, r.number) == k)
        {
            needs_out.entry("suggested").or_default().push(json!({
                "key": format!("pr:{k}"),
                "group": "reviews",
                "kind": "not_requested",
                "label": "Not requested of you",
                "where": k,
                "title": row.title,
                "why": format!("Opened by @{} \u{b7} no reviewer yet", row.author.login),
                "since": row.ready_at.clone().or(row.created_at.clone()),
                "who": row.author.login,
                "by_coderhelm": row.author.coderhelm,
                "action": Value::Null,
                "href": row.url,
                "suggested": true,
                // The suggestion this row is (in `suggestions`): one thing,
                // two views of it, never two things.
                "suggestion": s.key,
                "size": row.size.as_ref().map(|s| s.additions + s.deletions).filter(|l| *l > 0).map(|l| json!({"lines": l, "minutes": foryou::review_minutes(l)})),
                "pr": {"repo": row.repo, "number": row.number},
            }));
        }
    }

    // Order within groups: oldest wait first.
    let by_since = |a: &Value, b: &Value| {
        a["since"]
            .as_str()
            .unwrap_or("")
            .cmp(b["since"].as_str().unwrap_or(""))
    };
    for list in needs_out.values_mut() {
        list.sort_by(by_since);
    }
    waiting.sort_by(by_since);
    let mut reviews_list = needs_out.remove("reviews").unwrap_or_default();
    let mut returned = needs_out.remove("returned").unwrap_or_default();
    let mut asks = needs_out.remove("asks").unwrap_or_default();
    let mut suggested_rows = needs_out.remove("suggested").unwrap_or_default();
    let mut fix_list: Vec<Value> = Vec::new();
    let mut waiting_summary: Vec<Value> = Vec::new();
    if let Some(g) = input.gathered {
        let risk: Vec<foryou_signals::RiskTicket> = tickets
            .iter()
            .map(|t| {
                let end = parse_time(&t.sprint_end);
                foryou_signals::RiskTicket {
                    key: t.key.clone(),
                    title: t.title.clone(),
                    url: if reads.site.is_empty() {
                        String::new()
                    } else {
                        format!("{}/browse/{}", reads.site.trim_end_matches('/'), t.key)
                    },
                    category: t.category.clone(),
                    secs_left: if end > 0 { end - now } else { i64::MAX },
                    fit: facts
                        .iter()
                        .find(|(ft, _, _)| ft.key == t.key)
                        .map(|(_, f, _)| match f.band {
                            Band::Good => "good",
                            Band::Maybe => "maybe",
                            Band::Not => "not",
                        })
                        .unwrap_or("")
                        .to_string(),
                }
            })
            .collect();
        let sig = foryou_signals::compute(&foryou_signals::Ctx {
            login: &login,
            is_admin: g.is_admin,
            now,
            rows: input.rows,
            records: input.records,
            mains: &g.mains,
            repos: &g.repos,
            deploys: &g.deploys,
            worse: &g.worse,
            alerts: &g.alerts,
            sla: common::pr_overview::Sla::default(),
            risk: &risk,
            blocked: &g.blocked,
            held_update: g.held.as_ref(),
            claims: &g.claims,
            changed: &g.changed,
        });
        // One section only: a pull request a signal carries loses its
        // ordinary row.
        let drop_claimed = |list: &mut Vec<Value>| {
            list.retain(|i| !i["key"].as_str().is_some_and(|k| sig.claimed.contains(k)));
        };
        drop_claimed(&mut reviews_list);
        drop_claimed(&mut returned);
        drop_claimed(&mut suggested_rows);
        drop_claimed(&mut waiting);
        // The person's snoozes and done marks apply to a signal as to any row.
        let keep = |group: &mut Vec<Value>, items: &[Value], later: &mut Vec<Value>| {
            for item in items {
                let key = item["key"].as_str().unwrap_or("").to_string();
                let since = item["since"].as_str().unwrap_or("").to_string();
                match foryou::standing(prefs.marks.get(&key), &since, now) {
                    Standing::Open => group.push(item.clone()),
                    Standing::Snoozed(until) => {
                        let mut it = item.clone();
                        it["snoozed_until"] = json!(iso(until));
                        it["later"] = json!("snoozed");
                        later.push(it);
                    }
                    Standing::Done => {}
                }
            }
        };
        keep(&mut fix_list, &sig.fix, &mut later);
        // Navigator's stuck work is not here: it comes from its own request
        // (`get_stuck`), and the dashboard leaves out what a signal already
        // shows for the same ticket or link.
        keep(&mut reviews_list, &sig.reviews, &mut later);
        keep(&mut returned, &sig.returned, &mut later);
        keep(&mut asks, &sig.asks, &mut later);
        waiting_summary = sig.waiting_summary.clone();
        // A flaky failure and the like are muted lines on whichever row the
        // pull request has.
        for list in [
            &mut fix_list,
            &mut reviews_list,
            &mut returned,
            &mut asks,
            &mut waiting,
        ] {
            for item in list.iter_mut() {
                if let Some(n) = item["key"].as_str().and_then(|k| sig.notes.get(k)) {
                    item["notes"] = json!(n);
                }
            }
        }
    }
    for list in [&mut fix_list, &mut reviews_list, &mut returned, &mut asks] {
        list.sort_by(by_since);
    }
    // A pull request is suggested for review only while nothing else on the
    // page carries it (a review asked of you, a signal, your own): the
    // suggestion and its row go together.
    let carried: BTreeSet<String> = [&fix_list, &reviews_list, &returned, &asks, &waiting]
        .iter()
        .flat_map(|l| l.iter())
        .filter_map(|i| i["key"].as_str().map(str::to_string))
        .collect();
    dedupe_suggested(&mut visible, &mut suggested_rows, &carried);
    let summary = {
        let gives: Vec<&Suggestion> = visible.iter().filter(|s| s.kind == "give").collect();
        let reviews: Vec<&Suggestion> = visible.iter().filter(|s| s.kind == "review").collect();
        let mut kinds = Vec::new();
        if !gives.is_empty() {
            kinds.push(json!({"kind": "give", "count": gives.len(), "text": format!("{} {} CoderHelm can take", gives.len(), if gives.len() == 1 { "ticket" } else { "tickets" })}));
        }
        if !reviews.is_empty() {
            let when = if sprint_end_at > now {
                format!(" before {}", weekday(sprint_end_at))
            } else {
                String::new()
            };
            kinds.push(json!({"kind": "review", "count": reviews.len(), "text": format!("{} {}{when}", reviews.len(), if reviews.len() == 1 { "review" } else { "reviews" })}));
        }
        json!({
            "count": visible.len(),
            "kinds": kinds,
            "top": visible.iter().take(foryou::MAX_SUMMARY).map(|s| json!({"key": s.key, "text": s.text, "reason": s.reason})).collect::<Vec<_>>(),
            "batch": (gives.len() > 1).then(|| json!({"kind": "give", "keys": gives.iter().map(|s| s.key.trim_start_matches("give:").to_string()).collect::<Vec<_>>(), "text": format!("Give {} to CoderHelm", if gives.len() == 2 { "both".to_string() } else { gives.len().to_string() })})),
        })
    };

    let need_count = fix_list.len() + reviews_list.len() + returned.len() + asks.len();
    let oldest = fix_list
        .iter()
        .chain(&reviews_list)
        .chain(&returned)
        .chain(&asks)
        .min_by(|a, b| by_since(a, b))
        .map(|i| json!({"where": i["where"], "since": i["since"]}));
    let longest = waiting
        .first()
        .map(|i| json!({"where": i["where"], "since": i["since"]}));
    let (turnaround, team_time) = {
        let mut logs: Vec<(
            Vec<common::pr_record::RequestEvent>,
            Vec<common::pr_record::ReviewEvent>,
        )> = input
            .records
            .iter()
            .map(|r| (r.request_log.clone(), r.review_log.clone()))
            .collect();
        let open: BTreeSet<String> = input
            .records
            .iter()
            .map(|r| format!("{}#{}", r.repo, r.number))
            .collect();
        for h in &reads.history {
            if !open.contains(&format!("{}#{}", h.repo, h.number)) {
                logs.push((h.request_log.clone(), h.review_log.clone()));
            }
        }
        (
            foryou::review_turnaround(&logs, &login, now),
            foryou::team_review_time(&logs, now),
        )
    };

    // Accounts.
    let suggestion = match &v.jira_conflict {
        Some((id, name)) if !prefs.identity_no.contains(id) => Some(
            json!({"account_id": id, "name": name, "seen_on": [], "why": "More than one person here fits this Jira user, so CoderHelm links nobody. Is this you?"}),
        ),
        _ => {
            let sig = foryou::Signals {
                email: &v.email,
                name: &v.name,
                github_login: v.github.as_deref().unwrap_or(""),
                github_name: "",
            };
            let ranked =
                foryou::rank_candidates(&reads.seen_users, &sig, &prefs.identity_no, &[], None, 5);
            foryou::confident(&ranked).map(|c| {
                let seen_on = reads
                    .seen_users
                    .iter()
                    .find(|u| u.account_id == c.account_id)
                    .map(|u| foryou::seen_on_shown(&u.seen_on))
                    .unwrap_or_default();
                json!({"account_id": c.account_id, "name": c.name, "seen_on": seen_on, "reason": foryou::sentence(&c.reason), "why": format!("{}. Not linked yet: yes links it to you.", foryou::sentence(&c.reason))})
            })
        }
    };
    let jira_state = match (&v.jira, &reads.sprint) {
        (Some(_), _) => "linked",
        (None, Sprint::NotConnected(_)) => "not_connected",
        (None, _) => "not_linked",
    };

    json!({
        "viewer": {"name": v.name, "github": v.github},
        "header": {"needs": need_count, "working": working.len(), "waiting": waiting.len()},
        "needs": {"fix": fix_list, "reviews": reviews_list, "suggested_reviews": suggested_rows, "returned": returned, "asks": asks},
        "sprint": sprint_out,
        "working": working,
        "waiting": waiting,
        "waiting_summary": waiting_summary,
        "later": later,
        "unowned": {"count": unowned.len(), "items": unowned},
        "stats": {
            "waiting_on_you": {"count": need_count, "oldest": oldest},
            "waiting_on_others": {"count": waiting.len(), "longest": longest},
            "review_turnaround": turnaround.map(|(m, n)| json!({"median_secs": m, "reviews": n, "days": foryou::TURNAROUND_DAYS})),
            "team_review": team_time.map(|(m, n)| json!({"median_secs": m, "reviews": n, "days": foryou::TURNAROUND_DAYS})),
        },
        "suggestions": visible,
        "suggestion_summary": summary,
        "withdrawn": withdrawn.iter().map(|w| json!({
            "key": w.key,
            "kind": w.key.split(':').next().unwrap_or(""),
            "target": w.key.split_once(':').map(|(k, t)| if k == "review" { format!("pr:{t}") } else { format!("ticket:{t}") }),
            "text": w.text,
            "withdrawn_reason": w.withdrawn_reason,
        })).collect::<Vec<_>>(),
        "accounts": {
            "github": {"state": if v.github.is_some() { "linked" } else { "not_linked" }, "login": v.github},
            "jira": {"state": jira_state, "name": if v.jira.is_some() && !v.jira_name.is_empty() { json!(v.jira_name) } else { Value::Null }, "account_id": v.jira, "email_hint": v.jira.as_ref().and_then(|a| reads.seen_users.iter().find(|u| &u.account_id == a)).map(|u| u.email.clone()).filter(|e| !e.is_empty()).map_or(Value::Null, |e| json!(e)), "method": if v.jira.is_some() { json!(v.jira_how) } else { Value::Null }, "identity": v.jira_state.as_str(), "suggestion": suggestion},
        },
        "prefs": {
            "layout": input.layout,
            "muted_kinds": prefs.muted_kinds,
        },
        "synced_at": iso(reads.read_at),
        // Jira answers that came from a kept read: how old the oldest is, and
        // whether the page should ask again for a fresh one.
        "kept": {
            "as_of": reads.kept.oldest.and_then(iso),
            "stale": reads.kept.stale,
            // A read runs behind this page; the page looks again soon.
            "updating": reads.kept.updating,
        },
        "sources": reads.sources,
    })
}

// ── Handlers ────────────────────────────────────────────────────────────────

async fn jira_name(state: &AppState, team: &str, account: &str) -> String {
    state
        .dynamo
        .get_item()
        .table_name(&state.config.settings_table_name)
        .key("pk", AttributeValue::S(team.into()))
        .key(
            "sk",
            AttributeValue::S(common::requester::jira_user_sk(account)),
        )
        .send()
        .await
        .ok()
        .and_then(|o| o.item)
        .map(|i| st(&i, "name").to_string())
        .unwrap_or_default()
}

/// What `GET /api/foryou` takes.
#[derive(Deserialize, Default)]
pub struct ForYouQuery {
    /// The page asks for a read that doesn't lean on kept answers (after it
    /// showed kept ones with their age).
    #[serde(default)]
    pub fresh: Option<String>,
    /// The version of the page the caller already shows: when nothing changed
    /// since, the answer is `304` with no body.
    #[serde(default)]
    pub since: Option<String>,
}

/// Milliseconds each step of one page took, for the "For you read" log line
/// (the gateway's own request line carries only the total).
#[derive(Default)]
struct Steps(std::sync::Mutex<Vec<(&'static str, u128)>>);

impl Steps {
    async fn time<T>(&self, name: &'static str, f: impl std::future::Future<Output = T>) -> T {
        let at = Instant::now();
        let out = f.await;
        if let Ok(mut v) = self.0.lock() {
            v.push((name, at.elapsed().as_millis()));
        }
        out
    }
    fn said(&self) -> String {
        self.0
            .lock()
            .map(|v| {
                v.iter()
                    .map(|(n, ms)| format!("{n}={ms}"))
                    .collect::<Vec<_>>()
                    .join(" ")
            })
            .unwrap_or_default()
    }
}

/// GET /api/foryou — the session user's own page. Takes no user: a person
/// can only ever read their own.
///
/// Every read that doesn't depend on another runs at once, and an outside
/// one (Jira, GitHub) is held to [`FOR_YOU_BUDGET`]. Navigator is never asked
/// here: its stuck work has its own endpoint (`get_stuck`), and this answer
/// carries the slice it last kept.
///
/// The answer carries its own order (`foryou_turns`): `next` (the one thing
/// to do first and why), `groups` (Yours now, Waiting on others, With
/// CoderHelm), `counts` (with the sentence under the title) and `folded`
/// (the sections below them, each with its line).
pub async fn get_for_you(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    axum::extract::Query(q): axum::extract::Query<ForYouQuery>,
) -> Result<axum::response::Response, StatusCode> {
    use axum::response::IntoResponse;
    let user = user_of(&claims);
    let team = claims.team_id.as_str();
    let fresh = q.fresh.as_deref().is_some_and(|f| f == "1");
    let t = now();
    // The person's kept page: served as it is, with its age, and made again
    // in the background when a webhook touched it or it is old. A poll that
    // already shows this version gets `304` and nothing else. The page is
    // only ever computed inline for the very first load, for `?fresh=1` (the
    // page asked for it after painting), or after the person changed their
    // own settings.
    // Who the person is on GitHub now, from their record: every session of
    // theirs gets the same page (`foryou_link::with_current_github`).
    let (claims, kept, (prefs, v), stuck) = tokio::join!(
        super::foryou_link::with_current_github(&state, &claims),
        async {
            if fresh {
                None
            } else {
                foryou_cache::get(&state, team, foryou_cache::KIND_PAGE, &user).await
            }
        },
        read_prefs(&state, team, &user),
        foryou_cache::get(&state, team, foryou_cache::KIND_STUCK, &user),
    );
    // Navigator's stuck work as last kept: the page's order includes it, so
    // the page, the side menu and an app's `for_you` rank the same rows.
    // Nothing is asked of Navigator here; with nothing kept, it is read
    // behind the request for the next look.
    let stuck = stuck.filter(|k| k.usable(t));
    if stuck.is_none() {
        refresh_stuck_in_background(&state, &claims);
    }
    let (stuck_items, stuck_later) = stuck
        .as_ref()
        .map(|k| {
            stuck_standing(
                k.doc["rows"].as_array().cloned().unwrap_or_default(),
                &prefs,
                t,
            )
        })
        .unwrap_or_default();
    let stuck_mark = stuck_version(&stuck_items, &stuck_later);
    let finish = |mut out: Value, version: &str| -> Value {
        foryou_turns::with_stuck(&mut out, &stuck_items, &stuck_later);
        foryou_turns::attach(&mut out, t * 1000);
        out["version"] = json!(format!("{version}{stuck_mark}"));
        out
    };
    let login = claims.github_login.clone().unwrap_or_default();
    if !fresh {
        // A page made for another GitHub login than the person's now (a
        // session from before they linked or changed it) is made again.
        let kept = kept.filter(|k| k.usable(t) && made_for(&k.doc, &login));
        if let Some(k) = kept {
            if k.doc["prefs_v"].as_i64() == v {
                if !k.fresh(t) {
                    refresh_page_in_background(&state, &claims);
                }
                let version = k.doc["version"].as_str().unwrap_or_default();
                if !version.is_empty()
                    && q.since.as_deref() == Some(format!("{version}{stuck_mark}").as_str())
                {
                    return Ok(StatusCode::NOT_MODIFIED.into_response());
                }
                let mut out = k.doc["page"].clone();
                if out.is_object() {
                    out["kept"]["page_as_of"] = json!(iso(k.at));
                    out["kept"]["page_stale"] = json!(!k.fresh(t));
                    return Ok(Json(finish(out, version)).into_response());
                }
            }
        }
    }
    // Boxed: the page's read is a large future, and a debug build's test
    // thread has a small stack.
    let out = on_heap(|| compute_page(&state, &claims, fresh)).await?;
    let version = out["version"].as_str().unwrap_or_default().to_string();
    Ok(Json(finish(out, &version)).into_response())
}

/// The version of a page: what it says, without the clock of this read.
fn version_of(out: &Value) -> String {
    use sha2::{Digest, Sha256};
    let mut v = out.clone();
    if let Some(o) = v.as_object_mut() {
        for k in ["synced_at", "kept", "version"] {
            o.remove(k);
        }
    }
    let h = Sha256::digest(serde_json::to_string(&v).unwrap_or_default().as_bytes());
    h.iter().take(10).map(|b| format!("{b:02x}")).collect()
}

/// What the records' own read says it couldn't read, as the page's sources.
pub fn failed_parts_of_prs(read: &[Value]) -> Vec<Value> {
    read.iter()
        .filter(|s| s["read"] == "failed")
        .map(|s| {
            json!({
                "name": "Pull request reviews",
                "read": "failed",
                "detail": s["detail"].as_str().unwrap_or("it couldn't be read"),
            })
        })
        .collect()
}

/// Pure: whether everything a page rests on was read: no source failed or
/// was late, the signals were read (kept ones count), and nothing was still
/// being read for the person for the first time.
pub fn whole_read(
    sources: &[Value],
    reads: &Reads,
    signals_read: bool,
    signals_pending: bool,
) -> bool {
    let failed = |s: &Value| s["read"] == "failed";
    !sources.iter().any(failed)
        && !reads.sources.iter().any(failed)
        && !reads.kept.pending
        && signals_read
        && !signals_pending
}

/// Pure: how many of the person's open pull requests the records hold that
/// the built page shows nowhere (needs, waiting, later, a signal's line under
/// waiting). Only "all of them" counts: one the person marked done, or one a
/// red main folds into a single line, is placed on purpose.
pub fn own_open_unplaced(
    records: &[common::pr_record::PrRecord],
    login: &str,
    out: &Value,
    prefs: &Prefs,
) -> usize {
    if login.is_empty() {
        return 0;
    }
    let me = |w: &str| w.trim_start_matches('@').eq_ignore_ascii_case(login);
    let own: Vec<String> = records
        .iter()
        .filter(|r| r.is_open() && me(&r.author))
        .map(|r| format!("pr:{}#{}", r.repo, r.number))
        .filter(|k| {
            // Marked done (for what it showed then) is placed on purpose.
            prefs.marks.get(k).is_none_or(|m| m.done_since.is_empty())
        })
        .collect();
    if own.is_empty() {
        return 0;
    }
    let mut shown: BTreeSet<String> = BTreeSet::new();
    let mut take = |list: &Value| {
        for i in list.as_array().into_iter().flatten() {
            if let Some(k) = i["key"].as_str() {
                shown.insert(k.to_string());
            }
        }
    };
    if let Some(needs) = out["needs"].as_object() {
        for list in needs.values() {
            take(list);
        }
    }
    take(&out["waiting"]);
    take(&out["later"]);
    take(&out["working"]);
    let folded = out["waiting_summary"]
        .as_array()
        .is_some_and(|l| !l.is_empty());
    if folded || own.iter().any(|k| shown.contains(k)) {
        0
    } else {
        own.len()
    }
}

/// Pure: whether a kept page is a whole read made for this person as they
/// are now (their GitHub login), and still usable.
pub fn whole_for(k: &foryou_cache::Kept, login: &str, now: i64) -> bool {
    k.usable(now)
        && k.doc["whole"] == true
        && k.doc["login"].as_str() == Some(login.to_ascii_lowercase().as_str())
}

/// Pure: whether a kept page was made for the person's GitHub login as it is
/// now. A page from before the login was kept with it counts as another's.
pub fn made_for(doc: &Value, login: &str) -> bool {
    doc["login"].as_str() == Some(login.to_ascii_lowercase().as_str())
}

/// The names of what a page missed, for the log.
fn missing_words(out: &Value) -> String {
    let mut v: Vec<String> = out["sources"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|s| s["read"] == "failed")
        .filter_map(|s| s["name"].as_str().map(str::to_string))
        .collect();
    if out["kept"]["signals_pending"] == true {
        v.push("signals".into());
    }
    v.join(",")
}

/// Makes the person's page again off the request's path and keeps it.
fn refresh_page_in_background(state: &Arc<AppState>, claims: &Claims) {
    let (state, claims) = (state.clone(), claims.clone());
    let key = format!("page#{}#{}", claims.team_id, user_of(&claims));
    foryou_cache::spawn_once(key, async move {
        let _ = on_heap(|| compute_page(&state, &claims, false)).await;
    });
}

/// Reads and builds the person's page, and keeps it (`foryou_cache`).
async fn compute_page(
    state: &Arc<AppState>,
    claims: &Claims,
    fresh: bool,
) -> Result<Value, StatusCode> {
    let state = state.clone();
    // Whose pull requests are whose goes by the person's record, never by
    // the session that happened to ask (`with_current_github`).
    let claims = super::foryou_link::with_current_github(&state, claims).await;
    let user = user_of(&claims);
    let steps = Steps::default();
    let whole = Instant::now();
    // A person with no link is matched by their email, then by a name only
    // one Jira user has (stored with how); a person's own link always wins.
    let (jira, jira_how, jira_conflict) = steps
        .time(
            "link",
            super::foryou_link::linked_or_matched(&state, &claims, &user),
        )
        .await;
    // The one answer for whether the shown account is enough to act.
    let jira_state = match &jira {
        Some(a) => {
            let id = steps
                .time(
                    "identity",
                    crate::identity::jira(&state, &claims.team_id, &user),
                )
                .await;
            if id.account.as_deref() == Some(a.as_str()) {
                id.state
            } else {
                crate::identity::JiraState::Unconfirmed
            }
        }
        None => crate::identity::JiraState::NotLinked,
    };
    let (reads, (prs, gathered), name, jira_name, repos, nudges, decisions) = tokio::join!(
        steps.time(
            "reads",
            on_heap(|| reads(&state, &claims, jira.as_deref(), fresh))
        ),
        // The signals read the team's own records, so they follow the
        // pull request read, side by side with everything else.
        async {
            let prs = steps
                .time(
                    "prs",
                    on_heap(|| super::prs::read_all(&state, &claims.team_id)),
                )
                .await;
            // A page whose pull requests couldn't be read has no signals.
            let gathered = match &prs {
                Ok((data, _)) => {
                    let records = common::pr_view::records_of(&claims.team_id, &data.0);
                    Some(
                        steps
                            .time(
                                "signals",
                                on_heap(|| {
                                    super::foryou_signals::kept(&state, &claims, &records, &data.1)
                                }),
                            )
                            .await,
                    )
                }
                Err(_) => None,
            };
            (prs, gathered)
        },
        steps.time("name", super::run_close::profile_name(&state, &claims)),
        steps.time("jira_name", async {
            match &jira {
                Some(a) => jira_name(&state, &claims.team_id, a).await,
                None => String::new(),
            }
        }),
        steps.time("repos", super::brain::load_repos(&state, &claims.team_id)),
        steps.time("nudges", super::foryou_nudge::live(&state, &claims.team_id)),
        steps.time(
            "decisions",
            super::foryou_decisions::read(&state, &claims.team_id),
        ),
    );
    let t = now();
    let (rows, records, mut sources) = match prs {
        Ok((data, read)) => {
            let viewer = claims.github_login.as_deref();
            let mut sources = vec![json!({"name": "Pull requests", "read": "ok", "detail": ""})];
            // What the records' own read couldn't read (the reviewer's work)
            // is said, not passed off as read.
            sources.extend(failed_parts_of_prs(&read));
            (
                common::pr_view::rows(&claims.team_id, &data.0, &data.1, viewer, t),
                common::pr_view::records_of(&claims.team_id, &data.0),
                sources,
            )
        }
        Err(_) => (
            Vec::new(),
            Vec::new(),
            vec![
                json!({"name": "Pull requests", "read": "failed", "detail": "the pull request records couldn't be read"}),
            ],
        ),
    };
    if claims
        .github_login
        .as_deref()
        .is_none_or(|l| l.trim().is_empty())
    {
        sources[0] = json!({"name": "Pull requests", "read": "off", "detail": "your CoderHelm sign-in isn't linked to a GitHub account"});
    }
    let viewer = Viewer {
        user: claims.sub.clone(),
        name: name.unwrap_or_default(),
        email: claims.email.clone(),
        github: claims.github_login.clone().filter(|g| !g.trim().is_empty()),
        jira,
        jira_name,
        jira_how,
        jira_state,
        jira_conflict,
        is_admin: matches!(claims.role.as_str(), "admin" | "owner"),
    };
    let team_repos: Vec<String> = repos.iter().map(|r| r.name.clone()).collect();
    let single: Vec<String> = match &reads.sprint {
        Sprint::Ok(list) => {
            let mut v: Vec<String> = list
                .iter()
                .map(sprint_ticket)
                .filter_map(|t| {
                    let (r, _) = repo_hints(&t, &team_repos, &reads.runs);
                    (r.len() == 1).then(|| r[0].clone())
                })
                .collect();
            v.sort();
            v.dedup();
            v
        }
        _ => Vec::new(),
    };
    // Which repositories have tests depends on the sprint. They are read from
    // what is kept per repository: GitHub is never asked on this path, and a
    // repository not read yet is read behind the page.
    let (repo_tests, tests_updating) = steps
        .time(
            "tests",
            super::foryou_tests::kept_for_repos(&state, &claims.team_id, &single),
        )
        .await;
    if let Some(g) = &gathered {
        for what in &g.late {
            sources.push(
                json!({"name": what, "read": "failed", "detail": "GitHub didn't answer in time"}),
            );
        }
    }
    tracing::info!(
        total_ms = whole.elapsed().as_millis() as u64,
        steps = %steps.said(),
        fresh,
        kept_stale = reads.kept.stale,
        "For you read"
    );
    let signals_pending = gathered.as_ref().is_some_and(|g| g.pending);
    let signals_as_of = gathered.as_ref().and_then(|g| g.as_of);
    let login = claims.github_login.clone().unwrap_or_default();
    let read_whole = whole_read(&sources, &reads, gathered.is_some(), signals_pending);
    let places = super::run_places::places(&state, &claims, &reads.runs).await;
    for _ in 0..3 {
        let (mut prefs, v) = read_prefs(&state, &claims.team_id, &user).await;
        let before = prefs.clone();
        let layout = prefs.layout.normalized();
        let mut out = build(
            &Input {
                viewer: &viewer,
                rows: &rows,
                records: &records,
                reads: &reads,
                team_repos: &team_repos,
                layout,
                now: t,
                repo_tests: &repo_tests,
                nudges: &nudges,
                gathered: gathered.as_ref(),
                decisions: &decisions.rows,
            },
            &mut prefs,
        );
        super::ticket_details::say_places(&mut out["working"], &places);
        let mut sources = sources.clone();
        // The person's open pull requests that the records hold and the page
        // shows none of: the read is not whole, and says so.
        let unplaced = own_open_unplaced(&records, &login, &out, &before);
        if unplaced > 0 {
            sources.push(json!({
                "name": "Your pull requests",
                "read": "failed",
                "detail": format!("{unplaced} of your open pull requests couldn't be placed on this read; it is read again"),
            }));
        }
        let complete = read_whole && unplaced == 0;
        if let Some(list) = out["sources"].as_array_mut() {
            list.extend(sources);
        }
        // A read that missed something never moves the suggestions'
        // lifecycle: a suggestion only missing from a short read is not
        // withdrawn.
        let kept_v = if prefs == before || !complete {
            v
        } else {
            prefs.tidy(t);
            if !write_prefs(&state, &claims.team_id, &user, &prefs, v).await? {
                continue;
            }
            Some(v.unwrap_or(0) + 1)
        };
        // Which lists are in this answer already: the page reads the others.
        out["decisions_read"] = decisions.read();
        out["kept"]["signals_pending"] = json!(signals_pending);
        if tests_updating {
            out["kept"]["updating"] = json!(true);
        }
        out["kept"]["signals_as_of"] = json!(signals_as_of.and_then(iso));
        let version = version_of(&out);
        out["version"] = json!(version);
        // ...and never replaces a whole read kept for the same person: the
        // asker is shown that one, with its age, and the next look reads
        // again.
        if !complete {
            let kept = foryou_cache::get(&state, &claims.team_id, foryou_cache::KIND_PAGE, &user)
                .await
                .filter(|k| whole_for(k, &login, t));
            if let Some(k) = kept {
                warn!(
                    missing = %missing_words(&out),
                    "For you: a read that missed something was not kept over the whole one"
                );
                let mut page = k.doc["page"].clone();
                if page.is_object() && k.doc["prefs_v"].as_i64() == kept_v {
                    page["version"] = k.doc["version"].clone();
                    page["kept"]["page_as_of"] = json!(iso(k.at));
                    page["kept"]["page_stale"] = json!(true);
                    return Ok(page);
                }
                return Ok(out);
            }
        }
        foryou_cache::put(
            &state,
            &claims.team_id,
            foryou_cache::KIND_PAGE,
            &user,
            &json!({
                "page": out,
                "version": version,
                "prefs_v": kept_v,
                "login": login.to_ascii_lowercase(),
                "whole": complete,
            }),
        )
        .await;
        return Ok(out);
    }
    Err(StatusCode::CONFLICT)
}

/// Navigator's stuck rows past the person's snoozes and done marks: what is
/// open, oldest first, and what is snoozed (for Later).
pub fn stuck_standing(rows: Vec<Value>, prefs: &Prefs, t: i64) -> (Vec<Value>, Vec<Value>) {
    let (mut items, mut later) = (Vec::new(), Vec::new());
    for item in rows {
        let key = item["key"].as_str().unwrap_or("").to_string();
        let since = item["since"].as_str().unwrap_or("").to_string();
        match foryou::standing(prefs.marks.get(&key), &since, t) {
            Standing::Open => items.push(item),
            Standing::Snoozed(until) => {
                let mut it = item;
                it["snoozed_until"] = json!(iso(until));
                it["later"] = json!("snoozed");
                later.push(it);
            }
            Standing::Done => {}
        }
    }
    items.sort_by(|a, b| {
        a["since"]
            .as_str()
            .unwrap_or("")
            .cmp(b["since"].as_str().unwrap_or(""))
    });
    (items, later)
}

/// What the stuck rows add to a page's version: nothing when there are none,
/// so a page with no stuck work keeps the version it was kept with.
fn stuck_version(items: &[Value], later: &[Value]) -> String {
    use sha2::{Digest, Sha256};
    if items.is_empty() && later.is_empty() {
        return String::new();
    }
    let h = Sha256::digest(json!([items, later]).to_string().as_bytes());
    format!(
        ".{}",
        h.iter()
            .take(5)
            .map(|b| format!("{b:02x}"))
            .collect::<String>()
    )
}

/// How long Navigator's slice may take before the page goes on without it.
const STUCK_BUDGET: Duration = Duration::from_secs(8);
/// How long a person with nothing kept waits for Navigator's slice.
const STUCK_COLD_WAIT: Duration = Duration::from_millis(900);

/// Reads Navigator's stuck work for the person and keeps it.
async fn make_stuck(state: &Arc<AppState>, claims: &Claims, fresh: bool) -> Vec<Value> {
    let claims = &super::foryou_link::with_current_github(state, claims).await;
    let login = claims.github_login.clone().unwrap_or_default();
    let list = on_heap(|| super::course::stuck_for_foryou(state, claims, fresh)).await;
    let mut rows = foryou_signals::course_items(&login, &list, &[]);
    rows.extend(crate::voyage_api::run::pm::foryou_for(state, claims).await);
    foryou_cache::put(
        state,
        &claims.team_id,
        foryou_cache::KIND_STUCK,
        &user_of(claims),
        &json!({ "rows": rows }),
    )
    .await;
    rows
}

fn refresh_stuck_in_background(state: &Arc<AppState>, claims: &Claims) {
    let (state, claims) = (state.clone(), claims.clone());
    let key = format!("stuck#{}#{}", claims.team_id, user_of(&claims));
    foryou_cache::spawn_once(key, async move {
        let _ =
            tokio::time::timeout(STUCK_BUDGET, on_heap(|| make_stuck(&state, &claims, true))).await;
    });
}

/// GET /api/foryou/stuck — what Navigator finds stuck on the team's board,
/// for the people it concerns, as For you items. It is its own request so the
/// page paints without it; a kept answer is shown at once with its age
/// (`as_of`, `stale`), and `?fresh=1` asks Navigator again.
pub async fn get_stuck(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    axum::extract::Query(q): axum::extract::Query<ForYouQuery>,
) -> Json<Value> {
    let user = user_of(&claims);
    let team = claims.team_id.as_str();
    let fresh = q.fresh.as_deref().is_some_and(|f| f == "1");
    let t = now();
    let kept = foryou_cache::get(&state, team, foryou_cache::KIND_STUCK, &user)
        .await
        .filter(|k| k.usable(t));
    let from_kept = |k: &foryou_cache::Kept| k.doc["rows"].as_array().cloned().unwrap_or_default();
    let (rows, as_of, stale, read, detail) = match &kept {
        // A kept read is always what answers, with its age. One that is old
        // (or that the page asks to renew) is made again in the background
        // and shown by the next look: nothing waits on Navigator.
        Some(k) => {
            if fresh || !k.fresh(t) {
                refresh_stuck_in_background(&state, &claims);
            }
            (from_kept(k), k.at, !k.fresh(t), "ok", "")
        }
        // Nothing was ever kept for this person: the read is made behind the
        // request. It is waited for only briefly (the kept sprint makes it
        // quick); past that the page gets nothing yet and looks again.
        None => {
            let (st, cl) = (state.clone(), claims.clone());
            let job = crate::behind::start_for(async move { make_stuck(&st, &cl, fresh).await });
            match tokio::time::timeout(STUCK_COLD_WAIT, job).await {
                Ok(Ok(rows)) => (rows, t, false, "ok", ""),
                _ => (Vec::new(), t, true, "ok", ""),
            }
        }
    };
    // The person's snoozes and done marks apply as to any row.
    let (prefs, _) = read_prefs(&state, team, &user).await;
    let (items, later) = stuck_standing(rows, &prefs, t);
    Json(json!({
        "state": read,
        "detail": detail,
        "items": items,
        "later": later,
        "as_of": iso(as_of),
        "stale": stale,
    }))
}

#[derive(Deserialize)]
pub struct PrefsBody {
    pub layout: Option<foryou::Layout>,
    /// Kinds to show again.
    #[serde(default)]
    pub unmute: Vec<String>,
}

/// PUT /api/foryou/prefs — the person's own layout, landing page and muted
/// kinds.
pub async fn put_prefs(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Json(body): Json<PrefsBody>,
) -> Result<Json<Value>, StatusCode> {
    if let Some(l) = &body.layout {
        l.validate().map_err(|_| StatusCode::BAD_REQUEST)?;
    }
    let (prefs, ()) = update_prefs(&state, &claims, |p| {
        if let Some(l) = &body.layout {
            p.layout = l.normalized();
        }
        for k in &body.unmute {
            p.muted_kinds.remove(k);
        }
        Ok(())
    })
    .await?;
    Ok(Json(
        json!({"layout": prefs.layout.normalized(), "muted_kinds": prefs.muted_kinds}),
    ))
}

#[derive(Deserialize)]
pub struct MarkBody {
    pub key: String,
    /// `snooze`, `done` or `undo`.
    pub action: String,
    /// For a snooze: until when (RFC 3339); tomorrow 9:00 when left out.
    pub until: Option<String>,
    /// For done: the time the item waits since, as the page showed it.
    pub since: Option<String>,
}

fn valid_key(k: &str) -> bool {
    !k.is_empty() && k.len() <= 300 && !k.chars().any(char::is_control)
}

/// POST /api/foryou/items — snooze, done, or undo one of your own items.
pub async fn mark_item(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Json(body): Json<MarkBody>,
) -> Result<Json<Value>, StatusCode> {
    if !valid_key(&body.key) {
        return Err(StatusCode::BAD_REQUEST);
    }
    let t = now();
    let (_, said) = update_prefs(&state, &claims, |p| match body.action.as_str() {
        "snooze" => {
            let until = body
                .until
                .as_deref()
                .map(parse_time)
                .filter(|u| *u > t)
                .unwrap_or_else(|| foryou::tomorrow_nine(t));
            p.set_mark(
                &body.key,
                Mark {
                    snoozed_until: until,
                    at: t,
                    ..Default::default()
                },
            );
            Ok(json!({"snoozed_until": iso(until)}))
        }
        "done" => {
            p.set_mark(
                &body.key,
                Mark {
                    done_since: body.since.clone().unwrap_or_default(),
                    at: t,
                    ..Default::default()
                },
            );
            Ok(json!({"done": true}))
        }
        "undo" => {
            if p.undo(&body.key) {
                Ok(json!({"undone": true}))
            } else {
                Ok(json!({"undone": false}))
            }
        }
        _ => Err("unknown action".to_string()),
    })
    .await?;
    Ok(Json(said))
}

#[derive(Deserialize)]
pub struct SuggestionBody {
    pub key: String,
    /// `dismiss`, `reason`, `snooze`, `undo` or `accept` (reviews; a
    /// ticket is given through `/api/foryou/give`).
    pub action: String,
    #[serde(default)]
    pub reason: String,
    /// `later_today`, `tomorrow` or `after_sprint`.
    #[serde(default)]
    pub when: String,
}

/// When a snooze ends.
pub fn snooze_until(when: &str, now: i64, sprint_end: i64) -> Option<i64> {
    match when {
        "later_today" => Some(now + 4 * 3600),
        "" | "tomorrow" => Some(foryou::tomorrow_nine(now)),
        "after_sprint" if sprint_end > now => Some(sprint_end + 3600),
        "after_sprint" => Some(now + 7 * 86_400),
        _ => None,
    }
}

/// POST /api/foryou/suggestions — act on one of your suggestions.
pub async fn suggestion_act(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Json(body): Json<SuggestionBody>,
) -> Result<Json<Value>, (StatusCode, Json<Value>)> {
    let bad = |c: StatusCode, m: &str| (c, Json(json!({"error": m})));
    if !valid_key(&body.key) {
        return Err(bad(StatusCode::BAD_REQUEST, "No such suggestion."));
    }
    let t = now();
    let user = user_of(&claims);
    let jira = crate::identity::jira(&state, &claims.team_id, &user)
        .await
        .account;
    let (prefs, _) = read_prefs(&state, &claims.team_id, &user).await;
    let shown = prefs.shown.get(&body.key).cloned();
    let target = body.key.split_once(':').map(|(k, rest)| {
        if k == "review" {
            format!("pr:{rest}")
        } else {
            format!("ticket:{rest}")
        }
    });
    let r = reads(&state, &claims, jira.as_deref(), false).await;
    let sprint_end = match &r.sprint {
        Sprint::Ok(list) => list
            .iter()
            .map(sprint_ticket)
            .filter_map(|t| (!t.sprint_end.is_empty()).then(|| parse_time(&t.sprint_end)))
            .max()
            .unwrap_or(0),
        _ => 0,
    };
    let kind_words = if body.key.starts_with("review:") {
        "review suggestions".to_string()
    } else {
        // The fit kind of the ticket, as it was suggested.
        match &r.sprint {
            Sprint::Ok(list) => list
                .iter()
                .map(sprint_ticket)
                .find(|t| format!("give:{}", t.key) == body.key)
                .map(|t| {
                    foryou::kind_of(&TicketFacts {
                        title: t.title,
                        issue_type: t.issue_type,
                        labels: t.labels,
                        ..Default::default()
                    })
                })
                .unwrap_or_else(|| "tickets like this".into()),
            _ => "tickets like this".into(),
        }
    };
    if body.action == "accept" {
        let Some(rest) = body.key.strip_prefix("review:") else {
            return Err(bad(
                StatusCode::BAD_REQUEST,
                "A ticket is given through Give to CoderHelm.",
            ));
        };
        return add_reviewer(&state, &claims, rest).await.map(Json);
    }
    let basis = shown.map(|s| s.basis).unwrap_or_default();
    let (_, said) = update_prefs(&state, &claims, |p| match body.action.as_str() {
        "dismiss" => foryou::dismiss(p, &body.key, &basis, target.as_deref(), &kind_words, "", t).map(|e| json!({"effect": e})),
        "reason" => foryou::dismiss(p, &body.key, &basis, target.as_deref(), &kind_words, &body.reason, t).map(|e| json!({"effect": e})),
        "snooze" => {
            let until = snooze_until(&body.when, t, sprint_end).ok_or("unknown snooze")?;
            let mut m = p.marks.get(&body.key).cloned().unwrap_or_default();
            m.snoozed_until = until;
            m.dismissed_basis.clear();
            m.at = t;
            p.set_mark(&body.key, m);
            Ok(json!({"snoozed_until": iso(until), "effect": "Snoozed. It comes back only if it still applies."}))
        }
        "undo" => {
            let undone = p.undo(&body.key);
            // A reason's lasting change goes too.
            if let Some(tg) = &target {
                p.not_me.remove(tg);
            }
            if body.reason == "dont_suggest_kind" {
                p.muted_kinds.remove(&kind_words);
            }
            Ok(json!({"undone": undone}))
        }
        _ => Err("unknown action".to_string()),
    })
    .await
    .map_err(|c| bad(c, "That couldn't be saved."))?;
    Ok(Json(said))
}

/// Adds the person as a reviewer of a pull request their review was
/// suggested on.
async fn add_reviewer(
    state: &AppState,
    claims: &Claims,
    key: &str,
) -> Result<Value, (StatusCode, Json<Value>)> {
    let bad = |c: StatusCode, m: &str| (c, Json(json!({"error": m})));
    let Some(login) = claims.github_login.clone().filter(|l| !l.trim().is_empty()) else {
        return Err(bad(StatusCode::CONFLICT, "Connect GitHub first."));
    };
    let Some((repo, number)) = key.rsplit_once('#') else {
        return Err(bad(StatusCode::BAD_REQUEST, "No such pull request."));
    };
    super::reviewer::validate_repo(repo).map_err(|c| bad(c, "No such pull request."))?;
    let number: u64 = number
        .parse()
        .map_err(|_| bad(StatusCode::BAD_REQUEST, "No such pull request."))?;
    // Only a pull request of the team's, open now.
    let (data, _) = super::prs::read_all(state, &claims.team_id)
        .await
        .map_err(|c| bad(c, "Pull requests couldn't be read."))?;
    let recs = common::pr_view::records_of(&claims.team_id, &data.0);
    if !recs
        .iter()
        .any(|r| r.repo.eq_ignore_ascii_case(repo) && r.number == number && r.is_open())
    {
        return Err(bad(
            StatusCode::NOT_FOUND,
            "That pull request isn't open in your team's repositories.",
        ));
    }
    let Some(token) = super::brain::github_token(state, &claims.team_id).await else {
        return Err(bad(
            StatusCode::SERVICE_UNAVAILABLE,
            "CoderHelm can't reach GitHub for this team right now.",
        ));
    };
    let url = format!("https://api.github.com/repos/{repo}/pulls/{number}/requested_reviewers");
    let r = state
        .http
        .post(&url)
        .bearer_auth(token)
        .header("Accept", "application/vnd.github+json")
        .header("User-Agent", "coderhelm")
        .json(&json!({"reviewers": [login]}))
        .send()
        .await
        .map_err(|_| bad(StatusCode::BAD_GATEWAY, "GitHub couldn't be reached."))?;
    if !r.status().is_success() {
        return Err(bad(
            StatusCode::BAD_GATEWAY,
            &format!(
                "GitHub didn't add you as a reviewer ({}).",
                r.status().as_u16()
            ),
        ));
    }
    Ok(json!({"added": true, "effect": "You are reviewing it."}))
}

#[cfg(test)]
mod owner_tests;
#[cfg(test)]
mod tests;
