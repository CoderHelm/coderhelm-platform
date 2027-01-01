//! What a chat event does. The worker hands each one back here, signed
//! (`common::chat_apps::turn`); see [`super`] for how it got to the queue.
//!
//! The order is always the same: the channel is one the team lets CoderHelm
//! work in; the chat says now that the person is a full member of the
//! workspace; their linked CoderHelm member is found; and the action is made
//! as that member through the API router ([`caller::call`]). Anything
//! refused is said to that person alone.
//!
//! A turn can come twice. A start is one run by its key, and a message is
//! one by its own, which the run keeps ([`Turning::tell`]); an answer or a
//! press is taken once ([`Turning::once`]) and given back only when it failed
//! in a way that can pass.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use aws_sdk_dynamodb::types::AttributeValue;
use axum::body::Bytes;
use axum::extract::State;
use axum::http::{HeaderMap, StatusCode};
use axum::Extension;
use common::chat_apps::card::{self, Card, Press};
use common::chat_apps::store::{self, Conn, Stage, Status, Thread};
use common::chat_apps::turn::{self, From, Turn, What};
use common::chat_apps::{answer_field, answer_of, Platform};
use common::plugins::kv::{Dynamo, KvError};
use common::run_questions::{Answer, Question};
use common::run_status as rs;
use common::start_work::{Ask, Context, Origin};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use tracing::{info, warn};

use super::super::run_answer::person_has;
use super::caller::{self, ChatCaller};
use super::place::{Human, Place};
use super::slack_api::Fail;
use super::{app_url, audit, kv, mark_removed, open, set_group};
use crate::mcp_server::{CallError, McpApi};
use crate::middleware::rate_limit::allow_shared;
use crate::AppState;

/// What one person can start, and else ask for, from chats in [`PACE_SECS`].
const STARTS: u64 = 10;
const ACTS: u64 = 60;
const PACE_SECS: u64 = 600;

type Item = HashMap<String, AttributeValue>;

/// It couldn't be done now; the same turn may work in a moment.
#[derive(Debug)]
pub struct Later(String);

impl std::convert::From<String> for Later {
    fn from(e: String) -> Self {
        Later(e)
    }
}

impl std::convert::From<KvError> for Later {
    fn from(e: KvError) -> Self {
        Later(e.to_string())
    }
}

/// POST /webhooks/chat/turn
pub async fn receive(
    State(state): State<Arc<AppState>>,
    Extension(api): Extension<McpApi>,
    headers: HeaderMap,
    body: Bytes,
) -> StatusCode {
    let sig = headers
        .get(turn::SIGNATURE_HEADER)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    let now = chrono::Utc::now().timestamp();
    if !turn::verify(&state.secrets.jwt_secret, sig, &body, now) {
        return StatusCode::UNAUTHORIZED;
    }
    let Ok(t) = serde_json::from_slice::<Turn>(&body) else {
        return StatusCode::BAD_REQUEST;
    };
    match take(&state, &api, t).await {
        Ok(()) => StatusCode::OK,
        Err(Later(why)) => {
            warn!(why, "Chat turn not done; it is tried again");
            StatusCode::SERVICE_UNAVAILABLE
        }
    }
}

pub async fn take(state: &Arc<AppState>, api: &McpApi, t: Turn) -> Result<(), Later> {
    let team = t.team_id.as_str();
    let kv = kv(state);
    let p = match &t.what {
        What::Gone {
            platform,
            app,
            workspace,
            at,
        } => {
            mark_removed(state, team, *platform, app, workspace, *at).await;
            return Ok(());
        }
        What::Team { .. } => return set_group(state, team, &t.what).await.map_err(Later),
        What::Said { platform, .. } | What::Pressed { platform, .. } => *platform,
        What::Run { ticket, .. } => {
            let Some((thread, _)) = store::thread_of_ticket(&kv, team, ticket).await? else {
                return Ok(());
            };
            let Some(p) = Platform::parse(&thread.platform) else {
                return Ok(());
            };
            p
        }
    };
    let Some((conn, rev)) = store::conn(&kv, team, p)
        .await?
        .filter(|(c, _)| c.status == Status::Connected)
    else {
        return Ok(());
    };
    // The connection may have moved to another workspace since.
    if let What::Said { from, .. } | What::Pressed { from, .. } = &t.what {
        if from.workspace != conn.workspace || from.app != conn.app_id {
            return Ok(());
        }
    }
    let place = match open(state, team, p, &conn, rev).await {
        Ok(s) => s,
        Err(e) if e.gone() => {
            mark_removed(
                state,
                team,
                p,
                &conn.app_id,
                &conn.workspace,
                conn.made_at(),
            )
            .await;
            return Ok(());
        }
        Err(e) => return Err(Later(e.word().into())),
    };
    let c = Turning {
        state,
        api,
        team,
        conn: &conn,
        kv,
        place,
    };
    let done = match t.what {
        What::Said {
            from,
            message,
            text,
            mentioned,
            ..
        } => c.said(&from, &message, &text, mentioned).await,
        What::Pressed {
            from,
            message,
            press,
            run,
            fields,
            ..
        } => c.pressed(&from, &message, &press, &run, &fields).await,
        What::Run { ticket, run } => c.moved(&ticket, &run).await,
        What::Gone { .. } | What::Team { .. } => Ok(()),
    };
    match done {
        Err(Stop::Gone) => {
            mark_removed(
                state,
                team,
                p,
                &conn.app_id,
                &conn.workspace,
                conn.made_at(),
            )
            .await;
            Ok(())
        }
        Err(Stop::Later(l)) => Err(l),
        Err(Stop::Done) | Ok(()) => Ok(()),
    }
}

/// Why a turn ended early.
enum Stop {
    Later(Later),
    /// The workspace ended the app's access.
    Gone,
    /// Nothing more to do (a refusal was said).
    Done,
}

impl std::convert::From<Fail> for Stop {
    fn from(e: Fail) -> Self {
        match e {
            _ if e.gone() => Stop::Gone,
            Fail::Later(w) => Stop::Later(Later(w)),
            Fail::Refused(w) => {
                // The channel was archived, or CoderHelm taken out of it.
                info!(error = w, "The chat refused a message");
                Stop::Done
            }
        }
    }
}

impl<E: Into<Later>> std::convert::From<E> for Stop {
    fn from(e: E) -> Self {
        Stop::Later(e.into())
    }
}

/// The person who wrote or pressed, as the member they are.
struct Who {
    caller: ChatCaller,
    human: Human,
}

struct Turning<'a> {
    state: &'a Arc<AppState>,
    api: &'a McpApi,
    team: &'a str,
    conn: &'a Conn,
    kv: Dynamo,
    place: Place<'a>,
}

impl Turning<'_> {
    fn p(&self) -> Platform {
        self.place.platform()
    }

    fn label(&self) -> &'static str {
        self.p().label()
    }

    async fn whisper(&self, f: &From, text: &str) {
        if let Err(e) = self.place.whisper(f, text, None).await {
            info!(error = e.word(), "A private note wasn't shown in a chat");
        }
    }

    /// Takes one thing once, for good or until [`Self::give_back`].
    async fn once(&self, f: &From, what: &str) -> Result<bool, Stop> {
        let table = &self.state.config.settings_table_name;
        Ok(store::claim_event(
            &self.state.dynamo,
            table,
            self.team,
            self.p(),
            &f.workspace,
            what,
        )
        .await?)
    }

    async fn give_back(&self, f: &From, what: &str) {
        let table = &self.state.config.settings_table_name;
        store::release_event(
            &self.state.dynamo,
            table,
            self.team,
            self.p(),
            &f.workspace,
            what,
        )
        .await;
    }

    /// Asks the person to link their account: every time they mention
    /// CoderHelm or press something, once per thread otherwise.
    async fn ask_to_link(&self, f: &From, asked: bool) -> Result<(), Stop> {
        if !asked && !self.once(f, &format!("link:{}:{}", f.root, f.user)).await? {
            return Ok(());
        }
        let url = format!("{}/link/chat/?app={}", app_url(self.state), self.p().key());
        let link = Some(("Link my account", url.as_str()));
        let words = format!(
            "Link your {} account to your CoderHelm account first, so work starts as you and \
             with your permissions. It takes one sign-in. Then ask again.",
            self.label()
        );
        self.place
            .whisper(f, &words, link)
            .await
            .map_err(Stop::from)
    }

    /// Who this is, or why they can do nothing here (said to them alone).
    /// `asked`: they turned to CoderHelm (a mention, a press).
    async fn who(&self, f: &From, asked: bool) -> Result<Who, Stop> {
        let human = self.place.human(f).await?;
        if !human.member {
            if asked {
                let of = match self.p() {
                    Platform::Slack => "this Slack workspace",
                    Platform::Teams => "this Microsoft Teams organization",
                };
                self.whisper(f, &format!("Only full members of {of} can use CoderHelm here, not guests or people from other companies."))
                    .await;
            }
            return Err(Stop::Done);
        }
        let caller = caller::linked(
            self.state,
            self.team,
            self.p(),
            &self.conn.workspace,
            &human.account,
        )
        .await?;
        let Some(caller) = caller else {
            self.ask_to_link(f, asked).await?;
            return Err(Stop::Done);
        };
        Ok(Who { caller, human })
    }

    /// Whether the person still may: `max` in ten minutes from every chat
    /// and thread together. Said to them when they reached it.
    async fn paced(&self, f: &From, w: &Who, scope: &str, max: u64) -> Result<(), Stop> {
        let who = format!("{}#{}", self.team, w.caller.claims.sub);
        if allow_shared(self.state, scope, &who, max, PACE_SECS)
            .await
            .is_ok()
        {
            return Ok(());
        }
        self.whisper(
            f,
            "That's a lot at once, so CoderHelm left this one. Send it again in ten minutes.",
        )
        .await;
        Err(Stop::Done)
    }

    /// A request as the person, taken once. What it refuses is said to them.
    async fn act(&self, f: &From, w: &Who, uri: &str, body: Value) -> Result<Value, Stop> {
        let key = format!("done:{}", f.event);
        if !self.once(f, &key).await? {
            return Err(Stop::Done);
        }
        self.paced(f, w, "chat_act", ACTS).await?;
        match caller::call(self.api, &w.caller, uri, body).await {
            Ok(v) => Ok(v),
            Err(e) if e.status >= 500 => {
                self.give_back(f, &key).await;
                Err(Stop::Later(Later(e.message)))
            }
            Err(e) => {
                self.refused(f, w, e).await?;
                Err(Stop::Done)
            }
        }
    }

    /// Sends a run a message. The run itself knows one it has by `key`, so a
    /// try that stopped anywhere is made again, at the run the first one
    /// named.
    async fn tell(
        &self,
        f: &From,
        w: &Who,
        key: &str,
        run: &str,
        words: &str,
    ) -> Result<Value, Stop> {
        let caller = ChatCaller {
            key: key.to_string(),
            ..w.caller.clone()
        };
        let uri = format!("/api/runs/{run}/messages");
        match caller::call(self.api, &caller, &uri, json!({ "text": words })).await {
            Ok(v) => Ok(v),
            Err(e) if e.status >= 500 => Err(Stop::Later(Later(e.message))),
            Err(e) => {
                self.refused(f, w, e).await?;
                Err(Stop::Done)
            }
        }
    }

    /// Says who has the run, when a person took it over: nothing is done to
    /// it from here then. Its page asks first and can still close it.
    async fn theirs(&self, f: &From, t: &Thread, run: &Item) -> Result<bool, Stop> {
        let Some(why) = person_has(run) else {
            return Ok(false);
        };
        let url = self.run_url(&text_of(run, "run_id"));
        let link = Some(("Open the run", url.as_str()));
        if let Err(e) = self.place.whisper(f, &why, link).await {
            info!(error = e.word(), "A private note wasn't shown in a chat");
        }
        self.show(&t.key(), true).await?;
        Ok(true)
    }

    fn run_url(&self, run: &str) -> String {
        format!(
            "{}/runs/detail/?id={}",
            app_url(self.state),
            urlencoding::encode(run)
        )
    }

    async fn refused(&self, f: &From, w: &Who, e: CallError) -> Result<(), Stop> {
        // Their sessions ended since they linked (a role change, a reset
        // second factor): they prove who they are again.
        if e.status == 401 {
            store::unlink(&self.kv, self.team, self.p(), &w.caller.claims.sub).await?;
            return self.ask_to_link(f, true).await;
        }
        self.whisper(f, &e.message).await;
        Ok(())
    }

    async fn note(&self, w: &Who, action: &str, detail: String) {
        audit(self.state, &w.caller.claims, action, detail).await;
    }

    // ── Someone wrote ───────────────────────────────────────────────────

    async fn said(&self, f: &From, message: &str, text: &str, mentioned: bool) -> Result<(), Stop> {
        let sk = store::thread_sk(self.p().key(), &f.workspace, &f.conversation, &f.root);
        if f.external {
            self.now_shared(&sk).await?;
        }
        let f = &From {
            // A reply counts only in a thread that passed this already.
            external: if mentioned {
                self.place.external(f).await?
            } else {
                f.external
            },
            ..f.clone()
        };
        if !self.conn.channel_on(&f.conversation, f.external) {
            if mentioned {
                self.whisper(
                    f,
                    "CoderHelm is off in this channel. An admin of your CoderHelm team can turn it on in Settings, Slack and Teams.",
                )
                .await;
            }
            return Ok(());
        }
        let t = store::thread(&self.kv, self.team, &sk).await?;
        let Some((t, rev)) = t else {
            if !mentioned {
                return Ok(());
            }
            let w = self.who(f, true).await?;
            return self.new_work(f, message, text, &w).await;
        };
        let w = self.who(f, mentioned).await?;
        if t.asked_in == message || chose(&t, f) {
            // This very message, come back after a stop halfway.
            return match t.stage {
                Stage::Asked => self.start(f, t, rev, &w).await,
                _ => self.show(&t.key(), false).await,
            };
        }
        let words = self.place.readable(text);
        match t.stage {
            // Its start is under way, or stopped halfway: the same start
            // again is the same run, and then this is a reply to it.
            Stage::Asked => {
                if t.user == f.user {
                    // The repository's name once more says nothing new.
                    let named = pick(&t.offered, &words).is_some();
                    self.start(f, t, rev, &w).await?;
                    if named {
                        return Ok(());
                    }
                }
                Err(Stop::Later(Later("the thread's work is starting".into())))
            }
            Stage::Choosing => match pick(&t.offered, &words) {
                Some(repo) => self.choose(f, t, rev, &repo, &w).await,
                None if mentioned => {
                    self.whisper(
                        f,
                        "Pick the repository in the message above, or write its name here.",
                    )
                    .await;
                    Ok(())
                }
                None => Ok(()),
            },
            Stage::Started => self.reply(f, message, t, &words, &w).await,
        }
    }

    async fn new_work(&self, f: &From, message: &str, text: &str, w: &Who) -> Result<(), Stop> {
        let words = self.place.words(text).await;
        if words.is_empty() {
            self.whisper(
                f,
                "Say what CoderHelm should do, in the same message as the mention.",
            )
            .await;
            return Ok(());
        }
        self.paced(f, w, "chat_start", STARTS).await?;
        self.place.seen(f, message, false).await;
        let (context, note) = if f.root == message {
            (Vec::new(), String::new())
        } else {
            match self.place.before(f, message).await {
                Ok(c) => (c, String::new()),
                Err(e) if e.gone() => return Err(Stop::Gone),
                Err(e) => {
                    info!(error = e.word(), "A chat thread wasn't read");
                    (
                        Vec::new(),
                        "The thread couldn't be read, so this starts from your message alone."
                            .into(),
                    )
                }
            }
        };
        let t = Thread {
            platform: self.p().key().into(),
            workspace: f.workspace.clone(),
            conversation: f.conversation.clone(),
            root: f.root.clone(),
            asked_in: message.into(),
            external: f.external,
            user: f.user.clone(),
            member: w.caller.claims.sub.clone(),
            text: words,
            context,
            note,
            service_url: f.service_url.clone(),
            group: f.group.clone(),
            user_name: w.human.name.clone(),
            ..Default::default()
        };
        match store::save_thread(&self.kv, self.team, &t, None).await {
            Ok(rev) => self.start(f, t, rev, w).await,
            // Two mentions in one thread at the same moment: the other one
            // is its work, and this one is read as a reply to it.
            Err(KvError::Conflict) => Err(Stop::Later(Later("the thread was just taken".into()))),
            Err(e) => Err(e.into()),
        }
    }

    /// Starts the thread's work, or shows the repositories to choose from.
    /// `leaving` is set when it moves from another run, which is stopped
    /// once the new one stands. Nothing starts beside a person who has it.
    async fn start(&self, f: &From, mut t: Thread, rev: u64, w: &Who) -> Result<(), Stop> {
        if !t.leaving.is_empty() {
            if let Some(run) = self.item(&t.leaving).await? {
                if person_has(&run).is_some() {
                    self.back_out(t.clone(), rev).await?;
                    self.theirs(f, &t, &run).await?;
                    return Ok(());
                }
            }
        }
        let channel = self
            .conn
            .channels
            .get(&f.conversation)
            .map(|c| c.name.as_str())
            .filter(|n| !n.is_empty());
        let ask = Ask {
            text: t.text.clone(),
            context: t
                .context
                .iter()
                .map(|s| Context {
                    author: s.name.clone(),
                    text: s.text.clone(),
                })
                .collect(),
            repo: Some(t.repo.clone()).filter(|r| !r.is_empty()),
            repo_hint: Some(self.conn.repo_for(&f.conversation).to_string())
                .filter(|r| !r.is_empty()),
            plan_first: wants_plan(&t.text),
            origin: Origin {
                source: self.p().key().into(),
                label: channel
                    .map(|c| match self.p() {
                        Platform::Slack => format!("#{c}"),
                        Platform::Teams => c.to_string(),
                    })
                    .unwrap_or_default(),
                link: self.place.link(&t),
                ..Default::default()
            },
            key: t.start_key(),
            ..Default::default()
        };
        let as_them = ChatCaller {
            ask: Some(Arc::new(ask)),
            ..w.caller.clone()
        };
        let v = match caller::call(self.api, &as_them, "/api/chat/start", json!({})).await {
            Ok(v) => v,
            Err(e) if e.status >= 500 => return Err(Stop::Later(Later(e.message))),
            Err(e) => {
                self.back_out(t, rev).await?;
                return self.refused(f, w, e).await;
            }
        };
        let list = |k: &str| -> Vec<String> {
            v[k].as_array()
                .into_iter()
                .flatten()
                .filter_map(|r| r.as_str().map(str::to_string))
                .take(100)
                .collect()
        };
        let get = |k: &str| v[k].as_str().unwrap_or("").to_string();
        let why = [t.note.clone(), get("why")]
            .into_iter()
            .filter(|s| !s.is_empty())
            .collect::<Vec<_>>()
            .join(" ");
        if get("run_id").is_empty() {
            t.stage = Stage::Choosing;
            t.offered = list("choose");
            t.note = why;
            store::save_thread(&self.kv, self.team, &t, Some(rev)).await?;
            return self.show(&t.key(), false).await;
        }
        let leaving = std::mem::take(&mut t.leaving);
        t.stage = Stage::Started;
        t.run = get("run_id");
        t.ticket = get("ticket_id");
        t.repo = get("repo");
        t.offered = list("repos");
        t.note = why;
        store::set_ticket(&self.kv, self.team, &t.ticket, &t).await?;
        store::save_thread(&self.kv, self.team, &t, Some(rev)).await?;
        self.note(
            w,
            "chat_run_started",
            format!("Run {} in {}, asked for in {}", t.run, t.repo, self.label()),
        )
        .await;
        if !leaving.is_empty() {
            self.stop_run(w, &leaving).await;
        }
        self.show(&t.key(), false).await
    }

    /// A refused start leaves things as they were: a thread that never had
    /// a run is free again, one with a run keeps it.
    async fn back_out(&self, mut t: Thread, rev: u64) -> Result<(), Stop> {
        if t.leaving.is_empty() && t.message.is_empty() {
            use common::plugins::kv::Kv;
            self.kv.delete(self.team, &t.key()).await?;
            return Ok(());
        }
        if t.leaving.is_empty() {
            t.stage = Stage::Choosing;
        } else {
            t.run = std::mem::take(&mut t.leaving);
            t.stage = Stage::Started;
        }
        t.repo.clear();
        store::save_thread(&self.kv, self.team, &t, Some(rev)).await?;
        Ok(())
    }

    /// A repository was picked for work that hasn't started.
    async fn choose(
        &self,
        f: &From,
        mut t: Thread,
        rev: u64,
        repo: &str,
        w: &Who,
    ) -> Result<(), Stop> {
        if !self.asker(f, &t, "choose where it runs").await {
            return Ok(());
        }
        t.repo = repo.into();
        t.stage = Stage::Asked;
        t.switched_by = f.event.clone();
        let rev = store::save_thread(&self.kv, self.team, &t, Some(rev)).await?;
        self.start(f, t, rev, w).await
    }

    /// The work belongs to the person who asked for it.
    async fn asker(&self, f: &From, t: &Thread, what: &str) -> bool {
        if t.user == f.user {
            return true;
        }
        self.whisper(
            f,
            &format!("Only the person who asked for this can {what}."),
        )
        .await;
        false
    }

    /// A reply in the thread of a run.
    async fn reply(
        &self,
        f: &From,
        message: &str,
        t: Thread,
        words: &str,
        w: &Who,
    ) -> Result<(), Stop> {
        if words.is_empty() {
            return Ok(());
        }
        // A message that was on its way goes on, whatever the run asks by now.
        let key = self.message_key(f, message);
        if let Some(run) = self.sent_to(f, &key).await? {
            return self.pass_on(f, &t, &key, &run, message, words, w).await;
        }
        let Some(run) = self.run_of(&t.run).await? else {
            return Ok(());
        };
        let id = text_of(&run, "run_id");
        // What was given to one run as its answer is no message to the next.
        let answering = format!("answer:{key}");
        let before = self.sent_to(f, &answering).await?;
        if before.as_ref().is_some_and(|r| *r != id) {
            return self.show(&t.key(), false).await;
        }
        if matches!(bare(words).as_str(), "stop" | "cancel" | "stop it") {
            return self.stop(f, &t, &run, w).await;
        }
        let asked = super::super::api::run_asked(&run)
            .filter(|a| text_of(&run, "status") == rs::NEEDS_INPUT && !a.questions.is_empty())
            .filter(|_| person_has(&run).is_none());
        let answers = match &asked {
            None => None,
            Some(a) if a.questions.len() == 1 => {
                Some(vec![(a.questions[0].id.clone(), words.to_string())])
            }
            Some(a) => match card::numbered(words, a.questions.len()) {
                Some(given) => Some(
                    given
                        .into_iter()
                        .map(|(i, x)| (a.questions[i].id.clone(), x))
                        .collect(),
                ),
                None => {
                    let n = a.questions.len();
                    self.whisper(f, &format!("It asked {n} questions. Start each answer on its own line with its number, like \"1. Production only\"."))
                        .await;
                    return Ok(());
                }
            },
        };
        if let (Some(a), Some(asked)) = (answers, &asked) {
            self.goes_to(f, &answering, &id).await?;
            self.answer(f, &t, &id, &asked.questions, a, w).await?;
            self.place.seen(f, message, true).await;
            return self.show(&t.key(), false).await;
        }
        if before.is_some() {
            return self.show(&t.key(), false).await;
        }
        // A repository's name alone chooses one; it is no message to a run.
        let mut names = t.offered.clone();
        names.push(t.repo.clone());
        names.sort();
        names.dedup();
        if let Some(repo) = pick(&names, words) {
            if repo != t.repo {
                let how = "To move this to another repository, choose it under Change repository \
                           on the message above, while it has no pull request.";
                self.whisper(f, how).await;
            }
            return self.show(&t.key(), false).await;
        }
        self.paced(f, w, "chat_act", ACTS).await?;
        let run = self.goes_to(f, &key, &id).await?;
        self.pass_on(f, &t, &key, &run, message, words, w).await
    }

    /// The message `key` to `run`, and what came of it in the thread.
    #[allow(clippy::too_many_arguments)]
    async fn pass_on(
        &self,
        f: &From,
        t: &Thread,
        key: &str,
        run: &str,
        message: &str,
        words: &str,
        w: &Who,
    ) -> Result<(), Stop> {
        // Passed on whole already: whatever the run does by now, it isn't
        // asked again.
        let done = format!("told:{key}");
        if self.sent_to(f, &done).await?.is_none() {
            let v = self.tell(f, w, key, run, words).await?;
            let next = v["followup_run_id"].as_str().unwrap_or("");
            self.follow(t, next).await?;
            self.goes_to(f, &done, run).await?;
            self.place.seen(f, message, true).await;
        }
        self.show(&t.key(), false).await
    }

    /// What a message is known by: where it is and its own id there, which
    /// stay the same however often it is sent.
    fn message_key(&self, f: &From, message: &str) -> String {
        let parts = [self.p().key(), &f.workspace, &f.conversation, message];
        hex::encode(Sha256::digest(parts.join("\u{1f}").as_bytes()))
    }

    /// Keeps the run `key` goes to; the one it was given first, if any.
    async fn goes_to(&self, f: &From, key: &str, run: &str) -> Result<String, Stop> {
        let table = &self.state.config.settings_table_name;
        let db = &self.state.dynamo;
        Ok(store::send_to(db, table, self.team, self.p(), &f.workspace, key, run).await?)
    }

    async fn sent_to(&self, f: &From, key: &str) -> Result<Option<String>, Stop> {
        let table = &self.state.config.settings_table_name;
        let db = &self.state.dynamo;
        Ok(store::sent_to(db, table, self.team, self.p(), &f.workspace, key).await?)
    }

    async fn answer(
        &self,
        f: &From,
        t: &Thread,
        run: &str,
        asked: &[Question],
        given: Vec<(String, String)>,
        w: &Who,
    ) -> Result<(), Stop> {
        let sent: Vec<Answer> = given
            .into_iter()
            .filter_map(|(id, words)| {
                let q = asked.iter().find(|q| q.id == id)?;
                let answer = match q.question.trim() == common::foryou::PLAN_QUESTION {
                    true => plan_answer(&words),
                    false => words,
                };
                Some(Answer {
                    question_id: id,
                    question: q.question.clone(),
                    answer,
                    ..Default::default()
                })
            })
            .collect();
        let approved = common::foryou::plan_approved(&sent);
        let body = json!({
            "answers": sent
                .iter()
                .map(|a| json!({ "question_id": a.question_id, "answer": a.answer }))
                .collect::<Vec<_>>(),
        });
        let v = self
            .act(f, w, &format!("/api/runs/{run}/answer"), body)
            .await?;
        let what = if approved {
            "chat_plan_approved"
        } else {
            "chat_run_answered"
        };
        self.note(w, what, format!("Run {run}, in {}", self.label()))
            .await;
        self.follow(t, v["run_id"].as_str().unwrap_or("")).await
    }

    async fn stop(&self, f: &From, t: &Thread, run: &Item, w: &Who) -> Result<(), Stop> {
        if self.theirs(f, t, run).await? {
            return Ok(());
        }
        let id = text_of(run, "run_id");
        if !self.once(f, &format!("done:{}", f.event)).await? {
            return Ok(());
        }
        if let Some(e) = self.stop_run(w, &id).await {
            if e.status >= 500 {
                self.give_back(f, &format!("done:{}", f.event)).await;
                return Err(Stop::Later(Later(e.message)));
            }
            self.refused(f, w, e).await?;
        }
        self.show(&t.key(), false).await
    }

    /// Stops a run: a working one is cancelled, one that waits is closed.
    async fn stop_run(&self, w: &Who, run: &str) -> Option<CallError> {
        let first = caller::call(
            self.api,
            &w.caller,
            &format!("/api/runs/{run}/cancel"),
            json!({}),
        )
        .await;
        let done = match first {
            Err(e) if e.status == 400 => {
                // It may be a person's since it was looked at.
                match self.item(run).await {
                    Ok(now) => {
                        if let Some(message) = now.as_ref().and_then(person_has) {
                            return Some(CallError {
                                status: 409,
                                message,
                            });
                        }
                    }
                    Err(_) => {
                        return Some(CallError {
                            status: 503,
                            message: "the run wasn't read".into(),
                        })
                    }
                }
                let uri = format!("/api/runs/{run}/close");
                caller::call(
                    self.api,
                    &w.caller,
                    &uri,
                    json!({ "reason": format!("Stopped from {}", self.label()) }),
                )
                .await
            }
            other => other,
        };
        match done {
            Ok(_) => {
                self.note(
                    w,
                    "chat_run_stopped",
                    format!("Run {run}, in {}", self.label()),
                )
                .await;
                None
            }
            Err(e) => {
                info!(
                    run_id = run,
                    status = e.status,
                    "A run wasn't stopped from a chat"
                );
                Some(e)
            }
        }
    }

    // ── Someone pressed ─────────────────────────────────────────────────

    async fn pressed(
        &self,
        f: &From,
        message: &str,
        press: &str,
        run: &str,
        fields: &BTreeMap<String, String>,
    ) -> Result<(), Stop> {
        let Some(press) = Press::parse(press) else {
            return Ok(());
        };
        let sk = store::thread_sk(self.p().key(), &f.workspace, &f.conversation, &f.root);
        let Some((t, rev)) = store::thread(&self.kv, self.team, &sk).await? else {
            return Ok(());
        };
        if t.message != message || !self.conn.channel_on(&f.conversation, t.external) {
            return Ok(());
        }
        let f = &From {
            external: t.external,
            ..f.clone()
        };
        let w = self.who(f, true).await?;
        if chose(&t, f) {
            // This very press, come back after a stop halfway.
            return match t.stage {
                Stage::Asked => self.start(f, t, rev, &w).await,
                _ => self.show(&t.key(), false).await,
            };
        }
        if t.stage != Stage::Started {
            let repo = fields.get(&Press::Repo.id()).cloned().unwrap_or_default();
            // Its start stopped halfway and nothing else came for it.
            let halfway = t.stage == Stage::Asked && t.user == f.user;
            if press == Press::Repo
                && (halfway || t.stage == Stage::Choosing)
                && t.offered.contains(&repo)
            {
                return self.choose(f, t, rev, &repo, &w).await;
            }
            if press == Press::Repo && halfway {
                return self.start(f, t, rev, &w).await;
            }
            return Ok(());
        }
        let Some(item) = self.run_of(&t.run).await? else {
            return Ok(());
        };
        let now = text_of(&item, "run_id");
        if run != now {
            self.whisper(
                f,
                "That was already taken care of. The message shows where it stands now.",
            )
            .await;
            self.follow(&t, &now).await?;
            return self.show(&t.key(), true).await;
        }
        if self.theirs(f, &t, &item).await? {
            return Ok(());
        }
        let asked = super::super::api::run_asked(&item)
            .map(|a| a.questions)
            .unwrap_or_default();
        match press {
            Press::Stop => return self.stop(f, &t, &item, &w).await,
            Press::Repo => {
                let repo = fields.get(&Press::Repo.id()).cloned().unwrap_or_default();
                return self.switch(f, t, rev, &item, &repo, &w).await;
            }
            Press::Approve => {
                let Some(q) = asked
                    .iter()
                    .find(|q| q.question.trim() == common::foryou::PLAN_QUESTION)
                else {
                    return self.show(&t.key(), true).await;
                };
                let a = vec![(q.id.clone(), common::foryou::PLAN_APPROVE.to_string())];
                self.answer(f, &t, &now, &asked, a, &w).await?;
            }
            Press::Suggest { question, choice } => {
                let Some(text) = asked
                    .iter()
                    .find(|q| q.id == question)
                    .and_then(|q| q.suggestions.get(choice))
                else {
                    return self.show(&t.key(), true).await;
                };
                let a = vec![(question.clone(), text.clone())];
                self.answer(f, &t, &now, &asked, a, &w).await?;
            }
            Press::Answers => {
                let a: Vec<(String, String)> = asked
                    .iter()
                    .filter_map(|q| {
                        let x = fields.get(&answer_field(&q.id))?;
                        let x = answer_of(q, x);
                        (!x.is_empty()).then(|| (q.id.clone(), x))
                    })
                    .collect();
                if a.is_empty() {
                    self.whisper(f, "Answer at least one question first.").await;
                    return Ok(());
                }
                self.answer(f, &t, &now, &asked, a, &w).await?;
            }
        }
        self.show(&t.key(), false).await
    }

    /// The same work in another repository: a new run there, and once it
    /// stands this one is stopped.
    async fn switch(
        &self,
        f: &From,
        mut t: Thread,
        rev: u64,
        run: &Item,
        repo: &str,
        w: &Who,
    ) -> Result<(), Stop> {
        if !self.asker(f, &t, "change where it runs").await {
            return Ok(());
        }
        let shown = card::of_run(&t, run, None, &Default::default(), "");
        if !shown.repos.iter().any(|r| r == repo) {
            return self.show(&t.key(), true).await;
        }
        t.switched_by = f.event.clone();
        t.leaving = text_of(run, "run_id");
        t.tries += 1;
        t.repo = repo.into();
        t.note.clear();
        t.stage = Stage::Asked;
        let rev = store::save_thread(&self.kv, self.team, &t, Some(rev)).await?;
        self.start(f, t, rev, w).await
    }

    // ── The thread's message ────────────────────────────────────────────

    /// A run moved.
    async fn moved(&self, ticket: &str, run: &str) -> Result<(), Stop> {
        let Some((t, _)) = store::thread_of_ticket(&self.kv, self.team, ticket).await? else {
            return Ok(());
        };
        self.follow(&t, run).await?;
        // The channel may be off since, or shared with another company.
        if !self.conn.channel_on(&t.conversation, t.external) {
            return Ok(());
        }
        self.show(&t.key(), false).await
    }

    /// The thread's channel is shared with another company, maybe only since
    /// its work began: from here on it counts as one.
    async fn now_shared(&self, sk: &str) -> Result<(), Stop> {
        for _ in 0..4 {
            let Some((mut t, rev)) = store::thread(&self.kv, self.team, sk).await? else {
                return Ok(());
            };
            if t.external {
                return Ok(());
            }
            t.external = true;
            match store::save_thread(&self.kv, self.team, &t, Some(rev)).await {
                Err(KvError::Conflict) => continue,
                r => return r.map(|_| ()).map_err(Stop::from),
            }
        }
        Err(Stop::Later(Later("the thread kept changing".into())))
    }

    /// The thread's run is the newest of its ticket.
    async fn follow(&self, t: &Thread, run: &str) -> Result<(), Stop> {
        for _ in 0..4 {
            let Some((mut now, rev)) = store::thread(&self.kv, self.team, &t.key()).await? else {
                return Ok(());
            };
            // Run ids sort by when they were made.
            if run <= now.run.as_str() || now.ticket != t.ticket {
                return Ok(());
            }
            now.run = run.into();
            match store::save_thread(&self.kv, self.team, &now, Some(rev)).await {
                Err(KvError::Conflict) => continue,
                r => return r.map(|_| ()).map_err(Stop::from),
            }
        }
        Err(Stop::Later(Later("the thread kept changing".into())))
    }

    /// The run, or the run that went on from it.
    async fn run_of(&self, run: &str) -> Result<Option<Item>, Stop> {
        let mut id = run.to_string();
        for _ in 0..10 {
            let Some(item) = self.item(&id).await? else {
                return Ok(None);
            };
            let next = text_of(&item, "continued_run_id");
            if next.is_empty() || next == id {
                return Ok(Some(item));
            }
            // The next run's record is written when it starts.
            if self.item(&next).await?.is_none() {
                return Ok(Some(item));
            }
            id = next;
        }
        Ok(None)
    }

    /// The run's record as it is now.
    async fn item(&self, run: &str) -> Result<Option<Item>, Stop> {
        let r = self
            .state
            .dynamo
            .get_item()
            .table_name(&self.state.config.runs_table_name)
            .key("team_id", AttributeValue::S(self.team.into()))
            .key("run_id", AttributeValue::S(run.into()))
            .consistent_read(true)
            .send()
            .await
            .map_err(|e| Later(aws_sdk_dynamodb::error::DisplayErrorContext(&e).to_string()))?;
        Ok(r.item)
    }

    async fn card(&self, t: &Thread) -> Result<Card, Stop> {
        if t.stage != Stage::Started {
            return Ok(card::waiting(t));
        }
        let Some(item) = self.run_of(&t.run).await? else {
            return Ok(card::waiting(t));
        };
        let id = text_of(&item, "run_id");
        let files = super::super::api::read_run_openspec(self.state, self.team, &id)
            .await
            .map(|(f, _)| f)
            .unwrap_or_default();
        let text = |k: &str| files.get(k).and_then(Value::as_str).unwrap_or_default();
        let plan = common::plan_view::parse(text("tasks"), text("design"));
        let url = self.run_url(&id);
        let asked = super::super::api::run_asked(&item);
        Ok(card::of_run(t, &item, asked.as_ref(), &plan, &url))
    }

    /// Brings the thread's one message up to date: posted once, then edited,
    /// and only when it would show something new.
    async fn show(&self, sk: &str, force: bool) -> Result<(), Stop> {
        let mut force = force;
        for _ in 0..4 {
            let Some((mut t, rev)) = store::thread(&self.kv, self.team, sk).await? else {
                return Ok(());
            };
            let c = self.card(&t).await?;
            let hash = c.hash();
            if t.message.is_empty() {
                let found = if t.posting {
                    self.place.own_message(&t).await?
                } else {
                    None
                };
                let rev = if t.posting {
                    rev
                } else {
                    t.posting = true;
                    match store::save_thread(&self.kv, self.team, &t, Some(rev)).await {
                        Ok(r) => r,
                        Err(KvError::Conflict) => continue,
                        Err(e) => return Err(e.into()),
                    }
                };
                t.message = match found {
                    Some(ts) => ts,
                    None => {
                        t.shown = hash;
                        self.place.post(&t, &c).await?
                    }
                };
                t.posting = false;
                match store::save_thread(&self.kv, self.team, &t, Some(rev)).await {
                    Ok(_) => return Ok(()),
                    // Something moved while it was posted: keep the message.
                    Err(KvError::Conflict) => {
                        self.keep_message(sk, &t.message).await?;
                        force = true;
                        continue;
                    }
                    Err(e) => return Err(e.into()),
                }
            }
            if t.shown == hash && !force {
                return Ok(());
            }
            if !self.place.update(&t, &c).await? {
                // Someone deleted it: one new message takes its place.
                t.message = self.place.post(&t, &c).await?;
            }
            t.shown = hash;
            match store::save_thread(&self.kv, self.team, &t, Some(rev)).await {
                Ok(_) => return Ok(()),
                // Another edit at the same moment may have landed after this
                // one with older words: once more, whatever it says.
                Err(KvError::Conflict) => force = true,
                Err(e) => return Err(e.into()),
            }
        }
        Err(Stop::Later(Later("the thread kept changing".into())))
    }

    async fn keep_message(&self, sk: &str, ts: &str) -> Result<(), Stop> {
        for _ in 0..4 {
            let Some((mut t, rev)) = store::thread(&self.kv, self.team, sk).await? else {
                return Ok(());
            };
            t.message = ts.into();
            t.posting = false;
            match store::save_thread(&self.kv, self.team, &t, Some(rev)).await {
                Err(KvError::Conflict) => continue,
                r => return r.map(|_| ()).map_err(Stop::from),
            }
        }
        Err(Stop::Later(Later("the thread kept changing".into())))
    }
}

fn text_of(i: &Item, k: &str) -> String {
    i.get(k)
        .and_then(|v| v.as_s().ok())
        .cloned()
        .unwrap_or_default()
}

/// "Plan first" in the person's words: the plan waits for a yes.
fn wants_plan(text: &str) -> bool {
    let t = text.to_ascii_lowercase();
    [
        "plan first",
        "show me the plan",
        "show the plan",
        "draft a plan",
    ]
    .iter()
    .any(|p| t.contains(p))
}

/// Whether this very press or message is the one that chose the repository.
fn chose(t: &Thread, f: &From) -> bool {
    !f.event.is_empty() && t.switched_by == f.event
}

/// Words without what they end on, for comparing them whole.
fn bare(words: &str) -> String {
    let w = words.trim().trim_end_matches(['.', '!']).replace(',', " ");
    let w: Vec<&str> = w.split_whitespace().collect();
    w.join(" ").to_lowercase()
}

/// What a person's words answer a plan that waits for a yes. Only a yes and
/// nothing else approves it; anything more is a change, in their words, put
/// so that it can't be read as a yes.
fn plan_answer(words: &str) -> String {
    use common::foryou::{PLAN_APPROVE, PLAN_CHANGE};
    const YES: [&str; 10] = [
        "approve",
        "approved",
        "yes",
        "yes please",
        "yes go",
        "yes go ahead",
        "go",
        "go ahead",
        "looks good",
        "lgtm",
    ];
    let said = bare(words);
    if YES.contains(&said.as_str()) || said == PLAN_APPROVE.to_lowercase() {
        return PLAN_APPROVE.to_string();
    }
    let words = words.trim();
    if words.starts_with(PLAN_CHANGE) {
        return words.to_string();
    }
    format!("{PLAN_CHANGE}: {words}")
}

/// The offered repository a reply names: whole, or by its own name.
fn pick(offered: &[String], words: &str) -> Option<String> {
    let w = words.trim().trim_end_matches('.').to_ascii_lowercase();
    let mut hits = offered.iter().filter(|r| {
        let r = r.to_ascii_lowercase();
        r == w || r.rsplit('/').next() == Some(w.as_str())
    });
    let one = hits.next()?;
    hits.next().is_none().then(|| one.clone())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_repository_is_picked_only_when_the_words_name_one() {
        let o = [
            "fernway/web".to_string(),
            "fernway/api".to_string(),
            "labs/api".to_string(),
        ];
        assert_eq!(pick(&o, "Web").as_deref(), Some("fernway/web"));
        assert_eq!(pick(&o, "fernway/api.").as_deref(), Some("fernway/api"));
        assert_eq!(pick(&o, "api"), None, "two of them");
        assert_eq!(pick(&o, "the web one"), None);
    }

    #[test]
    fn only_a_yes_and_nothing_else_approves_a_plan() {
        let approves = |words: &str| {
            let answer = plan_answer(words);
            let a = Answer {
                question: common::foryou::PLAN_QUESTION.into(),
                answer: answer.clone(),
                ..Default::default()
            };
            (common::foryou::plan_approved(&[a]), answer)
        };
        for yes in ["yes", "Yes!", " LGTM. ", "Yes, go ahead", "Approve"] {
            assert!(approves(yes).0, "{yes}");
        }
        assert!(approves(common::foryou::PLAN_APPROVE).0, "the button");
        for more in [
            "Yes, but use Postgres instead",
            "Approve? Not until Dana looks",
            "yes\nand rename the field",
            "approved by whom",
            "no",
        ] {
            let (yes, answer) = approves(more);
            assert!(!yes, "{more}");
            assert!(answer.ends_with(more), "{answer}");
        }
    }

    #[test]
    fn the_plan_waits_when_asked_to() {
        assert!(wants_plan("Fix the form. Plan first please"));
        assert!(!wants_plan("Fix the floor plan page"));
    }
}
