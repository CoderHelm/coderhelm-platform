//! Microsoft Teams end to end, as `flows` is for Slack: a pretend Microsoft
//! that signs its tokens with its own RSA key, keeps a roster and the
//! messages it is given. The real Teams is never reached. Invented data
//! only.

use std::sync::{Arc, Mutex};

use axum::body::{Body, Bytes};
use axum::extract::State;
use axum::http::{header, HeaderMap, Method, Request, StatusCode, Uri};
use axum::{Json, Router};
use base64::engine::general_purpose::URL_SAFE_NO_PAD as B64;
use base64::Engine;
use common::chat_apps::store::{self, Person};
use common::chat_apps::Platform;
use jsonwebtoken::{encode, Algorithm, EncodingKey, Header};
use rsa::pkcs1::EncodeRsaPrivateKey;
use rsa::traits::PublicKeyParts;
use serde_json::{json, Value};

use super::flows::{asks, World, OTHER, TEAM};

const APP: &str = "11111111-2222-3333-4444-555555555555";
const TENANT: &str = "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee";
const SECRET: &str = "the-bots-own-secret";
const CH: &str = "19:storefront@thread.tacv2";
const GROUP: &str = "19:shop@thread.tacv2";

pub(super) type Shared = Arc<Mutex<Microsoft>>;

/// What the pretend Microsoft holds.
pub(super) struct Microsoft {
    url: String,
    key: EncodingKey,
    keys: Value,
    /// `(method, path, body)` of every call to the bot's API.
    calls: Vec<(String, String, Value)>,
    /// CoderHelm's messages: `(thread, id, message)`.
    posts: Vec<(String, String, Value)>,
    thread: Vec<Value>,
    signs_in: (String, String),
    pub(super) nonce: String,
    /// Refuses private messages in a thread, as a channel without them does.
    no_targeted: bool,
}

fn signer() -> (EncodingKey, Value) {
    static KEY: std::sync::OnceLock<(Vec<u8>, Value)> = std::sync::OnceLock::new();
    let (der, keys) = KEY.get_or_init(|| {
        let mut rng = crypto_common::getrandom::SysRng;
        let private = rsa::PrivateKey::new(&mut rng, 2048).unwrap();
        let public = private.to_public_key();
        let keys = json!({ "keys": [{
            "kty": "RSA", "use": "sig", "kid": "k1",
            "n": B64.encode(public.n_bytes()), "e": B64.encode(public.e_bytes()),
            "endorsements": ["msteams"],
        }]});
        (private.to_pkcs1_der().unwrap().as_bytes().to_vec(), keys)
    });
    (EncodingKey::from_rsa_der(der), keys.clone())
}

pub(super) async fn microsoft() -> (String, Shared) {
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", l.local_addr().unwrap());
    let (key, keys) = signer();
    let shared = Arc::new(Mutex::new(Microsoft {
        url: url.clone(),
        key,
        keys,
        calls: Vec::new(),
        posts: Vec::new(),
        thread: Vec::new(),
        signs_in: Default::default(),
        nonce: String::new(),
        no_targeted: false,
    }));
    let app = Router::new().fallback(answer).with_state(shared.clone());
    tokio::spawn(async move { axum::serve(l, app).await.unwrap() });
    (url, shared)
}

async fn answer(
    State(m): State<Shared>,
    method: Method,
    uri: Uri,
    headers: HeaderMap,
    body: Bytes,
) -> (StatusCode, Json<Value>) {
    let mut m = m.lock().unwrap();
    let path = urlencoding::decode(uri.path()).unwrap().to_string();
    let ok = |v: Value| (StatusCode::OK, Json(v));
    let no = |s: StatusCode| (s, Json(json!({})));
    if path == "/v1/.well-known/openidconfiguration" {
        return ok(json!({ "jwks_uri": format!("{}/keys", m.url) }));
    }
    if path == "/keys" {
        return ok(m.keys.clone());
    }
    if path.ends_with("/oauth2/v2.0/token") {
        let f = common::plugins::chat::slack_form(std::str::from_utf8(&body).unwrap());
        let get = |k: &str| f.get(k).cloned().unwrap_or_default();
        if path != format!("/{TENANT}/oauth2/v2.0/token")
            || get("client_id") != APP
            || get("client_secret") != SECRET
        {
            return (
                StatusCode::UNAUTHORIZED,
                Json(json!({ "error": "invalid_client" })),
            );
        }
        if get("grant_type") == "client_credentials" {
            return ok(json!({ "access_token": format!("for {}", get("scope")) }));
        }
        let claims = json!({
            "iss": format!("https://login.microsoftonline.com/{}/v2.0", m.signs_in.0),
            "aud": APP, "nonce": m.nonce, "exp": chrono::Utc::now().timestamp() + 300,
            "tid": m.signs_in.0, "oid": m.signs_in.1,
        });
        return ok(json!({ "id_token": format!("h.{}.s", B64.encode(claims.to_string())) }));
    }
    let bearer = headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    if path.starts_with("/v1.0/teams/g-shop/") {
        if bearer != "Bearer for https://graph.microsoft.com/.default" {
            return no(StatusCode::UNAUTHORIZED);
        }
        return if path.ends_with("/replies") {
            ok(json!({ "value": m.thread.iter().skip(1).rev().collect::<Vec<_>>() }))
        } else {
            match m.thread.first() {
                Some(x) => ok(x.clone()),
                None => no(StatusCode::NOT_FOUND),
            }
        };
    }
    if bearer != "Bearer for https://api.botframework.com/.default" {
        return no(StatusCode::UNAUTHORIZED);
    }
    let b: Value = serde_json::from_slice(&body).unwrap_or(Value::Null);
    m.calls
        .push((method.to_string(), uri.to_string(), b.clone()));
    if let Some((_, user)) = path.split_once("/members/") {
        let who = user.strip_prefix("29:").unwrap_or("");
        let role = if who == "guest" { "guest" } else { "user" };
        let tenant = if who == "out" { "other" } else { TENANT };
        return ok(
            json!({ "id": user, "name": who, "aadObjectId": format!("o-{who}"), "userRole": role, "tenantId": tenant }),
        );
    }
    if path == format!("/v3/teams/{GROUP}/conversations") {
        return ok(json!({ "conversations": [
            { "id": CH, "type": "standard" },
            { "id": "19:partner", "name": "With a supplier", "type": "shared" },
        ]}));
    }
    if path == "/v3/conversations" {
        return ok(json!({ "id": "a:their-own-chat" }));
    }
    let targeted = uri
        .query()
        .is_some_and(|q| q.contains("isTargetedActivity=true"));
    if targeted && m.no_targeted {
        return no(StatusCode::BAD_REQUEST);
    }
    let rest = path.strip_prefix("/v3/conversations/").unwrap_or("");
    let (thread, id) = rest.split_once("/activities").unwrap_or((rest, ""));
    if method == Method::PUT {
        let id = id.trim_start_matches('/').to_string();
        return match m.posts.iter_mut().find(|(_, i, _)| *i == id) {
            Some(p) => {
                p.2 = b;
                ok(json!({ "id": id }))
            }
            None => no(StatusCode::NOT_FOUND),
        };
    }
    let id = format!("9{:03}", m.calls.len());
    if !targeted {
        m.posts.push((thread.to_string(), id.clone(), b));
    }
    ok(json!({ "id": id }))
}

struct Teams {
    w: World,
    n: Mutex<u32>,
}

impl Teams {
    async fn connect(w: &World, team: &str, user: &str) -> StatusCode {
        let c = w.cookie(team, user, "admin");
        let keys = json!({ "app_id": APP, "tenant_id": TENANT, "client_secret": SECRET });
        w.page("PUT", "/api/chat-apps/teams/app", &c, keys).await.0
    }

    async fn new() -> Teams {
        let w = World::bare().await;
        assert_eq!(Self::connect(&w, TEAM, "USER#mara").await, StatusCode::OK);
        for (who, member) in [
            ("dana", "USER#dana"),
            ("mara", "USER#mara"),
            ("vik", "USER#vik"),
        ] {
            let p = Person {
                platform: "teams".into(),
                workspace: TENANT.into(),
                user: format!("o-{who}"),
                member: member.into(),
                email: format!("{who}@fernway.example"),
                linked_at: chrono::Utc::now().timestamp() as u64,
                via: Some("password".into()),
                ..Default::default()
            };
            store::link(&w.kv(), TEAM, Platform::Teams, &p)
                .await
                .unwrap();
        }
        let t = Teams {
            w,
            n: Mutex::new(0),
        };
        let added = json!({
            "type": "conversationUpdate", "membersAdded": [{ "id": format!("28:{APP}") }],
            "channelData": { "tenant": { "id": TENANT }, "team": { "id": GROUP, "name": "Shop", "aadGroupId": "g-shop" } },
        });
        assert_eq!(t.send(added).await, StatusCode::OK);
        t
    }

    fn token(&self, change: impl Fn(&mut Value)) -> String {
        let m = self.w.microsoft.lock().unwrap();
        let now = chrono::Utc::now().timestamp();
        let mut c = json!({
            "iss": "https://api.botframework.com", "aud": APP, "serviceurl": m.url,
            "nbf": now - 5, "exp": now + 600,
        });
        change(&mut c);
        let mut h = Header::new(Algorithm::RS256);
        h.kid = Some("k1".into());
        encode(&h, &c, &m.key).unwrap()
    }

    /// The activity with what Teams puts on every one.
    fn whole(&self, mut a: Value) -> Value {
        let n = {
            let mut n = self.n.lock().unwrap();
            *n += 1;
            *n
        };
        let set = |a: &mut Value, k: &str, v: Value| {
            if a[k].is_null() {
                a[k] = v;
            }
        };
        set(&mut a, "id", json!(format!("f:{n}")));
        set(&mut a, "channelId", json!("msteams"));
        let url = self.w.microsoft.lock().unwrap().url.clone();
        set(&mut a, "serviceUrl", json!(url));
        set(&mut a, "recipient", json!({ "id": format!("28:{APP}") }));
        a
    }

    async fn deliver(&self, a: &Value, token: &str) -> StatusCode {
        let r = Request::builder()
            .method("POST")
            .uri("/webhooks/teams/messages")
            .header(header::AUTHORIZATION, format!("Bearer {token}"))
            .body(Body::from(a.to_string()))
            .unwrap();
        let s = self.w.ask(r).await.0;
        self.w.pump().await;
        s
    }

    async fn send(&self, a: Value) -> StatusCode {
        let a = self.whole(a);
        self.deliver(&a, &self.token(|_| {})).await
    }

    fn said(who: &str, id: &str, root: &str, text: &str, mention: bool) -> Value {
        let text = if mention {
            format!("<at>CoderHelm</at> {text}")
        } else {
            text.to_string()
        };
        let entities = if mention {
            json!([{ "type": "mention", "text": "<at>CoderHelm</at>", "mentioned": { "id": format!("28:{APP}"), "name": "CoderHelm" } }])
        } else {
            json!([])
        };
        json!({
            "type": "message", "id": id, "text": text, "entities": entities,
            "from": { "id": format!("29:{who}") },
            "conversation": { "conversationType": "channel", "id": format!("{CH};messageid={root}") },
            "channelData": { "tenant": { "id": TENANT }, "team": { "id": GROUP }, "channel": { "id": CH } },
        })
    }

    async fn mention(&self, who: &str, id: &str, root: &str, text: &str) -> StatusCode {
        self.send(Self::said(who, id, root, text, true)).await
    }

    async fn reply(&self, who: &str, id: &str, root: &str, text: &str) -> StatusCode {
        self.send(Self::said(who, id, root, text, false)).await
    }

    /// The one message in a thread: its id and what it shows now.
    fn message(&self, root: &str) -> (String, Value) {
        let m = self.w.microsoft.lock().unwrap();
        let at = format!("{CH};messageid={root}");
        let all: Vec<_> = m.posts.iter().filter(|(t, _, _)| *t == at).collect();
        assert_eq!(all.len(), 1, "one message per thread");
        (all[0].1.clone(), all[0].2.clone())
    }

    /// Presses the button of `press`, with what is filled in beside it.
    async fn press(&self, who: &str, root: &str, press: &str, with: Value) -> StatusCode {
        fn find(v: &Value, press: &str) -> Option<Value> {
            match v {
                Value::Object(o) => {
                    if v["data"]["press"] == press {
                        return Some(v["data"].clone());
                    }
                    o.values().find_map(|x| find(x, press))
                }
                Value::Array(a) => a.iter().find_map(|x| find(x, press)),
                _ => None,
            }
        }
        let (id, m) = self.message(root);
        let mut value = find(&m, press).unwrap_or_else(|| panic!("no {press}: {m}"));
        for (k, v) in with.as_object().unwrap() {
            value[k] = v.clone();
        }
        let mut a = Self::said(who, "", root, "", false);
        a["id"] = Value::Null;
        a["text"] = Value::Null;
        a["value"] = value;
        a["replyToId"] = json!(id);
        self.send(a).await
    }

    /// Private notes: who got one, and its words.
    fn whispers(&self) -> Vec<(String, String)> {
        let m = self.w.microsoft.lock().unwrap();
        m.calls
            .iter()
            .filter(|(_, u, _)| u.contains("isTargetedActivity=true"))
            .map(|(_, _, b)| (b["recipient"]["id"].as_str().unwrap().into(), b.to_string()))
            .collect()
    }

    fn run_id(&self, root: &str) -> String {
        let key = format!("CHATTHREAD#teams#{TENANT}#{CH}#{root}");
        let t = self.w.f.store.get("settings", TEAM, &key).unwrap();
        let d: Value = serde_json::from_str(t["data"].as_str().unwrap()).unwrap();
        d["run"].as_str().unwrap().to_string()
    }
}

#[tokio::test]
async fn the_bots_keys_are_tried_before_they_are_kept_and_never_shown() {
    let w = World::bare().await;
    let c = w.cookie(TEAM, "USER#mara", "admin");
    let put = |b: Value| w.page("PUT", "/api/chat-apps/teams/app", &c, b);
    let bad = json!({ "app_id": APP, "tenant_id": TENANT, "client_secret": "wrong" });
    assert_eq!(put(bad).await.0, StatusCode::BAD_REQUEST);
    assert!(store::conn(&w.kv(), TEAM, Platform::Teams)
        .await
        .unwrap()
        .is_none());
    assert_eq!(Teams::connect(&w, TEAM, "USER#mara").await, StatusCode::OK);
    let (_, v) = w.page("GET", "/api/chat-apps", &c, json!({})).await;
    assert_eq!(v["teams"]["status"], "connected");
    assert!(!v.to_string().contains(SECRET));

    let get = Request::builder()
        .uri("/api/chat-apps/teams/package")
        .header(header::COOKIE, &c)
        .body(Body::empty())
        .unwrap();
    let (s, h, _) = w.ask(get).await;
    assert_eq!(s, StatusCode::OK);
    assert_eq!(h[header::CONTENT_TYPE], "application/zip");
    let member = w.cookie(TEAM, "USER#dana", "member");
    let (s, _) = w
        .page("GET", "/api/chat-apps/teams/package", &member, json!({}))
        .await;
    assert_eq!(s, StatusCode::FORBIDDEN);
}

/// The tenant of one CoderHelm team can't be claimed or removed by another.
#[tokio::test]
async fn another_team_cannot_take_the_tenant() {
    let t = Teams::new().await;
    assert_eq!(
        Teams::connect(&t.w, OTHER, "USER#lee").await,
        StatusCode::CONFLICT
    );
    let theirs = t.w.cookie(OTHER, "USER#lee", "admin");
    t.w.page("DELETE", "/api/chat-apps/teams", &theirs, json!({}))
        .await;
    t.mention("dana", "1001", "1001", "fix it in fernway/web")
        .await;
    assert_eq!(t.w.starts()[0].team_id, TEAM);
}

#[tokio::test]
async fn only_the_bot_frameworks_own_token_is_heard() {
    let t = Teams::new().await;
    let a = t.whole(Teams::said(
        "dana",
        "1001",
        "1001",
        "fix it in fernway/web",
        true,
    ));
    let past = chrono::Utc::now().timestamp() - 1000;
    for (k, v) in [
        ("iss", json!("https://login.microsoftonline.com/x")),
        ("aud", json!("99999999-2222-3333-4444-555555555555")),
        ("exp", json!(past)),
        ("serviceurl", json!("https://elsewhere.example")),
    ] {
        let token = t.token(|c| c[k] = v.clone());
        assert_eq!(t.deliver(&a, &token).await, StatusCode::FORBIDDEN, "{k}");
    }
    let good = t.token(|_| {});
    // Our claims with the signature of other ones.
    let other = t.token(|c| c["exp"] = json!(past + 9000));
    let forged = format!(
        "{}.{}",
        good.rsplit_once('.').unwrap().0,
        other.rsplit_once('.').unwrap().1
    );
    assert_eq!(t.deliver(&a, &forged).await, StatusCode::FORBIDDEN);
    assert_eq!(t.deliver(&a, "").await, StatusCode::FORBIDDEN);
    // Without a good token the body isn't even read.
    let junk = |token: String| {
        Request::builder()
            .method("POST")
            .uri("/webhooks/teams/messages")
            .header(header::AUTHORIZATION, format!("Bearer {token}"))
            .body(Body::from("not json"))
            .unwrap()
    };
    assert_eq!(t.w.ask(junk(forged)).await.0, StatusCode::FORBIDDEN);
    assert_eq!(t.w.ask(junk(good.clone())).await.0, StatusCode::BAD_REQUEST);
    // Another product's key, or another tenant's activity.
    let mut other = a.clone();
    other["channelId"] = json!("webchat");
    assert_eq!(t.deliver(&other, &good).await, StatusCode::FORBIDDEN);
    let mut other = a.clone();
    other["channelData"]["tenant"]["id"] = json!("other");
    assert_eq!(t.deliver(&other, &good).await, StatusCode::FORBIDDEN);
    assert!(t.w.starts().is_empty());
    assert_eq!(t.deliver(&a, &good).await, StatusCode::OK);
    assert_eq!(t.w.starts().len(), 1);
}

#[tokio::test]
async fn a_person_links_the_account_they_sign_in_to() {
    let w = World::bare().await;
    Teams::connect(&w, TEAM, "USER#mara").await;
    let dana = w.cookie(TEAM, "USER#dana", "member");
    let link = || w.trip("/auth/chat/teams/link", "/auth/chat/teams/linked", &dana);
    w.microsoft.lock().unwrap().signs_in = ("other".into(), "o-dana".into());
    assert_eq!(link().await, "other_workspace");
    w.microsoft.lock().unwrap().signs_in = (TENANT.into(), "O-Dana".into());
    assert_eq!(link().await, "linked");
    let p = store::person(&w.kv(), TEAM, Platform::Teams, TENANT, "o-dana")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(p.member, "USER#dana");
}

#[tokio::test]
async fn a_mention_starts_one_run_with_the_thread_as_background() {
    let t = Teams::new().await;
    t.w.microsoft.lock().unwrap().thread = vec![
        json!({ "id": "1000", "from": { "user": { "displayName": "Mara" } }, "body": { "contentType": "html", "content": "<p>The postcode is lost</p>" } }),
        json!({ "id": "1001", "from": { "user": { "displayName": "Dana" } }, "body": { "contentType": "text", "content": "keep it" } }),
    ];
    let a = t.whole(Teams::said(
        "dana",
        "1001",
        "1000",
        "keep it, in fernway/web",
        true,
    ));
    let token = t.token(|_| {});
    for _ in 0..3 {
        assert_eq!(t.deliver(&a, &token).await, StatusCode::OK);
    }
    let starts = t.w.starts();
    assert_eq!(starts.len(), 1);
    assert_eq!(starts[0].assignee_id.as_deref(), Some("USER#dana"));
    assert!(starts[0].body.contains("Mara: The postcode is lost"));
    let (_, m) = t.message("1000");
    assert!(m.to_string().contains("fernway/web"));
    assert!(t.whispers().is_empty());
}

#[tokio::test]
async fn guests_outsiders_viewers_and_unlinked_people_start_nothing() {
    let t = Teams::new().await;
    for (i, who) in ["guest", "out", "vik", "new"].iter().enumerate() {
        let id = format!("10{i}0");
        t.mention(who, &id, &id, "fix it in fernway/web").await;
        let notes = t.whispers();
        assert_eq!(notes.len(), i + 1, "{who}");
        assert_eq!(notes[i].0, format!("29:{who}"));
    }
    assert!(t.w.starts().is_empty());
    assert!(t.whispers()[3].1.contains("/link/chat/?app=teams"));
    assert!(t.w.microsoft.lock().unwrap().posts.is_empty());
}

/// A channel that can't show a private message: the note goes to the
/// person's own chat with CoderHelm, never to the channel.
#[tokio::test]
async fn a_private_note_stays_private_where_the_channel_has_none() {
    let t = Teams::new().await;
    t.w.microsoft.lock().unwrap().no_targeted = true;
    t.mention("new", "1001", "1001", "fix it").await;
    let m = t.w.microsoft.lock().unwrap();
    let to: Vec<&str> = m.posts.iter().map(|(t, _, _)| t.as_str()).collect();
    assert_eq!(to, ["a:their-own-chat"]);
}

#[tokio::test]
async fn a_shared_channel_is_off_until_an_admin_turns_it_on() {
    let t = Teams::new().await;
    let mut a = Teams::said("dana", "1001", "1001", "fix it in fernway/web", true);
    a["conversation"]["id"] = json!("19:partner;messageid=1001");
    a["channelData"]["channel"]["id"] = json!("19:partner");
    t.send(a.clone()).await;
    assert!(t.w.starts().is_empty());
    let c = t.w.cookie(TEAM, "USER#mara", "admin");
    let (s, v) =
        t.w.page("GET", "/api/chat-apps/teams/channels", &c, json!({}))
            .await;
    assert_eq!(s, StatusCode::OK);
    assert_eq!(v["channels"][0]["name"], "Shop, General");
    assert_eq!(v["channels"][1]["on"], false);
    let uri = "/api/chat-apps/teams/channels/19:partner";
    let (s, _) = t.w.page("PUT", uri, &c, json!({ "on": true })).await;
    assert_eq!(s, StatusCode::OK);
    a["id"] = json!("1002");
    a["conversation"]["id"] = json!("19:partner;messageid=1002");
    t.send(a).await;
    assert_eq!(t.w.starts().len(), 1);
}

#[tokio::test]
async fn questions_plans_and_stopping_work_from_the_thread() {
    let t = Teams::new().await;
    t.mention("dana", "1001", "1001", "fix it in fernway/web")
        .await;
    let ticket = t.w.starts()[0].ticket_id.clone();
    let run = t.run_id("1001");
    let q = [
        ("q1", "Which one?", &["Production", "Both"][..]),
        ("q2", "And when?", &[][..]),
    ];
    t.w.run(
        &run,
        &[("status", json!("needs_input")), ("questions", asks(&q))],
    );
    t.w.moved(&ticket, &run).await;
    let filled = json!({ "answer:q1": "1", "answer:q2": "tonight", "ch_repo": "" });
    t.press("vik", "1001", "ch_answers", filled.clone()).await;
    assert_eq!(t.w.status(&run), "needs_input", "a viewer answers nothing");
    t.press("dana", "1001", "ch_answers", filled).await;
    let next = t.w.starts().pop().unwrap();
    let given: Vec<&str> = next.answers.iter().map(|a| a.answer.as_str()).collect();
    assert_eq!(given, ["Both", "tonight"]);

    t.mention("dana", "2001", "2001", "fix it in fernway/api")
        .await;
    let ticket = t.w.starts().pop().unwrap().ticket_id;
    let run = t.run_id("2001");
    let q = [("q1", common::foryou::PLAN_QUESTION, &[][..])];
    t.w.run(
        &run,
        &[("status", json!("needs_input")), ("questions", asks(&q))],
    );
    t.w.moved(&ticket, &run).await;
    t.press("mara", "2001", "ch_approve", json!({})).await;
    assert!(common::foryou::plan_approved(
        &t.w.starts().pop().unwrap().answers
    ));

    t.mention("dana", "3001", "3001", "fix it in fernway/api")
        .await;
    let run = t.run_id("3001");
    t.w.run(&run, &[("status", json!("running"))]);
    t.reply("mara", "3002", "3001", "use the existing helper")
        .await;
    let kept = common::steer::read(&t.w.state.dynamo, "runs", TEAM, &run)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        (kept[0].source.as_str(), kept[0].by.as_str()),
        ("teams", "USER#mara")
    );
    t.press("dana", "3001", "ch_stop", json!({})).await;
    assert_eq!(t.w.status(&run), "cancelled");
    assert!(t.message("3001").1.to_string().contains("Stopped"));
}

#[tokio::test]
async fn a_secret_that_ended_ends_the_connection_and_nothing_is_lost() {
    let t = Teams::new().await;
    let kv = t.w.kv();
    let (mut c, rev) = store::conn(&kv, TEAM, Platform::Teams)
        .await
        .unwrap()
        .unwrap();
    let s = store::Secrets {
        client_secret: "expired".into(),
        ..Default::default()
    };
    c.sealed = store::seal(&super::cipher(&t.w.state), TEAM, Platform::Teams, &s)
        .await
        .unwrap();
    store::save_conn(&kv, TEAM, Platform::Teams, &c, Some(rev))
        .await
        .unwrap();
    t.mention("dana", "1001", "1001", "fix it in fernway/web")
        .await;
    assert!(t.w.starts().is_empty());
    let now = store::conn(&kv, TEAM, Platform::Teams)
        .await
        .unwrap()
        .unwrap()
        .0;
    assert_eq!(now.status, store::Status::Removed);
    // The new secret brings it back with its teams and channels.
    assert_eq!(
        Teams::connect(&t.w, TEAM, "USER#mara").await,
        StatusCode::OK
    );
    let now = store::conn(&kv, TEAM, Platform::Teams)
        .await
        .unwrap()
        .unwrap()
        .0;
    assert_eq!(now.groups.len(), 1);
}

/// An activity's id says which one it is only within its conversation.
#[tokio::test]
async fn the_same_id_in_two_channels_is_two_messages() {
    let t = Teams::new().await;
    let c = t.w.cookie(TEAM, "USER#mara", "admin");
    let uri = "/api/chat-apps/teams/channels/19:partner";
    let (s, _) = t.w.page("PUT", uri, &c, json!({ "on": true })).await;
    assert_eq!(s, StatusCode::OK);
    for (i, channel) in [CH, "19:partner"].iter().enumerate() {
        let mut a = Teams::said("dana", "1001", "1001", "fix it in fernway/web", true);
        a["conversation"]["id"] = json!(format!("{channel};messageid=1001"));
        a["channelData"]["channel"]["id"] = json!(channel);
        for _ in 0..2 {
            t.send(a.clone()).await;
        }
        assert_eq!(t.w.starts().len(), i + 1, "{channel}");
    }
}
