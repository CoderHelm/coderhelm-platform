//! Local runs' notifications end to end, against the AWS stand-in (its
//! SES is the mail sink, its SQS keeps the checks queued for the worker):
//! two fake runners of one person poll the real `/api/runner/poll`, every
//! moment is fired in order (the start and the question through the real
//! claim and finish routes; the worker's moments through the one sender
//! both services call, `common::local_runs::send`), and the test checks:
//! - each machine gets each desktop notice once, acknowledges it, and is
//!   not offered it again;
//! - nothing is emailed when it happens; what still needs the person later
//!   comes in one email, with its one-click unsubscribe header and HTML;
//! - quiet hours send to the digest, or hold until they end;
//! - a notice no machine showed counts as undelivered;
//! - settings changed through the API change what the sender does;
//! - every link opens a real dashboard page.
//!
//! Invented data only: Larkspur, Priya Raman, SHOP-412.

use std::collections::BTreeSet;
use std::sync::Arc;

use axum::extract::{Path, State};
use axum::http::{HeaderMap, StatusCode};
use axum::{Extension, Json};
use common::local_runs::links::page_of;
use common::local_runs::send::{self, NoticeCheck, NoticeMessage};
use runner_api::notify::{DesktopHealth, LocalNotify, Moment, Notice, NoticeAck};
use runner_api::run::{ClaimRequest, FinishRequest, Outcome};
use serde_json::Value;

use super::tests::{beat, claims, enrol, poll, read, seed_run, setup, PRIYA, SAM, TEAM};
use super::{dash, runner};
use crate::fake_aws::Fake;
use crate::AppState;

/// A fake runner: polls with what it showed since the last poll.
struct Machine {
    token: String,
    /// Every notice id it was offered, in order.
    got: Vec<String>,
    links: Vec<String>,
    acks: Vec<NoticeAck>,
}

impl Machine {
    async fn new(state: &Arc<AppState>, name: &str) -> Machine {
        let (token, _, _) = enrol(state, name).await;
        Machine {
            token,
            got: vec![],
            links: vec![],
            acks: vec![],
        }
    }

    /// One poll: acknowledges what it showed, takes what is offered.
    async fn poll(&mut self, state: &Arc<AppState>, free_slots: u32) -> Value {
        let mut req = beat();
        req.free_slots = free_slots;
        req.wait_secs = 0;
        req.acks = std::mem::take(&mut self.acks);
        // A runner whose notifications macOS confirms.
        req.runner_version = runner_api::notify::CONFIRMED_NOTIFY_VERSION.into();
        req.desktop = Some(DesktopHealth {
            ok: true,
            tool: "notify-send".into(),
            clickable: true,
            ..Default::default()
        });
        let (s, v) = poll(state, &self.token, req).await;
        assert_eq!(s, StatusCode::OK, "{v}");
        let notices: Vec<Notice> = serde_json::from_value(v["notices"].clone()).unwrap_or_default();
        for n in notices {
            self.got.push(n.id.clone());
            self.links.push(n.link.clone());
            self.acks.push(NoticeAck {
                id: n.id,
                shown: true,
                reason: String::new(),
                via: String::new(),
            });
        }
        v
    }
}

/// What the stand-in push service received: each push's headers and body.
type Pushes = Arc<std::sync::Mutex<Vec<(HeaderMap, Vec<u8>)>>>;

/// A stand-in push service: keeps each push (its headers and encrypted
/// body); a path with `/gone` answers 410, as a browser that unsubscribed.
async fn push_service() -> (String, Pushes) {
    let got: Pushes = Arc::default();
    let g = got.clone();
    let app = axum::Router::new().fallback(
        move |uri: axum::http::Uri, headers: HeaderMap, body: axum::body::Bytes| {
            let g = g.clone();
            async move {
                if uri.path().contains("/gone") {
                    return StatusCode::GONE;
                }
                g.lock().unwrap().push((headers, body.to_vec()));
                StatusCode::CREATED
            }
        },
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    (format!("http://{addr}"), got)
}

/// Subscribes a stand-in browser of Priya's through the API.
async fn subscribe(state: &Arc<AppState>, endpoint: &str, label: &str) -> StatusCode {
    let (p256dh, auth) = common::local_runs::push::browser_keys();
    let (s, v) = read(
        dash::push_subscribe(
            State(state.clone()),
            Extension(claims(PRIYA, "member", Some("priya-raman"))),
            Json(runner_api::notify::PushSubscription {
                endpoint: endpoint.into(),
                p256dh,
                auth,
                label: label.into(),
            }),
        )
        .await,
    )
    .await;
    assert!(s == StatusCode::OK || s == StatusCode::BAD_REQUEST, "{v}");
    s
}

/// The stand-in's state, with a sender address so SES is used.
fn with_mail(state: Arc<AppState>) -> Arc<AppState> {
    let mut s = Arc::try_unwrap(state).ok().expect("one owner");
    s.config.ses_from_address = "coderhelm@larkspur.example".into();
    Arc::new(s)
}

async fn choices(state: &Arc<AppState>) -> LocalNotify {
    let (s, v) = read(
        dash::notifications(
            State(state.clone()),
            Extension(claims(PRIYA, "member", Some("priya-raman"))),
        )
        .await,
    )
    .await;
    assert_eq!(s, StatusCode::OK, "{v}");
    serde_json::from_value(v).unwrap()
}

/// Saves the person's choices through `PUT /api/local-runs/notifications`.
async fn save(state: &Arc<AppState>, n: &LocalNotify) -> LocalNotify {
    let (s, v) = read(
        dash::save_notifications(
            State(state.clone()),
            Extension(claims(PRIYA, "member", Some("priya-raman"))),
            HeaderMap::new(),
            Json(n.clone()),
        )
        .await,
    )
    .await;
    assert_eq!(s, StatusCode::OK, "{v}");
    serde_json::from_value(v).unwrap()
}

async fn tell(
    state: &Arc<AppState>,
    moment: Moment,
    kind: &str,
    run: &str,
    round: u32,
) -> send::Told {
    dash::notify(state, TEAM, PRIYA, moment, kind, "SHOP-412", run, round, 1).await
}

fn pending(f: &Fake, state: &Arc<AppState>) -> Vec<common::local_runs::notify::Pending> {
    f.store
        .items(&state.config.settings_table_name, TEAM)
        .into_iter()
        .filter(|i| i["sk"].as_str().unwrap_or("").starts_with("LOCAL_PENDING#"))
        .filter_map(|i| serde_json::from_str(i["data"].as_str()?).ok())
        .collect()
}

/// Time passes: what waits for the person is due, and the queued check runs.
pub(super) async fn half_an_hour_later(state: &Arc<AppState>, who: &str) {
    let table = &state.config.settings_table_name;
    for mut p in common::local_runs::notify::pending(&state.dynamo, table, TEAM, who)
        .await
        .unwrap()
        .into_iter()
        .filter(|p| p.release_at > 0)
    {
        p.release_at = chrono::Utc::now().timestamp() - 1;
        common::local_runs::notify::put_pending(&state.dynamo, table, TEAM, &p)
            .await
            .unwrap();
    }
    let check = NoticeMessage {
        team_id: TEAM.into(),
        person: who.into(),
        check: NoticeCheck::Release,
    };
    send::check(&dash::send_ctx(state), &check).await;
}

/// The links in an email the sink kept (its HTML and text).
fn email_links(e: &Value) -> Vec<String> {
    let simple = &e["Content"]["Simple"];
    let text = format!(
        "{} {}",
        simple["Body"]["Html"]["Data"].as_str().unwrap_or(""),
        simple["Body"]["Text"]["Data"].as_str().unwrap_or("")
    );
    let re = regex::Regex::new(r#"https?://[^\s"<>)]+"#).unwrap();
    re.find_iter(&text)
        .map(|m| m.as_str().replace("&amp;", "&"))
        .collect()
}

fn header(e: &Value, name: &str) -> Option<String> {
    e["Content"]["Simple"]["Headers"]
        .as_array()?
        .iter()
        .find(|h| h["Name"].as_str() == Some(name))
        .and_then(|h| h["Value"].as_str().map(str::to_string))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_moment_reaches_each_machine_once_and_email_and_digest_as_chosen() {
    let (f, state) = setup().await;
    let state = with_mail(state);
    // The person's choices, through the API: quiet hours off for this
    // test, the digest on, and two steps along the way on the desktop too;
    // the rest as the defaults.
    let mut n = choices(&state).await;
    assert!(
        n.time_zone.is_empty(),
        "UTC until the settings page saves the browser's"
    );
    n.quiet.on = false;
    n.time_zone = "Europe/Madrid".into();
    n.digest.on = true;
    for m in [Moment::CiFailed, Moment::ReviewFindings] {
        n.grid
            .get_mut(&m)
            .unwrap()
            .insert(runner_api::notify::Channel::Desktop, true);
    }
    let n = save(&state, &n).await;
    assert_eq!(n.version, 1);

    let mut a = Machine::new(&state, "Priya's MacBook").await;
    let mut b = Machine::new(&state, "Priya's desktop").await;
    seed_run(&f, &state, "RUN1", "SHOP-412").await;

    // Priya's phone subscribes to Web Push; an address that isn't a push
    // service is refused.
    let (push_origin, pushes) = push_service().await;
    std::env::set_var("CODERHELM_TEST_PUSH_ORIGIN", &push_origin);
    let (s, key) = read(
        dash::push_key(
            State(state.clone()),
            Extension(claims(PRIYA, "member", Some("priya-raman"))),
        )
        .await,
    )
    .await;
    assert_eq!(s, StatusCode::OK);
    assert_eq!(key["available"], true, "{key}");
    assert_eq!(
        key["public_key"].as_str().unwrap().len(),
        87,
        "an uncompressed P-256 point"
    );
    assert_eq!(
        subscribe(&state, "https://169.254.169.254/latest/meta-data", "x").await,
        StatusCode::BAD_REQUEST
    );
    assert_eq!(
        subscribe(
            &state,
            &format!("{push_origin}/push/phone"),
            "iPhone, Safari"
        )
        .await,
        StatusCode::OK
    );

    // Started, through the real claim.
    let v = a.poll(&state, 1).await;
    let offer = v["offers"][0].clone();
    assert!(
        page_of(offer["link"].as_str().unwrap()).is_some(),
        "{offer}"
    );
    let (s, claimed) = read(
        runner::claim(
            State(state.clone()),
            super::tests::bearer(&a.token),
            Path("RUN1".into()),
            Json(ClaimRequest {
                offer_id: offer["offer_id"].as_str().unwrap().into(),
                begin_again: false,
            }),
        )
        .await,
    )
    .await;
    assert_eq!(s, StatusCode::OK, "{claimed}");
    let epoch = claimed["epoch"].as_u64().unwrap();
    for m in [&mut a, &mut b] {
        m.poll(&state, 0).await;
    }

    // The question, through the real finish (the round parks on it).
    let (s, fin) = read(
        runner::finish(
            State(state.clone()),
            super::tests::bearer(&a.token),
            Path("RUN1".into()),
            Json(FinishRequest {
                round: 1,
                epoch,
                outcome: Outcome::Parked,
                code: String::new(),
                resets_at: String::new(),
                readiness: None,
            }),
        )
        .await,
    )
    .await;
    assert_eq!(s, StatusCode::OK, "{fin}");
    // The question was asked before the round parked (the `ask` tool):
    // the same key, so nothing new (gap 8).
    let again = tell(&state, Moment::NeedsAnswer, "needs_answer", "RUN1", 1).await;
    assert!(again.duplicate, "{again:?}");
    let asked = runner_api::notify::key("RUN1", 1, Moment::NeedsAnswer, epoch);
    for m in [&mut a, &mut b] {
        m.poll(&state, 0).await;
    }

    // The worker's moments, through the same sender, in order. Each run
    // its own, so none batch.
    f.store.put(
        "runs",
        &[
            ("team_id", serde_json::json!(TEAM)),
            ("run_id", serde_json::json!("RUN10")),
            ("status", serde_json::json!("failed")),
        ],
    );
    let worker: [(Moment, &str, &str); 9] = [
        (Moment::PlanReady, "plan_ready", "RUN2"),
        (Moment::PrReady, "finished", "RUN3"),
        (Moment::ReviewFindings, "review_findings_local", "RUN4"),
        (Moment::CiFailed, "ci_failed_cloud", "RUN5"),
        (Moment::Fixed, "fixed", "RUN6"),
        (Moment::MachineOff, "machine_off", "RUN7"),
        (Moment::Limit, "limit", "RUN8"),
        (Moment::MovedToCloud, "moved_to_cloud", "RUN9"),
        (Moment::Failed, "failed", "RUN10"),
    ];
    let mut desktop = vec![asked.clone()];
    for (moment, kind, run) in worker {
        let told = tell(&state, moment, kind, run, 1).await;
        assert!(!told.duplicate);
        let d = n.wants(moment, runner_api::notify::Channel::Desktop);
        assert_eq!(told.desktop, d, "{moment:?}");
        if d {
            desktop.push(runner_api::notify::key(run, 1, moment, 1));
        }
        for m in [&mut a, &mut b] {
            m.poll(&state, 0).await;
        }
    }
    // Acknowledged, and offered no more.
    for m in [&mut a, &mut b] {
        m.poll(&state, 0).await;
        let v = m.poll(&state, 0).await;
        assert!(v["notices"].as_array().is_none_or(|n| n.is_empty()), "{v}");
    }

    // Each machine got each desktop notice once (gap 11: none taken by
    // the first poller only).
    for m in [&a, &b] {
        assert_eq!(m.got, desktop, "every notice once, in order");
        assert_eq!(m.got.iter().collect::<BTreeSet<_>>().len(), m.got.len());
        for l in &m.links {
            assert!(page_of(l).is_some(), "{l} is a real page");
        }
    }
    let kept = send::kept(
        &state.dynamo,
        &state.config.settings_table_name,
        TEAM,
        PRIYA,
    )
    .await;
    for k in &kept {
        assert_eq!(
            k.acks.len(),
            2,
            "both machines acknowledged {}",
            k.notice.id
        );
        assert!(k.acks.values().all(|v| v == "delivered"));
    }
    // A check is queued for each notice, for when its offer ends.
    let checks = f
        .store
        .sent()
        .iter()
        .filter(|b| b.contains("\"check\":\"offered\""))
        .count();
    assert_eq!(checks, desktop.len());

    // Nothing was emailed. Later, the question and the failure still need
    // her: one email with both, and never again.
    assert!(f.store.emails().is_empty());
    for _ in 0..2 {
        half_an_hour_later(&state, PRIYA).await;
    }
    let emails = f.store.emails();
    let subjects: Vec<String> = emails
        .iter()
        .map(|e| {
            e["Content"]["Simple"]["Subject"]["Data"]
                .as_str()
                .unwrap_or("")
                .to_string()
        })
        .collect();
    assert_eq!(subjects, ["2 runs need you"]);
    for e in &emails {
        assert_eq!(e["Destination"]["ToAddresses"][0], "priya@larkspur.example");
        let u = header(e, "List-Unsubscribe").expect("an unsubscribe header");
        assert!(u.contains("/email/unsubscribe?t="), "{u}");
        assert_eq!(
            header(e, "List-Unsubscribe-Post").as_deref(),
            Some("List-Unsubscribe=One-Click")
        );
        assert!(e["Content"]["Simple"]["Body"]["Html"]["Data"]
            .as_str()
            .is_some_and(|h| h.contains("SHOP-412")));
        let app_links: Vec<String> = email_links(e)
            .into_iter()
            .filter(|l| {
                l.starts_with(common::public_urls::app_url_from_env().trim_end_matches('/'))
            })
            .collect();
        assert!(!app_links.is_empty());
        for l in app_links {
            assert!(page_of(&l).is_some(), "{l} is a real page");
        }
    }
    // The phone got the moments with push on, each once, encrypted and
    // signed with the team's key.
    let got = pushes.lock().unwrap().clone();
    let want = [
        Moment::NeedsAnswer,
        Moment::MachineOff,
        Moment::Limit,
        Moment::Failed,
    ];
    assert_eq!(got.len(), want.len(), "one push per moment with push on");
    for (h, body) in &got {
        assert_eq!(h["content-encoding"], "aes128gcm");
        assert!(h["authorization"].to_str().unwrap().starts_with("vapid t="));
        assert_eq!(h["ttl"], "86400");
        assert!(body.len() > 86, "salt, header and the encrypted record");
        assert!(
            !String::from_utf8_lossy(body).contains("SHOP-412"),
            "never in the clear"
        );
    }
    assert!(got.iter().filter(|(h, _)| h["urgency"] == "high").count() >= 3);
    // The question's email opens the answer box.
    assert!(emails.iter().any(|e| email_links(e)
        .iter()
        .any(|l| l.contains("/foryou/answer?run=RUN1"))));

    // The digest holds what needs her and the pull request, no progress.
    let mut digest: Vec<(String, Moment)> = pending(&f, &state)
        .into_iter()
        .filter(|p| p.channel == runner_api::notify::Channel::Digest)
        .map(|p| (p.run_id, p.moment))
        .collect();
    digest.sort();
    assert_eq!(
        digest,
        vec![
            ("RUN1".to_string(), Moment::NeedsAnswer),
            ("RUN10".to_string(), Moment::Failed),
            ("RUN3".to_string(), Moment::PrReady),
            ("RUN7".to_string(), Moment::MachineOff),
        ]
    );
    for p in pending(&f, &state) {
        assert!(page_of(&p.link).is_some(), "{}", p.link);
    }

    // Two moments of one run within a minute, before any machine took
    // the first: one notification.
    tell(&state, Moment::CiFailed, "ci_failed_local", "RUN11", 2).await;
    tell(
        &state,
        Moment::ReviewFindings,
        "review_findings_local",
        "RUN11",
        2,
    )
    .await;
    a.poll(&state, 0).await;
    let last = a.got.last().unwrap().clone();
    let k = send::kept(
        &state.dynamo,
        &state.config.settings_table_name,
        TEAM,
        PRIYA,
    )
    .await
    .into_iter()
    .find(|k| k.notice.id == last)
    .unwrap();
    assert_eq!(k.notice.also, vec!["review_findings_local".to_string()]);
    assert_eq!(
        k.notice.words().0,
        "SHOP-412: CI failed, and review findings"
    );

    // A phone that unsubscribed is forgotten on the next push.
    assert_eq!(
        subscribe(
            &state,
            &format!("{push_origin}/gone/tablet"),
            "iPad, Safari"
        )
        .await,
        StatusCode::OK
    );
    tell(&state, Moment::Limit, "limit", "RUN12", 1).await;
    let left = common::local_runs::push::subscriptions(
        &state.dynamo,
        &state.config.settings_table_name,
        TEAM,
        PRIYA,
    )
    .await;
    assert_eq!(
        left.iter().map(|s| s.label.as_str()).collect::<Vec<_>>(),
        vec!["iPhone, Safari"]
    );
    for m in [&mut a, &mut b] {
        m.poll(&state, 0).await;
        m.poll(&state, 0).await;
    }

    assert_eq!(pushes.lock().unwrap().len(), 5, "the phone still got it");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn quiet_hours_settings_and_an_unshown_notice_follow_the_persons_choices() {
    use chrono::Timelike;
    let (f, state) = setup().await;
    let state = with_mail(state);
    let mut a = Machine::new(&state, "Priya's MacBook").await;
    let ctx = dash::send_ctx(&state);

    // Quiet now (UTC), the digest on: a pull request goes to the digest.
    let now = chrono::Utc::now();
    let hm = |h: u32| format!("{:02}:{:02}", h % 24, now.minute());
    let mut n = choices(&state).await;
    n.time_zone = "UTC".into();
    n.quiet.on = true;
    n.quiet.from = hm(now.hour() + 23);
    n.quiet.to = hm(now.hour() + 2);
    n.digest.on = true;
    let n = save(&state, &n).await;
    let told = tell(&state, Moment::PrReady, "finished", "RUN1", 1).await;
    assert!(told.digest && !told.desktop && !told.later, "{told:?}");
    a.poll(&state, 0).await;
    assert!(a.got.is_empty(), "nothing shown in quiet hours");

    // The digest off: held until quiet hours end, never dropped (gap 16).
    let mut off = n.clone();
    off.digest.on = false;
    let off = save(&state, &off).await;
    let told = tell(&state, Moment::PrReady, "finished", "RUN2", 1).await;
    assert!(told.later && !told.digest, "{told:?}");
    // Progress isn't worth a morning's notice: the bell only.
    let told = tell(&state, Moment::Started, "started", "RUN2", 1).await;
    assert!(told.inbox && !told.later && !told.digest, "{told:?}");
    let held: Vec<_> = pending(&f, &state)
        .into_iter()
        .filter(|p| p.release_at > 0)
        .collect();
    assert_eq!(held.len(), 1);
    assert!(held[0].release_at > now.timestamp());
    assert!(f
        .store
        .sent()
        .iter()
        .any(|b| b.contains("\"check\":\"release\"")));
    // Quiet hours end: the worker's check shows it.
    for h in &held {
        let mut due = h.clone();
        due.release_at = chrono::Utc::now().timestamp() - 1;
        common::local_runs::notify::put_pending(
            &state.dynamo,
            &state.config.settings_table_name,
            TEAM,
            &due,
        )
        .await
        .unwrap();
    }
    send::check(
        &ctx,
        &NoticeMessage {
            team_id: TEAM.into(),
            person: PRIYA.into(),
            check: NoticeCheck::Release,
        },
    )
    .await;
    a.poll(&state, 0).await;
    assert_eq!(a.got.len(), 1, "the held notice, once quiet hours ended");
    assert!(pending(&f, &state).iter().all(|p| p.release_at == 0));

    // Settings drive the sender: quiet off, desktop off for the pull
    // request, email off for a question.
    let mut s2 = off.clone();
    s2.quiet.on = false;
    s2.grid
        .get_mut(&Moment::PrReady)
        .unwrap()
        .insert(runner_api::notify::Channel::Desktop, false);
    s2.grid
        .get_mut(&Moment::NeedsAnswer)
        .unwrap()
        .insert(runner_api::notify::Channel::Email, false);
    save(&state, &s2).await;
    let told = tell(&state, Moment::PrReady, "finished", "RUN3", 1).await;
    assert!(!told.desktop && !told.email, "{told:?}");
    let told = tell(&state, Moment::NeedsAnswer, "needs_answer", "RUN4", 1).await;
    assert!(told.desktop && !told.email, "{told:?}");
    assert!(f.store.emails().is_empty());

    // Nobody shows the question for 10 minutes: undelivered. Email is off
    // for questions, so nothing else is sent.
    let id = runner_api::notify::key("RUN4", 1, Moment::NeedsAnswer, 1);
    let table = &state.config.settings_table_name;
    let sk = format!("LOCAL_NOTICE#{PRIYA}#{id}");
    let mut item = f.store.get(table, TEAM, &sk).unwrap();
    let mut k: send::Kept = serde_json::from_str(item["data"].as_str().unwrap()).unwrap();
    k.at -= 700;
    item["data"] = Value::String(serde_json::to_string(&k).unwrap());
    let row: Vec<(&str, Value)> = item
        .as_object()
        .unwrap()
        .iter()
        .map(|(key, v)| (key.as_str(), v.clone()))
        .collect();
    f.store.put(table, &row);
    for _ in 0..2 {
        send::offered(&ctx, TEAM, PRIYA, &id).await;
    }
    assert!(f.store.emails().is_empty());
    let k = send::kept(&state.dynamo, table, TEAM, PRIYA)
        .await
        .into_iter()
        .find(|k| k.notice.id == id)
        .unwrap();
    assert_eq!(k.state, "undelivered");
    // Past its offer, the machine isn't offered it any more (and this
    // poll acknowledges the held notice it showed).
    let before = a.got.len();
    a.poll(&state, 0).await;
    assert_eq!(a.got.len(), before);
    // The settings page's health: the desktop's last delivery and failure.
    let (s, h) = read(
        dash::notify_health(
            State(state.clone()),
            Extension(claims(PRIYA, "member", Some("priya-raman"))),
        )
        .await,
    )
    .await;
    assert_eq!(s, StatusCode::OK, "{h}");
    let desk = h["channels"]
        .as_array()
        .unwrap()
        .iter()
        .find(|c| c["channel"] == "desktop")
        .unwrap()
        .clone();
    assert_eq!(desk["target"], "Priya's MacBook");
    assert!(
        desk["last_ok_at"].as_str().is_some_and(|v| !v.is_empty()),
        "{desk}"
    );
}

async fn inbox_of(state: &Arc<AppState>, who: &str) -> runner_api::notify::Inbox {
    let (s, v) = read(
        dash::inbox(
            State(state.clone()),
            Extension(claims(who, "member", Some("priya-raman"))),
            Default::default(),
        )
        .await,
    )
    .await;
    assert_eq!(s, StatusCode::OK, "{v}");
    serde_json::from_value(v).unwrap()
}

async fn mark_read(state: &Arc<AppState>, ids: Vec<String>) -> runner_api::notify::Inbox {
    let (s, v) = read(
        dash::inbox_read(
            State(state.clone()),
            Extension(claims(PRIYA, "member", Some("priya-raman"))),
            Json(runner_api::notify::InboxRead { ids }),
        )
        .await,
    )
    .await;
    assert_eq!(s, StatusCode::OK, "{v}");
    serde_json::from_value(v).unwrap()
}

/// Every moment told lands in the person's inbox once, from the same
/// record the channels are sent from: quiet hours, no machine and a moment
/// with every channel off included. Lines open real dashboard pages and
/// read as the desktop notification does; marking read is the person's own.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_moment_told_is_kept_in_the_inbox_whatever_the_channels() {
    let (_f, state) = setup().await;
    let state = with_mail(state);
    assert_eq!(inbox_of(&state, PRIYA).await.unread, 0);

    // Quiet hours on all day, and every channel off for CI failures.
    let mut n = choices(&state).await;
    n.time_zone = "UTC".into();
    n.quiet.on = true;
    n.quiet.from = "00:00".into();
    n.quiet.to = "23:59".into();
    n.quiet.urgent_through = false;
    for on in n.grid.get_mut(&Moment::CiFailed).unwrap().values_mut() {
        *on = false;
    }
    save(&state, &n).await;

    let told = tell(&state, Moment::NeedsAnswer, "needs_answer", "RUN1", 1).await;
    assert!(told.inbox && !told.desktop, "{told:?}");
    let told = tell(&state, Moment::CiFailed, "ci_failed_cloud", "RUN2", 1).await;
    assert!(told.inbox && !told.desktop && !told.email, "{told:?}");
    tell(&state, Moment::PrReady, "finished", "RUN3", 1).await;
    // The same change told twice is one line.
    let again = tell(&state, Moment::PrReady, "finished", "RUN3", 1).await;
    assert!(again.duplicate && !again.inbox);

    let i = inbox_of(&state, PRIYA).await;
    assert_eq!(i.unread, 3, "{i:?}");
    let titles: Vec<&str> = i.items.iter().map(|x| x.title.as_str()).collect();
    assert_eq!(
        titles,
        [
            "SHOP-412: pull request open",
            "CI failed on SHOP-412",
            "SHOP-412 needs your answer"
        ],
        "newest first, with the desktop words"
    );
    for x in &i.items {
        assert!(page_of(&x.link).is_some(), "{} opens a real page", x.link);
        assert!(!x.read);
    }
    assert_eq!(i.items[2].link, "/foryou/answer?run=RUN1");

    // Someone else's inbox is their own.
    assert!(inbox_of(&state, super::tests::SAM).await.items.is_empty());

    // One read, then all.
    let one = mark_read(&state, vec![i.items[2].id.clone()]).await;
    assert_eq!(one.unread, 2);
    assert!(one.items[2].read && !one.items[0].read);
    let all = mark_read(&state, vec![]).await;
    assert_eq!(all.unread, 0);
    assert!(all.items.iter().all(|x| x.read));
    assert_eq!(inbox_of(&state, PRIYA).await.unread, 0, "kept read");
}

async fn desktop_test(state: &Arc<AppState>, who: &str) -> Value {
    let (s, v) = read(
        dash::notify_test(
            State(state.clone()),
            Extension(claims(who, "member", Some("priya-raman"))),
            Json(runner_api::notify::TestRequest {
                channel: runner_api::notify::Channel::Desktop,
            }),
        )
        .await,
    )
    .await;
    assert_eq!(s, StatusCode::OK, "{v}");
    v
}

async fn test_status(state: &Arc<AppState>, id: &str) -> Value {
    let (s, v) = read(
        dash::notify_test_status(
            State(state.clone()),
            Extension(claims(PRIYA, "member", Some("priya-raman"))),
            Path(id.to_string()),
        )
        .await,
    )
    .await;
    assert_eq!(s, StatusCode::OK, "{v}");
    v
}

async fn desktop_health_row(state: &Arc<AppState>) -> Value {
    let (_, h) = read(
        dash::notify_health(
            State(state.clone()),
            Extension(claims(PRIYA, "member", Some("priya-raman"))),
        )
        .await,
    )
    .await;
    h["channels"]
        .as_array()
        .unwrap()
        .iter()
        .find(|c| c["channel"] == "desktop")
        .unwrap()
        .clone()
}

/// "Send a test" on a Mac running CoderHelm 0.1.1, whose notifications go
/// through osascript (shown as Script Editor, or dropped when Script
/// Editor isn't allowed): the row never claims a confirmed delivery, and
/// says to update. With nobody's machine connected, nothing is "sent".
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_test_on_an_old_mac_runner_says_it_is_unconfirmed_and_to_update() {
    let (_f, state) = setup().await;

    // Sam has no machine: never "sent".
    let v = desktop_test(&state, SAM).await;
    assert_eq!(v["sent"], false, "{v}");
    assert!(
        v["line"]
            .as_str()
            .unwrap()
            .starts_with("No machine connected"),
        "{v}"
    );

    let (token, _, _) = enrol(&state, "Priya's MacBook").await;
    let v = desktop_test(&state, PRIYA).await;
    assert_eq!(v["sent"], true, "{v}");
    let id = v["id"].as_str().unwrap().to_string();
    assert!(id.starts_with("test:"), "{v}");
    let st = test_status(&state, &id).await;
    assert_eq!(st["done"], false, "{st}");
    assert_eq!(st["machines"][0]["state"], "waiting", "{st}");

    // CoderHelm 0.1.1: it takes the test, shows it through osascript and
    // acknowledges without naming a tool (its poll says osascript).
    let old = |acks: Vec<NoticeAck>| {
        let mut req = beat();
        req.runner_version = "0.1.1".into();
        req.wait_secs = 0;
        req.acks = acks;
        req.desktop = Some(DesktopHealth {
            ok: true,
            tool: "osascript".into(),
            clickable: false,
            ..Default::default()
        });
        req
    };
    let (s, v) = poll(&state, &token, old(vec![])).await;
    assert_eq!(s, StatusCode::OK, "{v}");
    let got: Vec<Notice> = serde_json::from_value(v["notices"].clone()).unwrap();
    assert_eq!(got.len(), 1);
    assert_eq!(got[0].id, id);
    assert_eq!(
        test_status(&state, &id).await["machines"][0]["state"],
        "taken"
    );
    let (s, _) = poll(
        &state,
        &token,
        old(vec![NoticeAck {
            id: id.clone(),
            shown: true,
            reason: String::new(),
            via: String::new(),
        }]),
    )
    .await;
    assert_eq!(s, StatusCode::OK);
    let st = test_status(&state, &id).await;
    assert_eq!(st["done"], true, "{st}");
    assert_eq!(st["machines"][0]["state"], "handed", "{st}");
    assert_eq!(st["machines"][0]["via"], "osascript", "{st}");
    let line = st["machines"][0]["line"].as_str().unwrap();
    assert!(
        line.starts_with("Runner is out of date (0.1.1): run coderhelm update on Priya's MacBook"),
        "{line}"
    );
    let row = desktop_health_row(&state).await;
    assert_eq!(row["state"], "delivered", "{row}");
    assert_eq!(row["last_ok_confirmed"], false, "{row}");
    assert_eq!(row["last_ok_via"], "osascript", "{row}");
    assert!(
        row["fix"].as_str().unwrap().contains("coderhelm update"),
        "{row}"
    );

    // Not Priya's test, or no test at all: nothing to read.
    let (s, _) = read(
        dash::notify_test_status(
            State(state.clone()),
            Extension(claims(PRIYA, "member", Some("priya-raman"))),
            Path("SHOP-412".to_string()),
        )
        .await,
    )
    .await;
    assert_eq!(s, StatusCode::NOT_FOUND);
}

/// Every machine of Priya's says notifications are off for CoderHelm: the
/// question before a start can't be asked there, so it waits to be emailed
/// like any other question. Progress is never emailed. One machine that can
/// show them is enough for the desktop again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn with_notifications_off_on_every_machine_a_start_that_waits_is_emailed_later() {
    let (f, state) = setup().await;
    let state = with_mail(state);
    let ask_first = runner_api::machines::PersonSettings {
        on: true,
        ask_before_start: true,
        ..Default::default()
    };
    super::tables(&state)
        .save_settings(TEAM, PRIYA, &ask_first, 1)
        .await
        .unwrap();
    // Any hour: quiet hours would hold the moments for later.
    let mut quiet_off = choices(&state).await;
    quiet_off.quiet.on = false;
    save(&state, &quiet_off).await;
    let (token, _, _) = enrol(&state, "Priya's MacBook").await;
    let off = |mut req: runner_api::poll::PollRequest| {
        req.wait_secs = 0;
        req.desktop = Some(DesktopHealth {
            ok: false,
            reason: "Notifications are off for CoderHelm".into(),
            tool: "helper".into(),
            clickable: true,
            ..Default::default()
        });
        req
    };
    // A heartbeat first, so the server knows what this machine can show.
    let (s, v) = poll(&state, &token, off(beat())).await;
    assert_eq!(s, StatusCode::OK, "{v}");

    // A round waits for her yes, and the machine can't ask: an email, once
    // it waited, however often the machine polls.
    seed_run(&f, &state, "RUN9", "SHOP-412").await;
    let (s, v) = poll(&state, &token, off(beat())).await;
    assert_eq!(s, StatusCode::OK, "{v}");
    assert_eq!(v["offers"][0]["approved"], false, "{v}");
    assert!(f.store.emails().is_empty(), "nothing at once");
    for _ in 0..2 {
        half_an_hour_later(&state, PRIYA).await;
        poll(&state, &token, off(beat())).await;
    }
    let emails = f.store.emails();
    assert_eq!(emails.len(), 1, "the start's question: {emails:?}");
    assert_eq!(
        emails[0]["Content"]["Simple"]["Subject"]["Data"],
        "SHOP-412 needs your approval"
    );

    // A pull request is no email, and no notice where none can show.
    let told = tell(&state, Moment::PrReady, "finished", "RUN8", 1).await;
    assert!(told.inbox && !told.email && !told.desktop, "{told:?}");
    let (_, v) = poll(&state, &token, off(beat())).await;
    assert!(v["notices"].as_array().is_none_or(|n| n.is_empty()), "{v}");

    // A second machine that can show them: the desktop again.
    let mut other = Machine::new(&state, "Priya's Linux box").await;
    other.poll(&state, 1).await;
    let told = tell(&state, Moment::PrReady, "finished", "RUN7", 1).await;
    assert!(told.desktop && !told.email, "{told:?}");
    assert_eq!(f.store.emails().len(), 1);
}

async fn open_settings(state: &Arc<AppState>, device_id: &str) -> Value {
    let (s, v) = read(
        dash::notify_open_settings(
            State(state.clone()),
            Extension(claims(PRIYA, "member", Some("priya-raman"))),
            Json(runner_api::notify::OpenSettingsRequest {
                device_id: device_id.into(),
            }),
        )
        .await,
    )
    .await;
    assert_eq!(s, StatusCode::OK, "{v}");
    v
}

/// A Mac whose heartbeat says macOS keeps CoderHelm's notifications off:
/// the Desktop app row says "Off in macOS" with the Mac's name, "Send a
/// test" says so instead of sending into nothing, and "Open settings on my
/// Mac" reaches only that Mac, which opens System Settings and says so.
/// Once its heartbeat says allowed, the row clears and the test goes. A
/// runner too old to open settings is told to update, never sent it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn off_in_macos_says_so_and_open_settings_reaches_only_that_mac() {
    let (_f, state) = setup().await;
    let (mac, _, mac_id) = enrol(&state, "Priya's MacBook").await;
    let (mini, _, mini_id) = enrol(&state, "Priya's Mac mini").await;
    let beat_with = |permission: &str, can: bool, acks: Vec<NoticeAck>| {
        let mut req = beat();
        req.runner_version = "0.1.5".into();
        req.wait_secs = 0;
        req.acks = acks;
        req.can = if can {
            vec![runner_api::notify::CAN_OPEN_NOTIFY_SETTINGS.to_string()]
        } else {
            vec![]
        };
        let off = permission == runner_api::notify::PERMISSION_DENIED;
        req.desktop = Some(DesktopHealth {
            ok: !off,
            reason: if off {
                "Notifications are off for CoderHelm on this Mac: open System Settings > Notifications > CoderHelm and turn on Allow notifications.".into()
            } else {
                String::new()
            },
            tool: "helper".into(),
            clickable: true,
            permission: permission.into(),
        });
        req
    };
    // The MacBook: off in macOS. The mini: an older runner, its
    // permission not known.
    let (s, v) = poll(&state, &mac, beat_with("denied", true, vec![])).await;
    assert_eq!(s, StatusCode::OK, "{v}");
    let (s, _) = poll(&state, &mini, beat_with("", false, vec![])).await;
    assert_eq!(s, StatusCode::OK);

    let row = desktop_health_row(&state).await;
    let off = row["off_in_macos"]
        .as_array()
        .expect("off_in_macos")
        .clone();
    assert_eq!(off.len(), 1, "{row}");
    assert_eq!(off[0]["name"], "Priya's MacBook");
    assert_eq!(off[0]["device_id"], mac_id.as_str());
    assert_eq!(off[0]["permission"], "denied");
    assert_eq!(off[0]["can_open"], true);
    assert_eq!(off[0]["online"], true);

    // The mini still shows them (as far as anyone knows): the test goes.
    let v = desktop_test(&state, PRIYA).await;
    assert_eq!(v["sent"], true, "{v}");

    // Open settings: only the MacBook gets it.
    let v = open_settings(&state, "").await;
    assert_eq!(v["sent"], true, "{v}");
    let id = v["id"].as_str().unwrap().to_string();
    assert!(id.starts_with("settings:"), "{v}");
    assert!(
        v["line"]
            .as_str()
            .unwrap()
            .starts_with("Opening System Settings on Priya's MacBook"),
        "{v}"
    );
    let (_, v) = poll(&state, &mini, beat_with("", false, vec![])).await;
    let got: Vec<Notice> = serde_json::from_value(v["notices"].clone()).unwrap();
    assert!(
        got.iter()
            .all(|n| n.kind != runner_api::notify::OPEN_SETTINGS_KIND),
        "{got:?}"
    );
    let (_, v) = poll(&state, &mac, beat_with("denied", true, vec![])).await;
    let got: Vec<Notice> = serde_json::from_value(v["notices"].clone()).unwrap();
    let settings: Vec<&Notice> = got
        .iter()
        .filter(|n| n.kind == runner_api::notify::OPEN_SETTINGS_KIND)
        .collect();
    assert_eq!(settings.len(), 1, "{got:?}");
    assert_eq!(settings[0].id, id);
    let st = test_status(&state, &id).await;
    assert_eq!(st["machines"].as_array().unwrap().len(), 1, "{st}");
    assert_eq!(st["machines"][0]["state"], "taken", "{st}");
    let (s, _) = poll(
        &state,
        &mac,
        beat_with(
            "denied",
            true,
            vec![NoticeAck {
                id: id.clone(),
                shown: true,
                reason: String::new(),
                via: runner_api::notify::VIA_SETTINGS.into(),
            }],
        ),
    )
    .await;
    assert_eq!(s, StatusCode::OK);
    let st = test_status(&state, &id).await;
    assert_eq!(st["done"], true, "{st}");
    assert_eq!(st["machines"][0]["state"], "delivered", "{st}");
    // Opening settings is no notification: the row still says what macOS
    // does, not "delivered".
    let row = desktop_health_row(&state).await;
    assert_eq!(row["off_in_macos"][0]["name"], "Priya's MacBook", "{row}");

    // The person switched it on: the next heartbeat clears the row.
    let (s, _) = poll(&state, &mac, beat_with("allowed", true, vec![])).await;
    assert_eq!(s, StatusCode::OK);
    let row = desktop_health_row(&state).await;
    assert!(row.get("off_in_macos").is_none(), "{row}");

    // The mini's runner can't open settings: told to update, never sent.
    let v = open_settings(&state, &mini_id).await;
    assert_eq!(v["sent"], false, "{v}");
    assert!(
        v["line"]
            .as_str()
            .unwrap()
            .contains("run coderhelm update there"),
        "{v}"
    );
}

/// Every Mac off in macOS: "Send a test" says so and sends nothing, so the
/// page never sits on "Sending..." for a notification macOS won't show.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_test_to_macs_that_are_all_off_in_macos_is_not_sent() {
    let (_f, state) = setup().await;
    let (mac, _, _) = enrol(&state, "Priya's MacBook").await;
    let mut req = beat();
    req.wait_secs = 0;
    req.desktop = Some(DesktopHealth {
        ok: true,
        tool: "helper".into(),
        clickable: true,
        permission: runner_api::notify::PERMISSION_NOT_ASKED.into(),
        ..Default::default()
    });
    let (s, _) = poll(&state, &mac, req).await;
    assert_eq!(s, StatusCode::OK);
    let v = desktop_test(&state, PRIYA).await;
    assert_eq!(v["sent"], false, "{v}");
    assert_eq!(
        v["line"],
        common::local_runs::send::off_line("Priya's MacBook").as_str(),
        "{v}"
    );
}
