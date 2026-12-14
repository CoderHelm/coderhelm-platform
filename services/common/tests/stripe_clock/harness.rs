//! The clock suite's harness (spec 23.6): Stripe test clocks on the CI-only
//! Stripe test account, events forwarded by `stripe listen` to a small
//! local listener that runs the real webhook intake, and the real worker
//! half (`events::handle`, the reconciler, the outbox, the sweep) over an
//! in-memory billing table. Emails are captured by a recording effects sink;
//! enforcement is read with `entitlements_with` on the same table.
//!
//! Environment (set by `.github/workflows/billing-stripe.yml`):
//!
//! * `STRIPE_TEST_SECRET_KEY`: the CI account's test key. Absent: every
//!   scenario prints that it was skipped and passes. A live key is refused
//!   before any call.
//! * `STRIPE_FORWARD_SECRET`: the signing secret `stripe listen` signs with.
//! * `BILLING_WEBHOOK_PORT`: the local port `stripe listen` forwards to.
//!
//! The Prices are found by lookup key (`team_month` and the rest), created
//! once on the CI account by `scripts/billing_stripe_setup.py`.
//!
//! Scenarios run one at a time (`stripe listen` forwards every event of the
//! account; the listener hands each to the scenario running now, and events
//! of an earlier scenario's customers are answered as unknown).

#![allow(dead_code)]

use std::collections::HashMap;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

use chrono::{DateTime, TimeZone, Utc};
use serde_json::{json, Value};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

use common::billing::config;
use common::billing::derive::PriceIds;
use common::billing::effects::Recording;
use common::billing::entitlements::{entitlements_with, Sources};
use common::billing::events;
use common::billing::reconcile::{Clock, Reason, Reconciler};
use common::billing::routes;
use common::billing::store::{self, Memory, Table};
use common::billing::stripe::{Client, Http, Method, Params, Request, SecretKey};
use common::billing::types::{FLAGS_PK, FLAGS_SK};
use common::billing::usage::MemoryUsage;
use common::billing::webhook::{BillingEventMessage, EventQueue, Intake};
use common::billing::{BillingFlags, BillingRow, Entitlements, State};

/// How long the events of one step may keep arriving.
const QUIET: Duration = Duration::from_secs(10);
const SETTLE_MAX: Duration = Duration::from_secs(240);
const CLOCK_READY_MAX: Duration = Duration::from_secs(300);

/// The CI account, when its key is set.
pub struct Ci {
    key: SecretKey,
    forward_secret: String,
    pub prices: PriceIds,
}

impl Ci {
    pub fn stripe(&self) -> Client {
        Client::new(
            Arc::new(Http::new(reqwest::Client::new())),
            self.key.clone(),
        )
    }
}

fn env(name: &str) -> Option<String> {
    std::env::var(name).ok().filter(|v| !v.trim().is_empty())
}

/// The CI account, or `None` (the scenario is skipped) when no key is set.
pub async fn ci() -> Option<Arc<Ci>> {
    let raw = env("STRIPE_TEST_SECRET_KEY")?;
    let key = SecretKey::new(raw.trim());
    // Never a live key, whatever the job was given.
    assert_eq!(
        key.mode(),
        Some(common::billing::types::StripeMode::Test),
        "STRIPE_TEST_SECRET_KEY is not a test key; refused before any call"
    );
    let forward_secret = env("STRIPE_FORWARD_SECRET")
        .expect("STRIPE_FORWARD_SECRET: the signing secret of `stripe listen`");
    let port: u16 = env("BILLING_WEBHOOK_PORT")
        .and_then(|p| p.parse().ok())
        .expect("BILLING_WEBHOOK_PORT: where `stripe listen` forwards");
    let mut ci = Ci {
        key,
        forward_secret,
        prices: PriceIds {
            team_month: String::new(),
            team_year: String::new(),
            relay_month: String::new(),
            relay_year: String::new(),
        },
    };
    ci.prices = prices(&ci.stripe()).await;
    let ci = Arc::new(ci);
    listener(port, ci.clone());
    Some(ci)
}

/// Skips the calling test when the CI key isn't there.
macro_rules! ci_or_skip {
    () => {
        match harness::ci().await {
            Some(ci) => ci,
            None => {
                eprintln!(
                    "skipped: STRIPE_TEST_SECRET_KEY is not set (the CI Stripe test account)"
                );
                return;
            }
        }
    };
}

async fn raw(stripe: &Client, method: Method, path: &str, params: Params) -> Value {
    let idempotency_key = (method == Method::Post).then(|| format!("ci:{}", ulid::Ulid::new()));
    stripe
        .call(Request {
            method,
            path: path.into(),
            params,
            idempotency_key,
        })
        .await
        .unwrap_or_else(|e| panic!("{path}: {e}"))
}

async fn prices(stripe: &Client) -> PriceIds {
    let mut p = Params::new();
    for k in ["team_month", "team_year", "relay_month", "relay_year"] {
        p = p.add("lookup_keys[]", k);
    }
    let list = raw(stripe, Method::Get, "/v1/prices", p.add("limit", "10")).await;
    let mut by_key: HashMap<String, String> = HashMap::new();
    for price in list["data"].as_array().cloned().unwrap_or_default() {
        if let (Some(k), Some(id)) = (price["lookup_key"].as_str(), price["id"].as_str()) {
            by_key.insert(k.into(), id.into());
        }
    }
    let get = |k: &str| {
        by_key.get(k).cloned().unwrap_or_else(|| {
            panic!("the CI account has no {k} price: run scripts/billing_stripe_setup.py once")
        })
    };
    PriceIds {
        team_month: get("team_month"),
        team_year: get("team_year"),
        relay_month: get("relay_month"),
        relay_year: get("relay_year"),
    }
}

// ── The queue and the clock of one scenario ─────────────────────────────────

/// The worker queue of one scenario.
#[derive(Default)]
pub struct TeamQueue(Mutex<Vec<BillingEventMessage>>);

impl TeamQueue {
    fn take(&self) -> Vec<BillingEventMessage> {
        std::mem::take(&mut *self.0.lock().unwrap_or_else(|e| e.into_inner()))
    }
    fn push(&self, m: BillingEventMessage) {
        self.0.lock().unwrap_or_else(|e| e.into_inner()).push(m);
    }
}

#[async_trait::async_trait]
impl EventQueue for TeamQueue {
    async fn enqueue(&self, msg: &BillingEventMessage) -> Result<(), String> {
        self.push(msg.clone());
        Ok(())
    }
}

/// The scenario's time: the test clock's frozen time.
pub struct ClockNow(Mutex<DateTime<Utc>>);

impl ClockNow {
    fn set(&self, t: DateTime<Utc>) {
        *self.0.lock().unwrap_or_else(|e| e.into_inner()) = t;
    }
}

impl Clock for ClockNow {
    fn now(&self) -> DateTime<Utc> {
        *self.0.lock().unwrap_or_else(|e| e.into_inner())
    }
}

/// What the listener hands deliveries to: the scenario running now.
struct Target {
    table: Arc<Memory>,
    queue: Arc<TeamQueue>,
    effects: Arc<Recording>,
}

fn target() -> &'static Mutex<Option<Target>> {
    static T: OnceLock<Mutex<Option<Target>>> = OnceLock::new();
    T.get_or_init(|| Mutex::new(None))
}

/// One scenario at a time, whichever test thread runs it.
pub fn serial() -> &'static tokio::sync::Mutex<()> {
    static S: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());
    &S
}

// ── The local webhook listener ──────────────────────────────────────────────

/// Starts the listener once, on its own thread and runtime (each test has
/// its own runtime, which ends with the test).
fn listener(port: u16, ci: Arc<Ci>) {
    static STARTED: OnceLock<()> = OnceLock::new();
    STARTED.get_or_init(|| {
        let (ready_tx, ready_rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("listener runtime");
            rt.block_on(async move {
                let l = tokio::net::TcpListener::bind(("127.0.0.1", port))
                    .await
                    .expect("bind the webhook port");
                let _ = ready_tx.send(());
                loop {
                    let Ok((sock, _)) = l.accept().await else {
                        continue;
                    };
                    let ci = ci.clone();
                    tokio::spawn(async move {
                        let _ = serve(sock, &ci).await;
                    });
                }
            });
        });
        ready_rx
            .recv_timeout(Duration::from_secs(10))
            .expect("the webhook listener started");
    });
}

async fn serve(mut sock: tokio::net::TcpStream, ci: &Ci) -> std::io::Result<()> {
    let mut buf = Vec::new();
    let mut chunk = [0u8; 8192];
    let head_end = loop {
        let n = sock.read(&mut chunk).await?;
        if n == 0 {
            return Ok(());
        }
        buf.extend_from_slice(&chunk[..n]);
        if let Some(i) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
            break i + 4;
        }
        if buf.len() > 64 * 1024 {
            return Ok(());
        }
    };
    let head = String::from_utf8_lossy(&buf[..head_end]).to_string();
    let header = |name: &str| {
        head.lines().find_map(|l| {
            let (k, v) = l.split_once(':')?;
            k.trim()
                .eq_ignore_ascii_case(name)
                .then(|| v.trim().to_string())
        })
    };
    let len: usize = header("content-length")
        .and_then(|v| v.parse().ok())
        .unwrap_or(0);
    while buf.len() < head_end + len {
        let n = sock.read(&mut chunk).await?;
        if n == 0 {
            break;
        }
        buf.extend_from_slice(&chunk[..n]);
    }
    let body = &buf[head_end..(head_end + len).min(buf.len())];
    let signature = header("stripe-signature");
    let parts = {
        let g = target().lock().unwrap_or_else(|e| e.into_inner());
        g.as_ref()
            .map(|t| (t.table.clone(), t.queue.clone(), t.effects.clone()))
    };
    let status = match parts {
        None => 200,
        Some((table, queue, effects)) => {
            let intake = Intake {
                table,
                stripe: ci.stripe(),
                secrets: vec![ci.forward_secret.clone()],
                mode: common::billing::types::StripeMode::Test,
                queue,
                effects,
            };
            intake
                .handle(signature.as_deref(), body, Utc::now())
                .await
                .status
        }
    };
    let reply = format!("HTTP/1.1 {status} OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n");
    sock.write_all(reply.as_bytes()).await?;
    sock.shutdown().await
}

// ── Test cards (Stripe's test PaymentMethods) ───────────────────────────────

#[derive(Debug, Clone, Copy)]
pub enum Card {
    /// 4242: always succeeds.
    Visa,
    /// 0341: attaches, every charge declines.
    ChargeFails,
    /// 0259: the charge succeeds, then a dispute opens.
    Disputed,
    /// 3184: authentication on every payment.
    ThreeDsAlways,
}

impl Card {
    fn token(self) -> &'static str {
        match self {
            Card::Visa => "pm_card_visa",
            Card::ChargeFails => "pm_card_chargeCustomerFail",
            Card::Disputed => "pm_card_createDispute",
            Card::ThreeDsAlways => "pm_card_authenticationRequired",
        }
    }
}

// ── One scenario ────────────────────────────────────────────────────────────

pub struct Scenario {
    pub ci: Arc<Ci>,
    pub team: String,
    pub clock_id: String,
    pub now: Arc<ClockNow>,
    pub table: Arc<Memory>,
    pub effects: Arc<Recording>,
    pub usage: Arc<MemoryUsage>,
    queue: Arc<TeamQueue>,
    _turn: tokio::sync::MutexGuard<'static, ()>,
}

impl Scenario {
    /// A test clock frozen at `start`, a Free team with enforcement on (in
    /// this in-memory table only), and the listener pointed at it.
    pub async fn start(ci: Arc<Ci>, name: &str, start: DateTime<Utc>) -> Scenario {
        let turn = serial().lock().await;
        let stripe = ci.stripe();
        let clock = raw(
            &stripe,
            Method::Post,
            "/v1/test_helpers/test_clocks",
            Params::new()
                .add("frozen_time", start.timestamp().to_string())
                .add("name", format!("coderhelm-ci {name}")),
        )
        .await;
        let clock_id = clock["id"].as_str().expect("a clock id").to_string();
        let team = format!("TEAM#ci-{}", ulid::Ulid::new().to_string().to_lowercase());
        let table = Arc::new(Memory::new());
        let flags = BillingFlags {
            enforced: true,
            allow_test_clock: true,
            ..BillingFlags::default()
        };
        let mut item = serde_json::to_value(&flags)
            .expect("flags")
            .as_object()
            .cloned()
            .expect("an object");
        item.insert("pk".into(), json!(FLAGS_PK));
        item.insert("sk".into(), json!(FLAGS_SK));
        table
            .put(item, store::Cond::Any)
            .await
            .expect("flags written");
        let effects = Arc::new(Recording::new());
        let queue = Arc::new(TeamQueue::default());
        *target().lock().unwrap_or_else(|e| e.into_inner()) = Some(Target {
            table: table.clone(),
            queue: queue.clone(),
            effects: effects.clone(),
        });
        Scenario {
            ci,
            team,
            clock_id,
            now: Arc::new(ClockNow(Mutex::new(start))),
            table,
            effects,
            usage: Arc::new(MemoryUsage::default()),
            queue,
            _turn: turn,
        }
    }

    pub fn reconciler(&self) -> Reconciler {
        Reconciler {
            table: self.table.clone(),
            stripe: self.ci.stripe(),
            prices: self.ci.prices.clone(),
            effects: self.effects.clone(),
            clock: self.now.clone(),
        }
    }

    pub async fn flags(&self) -> BillingFlags {
        store::get_flags(self.table.as_ref()).await.expect("flags")
    }

    /// The customer on this scenario's clock, the way the routes create
    /// one: the clock comes from the `X-CoderHelm-Test-Clock` header through
    /// `config::test_clock`, honoured only in test mode with the flag on.
    pub async fn customer(&self, card: Card) -> String {
        let clock = config::test_clock(
            Some(&self.clock_id),
            common::billing::types::StripeMode::Test,
            &self.flags().await,
        );
        assert_eq!(
            clock.as_deref(),
            Some(self.clock_id.as_str()),
            "the hook refused the clock"
        );
        let params = config::with_test_clock(
            Params::new()
                .add("name", "Acme CI")
                .add("email", "billing@example.com")
                .add("metadata[team_id]", self.team.clone()),
            clock.as_deref(),
        );
        let stripe = self.ci.stripe();
        let c = raw(&stripe, Method::Post, "/v1/customers", params).await;
        let customer = c["id"].as_str().expect("a customer id").to_string();
        // The row and its customer index, written before anything can send
        // an event about the customer (as the routes do).
        let mut row = BillingRow::free(&self.team);
        row.stripe_customer_id = Some(customer.clone());
        row.stripe_mode = Some(common::billing::types::StripeMode::Test);
        row.billing_email = Some("billing@example.com".into());
        row.version = 1;
        store::put_row(self.table.as_ref(), &row, 0)
            .await
            .expect("row written");
        self.set_card(&customer, card).await;
        customer
    }

    /// Attaches a test card and makes it the customer's default.
    pub async fn set_card(&self, customer: &str, card: Card) -> String {
        let stripe = self.ci.stripe();
        let pm = raw(
            &stripe,
            Method::Post,
            &format!("/v1/payment_methods/{}/attach", card.token()),
            Params::new().add("customer", customer),
        )
        .await;
        let pm = pm["id"].as_str().expect("a payment method id").to_string();
        raw(
            &stripe,
            Method::Post,
            &format!("/v1/customers/{customer}"),
            Params::new().add("invoice_settings[default_payment_method]", pm.clone()),
        )
        .await;
        pm
    }

    /// Harness only (the scenarios subscribe through the routes): a Team
    /// subscription created on Stripe directly, then reconciled as the
    /// subscribe route would.
    pub async fn subscribe_direct(&self, customer: &str, yearly: bool) -> String {
        let price = if yearly {
            &self.ci.prices.team_year
        } else {
            &self.ci.prices.team_month
        };
        let stripe = self.ci.stripe();
        let s = raw(
            &stripe,
            Method::Post,
            "/v1/subscriptions",
            Params::new()
                .add("customer", customer)
                .add("items[0][price]", price.clone())
                .add("metadata[team_id]", self.team.clone())
                .add("payment_behavior", "error_if_incomplete"),
        )
        .await;
        let id = s["id"].as_str().expect("a subscription id").to_string();
        self.reconciler()
            .reconcile_and_drain(&self.team, &Reason::new("api:ci_subscribe"))
            .await
            .expect("reconciled after subscribing");
        self.settle().await;
        id
    }

    /// Advances the clock to `to`, waits until it is ready, then lets the
    /// forwarded events reconcile.
    pub async fn advance_to(&self, to: DateTime<Utc>) {
        let stripe = self.ci.stripe();
        raw(
            &stripe,
            Method::Post,
            &format!("/v1/test_helpers/test_clocks/{}/advance", self.clock_id),
            Params::new().add("frozen_time", to.timestamp().to_string()),
        )
        .await;
        let began = Instant::now();
        loop {
            let c = raw(
                &stripe,
                Method::Get,
                &format!("/v1/test_helpers/test_clocks/{}", self.clock_id),
                Params::new(),
            )
            .await;
            match c["status"].as_str() {
                Some("ready") => break,
                Some("internal_failure") => panic!("the test clock failed to advance"),
                _ => {}
            }
            assert!(
                began.elapsed() < CLOCK_READY_MAX,
                "the test clock was not ready in time"
            );
            tokio::time::sleep(Duration::from_secs(2)).await;
        }
        self.now.set(to);
        self.settle().await;
    }

    pub async fn advance_days(&self, days: i64) {
        let to = self.now.now() + chrono::Duration::days(days);
        self.advance_to(to).await;
    }

    /// Runs the worker over every event forwarded so far, until none has
    /// come for a while. A failed event is retried, as SQS would.
    pub async fn settle(&self) {
        let rec = self.reconciler();
        let began = Instant::now();
        let mut last = Instant::now();
        let mut tries: HashMap<String, u32> = HashMap::new();
        while last.elapsed() < QUIET && began.elapsed() < SETTLE_MAX {
            let msgs = self.queue.take();
            if msgs.is_empty() {
                tokio::time::sleep(Duration::from_millis(500)).await;
                continue;
            }
            last = Instant::now();
            for m in msgs {
                if events::handle(&rec, &m).await.is_err() {
                    let n = tries.entry(m.event_id.clone()).or_default();
                    *n += 1;
                    assert!(*n < 5, "an event kept failing: {}", m.event_type);
                    self.queue.push(m);
                }
            }
        }
    }

    /// The daily sweep at the clock's time.
    pub async fn sweep(&self) {
        let rec = self.reconciler();
        common::billing::sweep::run(&rec).await;
        // The relay's part, as the worker's sweep runs it after the teams.
        common::billing::relay::sweep(rec.table.as_ref(), rec.effects.as_ref(), rec.clock.now())
            .await;
        self.settle().await;
    }

    /// The total of the customer's newest invoice, in cents.
    pub async fn latest_invoice_total(&self, customer: &str) -> i64 {
        let list = raw(
            &self.ci.stripe(),
            Method::Get,
            "/v1/invoices",
            Params::new().add("customer", customer).add("limit", "1"),
        )
        .await;
        list["data"][0]["total"].as_i64().expect("an invoice total")
    }

    pub async fn row(&self) -> BillingRow {
        store::get_row(self.table.as_ref(), &self.team)
            .await
            .expect("row read")
            .expect("the team has a row")
    }

    pub async fn state(&self) -> State {
        self.row().await.state
    }

    /// Templates sent to this team, in order.
    pub fn sent(&self) -> Vec<String> {
        self.effects
            .calls()
            .into_iter()
            .filter_map(|c| {
                let rest = c.strip_prefix("send:")?;
                let mut parts = rest.split('|');
                let template = parts.next()?.to_string();
                (parts.next()? == self.team).then_some(template)
            })
            .collect()
    }

    pub fn sent_count(&self, template: &str) -> usize {
        self.sent().iter().filter(|t| *t == template).count()
    }

    pub fn calls(&self) -> Vec<String> {
        self.effects.calls()
    }

    /// What the gate says now, at the clock's time.
    pub async fn entitlements(&self) -> Entitlements {
        entitlements_with(
            &Sources {
                table: self.table.as_ref(),
                usage: self.usage.as_ref(),
                self_hosted: false,
            },
            &self.team,
            self.now.now(),
        )
        .await
    }

    /// Deletes the clock (and with it the customer and subscriptions).
    pub async fn finish(self) {
        *target().lock().unwrap_or_else(|e| e.into_inner()) = None;
        let stripe = self.ci.stripe();
        raw(
            &stripe,
            Method::Delete,
            &format!("/v1/test_helpers/test_clocks/{}", self.clock_id),
            Params::new(),
        )
        .await;
    }
}

/// A fixed start for a scenario: the first of next month at 12:00 UTC, so
/// month arithmetic never meets a short month by accident.
pub fn first_of_next_month() -> DateTime<Utc> {
    use chrono::Datelike;
    let now = Utc::now();
    let (y, m) = if now.month() == 12 {
        (now.year() + 1, 1)
    } else {
        (now.year(), now.month() + 1)
    };
    Utc.with_ymd_and_hms(y, m, 1, 12, 0, 0)
        .single()
        .expect("a valid date")
}

/// The calls the scenarios make through the billing routes (task 1b). The
/// scenarios marked pending use these; until the routes are merged there is
/// nothing to call.
#[async_trait::async_trait]
pub trait Routes: Send + Sync {
    /// `POST /api/billing/subscribe` with `X-CoderHelm-Test-Clock`.
    async fn subscribe(&self, s: &Scenario, interval: &str, card: Card) -> Value;
    /// `POST /api/billing/card/default` (pays an open invoice at once, 12.3).
    async fn set_default_card(&self, s: &Scenario, card: Card) -> Value;
    /// `POST /api/billing/invoices/{id}/pay`.
    async fn pay_invoice(&self, s: &Scenario, invoice: &str) -> Value;
    /// `POST /api/billing/cancel`.
    async fn cancel(&self, s: &Scenario, keep_relay_installs: &[&str]) -> Value;
    /// `POST /api/billing/resume`.
    async fn resume(&self, s: &Scenario) -> Value;
    /// `POST /api/billing/interval/preview`.
    async fn interval_preview(&self, s: &Scenario, interval: &str) -> Value;
    /// `POST /api/billing/interval`.
    async fn change_interval(&self, s: &Scenario, interval: &str) -> Value;
    /// `POST /api/billing/restore/preview`.
    async fn restore_preview(&self, s: &Scenario) -> Value;
    /// `POST /api/relay/subscribe` (adds one relay install).
    async fn relay_add(&self, s: &Scenario, install: &str) -> Value;
    /// `DELETE /api/relay/installs/{install}`.
    async fn relay_remove(&self, s: &Scenario, install: &str) -> Value;
    /// The staff refund with cancel now (15.3).
    async fn staff_refund_cancel_now(&self, s: &Scenario, invoice: &str) -> Value;
    /// The staff "clear dispute block" (15.3).
    async fn staff_clear_dispute(&self, s: &Scenario) -> Value;
}

/// The billing routes (`common::billing::routes`, what the gateway's
/// handlers run), called as the team's owner on the scenario's table, clock
/// and CI account. Each call lets the events it caused settle.
pub fn routes() -> Arc<dyn Routes> {
    Arc::new(BillingRoutes)
}

struct BillingRoutes;

fn route_ctx(s: &Scenario) -> routes::ctx::Ctx {
    routes::ctx::Ctx {
        table: s.table.clone(),
        usage: s.usage.clone(),
        stripe: s.ci.stripe(),
        prices: s.ci.prices.clone(),
        publishable_key: String::new(),
        mode: common::billing::types::StripeMode::Test,
        effects: s.effects.clone(),
        clock: s.now.clone(),
        dir: Arc::new(routes::ctx::NoDirectory),
        relay: Arc::new(routes::ctx::StoredRelayKeep(s.table.clone())),
    }
}

fn owner(s: &Scenario) -> routes::ctx::Caller {
    routes::ctx::Caller {
        team: s.team.clone(),
        sub: "USER#ci-owner".into(),
        name: "Dana Lee".into(),
        email: "dana@example.com".into(),
        manages: true,
        read_only: false,
    }
}

fn key() -> String {
    ulid::Ulid::new().to_string()
}

fn interval(i: &str) -> common::billing::types::Interval {
    common::billing::types::Interval::from_stripe(i).expect("month or year")
}

fn answer(r: Result<routes::ctx::Reply, routes::error::ApiError>) -> Value {
    match r {
        Ok(reply) => reply.body,
        Err(e) => {
            let mut body = e.body();
            body["status"] = json!(e.status);
            body
        }
    }
}

fn value<T: serde::Serialize>(r: Result<T, routes::error::ApiError>) -> Value {
    answer(r.map(|v| routes::ctx::Reply {
        status: 200,
        body: serde_json::to_value(v).unwrap_or(Value::Null),
    }))
}

#[async_trait::async_trait]
impl Routes for BillingRoutes {
    async fn subscribe(&self, s: &Scenario, i: &str, card: Card) -> Value {
        let ctx = route_ctx(s);
        // The header the dashboard sends in the clock suite.
        let clock = ctx.test_clock(Some(&s.clock_id)).await;
        assert_eq!(
            clock.as_deref(),
            Some(s.clock_id.as_str()),
            "the clock hook refused"
        );
        let row = routes::team::ensure_customer(&ctx, &s.team, clock.as_deref())
            .await
            .expect("the customer");
        let customer = row.stripe_customer_id.expect("a customer id");
        let pm = s.set_card(&customer, card).await;
        let address = common::billing::types::Address {
            line1: Some("1 Main St".into()),
            line2: None,
            city: Some("Springfield".into()),
            state: Some("CA".into()),
            postal_code: Some("90001".into()),
            country: Some("US".into()),
        };
        let preview = routes::team::preview(
            &ctx,
            &owner(s),
            &common::billing::api::PreviewRequest {
                interval: interval(i),
                address: Some(address.clone()),
                tax_id: None,
            },
        )
        .await
        .expect("a preview");
        let req = common::billing::api::SubscribeRequest {
            interval: interval(i),
            expected_total: preview.today,
            billing_name: "Acme CI".into(),
            billing_email: "billing@example.com".into(),
            address,
            tax_id: None,
            payment_method: Some(pm),
        };
        let out =
            answer(routes::team::subscribe(&ctx, &owner(s), &key(), req, clock.as_deref()).await);
        s.settle().await;
        out
    }

    async fn set_default_card(&self, s: &Scenario, card: Card) -> Value {
        let ctx = route_ctx(s);
        let customer = s.row().await.stripe_customer_id.expect("a customer");
        let pm = s.set_card(&customer, card).await;
        let out = answer(routes::team::card_default(&ctx, &owner(s), &key(), &pm).await);
        s.settle().await;
        out
    }

    async fn pay_invoice(&self, s: &Scenario, invoice: &str) -> Value {
        let ctx = route_ctx(s);
        let out = answer(routes::team::pay_invoice(&ctx, &owner(s), &key(), invoice, None).await);
        s.settle().await;
        out
    }

    async fn cancel(&self, s: &Scenario, keep_relay_installs: &[&str]) -> Value {
        let ctx = route_ctx(s);
        let req = common::billing::api::CancelRequest {
            reason: Some("too_expensive".into()),
            keep_relay_installs: (!keep_relay_installs.is_empty())
                .then(|| keep_relay_installs.iter().map(|i| i.to_string()).collect()),
            ..Default::default()
        };
        let out = answer(routes::team::cancel(&ctx, &owner(s), &key(), &req).await);
        s.settle().await;
        out
    }

    async fn resume(&self, s: &Scenario) -> Value {
        let ctx = route_ctx(s);
        let out = answer(routes::team::resume(&ctx, &owner(s), &key()).await);
        s.settle().await;
        out
    }

    async fn interval_preview(&self, s: &Scenario, i: &str) -> Value {
        let ctx = route_ctx(s);
        value(routes::team::interval_preview(&ctx, &owner(s), interval(i)).await)
    }

    async fn change_interval(&self, s: &Scenario, i: &str) -> Value {
        let ctx = route_ctx(s);
        // The total the preview showed, as the dashboard sends it.
        let expected = routes::team::interval_preview(&ctx, &owner(s), interval(i))
            .await
            .ok()
            .map(|p| p.today);
        let out =
            answer(routes::team::interval(&ctx, &owner(s), &key(), interval(i), expected).await);
        s.settle().await;
        out
    }

    async fn restore_preview(&self, s: &Scenario) -> Value {
        let ctx = route_ctx(s);
        value(routes::team::restore_preview(&ctx, &owner(s)).await)
    }

    async fn relay_add(&self, s: &Scenario, install: &str) -> Value {
        let ctx = route_ctx(s);
        // The link page's part (the install linked to this team), then the
        // relay checkout with a saved card.
        let row = store::get_row(s.table.as_ref(), &s.team)
            .await
            .expect("row read");
        let included = row
            .as_ref()
            .is_some_and(|r| common::billing::relay::team_includes(r.state));
        common::billing::relay::link_to_team(
            s.table.as_ref(),
            s.effects.as_ref(),
            install,
            &s.team,
            "USER#ci-owner",
            included,
            ctx.now(),
        )
        .await
        .expect("linked");
        let clock = ctx.test_clock(Some(&s.clock_id)).await;
        let pm = if included {
            None
        } else {
            let row = routes::team::ensure_customer(&ctx, &s.team, clock.as_deref())
                .await
                .expect("the customer");
            let customer = row.stripe_customer_id.expect("a customer id");
            Some(s.set_card(&customer, Card::Visa).await)
        };
        let address = common::billing::types::Address {
            line1: Some("1 Main St".into()),
            line2: None,
            city: Some("Springfield".into()),
            state: Some("CA".into()),
            postal_code: Some("90001".into()),
            country: Some("US".into()),
        };
        // The total the relay checkout shows: the price before tax here
        // (no registration in CA on the CI account), prorated when an item
        // already exists, so the guard runs only on a first relay charge.
        let price = ctx
            .price(ctx.relay_price(common::billing::types::Interval::Month))
            .await
            .ok()
            .and_then(|p| p.unit_amount)
            .unwrap_or(0);
        let req = common::billing::api::RelaySubscribeRequest {
            install_id: install.into(),
            interval: common::billing::types::Interval::Month,
            expected_total: price,
            billing_name: "Acme CI".into(),
            billing_email: "billing@example.com".into(),
            address,
            tax_id: None,
        };
        let out = answer(
            routes::relay::subscribe(
                &ctx,
                &owner(s),
                &key(),
                &req,
                pm.as_deref(),
                clock.as_deref(),
            )
            .await,
        );
        s.settle().await;
        out
    }

    async fn relay_remove(&self, s: &Scenario, install: &str) -> Value {
        let ctx = route_ctx(s);
        let out = answer(routes::relay::remove(&ctx, &owner(s), &key(), install).await);
        s.settle().await;
        out
    }

    async fn staff_refund_cancel_now(&self, s: &Scenario, invoice: &str) -> Value {
        let ctx = route_ctx(s);
        let req = routes::staff::RefundStaffRequest {
            invoice_id: invoice.into(),
            amount: None,
            reason: Some("Asked within 14 days".into()),
            cancel_now: true,
        };
        let out = answer(
            routes::staff::staff_refund(&ctx, &s.team, "staff@example.com", &key(), &req).await,
        );
        s.settle().await;
        out
    }

    async fn staff_clear_dispute(&self, s: &Scenario) -> Value {
        let ctx = route_ctx(s);
        let req = routes::staff::NoteRequest {
            note: Some("Dispute won".into()),
        };
        let out = answer(
            routes::staff::staff_clear_dispute(&ctx, &s.team, "staff@example.com", &req).await,
        );
        s.settle().await;
        out
    }
}
