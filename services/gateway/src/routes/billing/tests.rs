//! Billing route tests (spec 23.3): every route for every kind of caller,
//! the headers every mutation needs, the lease, idempotency, Stripe being
//! down, internal and disputed teams, API keys and connected apps, and the
//! flows behind the routes against a small Stripe simulator (no network;
//! ids are `_TEST_` placeholders, people and teams invented).

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use axum::body::Body;
use axum::extract::{MatchedPath, Request};
use axum::http::StatusCode;
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};
use axum::routing::{delete, get, post, put};
use axum::Router;
use common::billing::effects::Recording;
use common::billing::reconcile::FixedClock;
use common::billing::store::{self, Memory, Table};
use common::billing::stripe::{
    test_key, Client, Fake, Method as SMethod, Request as SRequest, Response as SResponse,
    SecretKey, Sleep, Transport,
};
use common::billing::types::{BillingRow, Interval, State as BState, StripeMode};
use common::billing::usage::MemoryUsage;
use serde_json::{json, Value};
use tower::ServiceExt;

use super::ctx::{Ctx, Directory, Member, StoredRelayKeep, TEST_CTX};
use crate::models::Claims;
use crate::permissions::{self, Access, Holder, BILLING_MANAGE};

const TEAM: &str = "TEAM#acme";
const OTHER: &str = "TEAM#globex";
const NOW: &str = "2026-12-12T15:00:00Z";

/// One call the simulator saw: method, path, form params.
type Call = (SMethod, String, Vec<(String, String)>);

// ── A small Stripe ──────────────────────────────────────────────────────────

/// Answers the calls the routes make the way Stripe does, keeping objects
/// in the 1a `Fake` (which answers reads). New York addresses pay 8.875%
/// tax; a tax id whose value contains `PENDING` stays pending.
struct Sim {
    fake: Arc<Fake>,
    table: Arc<Memory>,
    n: AtomicU64,
    by_key: Mutex<BTreeMap<String, Value>>,
    calls: Mutex<Vec<Call>>,
    /// Checks made when the customer and the subscription were created.
    row_before_customer: Mutex<Option<bool>>,
    index_before_subscription: Mutex<Option<bool>>,
    /// The next `/pay` answers this error.
    pay_error: Mutex<Option<Value>>,
    /// Every call answers 500 (Stripe down).
    down: std::sync::atomic::AtomicBool,
    /// `(method, path, n)`: the next `n` such calls answer 500.
    fail: Mutex<Vec<(SMethod, String, usize)>>,
    /// Each call's path and idempotency key.
    keys: Mutex<Vec<(String, Option<String>)>>,
}

fn param(req: &SRequest, k: &str) -> Option<String> {
    req.params
        .0
        .iter()
        .find(|(a, _)| a == k)
        .map(|(_, v)| v.clone())
}

fn obj(v: Value) -> Result<SResponse, String> {
    Ok(SResponse {
        status: 200,
        body: v,
        should_retry: None,
    })
}

fn stripe_error(status: u16, code: &str, decline: Option<&str>) -> Value {
    json!({"status": status, "error": {"type": "card_error", "code": code, "decline_code": decline}})
}

impl Sim {
    fn new(table: Arc<Memory>) -> Arc<Sim> {
        let fake = Arc::new(Fake::new());
        for (id, amount, interval, lookup) in [
            ("price_TEST_TEAM_MONTH", 9900, "month", "team_month"),
            ("price_TEST_TEAM_YEAR", 94800, "year", "team_year"),
            ("price_TEST_RELAY_MONTH", 1900, "month", "relay_month"),
            ("price_TEST_RELAY_YEAR", 19000, "year", "relay_year"),
        ] {
            fake.put(
                json!({"id": id, "object": "price", "unit_amount": amount, "currency": "usd",
                "recurring": {"interval": interval}, "lookup_key": lookup}),
            );
        }
        Arc::new(Sim {
            fake,
            table,
            n: AtomicU64::new(1),
            by_key: Mutex::new(BTreeMap::new()),
            calls: Mutex::new(Vec::new()),
            row_before_customer: Mutex::new(None),
            index_before_subscription: Mutex::new(None),
            pay_error: Mutex::new(None),
            down: std::sync::atomic::AtomicBool::new(false),
            fail: Mutex::new(Vec::new()),
            keys: Mutex::new(Vec::new()),
        })
    }

    fn next(&self) -> u64 {
        self.n.fetch_add(1, Ordering::SeqCst)
    }

    fn calls(&self) -> Vec<Call> {
        self.calls.lock().unwrap().clone()
    }

    fn writes(&self) -> Vec<Call> {
        self.calls()
            .into_iter()
            .filter(|c| c.0 != SMethod::Get)
            .collect()
    }

    fn count(&self, method: SMethod, path: &str) -> usize {
        self.calls()
            .iter()
            .filter(|c| c.0 == method && c.1 == path)
            .count()
    }

    fn tax_for(&self, customer: &Value, amount: i64) -> i64 {
        if customer.pointer("/address/state").and_then(Value::as_str) == Some("NY") {
            amount * 8875 / 100_000
        } else {
            0
        }
    }

    fn price(&self, id: &str) -> Value {
        self.fake
            .object(id)
            .unwrap_or(json!({"id": id, "unit_amount": 0}))
    }

    fn invoice(
        &self,
        customer: &str,
        sub: &str,
        team: &str,
        subtotal: i64,
        tax: i64,
        paid: bool,
    ) -> Value {
        let n = self.next();
        let id = format!("in_TEST_{n:04}");
        let inv = json!({
            "id": id, "object": "invoice", "customer": customer,
            "status": if paid {"paid"} else {"open"},
            "number": format!("ACME-{n:04}"),
            "billing_reason": "subscription_create",
            "subtotal": subtotal, "total": subtotal + tax, "total_excluding_tax": subtotal,
            "amount_due": subtotal + tax, "amount_paid": if paid {subtotal + tax} else {0},
            "currency": "usd", "attempt_count": if paid {1} else {0}, "created": 1_765_550_000 + n as i64,
            "status_transitions": {}, "post_payment_credit_notes_amount": 0,
            "parent": {"subscription_details": {"subscription": sub, "metadata": {"team_id": team}}},
            "confirmation_secret": {"client_secret": format!("cs_TEST_{n}")},
            "lines": {"data": [{"description": "Team", "amount": subtotal}]},
            "invoice_pdf": format!("https://pay.stripe.com/invoice/TEST{n}/pdf"),
        });
        self.fake.put(inv.clone());
        inv
    }
}

#[async_trait::async_trait]
impl Transport for Sim {
    async fn send(&self, key: &SecretKey, req: &SRequest) -> Result<SResponse, String> {
        self.calls
            .lock()
            .unwrap()
            .push((req.method, req.path.clone(), req.params.0.clone()));
        self.keys
            .lock()
            .unwrap()
            .push((req.path.clone(), req.idempotency_key.clone()));
        let failing = {
            let mut f = self.fail.lock().unwrap();
            match f
                .iter_mut()
                .find(|(m, p, n)| *m == req.method && *p == req.path && *n > 0)
            {
                Some(entry) => {
                    entry.2 -= 1;
                    true
                }
                None => false,
            }
        };
        if failing || self.down.load(Ordering::SeqCst) {
            return Ok(SResponse {
                status: 500,
                body: json!({"error": {"type": "api_error"}}),
                should_retry: None,
            });
        }
        if let Some(k) = req.idempotency_key.as_ref() {
            if let Some(v) = self.by_key.lock().unwrap().get(k).cloned() {
                return obj(v);
            }
        }
        let segs: Vec<String> = req
            .path
            .trim_start_matches("/v1/")
            .split('/')
            .map(str::to_string)
            .collect();
        let segs: Vec<&str> = segs.iter().map(String::as_str).collect();
        let out = match (req.method, segs.as_slice()) {
            (SMethod::Post, ["customers"]) => {
                let team = param(req, "metadata[team_id]").unwrap_or_default();
                *self.row_before_customer.lock().unwrap() = Some(
                    store::get_row(self.table.as_ref(), &team)
                        .await
                        .ok()
                        .flatten()
                        .is_some(),
                );
                let id = format!("cus_TEST_{:04}", self.next());
                let c = json!({"id": id, "object": "customer", "invoice_settings": {},
                    "metadata": {"team_id": team}, "tax_ids": {"data": []}});
                self.fake.put(c.clone());
                c
            }
            (SMethod::Post, ["customers", id]) => {
                let mut c = self.fake.object(id).ok_or("no customer")?;
                for (k, v) in &req.params.0 {
                    if let Some(f) = k.strip_prefix("address[").and_then(|f| f.strip_suffix(']')) {
                        c["address"][f] = json!(v);
                    } else if k == "name" || k == "email" || k == "tax_exempt" {
                        c[k.as_str()] = json!(v);
                    } else if k == "invoice_settings[default_payment_method]" {
                        let pm = self.fake.object(v).unwrap_or(json!(v));
                        c["invoice_settings"]["default_payment_method"] = pm;
                    }
                }
                self.fake.put(c.clone());
                c
            }
            (SMethod::Post, ["customers", id, "tax_ids"]) => {
                let mut c = self.fake.object(id).ok_or("no customer")?;
                let value = param(req, "value").unwrap_or_default();
                if value.contains("BAD") {
                    return Ok(SResponse {
                        status: 400,
                        body: json!({"error": {"type": "invalid_request_error", "code": "tax_id_invalid"}}),
                        should_retry: None,
                    });
                }
                let status = if value.contains("PENDING") {
                    "pending"
                } else {
                    "verified"
                };
                let t = json!({"id": format!("txi_TEST_{}", self.next()), "object": "tax_id",
                    "type": param(req, "type"), "value": value, "verification": {"status": status}});
                if let Some(a) = c.pointer_mut("/tax_ids/data").and_then(Value::as_array_mut) {
                    a.push(t.clone());
                }
                self.fake.put(c);
                t
            }
            (SMethod::Post, ["subscriptions"]) => {
                let cus = param(req, "customer").unwrap_or_default();
                let team = param(req, "metadata[team_id]").unwrap_or_default();
                *self.index_before_subscription.lock().unwrap() = Some(
                    store::team_for_customer(self.table.as_ref(), &cus)
                        .await
                        .ok()
                        .flatten()
                        .as_deref()
                        == Some(team.as_str()),
                );
                let price = self.price(&param(req, "items[0][price]").unwrap_or_default());
                let customer = self.fake.object(&cus).unwrap_or_default();
                let subtotal = price["unit_amount"].as_i64().unwrap_or(0);
                let tax = self.tax_for(&customer, subtotal);
                let n = self.next();
                let sid = format!("sub_TEST_{n:04}");
                let card = param(req, "default_payment_method");
                // A card, or credit on the balance that covers it.
                let credit = -customer["balance"].as_i64().unwrap_or(0);
                let paid = card.is_some() || credit >= subtotal + tax;
                let inv = self.invoice(&cus, &sid, &team, subtotal, tax, paid);
                let sub = json!({
                    "id": sid, "object": "subscription", "customer": cus,
                    "status": if paid {"active"} else {"incomplete"}, "created": 1_765_550_000 + n as i64,
                    "cancel_at_period_end": false,
                    "items": {"data": [{"id": format!("si_TEST_{n:04}"), "price": price, "quantity": 1,
                        "current_period_start": 1_765_550_000, "current_period_end": 1_768_228_400}]},
                    "latest_invoice": inv, "metadata": {"team_id": team},
                });
                self.fake.put(sub.clone());
                sub
            }
            (SMethod::Post, ["subscriptions", id]) => {
                let mut s = self.fake.object(id).ok_or("no subscription")?;
                if let Some(v) = param(req, "cancel_at_period_end") {
                    s["cancel_at_period_end"] = json!(v == "true");
                }
                if let Some(pm) = param(req, "default_payment_method") {
                    s["default_payment_method"] = json!(pm);
                }
                if let Some(p) = param(req, "items[0][price]") {
                    if let Some(item) = s.pointer_mut("/items/data/0") {
                        item["price"] = self.price(&p);
                    }
                }
                self.fake.put(s.clone());
                let _ = self.fake.send(key, req).await;
                self.fake.object(id).unwrap_or(s)
            }
            (SMethod::Post, ["invoices", "create_preview"]) => {
                let price = self.price(
                    &param(req, "subscription_details[items][0][price]").unwrap_or_default(),
                );
                let subtotal = price["unit_amount"].as_i64().unwrap_or(0);
                let mut addr = json!({});
                for (k, v) in &req.params.0 {
                    if let Some(f) = k
                        .strip_prefix("customer_details[address][")
                        .and_then(|f| f.strip_suffix(']'))
                    {
                        addr[f] = json!(v);
                    }
                }
                let tax = self.tax_for(&json!({"address": addr}), subtotal);
                json!({"object": "invoice", "subtotal": subtotal, "total": subtotal + tax,
                    "total_excluding_tax": subtotal, "amount_due": subtotal + tax,
                    "lines": {"data": [{"description": "Team", "amount": subtotal}]}})
            }
            (SMethod::Post, ["customers", id, "balance_transactions"]) => {
                let mut c = self.fake.object(id).ok_or("no customer")?;
                let amount: i64 = param(req, "amount")
                    .and_then(|a| a.parse().ok())
                    .unwrap_or(0);
                c["balance"] = json!(c["balance"].as_i64().unwrap_or(0) + amount);
                self.fake.put(c);
                json!({"id": format!("cbtxn_TEST_{}", self.next()), "amount": amount})
            }
            (SMethod::Post, ["setup_intents"]) => {
                json!({"id": format!("seti_TEST_{}", self.next()), "client_secret": "cs_TEST_seti"})
            }
            (SMethod::Get, ["customers", cus, "payment_methods"]) => {
                let data: Vec<Value> = ["pm_TEST_VISA", "pm_TEST_MASTERCARD"]
                    .iter()
                    .filter_map(|id| self.fake.object(id))
                    .filter(|p| p["customer"] == json!(cus))
                    .collect();
                json!({"object": "list", "data": data})
            }
            (SMethod::Post, ["payment_methods", id, "detach"]) => {
                let mut p = self.fake.object(id).ok_or("no card")?;
                p["customer"] = Value::Null;
                self.fake.put(p.clone());
                p
            }
            (SMethod::Post, ["invoices", _, "pay"]) => {
                if let Some(e) = self.pay_error.lock().unwrap().take() {
                    let status = e["status"].as_u64().unwrap_or(402) as u16;
                    return Ok(SResponse {
                        status,
                        body: e,
                        should_retry: None,
                    });
                }
                let out = self.fake.send(key, req).await;
                // A paid first invoice makes its subscription active.
                let inv_id = segs[1];
                if let Some(mut inv) = self.fake.object(inv_id) {
                    if inv["status"] == "paid" {
                        inv["amount_paid"] = inv["amount_due"].clone();
                        self.fake.put(inv.clone());
                    }
                    if let Some(sid) = inv
                        .pointer("/parent/subscription_details/subscription")
                        .and_then(Value::as_str)
                    {
                        if let Some(mut sub) = self.fake.object(sid) {
                            if sub["status"] == "incomplete" {
                                sub["status"] = json!("active");
                            }
                            if sub.pointer("/latest_invoice/id").and_then(Value::as_str)
                                == Some(inv_id)
                            {
                                sub["latest_invoice"]["status"] = json!("paid");
                                sub["latest_invoice"]["amount_paid"] = inv["amount_due"].clone();
                            }
                            self.fake.put(sub);
                        }
                    }
                }
                return out;
            }
            (SMethod::Post, ["subscription_schedules"]) => {
                let sub_id = param(req, "from_subscription").unwrap_or_default();
                let mut sub = self.fake.object(&sub_id).ok_or("no subscription")?;
                let id = format!("sub_sched_TEST_{}", self.next());
                let item = sub.pointer("/items/data/0").cloned().unwrap_or_default();
                let sched = json!({"id": id, "object": "subscription_schedule", "status": "active",
                    "subscription": sub_id, "phases": [{"start_date": 1_765_550_000, "end_date": 1_768_228_400,
                    "items": [{"price": item["price"]["id"], "quantity": 1}]}]});
                self.fake.put(sched.clone());
                sub["schedule"] = json!(id);
                self.fake.put(sub);
                sched
            }
            (SMethod::Post, ["subscription_schedules", id]) => {
                let mut s = self.fake.object(id).ok_or("no schedule")?;
                if let Some(e) = param(req, "end_behavior") {
                    s["end_behavior"] = json!(e);
                }
                // The steps as sent; the subscription carries the schedule.
                let mut phases: Vec<Value> = Vec::new();
                for (k, v) in &req.params.0 {
                    if let Some(rest) = k.strip_prefix("phases[") {
                        let n: usize = rest
                            .split(']')
                            .next()
                            .and_then(|x| x.parse().ok())
                            .unwrap_or(0);
                        while phases.len() <= n {
                            phases.push(json!({"items": []}));
                        }
                        if k.ends_with("[price]") {
                            if let Some(items) = phases[n]["items"].as_array_mut() {
                                items.push(json!({"price": v}));
                            }
                        }
                    }
                }
                if !phases.is_empty() {
                    s["phases"] = json!(phases);
                }
                self.fake.put(s.clone());
                if let Some(sid) = s["subscription"].as_str() {
                    if let Some(mut sub) = self.fake.object(sid) {
                        sub["schedule"] = s.clone();
                        self.fake.put(sub);
                    }
                }
                s
            }
            (SMethod::Post, ["subscription_schedules", id, "release"]) => {
                let mut s = self.fake.object(id).ok_or("no schedule")?;
                s["status"] = json!("released");
                if let Some(sub_id) = s["subscription"].as_str() {
                    if let Some(mut sub) = self.fake.object(sub_id) {
                        sub["schedule"] = Value::Null;
                        self.fake.put(sub);
                    }
                }
                self.fake.put(s.clone());
                s
            }
            _ => return self.fake.send(key, req).await,
        };
        if let Some(k) = req.idempotency_key.as_ref() {
            self.by_key.lock().unwrap().insert(k.clone(), out.clone());
        }
        obj(out)
    }
}

struct NoSleep;

#[async_trait::async_trait]
impl Sleep for NoSleep {
    async fn sleep(&self, _d: std::time::Duration) {}
}

// ── The directory ───────────────────────────────────────────────────────────

#[derive(Default)]
struct Dir {
    objects: Mutex<BTreeMap<String, usize>>,
}

#[async_trait::async_trait]
impl Directory for Dir {
    async fn members(&self, team: &str) -> Result<Vec<Member>, String> {
        if team != TEAM {
            return Ok(Vec::new());
        }
        Ok(vec![
            Member {
                id: "USER#owner-1".into(),
                name: "Dana Lee".into(),
                email: "dana@example.com".into(),
                manages: true,
            },
            Member {
                id: "USER#member-1".into(),
                name: "Sam Ortiz".into(),
                email: "sam@example.com".into(),
                manages: false,
            },
        ])
    }
    async fn repos(&self, _team: &str) -> Vec<String> {
        ["REPO#acme/web", "REPO#acme/api", "REPO#acme/docs"]
            .map(String::from)
            .to_vec()
    }
    async fn active_repos(&self, _team: &str) -> u64 {
        3
    }
    async fn fetch(&self, _url: &str) -> Result<Vec<u8>, String> {
        Ok(b"%PDF-1.4 invented".to_vec())
    }
    async fn put_private(&self, key: &str, bytes: Vec<u8>, _ct: &str) -> Result<(), String> {
        self.objects.lock().unwrap().insert(key.into(), bytes.len());
        Ok(())
    }
    async fn signed_url(&self, key: &str, _secs: u64) -> Result<String, String> {
        Ok(format!("https://files.example.com/{key}"))
    }
}

struct World {
    ctx: Arc<Ctx>,
    table: Arc<Memory>,
    sim: Arc<Sim>,
    effects: Arc<Recording>,
    dir: Arc<Dir>,
}

fn world() -> World {
    let table = Arc::new(Memory::new());
    let sim = Sim::new(table.clone());
    let effects = Arc::new(Recording::new());
    let dir = Arc::new(Dir::default());
    let ctx = Arc::new(Ctx {
        table: table.clone(),
        usage: Arc::new(MemoryUsage::default()),
        stripe: Client::new(sim.clone(), test_key()).with_sleep(Arc::new(NoSleep)),
        prices: common::billing::derive::PriceIds {
            team_month: "price_TEST_TEAM_MONTH".into(),
            team_year: "price_TEST_TEAM_YEAR".into(),
            relay_month: "price_TEST_RELAY_MONTH".into(),
            relay_year: "price_TEST_RELAY_YEAR".into(),
        },
        publishable_key: "pk_TEST_PUBLISHABLE".into(),
        mode: StripeMode::Test,
        effects: effects.clone(),
        clock: Arc::new(FixedClock::at(NOW)),
        dir: dir.clone(),
        relay: Arc::new(StoredRelayKeep(table.clone())),
    });
    World {
        ctx,
        table,
        sim,
        effects,
        dir,
    }
}

impl World {
    async fn row(&self, team: &str) -> BillingRow {
        store::get_row(self.table.as_ref(), team)
            .await
            .unwrap()
            .unwrap_or_else(|| BillingRow::free(team))
    }

    async fn put_row(&self, row: BillingRow) {
        let item = store::row_to_item(&row);
        self.table
            .put(item, common::billing::store::Cond::Any)
            .await
            .unwrap();
    }

    /// Relay installs whose billing team is this one.
    async fn relay_installs(&self, ids: &[&str]) {
        for id in ids {
            let item = json!({"pk": format!("HYBRID#{id}"), "sk": "RELAYBILL", "state": "paid",
                "billing_team": TEAM, "gsi1pk": format!("RELAYTEAM#{TEAM}"), "gsi1sk": "RELAYBILL", "version": 1});
            self.table
                .put(
                    item.as_object().unwrap().clone(),
                    common::billing::store::Cond::Any,
                )
                .await
                .unwrap();
        }
    }

    /// A paying team: customer, card, an active monthly subscription.
    async fn paying(&self, state: BState) -> (String, String) {
        let caller = caller("owner");
        let cus = super::team::ensure_customer(&self.ctx, TEAM, None)
            .await
            .unwrap();
        let cus = cus.stripe_customer_id.unwrap();
        self.sim.fake.put(
            json!({"id": "pm_TEST_VISA", "object": "payment_method", "customer": cus,
            "card": {"brand": "visa", "last4": "4242", "exp_month": 12, "exp_year": 2030}}),
        );
        let mut c = self.sim.fake.object(&cus).unwrap();
        c["invoice_settings"]["default_payment_method"] =
            self.sim.fake.object("pm_TEST_VISA").unwrap();
        c["address"] = json!({"line1": "1 Main St", "city": "Albany", "state": "CA", "postal_code": "90001", "country": "US"});
        self.sim.fake.put(c);
        let r = super::team::subscribe(
            &self.ctx,
            &caller,
            "k-paying",
            sub_req(9900, Some("pm_TEST_VISA")),
            None,
        )
        .await
        .unwrap();
        assert_eq!(r.body["status"], "active", "{r:?}");
        let row = self.row(TEAM).await;
        let sub = row.stripe_subscription_id.clone().unwrap();
        if state == BState::PastDue || state == BState::Restricted {
            let mut s = self.sim.fake.object(&sub).unwrap();
            let inv = self.sim.invoice(&cus, &sub, TEAM, 9900, 0, false);
            let mut inv = inv;
            inv["billing_reason"] = json!("subscription_cycle");
            inv["attempt_count"] = json!(1);
            self.sim.fake.put(inv.clone());
            s["status"] = json!(if state == BState::PastDue {
                "past_due"
            } else {
                "unpaid"
            });
            s["latest_invoice"] = inv;
            self.sim.fake.put(s);
            self.ctx
                .reconciler()
                .reconcile_and_drain(TEAM, &common::billing::reconcile::Reason::new("test"))
                .await
                .unwrap();
            assert_eq!(self.row(TEAM).await.state, state);
        }
        (cus, sub)
    }
}

fn address(state: &str, country: &str) -> common::billing::types::Address {
    common::billing::types::Address {
        line1: Some("1 Main St".into()),
        line2: None,
        city: Some("Springfield".into()),
        state: Some(state.into()),
        postal_code: Some("10001".into()),
        country: Some(country.into()),
    }
}

fn sub_req(expected: i64, pm: Option<&str>) -> common::billing::api::SubscribeRequest {
    common::billing::api::SubscribeRequest {
        interval: Interval::Month,
        expected_total: expected,
        billing_name: "Acme Inc".into(),
        billing_email: "billing@example.com".into(),
        address: address("CA", "US"),
        tax_id: None,
        payment_method: pm.map(str::to_string),
    }
}

// ── Callers ─────────────────────────────────────────────────────────────────

fn claims(team: &str, role: &str) -> Claims {
    Claims {
        sub: format!("USER#{role}-1"),
        team_id: team.into(),
        email: format!("{role}@example.com"),
        role: role.into(),
        github_login: None,
        aud: "coderhelm-dashboard".into(),
        exp: 0,
        iat: 0,
        support_view: None,
        custom: None,
        api_key: None,
        held: false,
        via_okta: false,
        okta_sub: None,
        entra: None,
    }
}

fn caller(role: &str) -> super::ctx::Caller {
    super::ctx::caller(&claims(TEAM, role))
}

/// The kinds of caller 23.3 names.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Who {
    Owner,
    Admin,
    Billing,
    Finance,
    Member,
    Viewer,
    Reader,
    SupportView,
    ApiKey,
    SignedOut,
    OtherTeam,
}

const EVERYONE: [Who; 11] = [
    Who::Owner,
    Who::Admin,
    Who::Billing,
    Who::Finance,
    Who::Member,
    Who::Viewer,
    Who::Reader,
    Who::SupportView,
    Who::ApiKey,
    Who::SignedOut,
    Who::OtherTeam,
];

fn claims_for(who: Who) -> Option<Claims> {
    Some(match who {
        Who::Owner => claims(TEAM, "owner"),
        Who::Admin => claims(TEAM, "admin"),
        Who::Billing => claims(TEAM, "billing"),
        Who::Finance => {
            let mut c = claims(TEAM, "viewer");
            c.custom = Some(Holder::custom(
                "finance",
                Some(("Finance", &[BILLING_MANAGE.to_string()])),
            ));
            c
        }
        Who::Member => claims(TEAM, "member"),
        Who::Viewer => claims(TEAM, "viewer"),
        Who::Reader => claims(TEAM, "reader"),
        Who::SupportView => {
            let mut c = claims(TEAM, "admin");
            c.support_view = Some(crate::models::SupportView {
                team_id: TEAM.into(),
                until: u64::MAX,
                grant_id: "GRANT_TEST".into(),
                admin_sub: "USER#staff-1".into(),
                admin_email: "staff@example.com".into(),
            });
            c
        }
        Who::ApiKey => {
            let mut c = claims(TEAM, "owner");
            c.api_key = Some(crate::models::ApiKeyRef {
                id: "KEY_TEST".into(),
                name: "ci".into(),
                scopes: vec![],
                rate_limit_per_minute: 60,
                expires_at: None,
                created_by: "Dana Lee".into(),
                created_by_id: "USER#dana".into(),
                repos: Vec::new(),
            });
            c
        }
        Who::SignedOut => return None,
        Who::OtherTeam => claims(OTHER, "owner"),
    })
}

/// What the auth middleware decides, for the test router: no session 401;
/// an API key only on public routes; a support view reads only; then the
/// capability table (`permissions::resolve_access`).
async fn decide(mut req: Request, next: Next) -> Response {
    let who: Option<Who> = req
        .headers()
        .get("x-test-who")
        .and_then(|v| v.to_str().ok())
        .and_then(|s| EVERYONE.iter().find(|w| format!("{w:?}") == s).copied());
    let Some(mut claims) = who.and_then(claims_for) else {
        return StatusCode::UNAUTHORIZED.into_response();
    };
    let method = req.method().clone();
    let path = req.uri().path().to_string();
    let handler = req
        .extensions()
        .get::<MatchedPath>()
        .and_then(|m| permissions::routed_handler(method.as_str(), m.as_str()));
    if claims.api_key.is_some() && !crate::openapi::is_key_route(method.as_str(), handler) {
        return (
            StatusCode::FORBIDDEN,
            axum::Json(json!({"code": "not_available_to_api_keys"})),
        )
            .into_response();
    }
    if claims.support_view.is_some()
        && crate::routes::support_access::support_view_refusal(&method, &path).is_some()
    {
        return (
            StatusCode::FORBIDDEN,
            axum::Json(json!({"code": "support_view_read_only"})),
        )
            .into_response();
    }
    let holder = claims.holder();
    match permissions::resolve_access(&holder, handler) {
        Access::Deny { .. } => {
            return (
                StatusCode::FORBIDDEN,
                axum::Json(json!({"code": "billing_forbidden"})),
            )
                .into_response()
        }
        Access::Allow { effective_role } => {
            if claims.custom.is_some() {
                claims.role = effective_role.into();
            }
        }
    }
    req.extensions_mut().insert(claims);
    next.run(req).await
}

/// The billing routes as `main.rs` registers them, behind [`decide`].
fn app() -> Router {
    use super as b;
    use crate::routes::billing_admin as s;
    let api = Router::new()
        .route("/billing/config", get(b::get_config))
        .route("/billing/summary", get(b::get_summary))
        .route("/billing/usage", get(b::get_usage))
        .route("/billing/status", get(b::get_status))
        .route("/billing/preview", post(b::preview))
        .route("/billing/subscribe", post(b::subscribe))
        .route("/billing/subscribe/confirm", post(b::subscribe_confirm))
        .route("/billing/subscribe/abandon", post(b::subscribe_abandon))
        .route("/billing/card/setup", post(b::card_setup))
        .route("/billing/card/default", post(b::card_default))
        .route("/billing/card", delete(b::card_remove))
        .route("/billing/invoices", get(b::list_invoices))
        .route("/billing/invoices/archive", post(b::invoices_archive))
        .route("/billing/invoices/:id", get(b::get_invoice))
        .route("/billing/invoices/:id/pay", post(b::invoice_pay))
        .route(
            "/billing/invoices/:id/pay-intent",
            post(b::invoice_pay_intent),
        )
        .route("/billing/invoices/:id/send", post(b::invoice_send))
        .route("/billing/restore/preview", post(b::restore_preview))
        .route("/billing/details", put(b::put_details))
        .route("/billing/tax-ids", post(b::add_tax_id))
        .route("/billing/tax-ids/:id", delete(b::remove_tax_id))
        .route("/billing/cancel", post(b::cancel))
        .route("/billing/resume", post(b::resume))
        .route("/billing/interval", post(b::change_interval))
        .route("/billing/interval/preview", post(b::interval_preview))
        .route(
            "/billing/interval/scheduled",
            delete(b::unschedule_interval),
        )
        .route("/billing/stop", post(b::stop))
        .route("/billing/refund-request", post(b::refund_request))
        .route("/admin/billing/teams", get(s::list_teams))
        .route("/admin/billing/teams/:team", get(s::get_team))
        .route("/admin/billing/installs", get(s::list_installs))
        .route("/admin/billing/teams/:team/internal", post(s::set_internal))
        .route("/admin/billing/teams/:team/refund", post(s::refund))
        .route("/admin/billing/teams/:team/cancel-now", post(s::cancel_now))
        .route("/admin/billing/teams/:team/coupon", post(s::coupon))
        .route(
            "/admin/billing/teams/:team/clear-dispute",
            post(s::clear_dispute),
        )
        .route(
            "/admin/billing/teams/:team/reconcile",
            post(s::reconcile_team),
        )
        .route("/admin/billing/teams/:team/reissue", post(s::reissue))
        .route("/admin/billing/installs/:install", post(s::install_state))
        .route("/admin/billing/teams/:team/tax-exempt", post(s::tax_exempt))
        .route(
            "/admin/billing/teams/:team/tax-hold-override",
            post(s::tax_hold_override),
        )
        .route(
            "/admin/billing/teams/:team/restore-from-payment",
            post(s::restore_from_payment),
        )
        .route_layer(axum::middleware::from_fn(decide));
    Router::new()
        .nest("/api", api)
        .with_state(crate::fake_aws::state("http://127.0.0.1:9"))
}

/// A body each route takes.
fn body_for(handler: &str) -> Value {
    match handler {
        "billing::preview" | "billing::interval_preview" | "billing::change_interval" => {
            json!({"interval": "year"})
        }
        "billing::subscribe" => serde_json::to_value(sub_req(9900, None)).unwrap(),
        "billing::card_default" => json!({"payment_method": "pm_TEST_VISA"}),
        "billing::add_tax_id" => json!({"type": "us_ein", "value": "12-3456789"}),
        "billing::refund_request" => {
            json!({"invoice_id": "in_TEST_0001", "message": "Charged twice"})
        }
        "billing_admin::set_internal" => json!({"internal": true, "reason": "test"}),
        "billing_admin::refund" => json!({"invoice_id": "in_TEST_0001", "reason": "test"}),
        "billing_admin::install_state" => json!({"state": "grandfathered", "reason": "test"}),
        "billing_admin::coupon" => json!({"remove": true, "reason": "test"}),
        "billing_admin::tax_exempt" => json!({"exempt": false, "reason": "test"}),
        "billing_admin::tax_hold_override" => json!({"allow": true, "note": "test"}),
        "billing_admin::restore_from_payment" | "billing_admin::reissue" => {
            json!({"invoice_id": "in_TEST_0001", "reason": "test"})
        }
        "billing_admin::cancel_now" => json!({"reason": "test"}),
        "billing_admin::clear_dispute" => json!({"note": "test"}),
        _ => json!({}),
    }
}

fn concrete(path: &str) -> String {
    path.replace(":id", "in_TEST_0001")
        .replace(":team", "TEAM%23acme")
        .replace(":install", "HYBRID%23inst1")
}

async fn call(
    ctx: Option<Arc<Ctx>>,
    who: Who,
    method: &str,
    path: &str,
    body: Value,
    headers: &[(&str, &str)],
) -> (StatusCode, Value) {
    let mut req = Request::builder()
        .method(method)
        .uri(format!("/api{}", concrete(path)))
        .header("content-type", "application/json")
        .header("x-test-who", format!("{who:?}"));
    for (k, v) in headers {
        req = req.header(*k, *v);
    }
    let req = req.body(Body::from(body.to_string())).unwrap();
    let res = TEST_CTX.scope(ctx, app().oneshot(req)).await.unwrap();
    let status = res.status();
    let bytes = axum::body::to_bytes(res.into_body(), 1 << 20)
        .await
        .unwrap();
    (
        status,
        serde_json::from_slice(&bytes).unwrap_or(Value::Null),
    )
}

fn uuid() -> String {
    uuid::Uuid::new_v4().to_string()
}

// ── The route table ─────────────────────────────────────────────────────────

#[test]
fn every_billing_route_is_registered_in_main_under_its_handler() {
    for (method, path, handler) in super::ROUTES
        .iter()
        .chain(crate::routes::billing_admin::ROUTES.iter())
    {
        assert_eq!(
            permissions::routed_handler(method, path),
            Some(*handler),
            "{method} {path}"
        );
    }
    // Every team route sits in a billing capability; staff routes in none
    // (they check the platform admin themselves).
    for (_, _, h) in super::ROUTES {
        assert!(permissions::handler_capability(h).is_some(), "{h}");
    }
    for (_, _, h) in crate::routes::billing_admin::ROUTES {
        assert!(permissions::handler_capability(h).is_none(), "{h}");
    }
}

#[test]
fn no_billing_route_is_open_to_api_keys_or_connected_apps() {
    let all: Vec<&str> = permissions::CAPABILITIES.iter().map(|c| c.key).collect();
    let key = crate::api_keys::StoredKey {
        id: "KEY_TEST".into(),
        team_id: TEAM.into(),
        name: "everything".into(),
        hash: String::new(),
        scopes: all.iter().map(|s| s.to_string()).collect(),
        created_by: "USER#owner-1".into(),
        created_by_name: "Dana Lee".into(),
        created_at: NOW.into(),
        expires_at: None,
        revoked_at: None,
        revoked_by: None,
        last_used_at: None,
        rate_limit_per_minute: 60,
        hint: String::new(),
        repos: Vec::new(),
    };
    let holder = crate::api_keys::key_holder(&key, &Holder::builtin("owner"));
    assert!(!holder.holds(BILLING_MANAGE));
    let scopes: std::collections::BTreeSet<&'static str> = [
        crate::mcp_oauth::READ_SCOPE,
        crate::mcp_oauth::WRITE_SCOPE,
        crate::mcp_oauth::CODE_SCOPE,
        crate::mcp_oauth::KNOWLEDGE_SCOPE,
    ]
    .into_iter()
    .collect();
    for (method, _, h) in super::ROUTES {
        assert!(!crate::openapi::is_key_route(method, Some(h)), "{h}");
        if super::is_mutation(h)
            || permissions::handler_capability(h).map(|c| c.key) == Some(BILLING_MANAGE)
        {
            assert!(
                matches!(
                    permissions::resolve_access(&holder, Some(h)),
                    Access::Deny { .. }
                ),
                "a key reached {h}"
            );
            let tools = [*h];
            assert!(
                crate::mcp_server::decide(&scopes, &tools, &Holder::builtin("owner"), Some(h))
                    .is_err(),
                "an app reached {h}"
            );
        }
    }
}

// ── 23.3: every route, every caller ─────────────────────────────────────────

fn allowed(who: Who, handler: &str) -> bool {
    let manage = permissions::handler_capability(handler).map(|c| c.key) == Some(BILLING_MANAGE);
    match who {
        Who::Owner | Who::Admin | Who::Billing | Who::Finance | Who::OtherTeam => true,
        Who::Member | Who::Viewer | Who::Reader => !manage,
        Who::SupportView => !manage && !super::is_mutation(handler),
        Who::ApiKey | Who::SignedOut => false,
    }
}

#[tokio::test]
async fn every_route_for_every_caller() {
    for (method, path, handler) in super::ROUTES {
        for who in EVERYONE {
            let w = world();
            let headers = [("Idempotency-Key", uuid()), ("If-Match", "0".to_string())];
            let h: Vec<(&str, &str)> = headers.iter().map(|(k, v)| (*k, v.as_str())).collect();
            let (status, body) = call(
                Some(w.ctx.clone()),
                who,
                method,
                path,
                body_for(handler),
                &h,
            )
            .await;
            let what = format!("{who:?} {method} {path}: {status} {body}");
            match who {
                Who::SignedOut => assert_eq!(status, StatusCode::UNAUTHORIZED, "{what}"),
                _ if allowed(who, handler) => {
                    assert_ne!(status, StatusCode::UNAUTHORIZED, "{what}");
                    assert_ne!(status, StatusCode::FORBIDDEN, "{what}");
                }
                _ => assert_eq!(status, StatusCode::FORBIDDEN, "{what}"),
            }
            if who == Who::OtherTeam {
                // Nothing of Acme's was written or read for Globex's owner.
                assert!(w.table.item(TEAM, "BILLING").is_none(), "{what}");
            }
        }
    }
}

#[tokio::test]
async fn a_self_hosted_install_answers_404_on_every_billing_route() {
    for (method, path, handler) in super::ROUTES
        .iter()
        .chain(crate::routes::billing_admin::ROUTES.iter())
    {
        let k = uuid();
        let (status, _) = call(
            None,
            Who::Owner,
            method,
            path,
            body_for(handler),
            &[("Idempotency-Key", &k), ("If-Match", "0")],
        )
        .await;
        // Staff routes check the platform admin first: 403 for an owner,
        // and `/admin/*` is 404 before auth on a self-hosted install.
        if handler.starts_with("billing_admin::") {
            assert!(matches!(status.as_u16(), 403 | 404), "{path}: {status}");
            assert!(crate::middleware::hosted_only::hosted_only(path));
        } else {
            assert_eq!(status, StatusCode::NOT_FOUND, "{path}");
            assert!(crate::middleware::hosted_only::hosted_only(path));
        }
    }
}

#[tokio::test]
async fn staff_routes_refuse_everyone_but_platform_admins() {
    for (method, path, handler) in crate::routes::billing_admin::ROUTES {
        for who in [Who::Owner, Who::Admin, Who::Billing, Who::SupportView] {
            let w = world();
            let k = uuid();
            let (status, body) = call(
                Some(w.ctx.clone()),
                who,
                method,
                path,
                body_for(handler),
                &[("Idempotency-Key", &k)],
            )
            .await;
            assert_eq!(status, StatusCode::FORBIDDEN, "{who:?} {path} {body}");
            assert!(w.sim.calls().is_empty());
        }
    }
}

#[tokio::test]
async fn reads_hide_the_managers_fields_from_everyone_else() {
    let w = world();
    w.paying(BState::Active).await;
    for who in [Who::Member, Who::Viewer, Who::Reader, Who::SupportView] {
        let (status, s) = call(
            Some(w.ctx.clone()),
            who,
            "GET",
            "/billing/summary",
            json!({}),
            &[],
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        for f in [
            "default_pm",
            "billing_email",
            "address",
            "tax_ids",
            "open_invoice",
            "relay_installs",
        ] {
            assert!(s.get(f).is_none(), "{who:?} sees {f}");
        }
        assert_eq!(s["can_manage"], false);
        assert_eq!(s["plan"], "team");
        // Managers by name, never their emails.
        assert_eq!(s["managers"][0]["name"], "Dana Lee");
        assert!(s["managers"][0].get("email").is_none());
        let (_, u) = call(
            Some(w.ctx.clone()),
            who,
            "GET",
            "/billing/usage",
            json!({}),
            &[],
        )
        .await;
        assert!(u["limits"].get("build_minutes").is_none());
    }
    for who in [Who::Owner, Who::Billing, Who::Finance] {
        let (_, s) = call(
            Some(w.ctx.clone()),
            who,
            "GET",
            "/billing/summary",
            json!({}),
            &[],
        )
        .await;
        assert_eq!(s["can_manage"], true, "{who:?}");
        assert_eq!(s["default_pm"]["last4"], "4242", "{who:?}");
        assert_eq!(s["billing_email"], "billing@example.com");
        assert_eq!(s["managers"][0]["email"], "dana@example.com");
    }
    // Another team's owner sees their own (empty) billing, nothing of Acme's.
    let (_, s) = call(
        Some(w.ctx.clone()),
        Who::OtherTeam,
        "GET",
        "/billing/summary",
        json!({}),
        &[],
    )
    .await;
    assert_eq!(s["plan"], "free");
    assert!(s["billing_email"].is_null());
    assert_eq!(s["managers"], json!([]));
}

// ── Headers, idempotency, staleness ─────────────────────────────────────────

#[tokio::test]
async fn mutations_need_both_headers() {
    for (method, path, handler) in super::ROUTES {
        if !super::is_mutation(handler) {
            continue;
        }
        let w = world();
        let k = uuid();
        let (s1, b1) = call(
            Some(w.ctx.clone()),
            Who::Owner,
            method,
            path,
            body_for(handler),
            &[("If-Match", "0")],
        )
        .await;
        assert_eq!(s1, StatusCode::BAD_REQUEST, "{path} {b1}");
        assert_eq!(b1["code"], "idempotency_key_required");
        let (s2, b2) = call(
            Some(w.ctx.clone()),
            Who::Owner,
            method,
            path,
            body_for(handler),
            &[("Idempotency-Key", &k)],
        )
        .await;
        assert_eq!(s2, StatusCode::BAD_REQUEST, "{path} {b2}");
        assert_eq!(b2["code"], "if_match_required");
        assert!(w.sim.writes().is_empty(), "{path} called Stripe");
    }
}

#[tokio::test]
async fn a_repeated_key_gets_the_first_answer_and_another_body_409() {
    let w = world();
    let k = uuid();
    let body = serde_json::to_value(sub_req(9900, None)).unwrap();
    let h = [("Idempotency-Key", k.as_str()), ("If-Match", "0")];
    let (s1, b1) = call(
        Some(w.ctx.clone()),
        Who::Owner,
        "POST",
        "/billing/subscribe",
        body.clone(),
        &h,
    )
    .await;
    assert_eq!(s1, StatusCode::OK, "{b1}");
    assert_eq!(b1["status"], "requires_confirmation");
    let creates = w.sim.count(SMethod::Post, "/v1/subscriptions");
    // The same request again (a double click, a retry after a timeout).
    let (s2, b2) = call(
        Some(w.ctx.clone()),
        Who::Owner,
        "POST",
        "/billing/subscribe",
        body.clone(),
        &h,
    )
    .await;
    assert_eq!((s2, b2.clone()), (s1, b1));
    assert_eq!(w.sim.count(SMethod::Post, "/v1/subscriptions"), creates);
    // The same key with another body.
    let mut other = body;
    other["interval"] = json!("year");
    let (s3, b3) = call(
        Some(w.ctx.clone()),
        Who::Owner,
        "POST",
        "/billing/subscribe",
        other,
        &h,
    )
    .await;
    assert_eq!(s3, StatusCode::CONFLICT);
    assert_eq!(b3["code"], "idempotency_key_reused");
}

#[tokio::test]
async fn a_stale_version_is_409_stale_and_changes_nothing() {
    let w = world();
    w.paying(BState::Active).await;
    let k = uuid();
    let (s, b) = call(
        Some(w.ctx.clone()),
        Who::Owner,
        "POST",
        "/billing/cancel",
        json!({}),
        &[("Idempotency-Key", &k), ("If-Match", "1")],
    )
    .await;
    assert_eq!(s, StatusCode::CONFLICT);
    assert_eq!(b["code"], "stale");
    assert_eq!(w.row(TEAM).await.state, BState::Active);
}

#[tokio::test]
async fn stripe_down_is_503_and_the_same_key_may_try_again() {
    let w = world();
    w.sim.down.store(true, Ordering::SeqCst);
    let k = uuid();
    let h = [("Idempotency-Key", k.as_str()), ("If-Match", "0")];
    let body = serde_json::to_value(sub_req(9900, None)).unwrap();
    let (s, b) = call(
        Some(w.ctx.clone()),
        Who::Owner,
        "POST",
        "/billing/subscribe",
        body.clone(),
        &h,
    )
    .await;
    assert_eq!(s, StatusCode::SERVICE_UNAVAILABLE, "{b}");
    assert_eq!(b["code"], "stripe_unavailable");
    // The lease is let go, so the retry isn't refused.
    assert!(w.row(TEAM).await.checkout_lock.is_none());
    w.sim.down.store(false, Ordering::SeqCst);
    let v = w.row(TEAM).await.version.to_string();
    let h = [("Idempotency-Key", k.as_str()), ("If-Match", v.as_str())];
    let (s, b) = call(
        Some(w.ctx.clone()),
        Who::Owner,
        "POST",
        "/billing/subscribe",
        body,
        &h,
    )
    .await;
    assert_eq!(s, StatusCode::OK, "{b}");
}

// ── Internal, disputed, past due ────────────────────────────────────────────

#[tokio::test]
async fn an_internal_team_is_never_billed_through_any_route() {
    let w = world();
    w.put_row(BillingRow::internal_at_launch(TEAM, NOW)).await;
    for (method, path, handler) in super::ROUTES {
        let k = uuid();
        let (status, body) = call(
            Some(w.ctx.clone()),
            Who::Owner,
            method,
            path,
            body_for(handler),
            &[("Idempotency-Key", &k), ("If-Match", "1")],
        )
        .await;
        if super::is_mutation(handler) {
            assert_eq!(status, StatusCode::CONFLICT, "{path} {body}");
            assert_eq!(body["code"], "internal_team", "{path}");
        }
    }
    let stripe_writes: Vec<_> = w.sim.writes();
    assert!(stripe_writes.is_empty(), "{stripe_writes:?}");
    let reads: Vec<_> = w
        .sim
        .calls()
        .into_iter()
        .filter(|c| !c.1.starts_with("/v1/prices/"))
        .collect();
    assert!(reads.is_empty(), "{reads:?}");
    let (_, s) = call(
        Some(w.ctx.clone()),
        Who::Owner,
        "GET",
        "/billing/summary",
        json!({}),
        &[],
    )
    .await;
    assert_eq!(s["internal"], true);
    assert_eq!(s["can_manage"], false);
}

#[tokio::test]
async fn a_disputed_team_cannot_subscribe() {
    let w = world();
    let mut row = BillingRow::free(TEAM);
    row.dispute_block = true;
    row.state = BState::Disputed;
    row.version = 3;
    w.put_row(row).await;
    let r = super::team::subscribe(&w.ctx, &caller("owner"), "k", sub_req(9900, None), None).await;
    assert_eq!(r.unwrap_err().code, "dispute_block");
    assert!(w.sim.calls().is_empty());
}

#[tokio::test]
async fn cancel_while_past_due_is_409_and_stop_ends_it_now() {
    let w = world();
    let (_, sub) = w.paying(BState::PastDue).await;
    let e = super::team::cancel(&w.ctx, &caller("owner"), "k1", &Default::default())
        .await
        .unwrap_err();
    assert_eq!((e.status, e.code), (409, "past_due_cancel"));
    let r = super::team::stop(&w.ctx, &caller("owner")).await.unwrap();
    assert_eq!(r.body["state"], "free");
    assert_eq!(w.sim.fake.object(&sub).unwrap()["status"], "canceled");
    // The open invoice was voided before the cancel.
    assert!(w.sim.calls().iter().any(|c| c.1.ends_with("/void")));
}

// ── The lease ───────────────────────────────────────────────────────────────

#[tokio::test]
async fn two_admins_subscribing_at_once_make_one_subscription() {
    let w = world();
    let (owner, admin) = (caller("owner"), caller("admin"));
    let a = super::team::subscribe(&w.ctx, &owner, "ka", sub_req(9900, None), None);
    let b = super::team::subscribe(&w.ctx, &admin, "kb", sub_req(9900, None), None);
    let (a, b) = tokio::join!(a, b);
    let results = [a, b];
    let ok = results.iter().filter(|r| r.is_ok()).count();
    let busy: Vec<_> = results
        .iter()
        .filter_map(|r| r.as_ref().err())
        .filter(|e| e.code == "checkout_in_progress")
        .collect();
    assert_eq!((ok, busy.len()), (1, 1), "{results:?}");
    assert!(busy[0].message.ends_with("is upgrading right now."));
    assert_eq!(w.sim.count(SMethod::Post, "/v1/subscriptions"), 1);
    // The second admin sees who is upgrading.
    let s = super::team::summary(&w.ctx, &caller("admin"))
        .await
        .unwrap();
    assert!(s.checkout_lock_by.is_some());
    assert_eq!(s.state, BState::CheckoutPending);
}

// ── Subscribe (12.1) ────────────────────────────────────────────────────────

#[tokio::test]
async fn subscribe_writes_the_row_and_the_customer_index_before_stripe_needs_them() {
    let w = world();
    let r = super::team::subscribe(&w.ctx, &caller("owner"), "k", sub_req(9900, None), None)
        .await
        .unwrap();
    assert_eq!(r.body["status"], "requires_confirmation");
    assert_eq!(r.body["kind"], "payment");
    assert!(r.body["client_secret"]
        .as_str()
        .unwrap()
        .starts_with("cs_TEST_"));
    assert_eq!(*w.sim.row_before_customer.lock().unwrap(), Some(true));
    assert_eq!(*w.sim.index_before_subscription.lock().unwrap(), Some(true));
    let row = w.row(TEAM).await;
    assert_eq!(row.state, BState::CheckoutPending);
    assert_eq!(row.stripe_mode, Some(StripeMode::Test));
    assert!(row.checkout_lock.is_some(), "the lease holds while pending");
    let cus = row.stripe_customer_id.clone().unwrap();
    assert_eq!(
        store::team_for_customer(w.table.as_ref(), &cus)
            .await
            .unwrap()
            .as_deref(),
        Some(TEAM)
    );
    // The customer was created under `cus:<team>` with fixed params.
    let create = w
        .sim
        .calls()
        .into_iter()
        .find(|c| c.0 == SMethod::Post && c.1 == "/v1/customers")
        .unwrap();
    assert!(create
        .2
        .iter()
        .all(|(k, _)| k.starts_with("metadata[") || k.starts_with("preferred_locales")));
    let s = super::team::summary(&w.ctx, &caller("owner"))
        .await
        .unwrap();
    assert!(s.checkout_pending.is_some());
    // The same attempt again reuses the incomplete subscription (12.1 b).
    // The same request again (its own Idempotency-Key): the lease is its.
    let again = super::team::subscribe(&w.ctx, &caller("owner"), "k", sub_req(9900, None), None)
        .await
        .unwrap();
    assert_eq!(again.body["client_secret"], r.body["client_secret"]);
    assert_eq!(w.sim.count(SMethod::Post, "/v1/subscriptions"), 1);
    // Confirmed: the invoice is paid; confirm reconciles to active.
    let sub = w.row(TEAM).await.stripe_subscription_id.unwrap();
    let mut s = w.sim.fake.object(&sub).unwrap();
    s["status"] = json!("active");
    s["latest_invoice"]["status"] = json!("paid");
    s["latest_invoice"]["amount_paid"] = json!(9900);
    w.sim.fake.put(s);
    let c = super::team::confirm(&w.ctx, &caller("owner"))
        .await
        .unwrap();
    assert_eq!(c.body["state"], "active");
    assert!(
        w.row(TEAM).await.checkout_lock.is_none(),
        "the lease ends with T2"
    );
    assert!(w
        .effects
        .sent()
        .contains(&"subscription_started".to_string()));
    assert!(w.effects.calls().iter().any(|c| c.contains("free_to_team")));
}

#[tokio::test]
async fn a_saved_card_starts_team_at_once() {
    let w = world();
    w.paying(BState::Active).await;
    let row = w.row(TEAM).await;
    assert_eq!(row.state, BState::Active);
    assert!(row.checkout_lock.is_none());
}

#[tokio::test]
async fn a_new_total_is_409_total_changed_and_nothing_is_kept() {
    let w = world();
    let mut req = sub_req(9900, None);
    req.address = address("NY", "US");
    let e = super::team::subscribe(&w.ctx, &caller("owner"), "k", req, None)
        .await
        .unwrap_err();
    assert_eq!((e.status, e.code), (409, "total_changed"));
    assert_eq!(e.extra.unwrap()["total"], 9900 + 878);
    let sub = w
        .sim
        .calls()
        .into_iter()
        .find(|c| c.0 == SMethod::Delete)
        .expect("the incomplete subscription is canceled");
    assert!(sub.1.starts_with("/v1/subscriptions/"));
    assert_eq!(w.row(TEAM).await.state, BState::Free);
    // The preview says the same total before paying.
    let p = super::team::preview(
        &w.ctx,
        &caller("owner"),
        &common::billing::api::PreviewRequest {
            interval: Interval::Month,
            address: Some(address("NY", "US")),
            tax_id: None,
        },
    )
    .await
    .unwrap();
    assert_eq!(
        (p.subtotal, p.tax, p.total, p.then.amount),
        (9900, 878, 10778, 9900)
    );
}

#[tokio::test]
async fn eu_needs_a_verified_vat_id_and_held_countries_wait_for_staff() {
    let w = world();
    let mut req = sub_req(9900, None);
    req.address = address("", "DE");
    let e = super::team::subscribe(&w.ctx, &caller("owner"), "k1", req.clone(), None)
        .await
        .unwrap_err();
    assert_eq!(e.code, "vat_required");
    req.tax_id = Some(common::billing::api::TaxIdInput {
        kind: "eu_vat".into(),
        value: "DE000PENDING".into(),
    });
    let e = super::team::subscribe(&w.ctx, &caller("owner"), "k2", req.clone(), None)
        .await
        .unwrap_err();
    assert_eq!(e.code, "vat_pending");
    assert!(w.row(TEAM).await.checkout_lock.is_none());
    req.tax_id = Some(common::billing::api::TaxIdInput {
        kind: "eu_vat".into(),
        value: "DE123456789".into(),
    });
    let r = super::team::subscribe(&w.ctx, &caller("owner"), "k3", req, None)
        .await
        .unwrap();
    assert_eq!(r.body["status"], "requires_confirmation");

    let w = world();
    let mut req = sub_req(9900, None);
    req.address = address("CDMX", "MX");
    let e = super::team::subscribe(&w.ctx, &caller("owner"), "k", req.clone(), None)
        .await
        .unwrap_err();
    assert_eq!((e.status, e.code), (422, "country_held"));
    assert!(w.sim.calls().is_empty());
    crate::routes::billing_admin::staff_hold_override(
        &w.ctx,
        TEAM,
        "staff@example.com",
        &crate::routes::billing_admin::HoldOverrideRequest {
            allow: true,
            note: Some("Buyer's tax registration checked".into()),
        },
    )
    .await
    .unwrap();
    assert!(
        super::team::subscribe(&w.ctx, &caller("owner"), "k4", req, None)
            .await
            .is_ok()
    );
}

#[tokio::test]
async fn an_incomplete_address_is_refused_before_stripe() {
    let w = world();
    let mut req = sub_req(9900, None);
    req.address.postal_code = None;
    let e = super::team::subscribe(&w.ctx, &caller("owner"), "k", req, None)
        .await
        .unwrap_err();
    assert_eq!(e.code, "address_incomplete");
    assert!(w.sim.calls().is_empty());
}

#[tokio::test]
async fn five_attempts_in_ten_minutes_then_429() {
    let w = world();
    for i in 0..5 {
        let mut req = sub_req(9900, None);
        // A new address each time: a new attempt, not a reuse.
        req.address.line1 = Some(format!("{i} Main St"));
        let _ = super::team::subscribe(&w.ctx, &caller("owner"), "k", req, None).await;
    }
    let e = super::team::subscribe(&w.ctx, &caller("owner"), "k", sub_req(9900, None), None)
        .await
        .unwrap_err();
    assert_eq!((e.status, e.code), (429, "too_many_attempts"));
}

#[tokio::test]
async fn start_again_cancels_a_pending_attempt_unless_the_payment_is_going_through() {
    let w = world();
    super::team::subscribe(&w.ctx, &caller("owner"), "k", sub_req(9900, None), None)
        .await
        .unwrap();
    let sub = w.row(TEAM).await.stripe_subscription_id.unwrap();
    let mut s = w.sim.fake.object(&sub).unwrap();
    s["latest_invoice"]["payments"] = json!({"data": [{"payment": {"payment_intent": {"id": "pi_TEST_1", "status": "processing"}}}]});
    w.sim.fake.put(s.clone());
    let e = super::team::abandon(&w.ctx, &caller("owner"))
        .await
        .unwrap_err();
    assert_eq!(e.code, "payment_in_progress");
    s["latest_invoice"]["payments"] = json!({"data": []});
    w.sim.fake.put(s);
    let r = super::team::abandon(&w.ctx, &caller("owner"))
        .await
        .unwrap();
    assert_eq!(r.body["state"], "free");
    assert!(w.row(TEAM).await.checkout_lock.is_none());
}

// ── Cards and paying (12.2, 12.3, 12.5) ─────────────────────────────────────

#[tokio::test]
async fn save_card_and_pay_while_past_due_pays_the_open_invoice() {
    let w = world();
    let (cus, _) = w.paying(BState::PastDue).await;
    w.sim.fake.put(
        json!({"id": "pm_TEST_MASTERCARD", "object": "payment_method", "customer": cus,
        "card": {"brand": "mastercard", "last4": "4444", "exp_month": 1, "exp_year": 2031}}),
    );
    let r = super::team::card_default(&w.ctx, &caller("owner"), "k", "pm_TEST_MASTERCARD")
        .await
        .unwrap();
    assert_eq!(
        r.body["paid_invoices"].as_array().unwrap().len(),
        1,
        "{}",
        r.body
    );
    assert!(r.body.get("payment_error").is_none());
    // The card is the customer's and the subscription's; the old one goes.
    assert_eq!(
        w.sim.fake.object("pm_TEST_VISA").unwrap()["customer"],
        Value::Null
    );
    assert!(w.sim.writes().iter().any(|c| c
        .2
        .contains(&("default_payment_method".into(), "pm_TEST_MASTERCARD".into()))));
    assert!(w.effects.sent().contains(&"card_changed".to_string()));
}

#[tokio::test]
async fn save_card_and_pay_reports_a_decline_and_a_bank_check() {
    let w = world();
    let (cus, _) = w.paying(BState::PastDue).await;
    w.sim.fake.put(
        json!({"id": "pm_TEST_MASTERCARD", "object": "payment_method", "customer": cus,
        "card": {"brand": "mastercard", "last4": "4444"}}),
    );
    *w.sim.pay_error.lock().unwrap() = Some(stripe_error(
        402,
        "card_declined",
        Some("insufficient_funds"),
    ));
    let r = super::team::card_default(&w.ctx, &caller("owner"), "k1", "pm_TEST_MASTERCARD")
        .await
        .unwrap();
    assert_eq!(r.body["payment_error"]["message_key"], "insufficient_funds");
    assert_eq!(w.row(TEAM).await.state, BState::PastDue);
    *w.sim.pay_error.lock().unwrap() = Some(stripe_error(
        402,
        "invoice_payment_intent_requires_action",
        None,
    ));
    let r = super::team::card_default(&w.ctx, &caller("owner"), "k2", "pm_TEST_MASTERCARD")
        .await
        .unwrap();
    assert!(r.body["requires_action"]
        .as_str()
        .unwrap()
        .starts_with("cs_TEST_"));
}

#[tokio::test]
async fn paying_a_restricted_teams_invoice_restores_it_from_today() {
    let w = world();
    let (_, sub) = w.paying(BState::Restricted).await;
    let open = w.row(TEAM).await.open_invoice_id.unwrap();
    let r = super::team::pay_invoice(&w.ctx, &caller("owner"), "k", &open, None)
        .await
        .unwrap();
    assert_eq!(r.body["status"], "paid");
    let anchor = w
        .sim
        .writes()
        .into_iter()
        .find(|c| {
            c.1 == format!("/v1/subscriptions/{sub}")
                && c.2.iter().any(|(k, _)| k == "billing_cycle_anchor")
        })
        .expect("the period starts again today");
    assert!(anchor
        .2
        .contains(&("proration_behavior".into(), "none".into())));
    assert!(w.row(TEAM).await.checkout_lock.is_none());
}

#[tokio::test]
async fn another_teams_invoice_is_not_found() {
    let w = world();
    let (cus, sub) = w.paying(BState::Active).await;
    let inv = w.sim.invoice(&cus, &sub, TEAM, 9900, 0, false);
    let other = super::ctx::caller(&claims(OTHER, "owner"));
    super::team::ensure_customer(&w.ctx, OTHER, None)
        .await
        .unwrap();
    let id = inv["id"].as_str().unwrap();
    for e in [
        super::team::pay_intent(&w.ctx, &other, id)
            .await
            .unwrap_err(),
        super::team::invoice(&w.ctx, &other, id).await.unwrap_err(),
    ] {
        assert_eq!(e.status, 404);
    }
}

#[tokio::test]
async fn the_card_stays_while_the_plan_is_active() {
    let w = world();
    w.paying(BState::Active).await;
    let e = super::team::card_remove(&w.ctx, &caller("owner"))
        .await
        .unwrap_err();
    assert_eq!((e.status, e.code), (409, "card_needed"));
}

// ── Cancel, resume, interval (12.6, 12.9) ───────────────────────────────────

#[tokio::test]
async fn cancel_at_period_end_keeps_the_choices_and_resume_undoes_it() {
    let w = world();
    let (_, sub) = w.paying(BState::Active).await;
    let req = common::billing::api::CancelRequest {
        reason: Some("too_expensive".into()),
        comment: Some("Budget".into()),
        keep_repos: Some(vec!["REPO#acme/web".into(), "REPO#acme/api".into()]),
        keep_relay_installs: None,
    };
    let r = super::team::cancel(&w.ctx, &caller("owner"), "k", &req)
        .await
        .unwrap();
    assert_eq!(r.body["state"], "canceling");
    let call = w
        .sim
        .writes()
        .into_iter()
        .find(|c| c.1 == format!("/v1/subscriptions/{sub}"))
        .unwrap();
    assert!(call
        .2
        .contains(&("cancel_at_period_end".into(), "true".into())));
    assert!(call.2.contains(&(
        "cancellation_details[feedback]".into(),
        "too_expensive".into()
    )));
    let keep = w.table.item(TEAM, super::team::CANCEL_KEEP_SK).unwrap();
    assert_eq!(keep["repos"], json!(["REPO#acme/web", "REPO#acme/api"]));
    assert_eq!(
        w.row(TEAM).await.cancel_reason.as_deref(),
        Some("too_expensive")
    );
    assert!(w.effects.sent().contains(&"cancel_scheduled".to_string()));
    let r = super::team::resume(&w.ctx, &caller("owner"), "k2")
        .await
        .unwrap();
    assert_eq!(r.body["state"], "active");
    assert!(w.table.item(TEAM, super::team::CANCEL_KEEP_SK).is_none());
}

#[tokio::test]
async fn cancel_keeping_relay_installs_is_a_schedule_step() {
    let w = world();
    w.paying(BState::Active).await;
    w.relay_installs(&["inst1", "inst2"]).await;
    let req = common::billing::api::CancelRequest {
        keep_relay_installs: Some(vec!["inst1".into(), "inst2".into()]),
        ..Default::default()
    };
    super::team::cancel(&w.ctx, &caller("owner"), "k", &req)
        .await
        .unwrap();
    let update = w
        .sim
        .writes()
        .into_iter()
        .find(|c| c.1.starts_with("/v1/subscription_schedules/") && !c.1.ends_with("/release"))
        .expect("the schedule's next step");
    assert!(update.2.contains(&(
        "phases[1][items][0][price]".into(),
        "price_TEST_RELAY_MONTH".into()
    )));
    assert!(update
        .2
        .contains(&("phases[1][items][0][quantity]".into(), "2".into())));
    let kept = w.table.item(TEAM, super::ctx::RELAY_KEEP_SK).unwrap();
    assert_eq!(kept["installs"], json!(["inst1", "inst2"]));
}

#[tokio::test]
async fn monthly_to_annual_now_and_annual_to_monthly_at_the_term_end() {
    let w = world();
    let (_, sub) = w.paying(BState::Active).await;
    let preview = super::team::interval_preview(&w.ctx, &caller("owner"), Interval::Year)
        .await
        .unwrap();
    super::team::interval(
        &w.ctx,
        &caller("owner"),
        "k",
        Interval::Year,
        Some(preview.today),
    )
    .await
    .unwrap();
    let call = w
        .sim
        .writes()
        .into_iter()
        .rev()
        .find(|c| c.1 == format!("/v1/subscriptions/{sub}"))
        .unwrap();
    for p in [
        ("items[0][price]", "price_TEST_TEAM_YEAR"),
        ("proration_behavior", "always_invoice"),
        ("billing_cycle_anchor", "now"),
        ("payment_behavior", "pending_if_incomplete"),
    ] {
        assert!(call.2.contains(&(p.0.into(), p.1.into())), "{p:?}");
    }
    assert_eq!(w.row(TEAM).await.interval, Some(Interval::Year));
    assert!(w.row(TEAM).await.checkout_lock.is_none());
    super::team::interval(&w.ctx, &caller("owner"), "k2", Interval::Month, None)
        .await
        .unwrap();
    let step = w
        .sim
        .writes()
        .into_iter()
        .find(|c| c.1.starts_with("/v1/subscription_schedules/"))
        .unwrap();
    assert!(step.2.contains(&(
        "phases[1][items][0][price]".into(),
        "price_TEST_TEAM_MONTH".into()
    )));
}

// ── Invoices ────────────────────────────────────────────────────────────────

#[tokio::test]
async fn invoice_copies_go_only_to_the_team_and_five_a_day() {
    let w = world();
    let (cus, sub) = w.paying(BState::Active).await;
    let inv = w.sim.invoice(&cus, &sub, TEAM, 9900, 0, true);
    let id = inv["id"].as_str().unwrap();
    let e = super::team::send_invoice(
        &w.ctx,
        &caller("owner"),
        id,
        Some("someone@elsewhere.example.org"),
    )
    .await
    .unwrap_err();
    assert_eq!(e.code, "recipient_not_allowed");
    for _ in 0..5 {
        let r = super::team::send_invoice(&w.ctx, &caller("owner"), id, Some("sam@example.com"))
            .await
            .unwrap();
        assert_eq!(r.status, 204);
    }
    let e = super::team::send_invoice(&w.ctx, &caller("owner"), id, None)
        .await
        .unwrap_err();
    assert_eq!(e.code, "too_many_sends");
    assert_eq!(
        w.effects
            .sent()
            .iter()
            .filter(|s| *s == "invoice_copy")
            .count(),
        5
    );
}

#[tokio::test]
async fn the_invoice_list_and_the_archive() {
    let w = world();
    w.paying(BState::Active).await;
    let list = super::team::invoices(&w.ctx, &caller("owner"), None)
        .await
        .unwrap();
    assert!(!list.invoices.is_empty());
    assert_eq!(list.invoices[0].status_chip, "paid");
    // Fresh cache: the second read makes no Stripe call.
    let before = w.sim.calls().len();
    let again = super::team::invoices(&w.ctx, &caller("owner"), None)
        .await
        .unwrap();
    assert_eq!(again.invoices.len(), list.invoices.len());
    assert_eq!(w.sim.calls().len(), before);
    let a = super::team::archive(&w.ctx, &caller("owner"))
        .await
        .unwrap();
    assert!(a["url"].as_str().unwrap().contains("/archive/"));
    assert_eq!(w.dir.objects.lock().unwrap().len(), 1);
}

#[test]
fn the_archive_is_a_zip_with_one_file_per_invoice() {
    let z = super::team::zip_files(&[
        ("ACME-0001.pdf".into(), b"a".to_vec()),
        ("ACME-0001.pdf".into(), b"b".to_vec()),
    ])
    .unwrap();
    let r = zip::ZipArchive::new(std::io::Cursor::new(z)).unwrap();
    assert_eq!(r.len(), 2);
}

#[tokio::test]
async fn details_change_the_customer_and_email_both_addresses() {
    let w = world();
    w.paying(BState::Active).await;
    let req = common::billing::api::DetailsRequest {
        billing_email: Some("finance@example.com".into()),
        ..Default::default()
    };
    let r = super::team::details(&w.ctx, &caller("owner"), "k", &req)
        .await
        .unwrap();
    assert_eq!(r.body["billing_email"], "finance@example.com");
    assert!(w
        .effects
        .sent()
        .contains(&"billing_email_changed".to_string()));
    let e = super::team::add_tax(
        &w.ctx,
        &caller("owner"),
        "k2",
        &common::billing::api::TaxIdInput {
            kind: "eu_vat".into(),
            value: "DEBAD".into(),
        },
    )
    .await
    .unwrap_err();
    assert_eq!((e.status, e.code), (422, "tax_id_invalid"));
}

// ── Staff (15.3) ────────────────────────────────────────────────────────────

#[test]
fn money_actions_need_a_fresh_second_factor() {
    use crate::auth::jwt::SignInProof;
    use crate::routes::billing_admin::fresh_second_factor;
    let c = claims(TEAM, "owner");
    let now = 1_800_000_000u64;
    let mut p = SignInProof::new(true, "password");
    p.auth_time = Some(now - 60);
    assert!(fresh_second_factor(&c, Some(&p), now).is_ok());
    p.auth_time = Some(now - 16 * 60);
    assert_eq!(
        fresh_second_factor(&c, Some(&p), now).unwrap_err().code,
        "step_up_required"
    );
    let no_mfa = SignInProof::new(false, "password");
    assert!(fresh_second_factor(&c, Some(&no_mfa), now).is_err());
    assert!(fresh_second_factor(&c, None, now).is_err());
    // Every staff action that changes anything: only the list and the
    // reconcile (which changes nothing by itself) go without.
    for (_, _, h) in crate::routes::billing_admin::ROUTES {
        let free = matches!(
            *h,
            "billing_admin::list_teams"
                | "billing_admin::get_team"
                | "billing_admin::list_installs"
                | "billing_admin::reconcile_team"
        );
        assert_eq!(
            crate::routes::billing_admin::STEP_UP.contains(h),
            !free,
            "{h}"
        );
    }
    for h in crate::routes::billing_admin::STEP_UP {
        let name = h.trim_start_matches("billing_admin::");
        let src = include_str!("../billing_admin.rs");
        let start = src.find(&format!("pub async fn {name}(")).unwrap();
        let body = &src[start..start + src[start..].find("\n}\n").unwrap()];
        assert!(body.contains("step_up_or!"), "{h} takes no second factor");
    }
}

#[tokio::test]
async fn staff_refunds_are_capped_and_internal_teams_get_no_more_stripe_calls() {
    use crate::routes::billing_admin as s;
    let w = world();
    let (_, sub) = w.paying(BState::Active).await;
    let inv = w.sim.fake.object(&sub).unwrap()["latest_invoice"]["id"]
        .as_str()
        .unwrap()
        .to_string();
    let e = s::staff_refund(
        &w.ctx,
        TEAM,
        "staff@example.com",
        "k",
        &s::RefundStaffRequest {
            invoice_id: inv.clone(),
            amount: Some(10_000),
            reason: Some("Asked within 14 days".into()),
            cancel_now: false,
        },
    )
    .await
    .unwrap_err();
    assert_eq!(e.code, "refund_too_large");
    let e = s::staff_refund(
        &w.ctx,
        TEAM,
        "staff@example.com",
        "k",
        &s::RefundStaffRequest {
            invoice_id: inv.clone(),
            amount: None,
            reason: None,
            cancel_now: false,
        },
    )
    .await
    .unwrap_err();
    assert_eq!(e.code, "reason_required");
    let r = s::staff_refund(
        &w.ctx,
        TEAM,
        "staff@example.com",
        "k",
        &s::RefundStaffRequest {
            invoice_id: inv,
            amount: Some(4000),
            reason: Some("Make-good".into()),
            cancel_now: false,
        },
    )
    .await
    .unwrap();
    assert_eq!(r.body["amount"], 4000);
    assert_eq!(w.table.query(s::STAFF_AUDIT_PK, "").await.unwrap().len(), 1);

    s::staff_internal(
        &w.ctx,
        TEAM,
        "staff@example.com",
        &s::InternalRequest {
            internal: true,
            reason: Some("Design partner".into()),
        },
    )
    .await
    .unwrap();
    assert_eq!(w.sim.fake.object(&sub).unwrap()["status"], "canceled");
    let row = w.row(TEAM).await;
    assert!(row.internal && row.state == BState::Internal);
    let before = w.sim.calls().len();
    let _ = super::team::cancel(&w.ctx, &caller("owner"), "k9", &Default::default()).await;
    let _ = super::team::card_setup(&w.ctx, &caller("owner"), "k9").await;
    assert_eq!(
        w.sim.calls().len(),
        before,
        "an internal team reached Stripe"
    );
    s::staff_internal(
        &w.ctx,
        TEAM,
        "staff@example.com",
        &s::InternalRequest {
            internal: false,
            reason: Some("Partnership ended".into()),
        },
    )
    .await
    .unwrap();
    assert_eq!(w.row(TEAM).await.state, BState::Free);
    assert!(w
        .effects
        .sent()
        .contains(&"plan_changed_by_staff".to_string()));
}

#[tokio::test]
async fn restore_from_payment_deletes_the_refund_due() {
    use crate::routes::billing_admin as s;
    let w = world();
    let (cus, sub) = w.paying(BState::Active).await;
    let paid = w.sim.invoice(&cus, &sub, TEAM, 9900, 0, true);
    let id = paid["id"].as_str().unwrap().to_string();
    super::team::end_now(&w.ctx, &w.row(TEAM).await, "test")
        .await
        .unwrap();
    w.ctx
        .reconciler()
        .reconcile_and_drain(TEAM, &common::billing::reconcile::Reason::new("test"))
        .await
        .unwrap();
    assert_eq!(w.row(TEAM).await.state, BState::Free);
    let due_sk = common::billing::events::refund_due_sk(TEAM, &id);
    let item = json!({"pk": common::billing::events::REFUND_DUE_PK, "sk": due_sk,
        "due_at": NOW, "team_id": TEAM, "invoice_id": id, "amount": 9900});
    w.table
        .put(
            item.as_object().unwrap().clone(),
            common::billing::store::Cond::Any,
        )
        .await
        .unwrap();
    s::staff_restore_from_payment(
        &w.ctx,
        TEAM,
        "staff@example.com",
        "k",
        &s::InvoiceRef {
            invoice_id: id,
            reason: Some("Customer paid late".into()),
        },
    )
    .await
    .unwrap();
    assert!(w
        .table
        .item(common::billing::events::REFUND_DUE_PK, &due_sk)
        .is_none());
    assert!(w
        .sim
        .writes()
        .iter()
        .any(|c| c.1.ends_with("/balance_transactions")
            && c.2.contains(&("amount".into(), "-9900".into()))));
    assert_eq!(w.row(TEAM).await.state, BState::Active);
}

#[tokio::test]
async fn clear_dispute_resumes_collection() {
    use crate::routes::billing_admin as s;
    let w = world();
    let (_, sub) = w.paying(BState::Active).await;
    let mut row = w.row(TEAM).await;
    row.dispute_block = true;
    row.dispute_id = Some("dp_TEST_1".into());
    row.state = BState::Disputed;
    row.version += 1;
    w.put_row(row).await;
    s::staff_clear_dispute(
        &w.ctx,
        TEAM,
        "staff@example.com",
        &s::NoteRequest {
            note: Some("Won".into()),
        },
    )
    .await
    .unwrap();
    assert!(w
        .sim
        .writes()
        .iter()
        .any(|c| c.1 == format!("/v1/subscriptions/{sub}")
            && c.2.contains(&("pause_collection".into(), String::new()))));
    let row = w.row(TEAM).await;
    assert!(!row.dispute_block);
    assert_eq!(row.state, BState::Active);
}

#[tokio::test]
async fn the_config_and_status_reads() {
    let w = world();
    let c = super::team::config(&w.ctx).await.unwrap();
    assert_eq!(c.prices.team_month.amount, 9900);
    assert_eq!(c.prices.team_year.interval, Interval::Year);
    assert_eq!(c.mode, StripeMode::Test);
    // Billing stays out of customers' sight until the flag is on (19.1).
    assert!(!c.enforced);
    let flags = json!({"pk": common::billing::types::FLAGS_PK, "sk": common::billing::types::FLAGS_SK, "enforced": true});
    w.ctx
        .table
        .put(flags.as_object().unwrap().clone(), store::Cond::Any)
        .await
        .unwrap();
    assert!(super::team::config(&w.ctx).await.unwrap().enforced);
    let u = super::team::usage(&w.ctx, &caller("owner"), None)
        .await
        .unwrap();
    assert_eq!(u.month, "2026-12");
    assert_eq!(u.resets_at, "2027-01-01T00:00:00Z");
    assert_eq!(u.used.repos, 3);
    assert!(
        super::team::usage(&w.ctx, &caller("owner"), Some("12/2026"))
            .await
            .is_err()
    );
}

// ── Review fixes ────────────────────────────────────────────────────────────

/// One admin, two tabs: two Idempotency-Keys are two attempts; the second
/// is refused and Stripe holds one subscription.
#[tokio::test]
async fn two_tabs_of_one_admin_make_one_subscription() {
    let w = world();
    let owner = caller("owner");
    let a = super::team::subscribe(&w.ctx, &owner, "tab-a", sub_req(9900, None), None);
    let b = super::team::subscribe(&w.ctx, &owner, "tab-b", sub_req(9900, None), None);
    let (a, b) = tokio::join!(a, b);
    let busy = [&a, &b]
        .iter()
        .filter(|r| r.as_ref().is_err_and(|e| e.code == "checkout_in_progress"))
        .count();
    assert_eq!(busy, 1, "{a:?} {b:?}");
    assert_eq!(w.sim.count(SMethod::Post, "/v1/subscriptions"), 1);
}

/// Stripe made the subscription, then a later step failed: the lease
/// stays with that request, another is refused, and the same request
/// again reuses the attempt.
#[tokio::test]
async fn a_failure_after_stripe_made_the_subscription_keeps_the_lease() {
    let w = world();
    // The reconcile after the create lists the customer's subscriptions.
    w.sim
        .fail
        .lock()
        .unwrap()
        .push((SMethod::Get, "/v1/subscriptions".into(), 3));
    let e = super::team::subscribe(&w.ctx, &caller("owner"), "k", sub_req(9900, None), None)
        .await
        .unwrap_err();
    assert_eq!(e.status, 503, "{e:?}");
    assert_eq!(w.row(TEAM).await.checkout_lock.as_deref(), Some("k"));
    let other = super::team::subscribe(
        &w.ctx,
        &caller("admin"),
        "k-other",
        sub_req(9900, None),
        None,
    )
    .await
    .unwrap_err();
    assert_eq!(other.code, "checkout_in_progress");
    let again = super::team::subscribe(&w.ctx, &caller("owner"), "k", sub_req(9900, None), None)
        .await
        .unwrap();
    assert_eq!(again.body["status"], "requires_confirmation");
    assert_eq!(w.sim.count(SMethod::Post, "/v1/subscriptions"), 1);
}

/// The attempt Stripe holds is live already (an earlier request went
/// through): refused, never a second subscription.
#[tokio::test]
async fn a_live_attempt_on_record_refuses_a_new_subscription() {
    let w = world();
    w.paying(BState::Active).await;
    // The row hasn't caught up yet (a race with the first request).
    let mut row = w.row(TEAM).await;
    row.state = BState::Free;
    row.plan = common::billing::Plan::Free;
    row.version += 1;
    w.put_row(row).await;
    let before = w.sim.count(SMethod::Post, "/v1/subscriptions");
    let e = super::team::subscribe(
        &w.ctx,
        &caller("owner"),
        "k-late",
        sub_req(9900, Some("pm_TEST_VISA")),
        None,
    )
    .await
    .unwrap_err();
    assert_eq!(e.code, "wrong_state");
    assert_eq!(w.sim.count(SMethod::Post, "/v1/subscriptions"), before);
}

/// A saved card is charged only after the total is checked: a New York
/// address changes it, so nothing is paid.
#[tokio::test]
async fn a_saved_card_is_never_charged_a_changed_total() {
    let w = world();
    let cus = super::team::ensure_customer(&w.ctx, TEAM, None)
        .await
        .unwrap()
        .stripe_customer_id
        .unwrap();
    w.sim.fake.put(
        json!({"id": "pm_TEST_VISA", "object": "payment_method", "customer": cus,
        "card": {"brand": "visa", "last4": "4242"}}),
    );
    let mut req = sub_req(9900, Some("pm_TEST_VISA"));
    req.address = address("NY", "US");
    let e = super::team::subscribe(&w.ctx, &caller("owner"), "k", req, None)
        .await
        .unwrap_err();
    assert_eq!(e.code, "total_changed");
    assert!(!w
        .sim
        .calls()
        .iter()
        .any(|c| c.1.starts_with("/v1/invoices/") && c.1.ends_with("/pay")));
    // Every subscription starts incomplete, a saved card or not.
    let create = w
        .sim
        .calls()
        .into_iter()
        .find(|c| c.0 == SMethod::Post && c.1 == "/v1/subscriptions")
        .unwrap();
    assert!(create
        .2
        .contains(&("payment_behavior".into(), "default_incomplete".into())));
    assert!(!create.2.iter().any(|(k, _)| k == "default_payment_method"));
}

/// The preview prices the team's own customer when it has one, and no
/// preview carries an idempotency key (Stripe would replay an old answer).
#[tokio::test]
async fn previews_use_the_customer_and_no_idempotency_key() {
    let w = world();
    let (cus, _) = w.paying(BState::Active).await;
    let req = common::billing::api::PreviewRequest {
        interval: Interval::Month,
        address: Some(address("CA", "US")),
        tax_id: None,
    };
    super::team::preview(&w.ctx, &caller("owner"), &req)
        .await
        .unwrap();
    super::team::interval_preview(&w.ctx, &caller("owner"), Interval::Year)
        .await
        .unwrap();
    let previews: Vec<_> = w
        .sim
        .keys
        .lock()
        .unwrap()
        .iter()
        .filter(|(p, _)| p == "/v1/invoices/create_preview")
        .cloned()
        .collect();
    assert_eq!(previews.len(), 2);
    assert!(previews.iter().all(|(_, k)| k.is_none()), "{previews:?}");
    let first = w
        .sim
        .calls()
        .into_iter()
        .find(|c| c.1 == "/v1/invoices/create_preview")
        .unwrap();
    assert!(first.2.contains(&("customer".into(), cus)));
}

/// Monthly to annual checks the total the person saw before charging.
#[tokio::test]
async fn monthly_to_annual_refuses_a_total_the_person_didnt_see() {
    let w = world();
    let (_, sub) = w.paying(BState::Active).await;
    let e = super::team::interval(&w.ctx, &caller("owner"), "k", Interval::Year, None)
        .await
        .unwrap_err();
    assert_eq!(e.code, "expected_total_required");
    let e = super::team::interval(&w.ctx, &caller("owner"), "k", Interval::Year, Some(1))
        .await
        .unwrap_err();
    assert_eq!(e.code, "total_changed");
    assert!(!w
        .sim
        .writes()
        .iter()
        .any(|c| c.1 == format!("/v1/subscriptions/{sub}")
            && c.2.iter().any(|(k, _)| k == "billing_cycle_anchor")));
}

/// Annual with a move to monthly scheduled, then "annual" again: the
/// schedule goes, and nothing is billed again.
#[tokio::test]
async fn undoing_a_scheduled_move_to_monthly_bills_nothing() {
    let w = world();
    let (_, sub) = w.paying(BState::Active).await;
    let preview = super::team::interval_preview(&w.ctx, &caller("owner"), Interval::Year)
        .await
        .unwrap();
    super::team::interval(
        &w.ctx,
        &caller("owner"),
        "k1",
        Interval::Year,
        Some(preview.today),
    )
    .await
    .unwrap();
    super::team::interval(&w.ctx, &caller("owner"), "k2", Interval::Month, None)
        .await
        .unwrap();
    let row = w.row(TEAM).await;
    assert_eq!(
        (row.interval, row.scheduled_interval),
        (Some(Interval::Year), Some(Interval::Month))
    );
    let anchors = |w: &World| {
        w.sim
            .writes()
            .iter()
            .filter(|c| {
                c.1 == format!("/v1/subscriptions/{sub}")
                    && c.2.iter().any(|(k, _)| k == "billing_cycle_anchor")
            })
            .count()
    };
    let before = anchors(&w);
    super::team::interval(&w.ctx, &caller("owner"), "k3", Interval::Year, None)
        .await
        .unwrap();
    assert_eq!(anchors(&w), before, "an annual plan was billed again");
    assert!(w.sim.calls().iter().any(|c| c.1.ends_with("/release")));
    assert_eq!(w.row(TEAM).await.scheduled_interval, None);
}

/// Paying a paused team's invoice, then a failure before the new period
/// started: the retry starts it instead of answering 409.
#[tokio::test]
async fn a_restore_interrupted_after_the_payment_finishes_on_retry() {
    let w = world();
    let (_, sub) = w.paying(BState::Restricted).await;
    let open = w.row(TEAM).await.open_invoice_id.unwrap();
    w.sim
        .fail
        .lock()
        .unwrap()
        .push((SMethod::Post, format!("/v1/subscriptions/{sub}"), 3));
    let e = super::team::pay_invoice(&w.ctx, &caller("owner"), "k1", &open, None)
        .await
        .unwrap_err();
    assert_eq!(e.status, 503);
    assert_eq!(w.sim.fake.object(&open).unwrap()["status"], "paid");
    let r = super::team::pay_invoice(&w.ctx, &caller("owner"), "k2", &open, None)
        .await
        .unwrap();
    assert_eq!(r.body["status"], "paid");
    assert!(w
        .sim
        .writes()
        .iter()
        .any(|c| c.1 == format!("/v1/subscriptions/{sub}")
            && c.2.contains(&("billing_cycle_anchor".into(), "now".into()))));
}

/// Restore from a payment only for a Free team whose subscription ended.
#[tokio::test]
async fn restore_from_payment_refuses_a_team_with_a_live_subscription() {
    use crate::routes::billing_admin as s;
    let w = world();
    let (cus, sub) = w.paying(BState::Restricted).await;
    let paid = w.sim.invoice(&cus, &sub, TEAM, 9900, 0, true);
    let before = w.sim.count(SMethod::Post, "/v1/subscriptions");
    let e = s::staff_restore_from_payment(
        &w.ctx,
        TEAM,
        "staff@example.com",
        "k",
        &s::InvoiceRef {
            invoice_id: paid["id"].as_str().unwrap().into(),
            reason: Some("Customer paid late".into()),
        },
    )
    .await
    .unwrap_err();
    assert_eq!(e.code, "wrong_state");
    assert_eq!(w.sim.count(SMethod::Post, "/v1/subscriptions"), before);
    assert!(!w
        .sim
        .calls()
        .iter()
        .any(|c| c.1.ends_with("/balance_transactions")));
}

/// The cancel dialog keeps only the team's own installs and repositories,
/// each once, and no more repositories than Free allows.
#[tokio::test]
async fn cancel_keeps_only_the_teams_own_installs_and_repositories() {
    let w = world();
    w.paying(BState::Active).await;
    w.relay_installs(&["inst1"]).await;
    let ask = |installs: Vec<&str>, repos: Vec<&str>| common::billing::api::CancelRequest {
        keep_relay_installs: Some(installs.into_iter().map(String::from).collect()),
        keep_repos: Some(repos.into_iter().map(String::from).collect()),
        ..Default::default()
    };
    let e = super::team::cancel(
        &w.ctx,
        &caller("owner"),
        "k1",
        &ask(vec!["inst-of-another-team"], vec![]),
    )
    .await
    .unwrap_err();
    assert_eq!(e.code, "unknown_install");
    let e = super::team::cancel(
        &w.ctx,
        &caller("owner"),
        "k2",
        &ask(vec![], vec!["REPO#globex/site"]),
    )
    .await
    .unwrap_err();
    assert_eq!(e.code, "unknown_repo");
    let e = super::team::cancel(
        &w.ctx,
        &caller("owner"),
        "k3",
        &ask(
            vec![],
            vec!["REPO#acme/web", "REPO#acme/api", "REPO#acme/docs"],
        ),
    )
    .await
    .unwrap_err();
    assert_eq!(e.code, "too_many_repos");
    super::team::cancel(
        &w.ctx,
        &caller("owner"),
        "k4",
        &ask(
            vec!["inst1", "HYBRID#inst1"],
            vec!["REPO#acme/web", "REPO#acme/web"],
        ),
    )
    .await
    .unwrap();
    let keep = w.table.item(TEAM, super::team::CANCEL_KEEP_SK).unwrap();
    assert_eq!(keep["relay_installs"], json!(["inst1"]));
    assert_eq!(keep["repos"], json!(["REPO#acme/web"]));
    assert_eq!(
        w.table.item(TEAM, super::ctx::RELAY_KEEP_SK).unwrap()["installs"],
        json!(["inst1"])
    );
}

/// An invoice file's address never reaches a log line.
#[test]
fn the_archive_never_logs_a_file_address() {
    let team = include_str!("../../../../common/src/billing/routes/team.rs");
    let i = team.find("invoice file not fetched").unwrap();
    let line = &team[team[..i].rfind('\n').unwrap()..i];
    assert!(!line.contains("%e"), "{line}");
    let live = include_str!("ctx.rs");
    assert!(live.matches("without_url()").count() >= 2);
}

// ── Relay routes (task 3): review findings ─────────────────────────────────

mod relay_routes {
    use super::*;
    use common::billing::api::RelaySubscribeRequest;
    use common::billing::relay::{self, RelayBill};
    use common::billing::routes::relay as routes;
    use common::billing::types::{Address, RelayState};

    async fn install(w: &World, id: &str, state: RelayState) {
        let mut row = RelayBill::new(id, state);
        row.billing_team = Some(TEAM.into());
        w.table
            .put(row.to_item(), common::billing::store::Cond::Any)
            .await
            .unwrap();
    }

    fn req(id: &str) -> RelaySubscribeRequest {
        RelaySubscribeRequest {
            install_id: id.into(),
            interval: Interval::Month,
            expected_total: 1900,
            billing_name: "Acme".into(),
            billing_email: "billing@example.com".into(),
            address: Address {
                line1: Some("1 Main St".into()),
                line2: None,
                city: Some("Springfield".into()),
                state: Some("CA".into()),
                postal_code: Some("90001".into()),
                country: Some("US".into()),
            },
            tax_id: None,
        }
    }

    /// A second subscribe for an install already paid, included, owed or
    /// grandfathered is refused before any Stripe call: never a second
    /// charge.
    #[tokio::test]
    async fn subscribe_refuses_an_install_already_paid_or_free_for_good() {
        for state in [
            RelayState::Paid,
            RelayState::Included,
            RelayState::PastDue,
            RelayState::Grandfathered,
        ] {
            let w = world();
            install(&w, "i1", state).await;
            let before = w.sim.calls().len();
            let e = routes::subscribe(&w.ctx, &caller("owner"), "key-1", &req("i1"), None, None)
                .await
                .unwrap_err();
            assert_eq!((e.status, e.code), (409, "relay_already_paid"), "{state:?}");
            assert_eq!(w.sim.calls().len(), before, "no Stripe call for {state:?}");
        }
    }

    /// Two removes at once would both read the same quantity: a remove
    /// takes the checkout lease, so one held by another request refuses it.
    #[tokio::test]
    async fn remove_takes_the_checkout_lease() {
        let w = world();
        install(&w, "i1", RelayState::Paid).await;
        let mut row = w.row(TEAM).await;
        row.checkout_lock = Some("another-request".into());
        row.checkout_lock_by = Some("Sam Ortiz".into());
        row.checkout_lock_until = Some("2026-12-12T15:20:00Z".into());
        row.version = 3;
        w.put_row(row).await;
        let e = routes::remove(&w.ctx, &caller("owner"), "key-2", "i1")
            .await
            .unwrap_err();
        assert_eq!((e.status, e.code), (409, "checkout_in_progress"));
        let r = relay::get(w.table.as_ref(), "i1").await.unwrap().unwrap();
        assert_eq!(r.state, RelayState::Paid, "nothing changed");
    }
}

// ── The relay checkout's preview ────────────────────────────────────────────

async fn relay_link(w: &World, install: &str) {
    common::billing::relay::link_to_team(
        w.table.as_ref(),
        &common::billing::NoEffects,
        install,
        TEAM,
        "USER#owner-1",
        false,
        chrono::Utc::now(),
    )
    .await
    .unwrap();
}

fn relay_preview_req(install: &str) -> common::billing::api::RelayPreviewRequest {
    common::billing::api::RelayPreviewRequest {
        install_id: install.into(),
        interval: Interval::Month,
        address: Some(address("CA", "US")),
        tax_id: None,
    }
}

#[tokio::test]
async fn the_relay_preview_shows_the_total_with_tax_before_anyone_pays() {
    let w = world();
    relay_link(&w, "inst_TEST_PREVIEW").await;
    let p = common::billing::routes::relay::preview(
        &w.ctx,
        &caller("owner"),
        &relay_preview_req("inst_TEST_PREVIEW"),
    )
    .await
    .unwrap();
    assert!(!p.included);
    assert_eq!(p.preview.subtotal, 1900);
    assert_eq!(p.preview.total, p.preview.subtotal + p.preview.tax);
    assert_eq!(p.preview.today, p.preview.total);
    assert_eq!(p.preview.then.amount, 1900);
    // A read: one create_preview, never an idempotency key, never a write
    // that charges.
    let keys: Vec<_> = w
        .sim
        .keys
        .lock()
        .unwrap()
        .iter()
        .filter(|(p, _)| p == "/v1/invoices/create_preview")
        .cloned()
        .collect();
    assert_eq!(keys.len(), 1);
    assert!(keys[0].1.is_none());
    let call = w
        .sim
        .calls()
        .into_iter()
        .find(|c| c.1 == "/v1/invoices/create_preview")
        .unwrap();
    assert!(call.2.contains(&(
        "subscription_details[items][0][price]".into(),
        "price_TEST_RELAY_MONTH".into()
    )));
    assert!(!w
        .sim
        .writes()
        .iter()
        .any(|c| c.1.starts_with("/v1/subscriptions")));
}

#[tokio::test]
async fn the_relay_preview_never_asks_stripe_for_an_internal_team_or_an_unlinked_install() {
    let w = world();
    relay_link(&w, "inst_TEST_INTERNAL").await;
    let mut row = BillingRow::free(TEAM);
    row.internal = true;
    row.state = BState::Internal;
    w.table
        .put(store::row_to_item(&row), store::Cond::Any)
        .await
        .unwrap();
    let before = w.sim.calls().len();
    let p = common::billing::routes::relay::preview(
        &w.ctx,
        &caller("owner"),
        &relay_preview_req("inst_TEST_INTERNAL"),
    )
    .await
    .unwrap();
    assert!(p.included);
    assert_eq!(p.preview.total, 0);
    // Not this team's install: 404, nothing read from Stripe.
    let e = common::billing::routes::relay::preview(
        &w.ctx,
        &caller("owner"),
        &relay_preview_req("inst_TEST_ELSEWHERE"),
    )
    .await
    .unwrap_err();
    assert_eq!(e.code, "link_first");
    // A member can't ask.
    let e = common::billing::routes::relay::preview(
        &w.ctx,
        &caller("member"),
        &relay_preview_req("inst_TEST_INTERNAL"),
    )
    .await
    .unwrap_err();
    assert_eq!(e.status, 403);
    assert_eq!(w.sim.calls().len(), before);
}

#[tokio::test]
async fn staff_reads_show_a_team_from_our_rows_and_never_ask_stripe() {
    use crate::routes::billing_admin as s;
    let w = world();
    w.paying(BState::Active).await;
    let calls = w.sim.calls().len();
    let d = s::staff_team(&w.ctx, TEAM).await.unwrap();
    assert_eq!(w.sim.calls().len(), calls, "a staff read called Stripe");
    assert_eq!(d.plan, common::billing::types::Plan::Team);
    assert_eq!(d.state, BState::Active);
    let card = d.default_pm.as_ref().unwrap();
    assert_eq!(card.last4, "4242");
    let json = serde_json::to_value(&d).unwrap();
    // Display card fields only; never a payment method id.
    assert!(json["default_pm"].get("id").is_none());
    let cus = d.stripe.customer_id.clone().unwrap();
    assert_eq!(
        d.stripe.dashboard_url.as_deref(),
        Some(format!("https://dashboard.stripe.com/test/customers/{cus}").as_str())
    );
    assert_eq!(d.tax.exempt, "none");
    for t in &d.tax.tax_ids {
        assert!(t.value_masked.contains('\u{2022}') || t.value_masked.len() <= 4);
    }
    // An internal team: read, and still not one Stripe call.
    s::staff_internal(
        &w.ctx,
        TEAM,
        "staff@example.com",
        &s::InternalRequest {
            internal: true,
            reason: Some("Our own team".into()),
        },
    )
    .await
    .unwrap();
    let calls = w.sim.calls().len();
    let d = s::staff_team(&w.ctx, TEAM).await.unwrap();
    assert!(d.internal);
    let _ = s::staff_installs(&w.ctx).await.unwrap();
    let _ = s::staff_list(&w.ctx, &s::TeamsQuery::default())
        .await
        .unwrap();
    assert_eq!(
        w.sim.calls().len(),
        calls,
        "an internal team reached Stripe"
    );
}

#[tokio::test]
async fn staff_installs_say_which_releases_are_too_old_to_refuse() {
    use crate::routes::billing_admin as s;
    let w = world();
    let mut row = common::billing::relay::RelayBill::new(
        "inst1",
        common::billing::types::RelayState::FreeMonth,
    );
    row.free_until = Some("2027-01-10T00:00:00Z".into());
    w.table
        .put(row.to_item(), common::billing::store::Cond::Any)
        .await
        .unwrap();
    let out = s::staff_installs(&w.ctx).await.unwrap();
    assert_eq!(
        out.min_version,
        common::billing::relay::RELAY_BILLING_MIN_VERSION
    );
    assert_eq!(out.installs.len(), 1);
    let i = &out.installs[0];
    assert_eq!(i.install_id, "inst1");
    assert_eq!(i.free_until.as_deref(), Some("2027-01-10T00:00:00Z"));
    // No release on record: too old to be refused, so it is always served.
    assert!(i.too_old);
}

#[test]
fn staff_reads_are_never_reachable_by_api_keys_or_connected_apps() {
    let scopes: std::collections::BTreeSet<&'static str> = [
        crate::mcp_oauth::READ_SCOPE,
        crate::mcp_oauth::WRITE_SCOPE,
        crate::mcp_oauth::CODE_SCOPE,
        crate::mcp_oauth::KNOWLEDGE_SCOPE,
    ]
    .into_iter()
    .collect();
    for (method, _, h) in crate::routes::billing_admin::ROUTES {
        assert!(!crate::openapi::is_key_route(method, Some(h)), "{h}");
        let tools = [*h];
        assert!(
            crate::mcp_server::decide(&scopes, &tools, &Holder::builtin("owner"), Some(h)).is_err(),
            "an app reached {h}"
        );
    }
}

#[test]
fn a_coupon_reads_as_plain_words() {
    use crate::routes::billing_admin::label_of_coupon;
    assert_eq!(
        label_of_coupon(
            &json!({"percent_off": 50.0, "duration": "repeating", "duration_in_months": 6})
        ),
        Some("50% off for 6 months".into())
    );
    assert_eq!(
        label_of_coupon(&json!({"amount_off": 2000, "duration": "forever"})),
        Some("$20.00 off forever".into())
    );
    assert_eq!(label_of_coupon(&json!({"duration": "once"})), None);
}

#[tokio::test]
async fn staff_events_come_from_the_teams_index_not_a_scan() {
    use crate::routes::billing_admin as s;
    let w = world();
    let mk = |id: &str, team: &str, indexed: bool| {
        let mut v = json!({"pk": format!("STRIPEEVT#{id}"), "sk": "EVT", "type": "invoice.paid",
            "received_at": "2026-12-12T15:00:00Z", "status": "done", "team_id": team, "ttl": 1});
        if indexed {
            v["gsi1pk"] = json!(common::billing::webhook::event_index_key(team));
            v["gsi1sk"] = json!("2026-12-12T15:00:00Z");
        }
        v.as_object().cloned().unwrap()
    };
    w.table
        .put(mk("evt_TEST_A", TEAM, true), store::Cond::Any)
        .await
        .unwrap();
    // A marker the index doesn't hold is never found by scanning for it.
    w.table
        .put(mk("evt_TEST_B", TEAM, false), store::Cond::Any)
        .await
        .unwrap();
    w.table
        .put(mk("evt_TEST_C", "TEAM#globex", true), store::Cond::Any)
        .await
        .unwrap();
    let d = s::staff_team(&w.ctx, TEAM).await.unwrap();
    let ids: Vec<&str> = d.events.iter().map(|e| e.id.as_str()).collect();
    assert_eq!(ids, vec!["evt_TEST_A"]);
}
