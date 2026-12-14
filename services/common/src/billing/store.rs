//! The billing table behind one small trait: items are JSON objects with
//! native DynamoDB attributes (`pk`, `sk`, `gsi1pk`, the row's fields).
//!
//! [`Dynamo`] is the `<prefix>-billing-data` table; [`Memory`] is the same
//! contract for tests, with switches that make a read panic (a self-hosted
//! install must never read it) or make the next writes fail (crash tests).

use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Mutex;

use aws_sdk_dynamodb::types::AttributeValue;
use serde_json::{Map, Number, Value};

pub type Item = Map<String, Value>;

/// What a put expects of the stored item.
#[derive(Debug, Clone, PartialEq)]
pub enum Cond {
    /// Write whatever is there.
    Any,
    /// Only when there is no item yet.
    Absent,
    /// Only when the item's `version` is this one (0: no item yet).
    Version(u64),
    /// Only when each field equals its value.
    Eq(Vec<(String, Value)>),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StoreError {
    /// The condition did not hold.
    Conflict,
    Other(String),
}

impl std::fmt::Display for StoreError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            StoreError::Conflict => write!(f, "the billing item changed meanwhile"),
            StoreError::Other(e) => write!(f, "{e}"),
        }
    }
}

/// One entry of a map attribute: `map[key]` on the item `pk`/`sk`.
#[derive(Debug, Clone, Copy)]
pub struct MapKey<'a> {
    pub pk: &'a str,
    pub sk: &'a str,
    pub map: &'a str,
    pub key: &'a str,
}

#[async_trait::async_trait]
pub trait Table: Send + Sync {
    async fn get(&self, pk: &str, sk: &str) -> Result<Option<Item>, StoreError>;
    /// Writes `item` (which carries `pk` and `sk`) when `cond` holds.
    async fn put(&self, item: Item, cond: Cond) -> Result<(), StoreError>;
    /// Items of a partition whose sort key starts with `prefix`.
    async fn query(&self, pk: &str, prefix: &str) -> Result<Vec<Item>, StoreError>;
    /// Items whose `gsi1pk` is `key`.
    async fn query_gsi1(&self, key: &str) -> Result<Vec<Item>, StoreError>;
    /// Every item whose sort key is `sk` (the daily sweep's list of rows).
    async fn scan_sk(&self, sk: &str) -> Result<Vec<Item>, StoreError>;
    /// Removes `map[key]` and adds 1 to `version`, when `map[key]` exists.
    /// `Ok(false)`: it was already gone.
    async fn remove_map_key(
        &self,
        pk: &str,
        sk: &str,
        map: &str,
        key: &str,
    ) -> Result<bool, StoreError>;
    async fn delete(&self, pk: &str, sk: &str) -> Result<(), StoreError>;
    /// Claims `map[key]` for `token` (setting `claimed_by` and `claimed_at`,
    /// adding 1 to `version`) when it exists and is unclaimed or its claim
    /// is older than `stale_before`. `Ok(false)`: gone, or someone else's.
    async fn claim_map_key(
        &self,
        at: &MapKey<'_>,
        token: &str,
        now: &str,
        stale_before: &str,
    ) -> Result<bool, StoreError>;
    /// Drops this token's claim on `map[key]` (the effect failed).
    async fn unclaim_map_key(&self, at: &MapKey<'_>, token: &str) -> Result<(), StoreError>;
}

fn key_of(item: &Item) -> Result<(String, String), StoreError> {
    let pk = item.get("pk").and_then(Value::as_str);
    let sk = item.get("sk").and_then(Value::as_str);
    match (pk, sk) {
        (Some(p), Some(s)) => Ok((p.to_string(), s.to_string())),
        _ => Err(StoreError::Other("item without pk or sk".into())),
    }
}

fn holds(existing: Option<&Item>, cond: &Cond) -> bool {
    match cond {
        Cond::Any => true,
        Cond::Absent => existing.is_none(),
        Cond::Version(0) => existing.is_none(),
        Cond::Version(v) => {
            existing
                .and_then(|i| i.get("version"))
                .and_then(Value::as_u64)
                == Some(*v)
        }
        Cond::Eq(fields) => existing
            .map(|i| fields.iter().all(|(k, v)| i.get(k) == Some(v)))
            .unwrap_or(false),
    }
}

// ── In memory (tests) ───────────────────────────────────────────────────────

#[derive(Default)]
pub struct Memory {
    items: Mutex<BTreeMap<(String, String), Item>>,
    panic_on_read: AtomicBool,
    fail_writes: AtomicUsize,
    reads: AtomicUsize,
}

impl Memory {
    pub fn new() -> Self {
        Self::default()
    }

    /// Any read panics from now on (proves a code path never reads).
    pub fn panic_on_read(&self) {
        self.panic_on_read.store(true, Ordering::SeqCst);
    }

    /// The next `n` writes fail with an error (a crash at that point).
    pub fn fail_next_writes(&self, n: usize) {
        self.fail_writes.store(n, Ordering::SeqCst);
    }

    pub fn reads(&self) -> usize {
        self.reads.load(Ordering::SeqCst)
    }

    pub fn item(&self, pk: &str, sk: &str) -> Option<Item> {
        self.lock().get(&(pk.to_string(), sk.to_string())).cloned()
    }

    pub fn all(&self) -> Vec<Item> {
        self.lock().values().cloned().collect()
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, BTreeMap<(String, String), Item>> {
        self.items.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn read(&self) {
        assert!(
            !self.panic_on_read.load(Ordering::SeqCst),
            "the billing table was read where it must not be"
        );
        self.reads.fetch_add(1, Ordering::SeqCst);
    }

    fn write(&self) -> Result<(), StoreError> {
        let left = self.fail_writes.load(Ordering::SeqCst);
        if left > 0 {
            self.fail_writes.store(left - 1, Ordering::SeqCst);
            return Err(StoreError::Other("injected write failure".into()));
        }
        Ok(())
    }
}

#[async_trait::async_trait]
impl Table for Memory {
    async fn get(&self, pk: &str, sk: &str) -> Result<Option<Item>, StoreError> {
        self.read();
        Ok(self.item(pk, sk))
    }

    async fn put(&self, item: Item, cond: Cond) -> Result<(), StoreError> {
        self.write()?;
        let key = key_of(&item)?;
        let mut items = self.lock();
        if !holds(items.get(&key), &cond) {
            return Err(StoreError::Conflict);
        }
        items.insert(key, item);
        Ok(())
    }

    async fn query(&self, pk: &str, prefix: &str) -> Result<Vec<Item>, StoreError> {
        self.read();
        Ok(self
            .lock()
            .iter()
            .filter(|((p, s), _)| p == pk && s.starts_with(prefix))
            .map(|(_, i)| i.clone())
            .collect())
    }

    async fn query_gsi1(&self, key: &str) -> Result<Vec<Item>, StoreError> {
        self.read();
        Ok(self
            .lock()
            .values()
            .filter(|i| i.get("gsi1pk").and_then(Value::as_str) == Some(key))
            .cloned()
            .collect())
    }

    async fn scan_sk(&self, sk: &str) -> Result<Vec<Item>, StoreError> {
        self.read();
        Ok(self
            .lock()
            .iter()
            .filter(|((_, s), _)| s == sk)
            .map(|(_, i)| i.clone())
            .collect())
    }

    async fn remove_map_key(
        &self,
        pk: &str,
        sk: &str,
        map: &str,
        key: &str,
    ) -> Result<bool, StoreError> {
        self.write()?;
        let mut items = self.lock();
        let Some(item) = items.get_mut(&(pk.to_string(), sk.to_string())) else {
            return Ok(false);
        };
        let removed = item
            .get_mut(map)
            .and_then(Value::as_object_mut)
            .and_then(|m| m.remove(key))
            .is_some();
        if removed {
            let v = item.get("version").and_then(Value::as_u64).unwrap_or(0);
            item.insert("version".into(), Value::from(v + 1));
        }
        Ok(removed)
    }

    async fn delete(&self, pk: &str, sk: &str) -> Result<(), StoreError> {
        self.write()?;
        self.lock().remove(&(pk.to_string(), sk.to_string()));
        Ok(())
    }

    async fn claim_map_key(
        &self,
        at: &MapKey<'_>,
        token: &str,
        now: &str,
        stale_before: &str,
    ) -> Result<bool, StoreError> {
        let MapKey { pk, sk, map, key } = *at;
        self.write()?;
        let mut items = self.lock();
        let Some(item) = items.get_mut(&(pk.to_string(), sk.to_string())) else {
            return Ok(false);
        };
        let Some(entry) = item
            .get_mut(map)
            .and_then(Value::as_object_mut)
            .and_then(|m| m.get_mut(key))
            .and_then(Value::as_object_mut)
        else {
            return Ok(false);
        };
        let free = match entry.get("claimed_at").and_then(Value::as_str) {
            None => true,
            Some(at) => at < stale_before,
        };
        if !free {
            return Ok(false);
        }
        entry.insert("claimed_by".into(), Value::String(token.into()));
        entry.insert("claimed_at".into(), Value::String(now.into()));
        let v = item.get("version").and_then(Value::as_u64).unwrap_or(0);
        item.insert("version".into(), Value::from(v + 1));
        Ok(true)
    }

    async fn unclaim_map_key(&self, at: &MapKey<'_>, token: &str) -> Result<(), StoreError> {
        let MapKey { pk, sk, map, key } = *at;
        self.write()?;
        let mut items = self.lock();
        let Some(item) = items.get_mut(&(pk.to_string(), sk.to_string())) else {
            return Ok(());
        };
        let mut changed = false;
        if let Some(entry) = item
            .get_mut(map)
            .and_then(Value::as_object_mut)
            .and_then(|m| m.get_mut(key))
            .and_then(Value::as_object_mut)
        {
            if entry.get("claimed_by").and_then(Value::as_str) == Some(token) {
                entry.remove("claimed_by");
                entry.remove("claimed_at");
                changed = true;
            }
        }
        if changed {
            let v = item.get("version").and_then(Value::as_u64).unwrap_or(0);
            item.insert("version".into(), Value::from(v + 1));
        }
        Ok(())
    }
}

// ── DynamoDB ────────────────────────────────────────────────────────────────

/// JSON to a DynamoDB attribute. Nulls are dropped by the caller.
pub fn to_av(v: &Value) -> AttributeValue {
    match v {
        Value::Null => AttributeValue::Null(true),
        Value::Bool(b) => AttributeValue::Bool(*b),
        Value::Number(n) => AttributeValue::N(n.to_string()),
        Value::String(s) => AttributeValue::S(s.clone()),
        Value::Array(a) => AttributeValue::L(a.iter().map(to_av).collect()),
        Value::Object(o) => AttributeValue::M(
            o.iter()
                .filter(|(_, v)| !v.is_null())
                .map(|(k, v)| (k.clone(), to_av(v)))
                .collect(),
        ),
    }
}

/// A DynamoDB attribute as JSON.
pub fn from_av(a: &AttributeValue) -> Value {
    match a {
        AttributeValue::Bool(b) => Value::Bool(*b),
        AttributeValue::N(n) => n
            .parse::<i64>()
            .map(Value::from)
            .ok()
            .or_else(|| {
                n.parse::<f64>()
                    .ok()
                    .and_then(Number::from_f64)
                    .map(Value::Number)
            })
            .unwrap_or(Value::Null),
        AttributeValue::S(s) => Value::String(s.clone()),
        AttributeValue::L(l) => Value::Array(l.iter().map(from_av).collect()),
        AttributeValue::M(m) => {
            Value::Object(m.iter().map(|(k, v)| (k.clone(), from_av(v))).collect())
        }
        AttributeValue::Ss(s) => Value::Array(s.iter().cloned().map(Value::String).collect()),
        _ => Value::Null,
    }
}

pub fn item_to_avs(item: &Item) -> HashMap<String, AttributeValue> {
    item.iter()
        .filter(|(_, v)| !v.is_null())
        .map(|(k, v)| (k.clone(), to_av(v)))
        .collect()
}

pub fn item_from_avs(m: &HashMap<String, AttributeValue>) -> Item {
    m.iter().map(|(k, v)| (k.clone(), from_av(v))).collect()
}

pub struct Dynamo {
    pub client: aws_sdk_dynamodb::Client,
    pub table: String,
}

fn err<E>(e: aws_sdk_dynamodb::error::SdkError<E>) -> StoreError
where
    E: aws_sdk_dynamodb::error::ProvideErrorMetadata + std::error::Error + 'static,
{
    let conditional = e
        .as_service_error()
        .and_then(|s| s.code())
        .map(|c| c == "ConditionalCheckFailedException" || c == "TransactionCanceledException")
        .unwrap_or(false);
    if conditional {
        StoreError::Conflict
    } else {
        StoreError::Other(aws_sdk_dynamodb::error::DisplayErrorContext(&e).to_string())
    }
}

impl Dynamo {
    async fn query_all(
        &self,
        index: Option<&str>,
        cond: &str,
        values: HashMap<String, AttributeValue>,
    ) -> Result<Vec<Item>, StoreError> {
        let mut out = Vec::new();
        let mut start = None;
        loop {
            let r = self
                .client
                .query()
                .table_name(&self.table)
                .set_index_name(index.map(str::to_string))
                .key_condition_expression(cond)
                .set_expression_attribute_values(Some(values.clone()))
                .set_exclusive_start_key(start.take())
                .send()
                .await
                .map_err(err)?;
            out.extend(r.items().iter().map(item_from_avs));
            match r.last_evaluated_key() {
                Some(k) if !k.is_empty() => start = Some(k.clone()),
                _ => return Ok(out),
            }
        }
    }
}

#[async_trait::async_trait]
impl Table for Dynamo {
    async fn get(&self, pk: &str, sk: &str) -> Result<Option<Item>, StoreError> {
        let out = self
            .client
            .get_item()
            .table_name(&self.table)
            .key("pk", AttributeValue::S(pk.into()))
            .key("sk", AttributeValue::S(sk.into()))
            .consistent_read(true)
            .send()
            .await
            .map_err(err)?;
        Ok(out.item().map(item_from_avs))
    }

    async fn put(&self, item: Item, cond: Cond) -> Result<(), StoreError> {
        key_of(&item)?;
        let mut req = self
            .client
            .put_item()
            .table_name(&self.table)
            .set_item(Some(item_to_avs(&item)));
        match cond {
            Cond::Any => {}
            Cond::Absent | Cond::Version(0) => {
                req = req.condition_expression("attribute_not_exists(pk)")
            }
            Cond::Version(v) => {
                req = req
                    .condition_expression("#v = :v")
                    .expression_attribute_names("#v", "version")
                    .expression_attribute_values(":v", AttributeValue::N(v.to_string()))
            }
            Cond::Eq(fields) => {
                let mut parts = Vec::new();
                for (i, (k, v)) in fields.iter().enumerate() {
                    parts.push(format!("#c{i} = :c{i}"));
                    req = req
                        .expression_attribute_names(format!("#c{i}"), k)
                        .expression_attribute_values(format!(":c{i}"), to_av(v));
                }
                req = req.condition_expression(parts.join(" AND "));
            }
        }
        req.send().await.map(|_| ()).map_err(err)
    }

    async fn query(&self, pk: &str, prefix: &str) -> Result<Vec<Item>, StoreError> {
        let mut values = HashMap::from([(":p".to_string(), AttributeValue::S(pk.into()))]);
        let cond = if prefix.is_empty() {
            "pk = :p"
        } else {
            values.insert(":s".into(), AttributeValue::S(prefix.into()));
            "pk = :p AND begins_with(sk, :s)"
        };
        self.query_all(None, cond, values).await
    }

    async fn query_gsi1(&self, key: &str) -> Result<Vec<Item>, StoreError> {
        let values = HashMap::from([(":g".to_string(), AttributeValue::S(key.into()))]);
        self.query_all(Some("gsi1"), "gsi1pk = :g", values).await
    }

    async fn scan_sk(&self, sk: &str) -> Result<Vec<Item>, StoreError> {
        let mut out = Vec::new();
        let mut start = None;
        loop {
            let r = self
                .client
                .scan()
                .table_name(&self.table)
                .filter_expression("sk = :s")
                .expression_attribute_values(":s", AttributeValue::S(sk.into()))
                .set_exclusive_start_key(start.take())
                .send()
                .await
                .map_err(err)?;
            out.extend(r.items().iter().map(item_from_avs));
            match r.last_evaluated_key() {
                Some(k) if !k.is_empty() => start = Some(k.clone()),
                _ => return Ok(out),
            }
        }
    }

    async fn remove_map_key(
        &self,
        pk: &str,
        sk: &str,
        map: &str,
        key: &str,
    ) -> Result<bool, StoreError> {
        let r = self
            .client
            .update_item()
            .table_name(&self.table)
            .key("pk", AttributeValue::S(pk.into()))
            .key("sk", AttributeValue::S(sk.into()))
            .update_expression("REMOVE #m.#k ADD #v :one")
            .condition_expression("attribute_exists(#m.#k)")
            .expression_attribute_names("#m", map)
            .expression_attribute_names("#k", key)
            .expression_attribute_names("#v", "version")
            .expression_attribute_values(":one", AttributeValue::N("1".into()))
            .send()
            .await;
        match r {
            Ok(_) => Ok(true),
            Err(e) => match err(e) {
                StoreError::Conflict => Ok(false),
                other => Err(other),
            },
        }
    }

    async fn claim_map_key(
        &self,
        at: &MapKey<'_>,
        token: &str,
        now: &str,
        stale_before: &str,
    ) -> Result<bool, StoreError> {
        let MapKey { pk, sk, map, key } = *at;
        let r = self
            .client
            .update_item()
            .table_name(&self.table)
            .key("pk", AttributeValue::S(pk.into()))
            .key("sk", AttributeValue::S(sk.into()))
            .update_expression("SET #m.#k.#cb = :t, #m.#k.#ca = :n ADD #v :one")
            .condition_expression(
                "attribute_exists(#m.#k) AND (attribute_not_exists(#m.#k.#ca) OR #m.#k.#ca < :stale)",
            )
            .expression_attribute_names("#m", map)
            .expression_attribute_names("#k", key)
            .expression_attribute_names("#cb", "claimed_by")
            .expression_attribute_names("#ca", "claimed_at")
            .expression_attribute_names("#v", "version")
            .expression_attribute_values(":t", AttributeValue::S(token.into()))
            .expression_attribute_values(":n", AttributeValue::S(now.into()))
            .expression_attribute_values(":stale", AttributeValue::S(stale_before.into()))
            .expression_attribute_values(":one", AttributeValue::N("1".into()))
            .send()
            .await;
        match r {
            Ok(_) => Ok(true),
            Err(e) => match err(e) {
                StoreError::Conflict => Ok(false),
                other => Err(other),
            },
        }
    }

    async fn unclaim_map_key(&self, at: &MapKey<'_>, token: &str) -> Result<(), StoreError> {
        let MapKey { pk, sk, map, key } = *at;
        let r = self
            .client
            .update_item()
            .table_name(&self.table)
            .key("pk", AttributeValue::S(pk.into()))
            .key("sk", AttributeValue::S(sk.into()))
            .update_expression("REMOVE #m.#k.#cb, #m.#k.#ca ADD #v :one")
            .condition_expression("#m.#k.#cb = :t")
            .expression_attribute_names("#m", map)
            .expression_attribute_names("#k", key)
            .expression_attribute_names("#cb", "claimed_by")
            .expression_attribute_names("#ca", "claimed_at")
            .expression_attribute_names("#v", "version")
            .expression_attribute_values(":t", AttributeValue::S(token.into()))
            .expression_attribute_values(":one", AttributeValue::N("1".into()))
            .send()
            .await;
        match r {
            Ok(_) => Ok(()),
            Err(e) => match err(e) {
                StoreError::Conflict => Ok(()),
                other => Err(other),
            },
        }
    }

    async fn delete(&self, pk: &str, sk: &str) -> Result<(), StoreError> {
        self.client
            .delete_item()
            .table_name(&self.table)
            .key("pk", AttributeValue::S(pk.into()))
            .key("sk", AttributeValue::S(sk.into()))
            .send()
            .await
            .map(|_| ())
            .map_err(err)
    }
}

// ── Typed rows over the table ───────────────────────────────────────────────

use super::types::{BillingFlags, BillingRow, BILLING_SK, FLAGS_PK, FLAGS_SK};

/// The billing row as an item: its fields, `sk`, and `gsi1pk` when it has a
/// Stripe customer.
pub fn row_to_item(row: &BillingRow) -> Item {
    let mut item = match serde_json::to_value(row) {
        Ok(Value::Object(m)) => m,
        _ => Map::new(),
    };
    item.insert("sk".into(), Value::String(BILLING_SK.into()));
    // The index has a sort key: an item without one isn't in it.
    if let Some(g) = row.gsi1pk() {
        item.insert("gsi1pk".into(), Value::String(g));
        item.insert("gsi1sk".into(), Value::String(BILLING_SK.into()));
    }
    item
}

pub fn row_from_item(item: &Item) -> Result<BillingRow, StoreError> {
    serde_json::from_value(Value::Object(item.clone()))
        .map_err(|e| StoreError::Other(format!("billing row: {e}")))
}

/// The team's billing row, if it has one.
pub async fn get_row(t: &dyn Table, team: &str) -> Result<Option<BillingRow>, StoreError> {
    match t.get(team, BILLING_SK).await? {
        Some(i) => row_from_item(&i).map(Some),
        None => Ok(None),
    }
}

/// Writes the row when the stored one is still at `expected` (0: none yet).
pub async fn put_row(t: &dyn Table, row: &BillingRow, expected: u64) -> Result<(), StoreError> {
    t.put(row_to_item(row), Cond::Version(expected)).await
}

/// The staff flags (defaults when the row is missing or unreadable fields).
pub async fn get_flags(t: &dyn Table) -> Result<BillingFlags, StoreError> {
    match t.get(FLAGS_PK, FLAGS_SK).await? {
        Some(i) => Ok(serde_json::from_value(Value::Object(i)).unwrap_or_default()),
        None => Ok(BillingFlags::default()),
    }
}

/// The team that owns a Stripe customer (`gsi1`).
pub async fn team_for_customer(
    t: &dyn Table,
    customer: &str,
) -> Result<Option<String>, StoreError> {
    let key = format!("{}{customer}", super::types::CUSTOMER_INDEX_PREFIX);
    Ok(t.query_gsi1(&key)
        .await?
        .into_iter()
        .filter(|i| i.get("sk").and_then(Value::as_str) == Some(BILLING_SK))
        .find_map(|i| i.get("pk").and_then(Value::as_str).map(str::to_string)))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[tokio::test]
    async fn conditions_and_outbox_removal() {
        let m = Memory::new();
        let item = |v: u64| {
            json!({"pk": "TEAM#t1", "sk": "BILLING", "version": v, "pending_effects": {"a": {"kind": "x", "key": "y"}}})
                .as_object()
                .cloned()
                .unwrap()
        };
        m.put(item(1), Cond::Version(0)).await.unwrap();
        assert_eq!(
            m.put(item(1), Cond::Version(0)).await,
            Err(StoreError::Conflict)
        );
        assert_eq!(
            m.put(item(2), Cond::Version(7)).await,
            Err(StoreError::Conflict)
        );
        m.put(item(2), Cond::Version(1)).await.unwrap();
        assert!(m
            .remove_map_key("TEAM#t1", "BILLING", "pending_effects", "a")
            .await
            .unwrap());
        assert!(!m
            .remove_map_key("TEAM#t1", "BILLING", "pending_effects", "a")
            .await
            .unwrap());
        let got = m.item("TEAM#t1", "BILLING").unwrap();
        assert_eq!(
            got["version"],
            json!(3),
            "removing an effect moves the version"
        );
    }

    #[test]
    fn attribute_values_round_trip() {
        let v = json!({"a": 1, "b": "x", "c": [true, {"d": 2.5}], "e": {"f": "g"}});
        let back = from_av(&to_av(&v));
        assert_eq!(back, v);
    }

    #[test]
    fn row_items_carry_the_customer_index_only_with_a_customer() {
        let mut row = BillingRow::free("TEAM#t1");
        assert!(!row_to_item(&row).contains_key("gsi1pk"));
        row.stripe_customer_id = Some("cus_TEST_ACME".into());
        let item = row_to_item(&row);
        assert_eq!(item["gsi1pk"], json!("STRIPECUS#cus_TEST_ACME"));
        assert_eq!(item["pk"], json!("TEAM#t1"));
        assert_eq!(row_from_item(&item).unwrap(), row);
    }
}
