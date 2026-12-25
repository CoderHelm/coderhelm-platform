//! How often moving a repository's team memory to the engine in use was tried
//! (the worker's `memory::moving`), kept until it is moved. The Memory page
//! reads it to say what is true about a store that isn't moved yet.

use crate::aws_error::detail;
use aws_sdk_dynamodb::types::AttributeValue;
use aws_sdk_dynamodb::Client as DynamoClient;
use tracing::warn;

/// Tries a store gets one after the other. After that it gets one a day.
pub const MAX_TRIES: u32 = 3;
pub const AGAIN_SECS: i64 = 24 * 3600;
/// A count is forgotten this long after the last try.
const KEEP_SECS: i64 = 30 * 24 * 3600;

/// Team, owner and repository.
pub type Repo<'a> = (&'a str, &'a str, &'a str);

pub fn sk(what: &str, (_, owner, name): Repo<'_>) -> String {
    format!("MEMORYMOVE#{what}#{owner}/{name}")
}

/// Tries that failed, and one that may still be going on.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct Tries {
    pub count: u32,
    /// When the last one started (unix seconds).
    pub last: i64,
}

impl Tries {
    /// It had its tries: now it gets one a day.
    pub fn stuck(&self) -> bool {
        self.count >= MAX_TRIES
    }

    pub fn may_try(&self, now: i64) -> bool {
        !self.stuck() || now - self.last >= AGAIN_SECS
    }
}

/// The tries so far. DynamoDB can delete a count days after its time, so one
/// past it is none.
pub async fn tries(dynamo: &DynamoClient, table: &str, repo: Repo<'_>) -> Tries {
    let r = dynamo
        .get_item()
        .table_name(table)
        .key("pk", AttributeValue::S(repo.0.to_string()))
        .key("sk", AttributeValue::S(sk("tries", repo)))
        .send()
        .await;
    let item = match r {
        Ok(r) => r.item.unwrap_or_default(),
        Err(e) => {
            warn!(error = %detail(&e), "Could not read the tries of a memory move");
            return Tries::default();
        }
    };
    let num = |k: &str| {
        let n = item.get(k).and_then(|v| v.as_n().ok());
        n.and_then(|n| n.parse::<i64>().ok()).unwrap_or(0)
    };
    if num("ttl") <= chrono::Utc::now().timestamp() {
        return Tries::default();
    }
    Tries {
        count: num("tries") as u32,
        last: num("tried_at"),
    }
}

/// Keeps a count. Under the store's lock, like the tries themselves.
pub async fn keep(dynamo: &DynamoClient, table: &str, repo: Repo<'_>, t: Tries) -> bool {
    let n = |x: i64| AttributeValue::N(x.to_string());
    let sent = dynamo
        .put_item()
        .table_name(table)
        .item("pk", AttributeValue::S(repo.0.to_string()))
        .item("sk", AttributeValue::S(sk("tries", repo)))
        .item("tries", n(t.count.into()))
        .item("tried_at", n(t.last))
        .item("ttl", n(chrono::Utc::now().timestamp() + KEEP_SECS))
        .send()
        .await;
    if let Err(e) = &sent {
        warn!(error = %detail(e), "Could not count a memory move");
    }
    sent.is_ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_store_gets_three_tries_and_then_one_a_day() {
        let t = |count| Tries { count, last: 1_000 };
        assert!(t(0).may_try(1_000) && t(2).may_try(1_000));
        assert!(!t(3).may_try(1_000 + AGAIN_SECS - 1));
        assert!(t(3).may_try(1_000 + AGAIN_SECS) && t(9).may_try(1_000 + AGAIN_SECS));
    }
}
