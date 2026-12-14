//! Hosted side of hybrid: try a relay forward again.
//!
//! The gateway forwards each event once as it arrives; when that fails it
//! holds the body in the data bucket and queues this job. Each run sends the
//! held body to the install (re-signed now, so the signature is fresh), notes
//! the attempt on the delivery record, and either queues the next try
//! (common::deliveries::next_retry_secs) or stops: delivered, refused for good,
//! or about 24 hours of failures. The held body is deleted when it stops.

use aws_sdk_dynamodb::types::AttributeValue;
use common::hybrid::{relay, sign};
use common::messages::RelayRetryMessage;

use crate::WorkerState;

type Error = Box<dyn std::error::Error + Send + Sync>;

/// The install's CloudFront address, when it is active and verified.
async fn install_origin(state: &WorkerState, install_id: &str) -> Result<Option<String>, Error> {
    let r = state
        .dynamo
        .get_item()
        .table_name(&state.config.settings_table_name)
        .key("pk", AttributeValue::S(relay::install_pk(install_id)))
        .key("sk", AttributeValue::S("INSTALL".into()))
        .send()
        .await?;
    let Some(item) = r.item() else {
        return Ok(None);
    };
    let g = |k: &str| {
        item.get(k)
            .and_then(|v| v.as_s().ok())
            .cloned()
            .unwrap_or_default()
    };
    if g("status") != "active" || g("verified_at").is_empty() || g("cloudfront").is_empty() {
        return Ok(None);
    }
    Ok(Some(format!("https://{}", g("cloudfront"))))
}

/// Whether an event created at `created` came under the link made at
/// `linked_at` (both RFC 3339, compared as times, not text).
pub fn link_covers(linked_at: &str, created: &str) -> bool {
    let t = |v: &str| chrono::DateTime::parse_from_rfc3339(v).ok();
    match (t(linked_at), t(created)) {
        // The link's time has whole seconds; an event in its first second counts.
        (Some(l), Some(c)) => l.timestamp() <= c.timestamp(),
        _ => false,
    }
}

/// Whether an event is a linked Jira site's (sent only while the link it
/// came under stands).
pub fn under_jira_link(source: &str, event: &str) -> bool {
    source == "jira" && (event == "site" || event == "site_webhook")
}

/// When the install's Jira link was made, if it is linked (a consistent
/// read: an unlink just now counts).
async fn jira_linked_at(state: &WorkerState, pk: &str) -> Result<Option<String>, Error> {
    let link = state
        .dynamo
        .get_item()
        .table_name(&state.config.settings_table_name)
        .key("pk", AttributeValue::S(pk.to_string()))
        .key("sk", AttributeValue::S("JIRALINK".into()))
        .consistent_read(true)
        .send()
        .await?;
    Ok(link
        .item()
        .and_then(|i| i.get("linked_at"))
        .and_then(|v| v.as_s().ok())
        .cloned())
}

pub async fn run(state: &WorkerState, msg: RelayRetryMessage) -> Result<(), Error> {
    let Some(master) = state
        .secrets
        .hybrid_master_key
        .as_deref()
        .filter(|k| common::hybrid::is_hosted_side(Some(k)))
    else {
        // Only the hosted deployment relays.
        return Ok(());
    };
    let table = &state.config.settings_table_name;
    let pk = relay::install_pk(&msg.install_id);
    let Some(mut d) = common::deliveries::get(&state.dynamo, table, &pk, &msg.delivery_id).await?
    else {
        return Ok(());
    };
    if d.status.is_ok() || d.status == common::deliveries::Status::Failed {
        return Ok(());
    }
    let key = relay::payload_key(&d.id);
    let drop_body = || async {
        let _ = state
            .s3
            .delete_object()
            .bucket(&state.config.bucket_name)
            .key(relay::payload_key(&msg.delivery_id))
            .send()
            .await;
    };
    let Some(origin) = install_origin(state, &msg.install_id).await? else {
        d.finish(
            common::deliveries::Status::Failed,
            "Not linked",
            "relay_not_linked",
        );
        d.next_retry_at = None;
        common::deliveries::record(&state.dynamo, table, &pk, &d).await;
        drop_body().await;
        return Ok(());
    };
    // A linked Jira site's event goes only while the link it came under
    // stands: unlinked or relinked meanwhile, it isn't sent.
    if under_jira_link(&msg.source, &msg.event) {
        let linked_at = jira_linked_at(state, &pk).await?;
        // Gone, or a newer link (perhaps another team's site) than the event.
        let linked = linked_at.is_some_and(|at| link_covers(&at, &d.created_at));
        if !linked {
            d.finish(
                common::deliveries::Status::Failed,
                "Unlinked before it was delivered",
                "relay_not_linked",
            );
            d.next_retry_at = None;
            common::deliveries::record(&state.dynamo, table, &pk, &d).await;
            drop_body().await;
            return Ok(());
        }
    }
    let body = match state
        .s3
        .get_object()
        .bucket(&state.config.bucket_name)
        .key(&key)
        .send()
        .await
    {
        Ok(o) => o.body.collect().await?.into_bytes().to_vec(),
        Err(_) => {
            d.finish(
                common::deliveries::Status::Failed,
                "The held event is gone",
                "relay_gave_up",
            );
            d.next_retry_at = None;
            common::deliveries::record(&state.dynamo, table, &pk, &d).await;
            return Ok(());
        }
    };
    let relay_key = sign::relay_key(master, &msg.install_id);
    let attempt = relay::send(&relay::Forward {
        origin: &origin,
        install_id: &msg.install_id,
        relay_key: &relay_key,
        source: &msg.source,
        event: &msg.event,
        delivery_id: &msg.relay_delivery_id,
        body: &body,
    })
    .await;
    match relay::apply(&mut d, attempt) {
        relay::Next::RetryIn(secs) => {
            let next =
                serde_json::to_string(&common::messages::WorkerMessage::RelayRetry(msg.clone()))?;
            state
                .sqs
                .send_message()
                .queue_url(&state.config.ticket_queue_url)
                .message_body(next)
                .delay_seconds(secs.min(900) as i32)
                .send()
                .await?;
        }
        _ => drop_body().await,
    }
    common::deliveries::record(&state.dynamo, table, &pk, &d).await;
    relay::note_last(&state.dynamo, table, &msg.install_id, &d).await;
    Ok(())
}

/// Whether the install's relay serves it now (not stopped, or billing not
/// enforced). Unread billing answers yes: the forward goes.
async fn relay_serves(install_id: &str) -> bool {
    use common::billing::relay as bill;
    let Some(rt) = common::billing::runtime() else {
        return true;
    };
    let flags = common::billing::store::get_flags(rt.table.as_ref())
        .await
        .unwrap_or_default();
    let row = bill::get(rt.table.as_ref(), install_id)
        .await
        .ok()
        .flatten();
    // Held events only ever go to a release that understood the hold.
    bill::decide(row.as_ref(), &flags, true, chrono::Utc::now()) == bill::Decision::Serve
}

/// The events held for an install whose relay wasn't paid (spec 8.5),
/// forwarded oldest first once it is paid again; each goes once (its held
/// item is removed after it was delivered, and the install refuses a
/// second copy by its delivery id). Events held past 24 hours are dropped.
/// A forward that fails stops the replay, so nothing overtakes an earlier
/// event, and the replay is asked again after the retry's wait.
pub async fn replay(state: &WorkerState, install_id: &str) -> Result<(), Error> {
    // One replay per install at a time: two would send the same events.
    // A replay that finds the lease taken asks again a minute later, so
    // events held meanwhile still go.
    let Some(lease) = take_replay_lease(state, install_id).await? else {
        requeue_replay(state, install_id, REPLAY_BUSY_SECS).await?;
        return Ok(());
    };
    let r = replay_held(state, install_id).await;
    release_replay_lease(state, install_id, &lease).await;
    r
}

/// How long one replay holds the install's lease at most.
const REPLAY_LEASE_SECS: i64 = 300;
/// How long a replay that found the lease taken waits to ask again.
const REPLAY_BUSY_SECS: u64 = 60;
/// The lease item's sort key (under `HYBRID#<install>`).
const REPLAY_LEASE_SK: &str = "RELAYREPLAY";

/// Takes the install's replay lease: free, or left by a replay that died
/// ([`REPLAY_LEASE_SECS`] ago). Answers its owner id, or `None` while
/// another replay holds it.
async fn take_replay_lease(state: &WorkerState, install_id: &str) -> Result<Option<String>, Error> {
    let me = ulid::Ulid::new().to_string();
    let now = chrono::Utc::now().timestamp();
    let r = state
        .dynamo
        .put_item()
        .table_name(&state.config.settings_table_name)
        .item("pk", AttributeValue::S(relay::install_pk(install_id)))
        .item("sk", AttributeValue::S(REPLAY_LEASE_SK.into()))
        .item("owner", AttributeValue::S(me.clone()))
        .item(
            "until",
            AttributeValue::N((now + REPLAY_LEASE_SECS).to_string()),
        )
        .item("ttl", AttributeValue::N((now + 86_400).to_string()))
        .condition_expression("attribute_not_exists(pk) OR #u < :now")
        .expression_attribute_names("#u", "until")
        .expression_attribute_values(":now", AttributeValue::N(now.to_string()))
        .send()
        .await;
    match r {
        Ok(_) => Ok(Some(me)),
        Err(e)
            if e.as_service_error()
                .is_some_and(|se| se.is_conditional_check_failed_exception()) =>
        {
            Ok(None)
        }
        Err(e) => Err(e.into()),
    }
}

/// Gives the lease back, only if it is still this replay's.
async fn release_replay_lease(state: &WorkerState, install_id: &str, me: &str) {
    let _ = state
        .dynamo
        .delete_item()
        .table_name(&state.config.settings_table_name)
        .key("pk", AttributeValue::S(relay::install_pk(install_id)))
        .key("sk", AttributeValue::S(REPLAY_LEASE_SK.into()))
        .condition_expression("#o = :me")
        .expression_attribute_names("#o", "owner")
        .expression_attribute_values(":me", AttributeValue::S(me.to_string()))
        .send()
        .await;
}

/// Asks for the install's replay again after `secs`.
async fn requeue_replay(state: &WorkerState, install_id: &str, secs: u64) -> Result<(), Error> {
    let again = serde_json::to_string(&common::messages::WorkerMessage::RelayReplay(
        common::messages::RelayReplayMessage {
            install_id: install_id.to_string(),
        },
    ))?;
    state
        .sqs
        .send_message()
        .queue_url(&state.config.ticket_queue_url)
        .message_body(again)
        .delay_seconds(secs.min(900) as i32)
        .send()
        .await?;
    Ok(())
}

/// The replay itself, under the install's lease.
async fn replay_held(state: &WorkerState, install_id: &str) -> Result<(), Error> {
    let Some(master) = state
        .secrets
        .hybrid_master_key
        .as_deref()
        .filter(|k| common::hybrid::is_hosted_side(Some(k)))
    else {
        return Ok(());
    };
    if !relay_serves(install_id).await {
        return Ok(());
    }
    let table = &state.config.settings_table_name;
    let pk = relay::install_pk(install_id);
    let mut held = Vec::new();
    let mut start = None;
    loop {
        let r = state
            .dynamo
            .query()
            .table_name(table)
            .key_condition_expression("pk = :pk AND begins_with(sk, :p)")
            .expression_attribute_values(":pk", AttributeValue::S(pk.clone()))
            .expression_attribute_values(":p", AttributeValue::S(relay::HELD_PREFIX.into()))
            .set_exclusive_start_key(start.take())
            .send()
            .await?;
        for i in r.items() {
            let g = |k: &str| {
                i.get(k)
                    .and_then(|v| v.as_s().ok())
                    .cloned()
                    .unwrap_or_default()
            };
            held.push(relay::Held {
                delivery_id: g("delivery_id"),
                relay_delivery_id: g("relay_delivery_id"),
                source: g("source"),
                event: g("event"),
                held_at: g("held_at"),
            });
        }
        match r.last_evaluated_key() {
            Some(k) if !k.is_empty() => start = Some(k.clone()),
            _ => break,
        }
    }
    let (send, dropped) = relay::replay_order(held, chrono::Utc::now());
    let forget = |h: relay::Held| {
        let pk = pk.clone();
        async move {
            let _ = state
                .dynamo
                .delete_item()
                .table_name(table)
                .key("pk", AttributeValue::S(pk))
                .key("sk", AttributeValue::S(h.sk()))
                .send()
                .await;
            let _ = state
                .s3
                .delete_object()
                .bucket(&state.config.bucket_name)
                .key(relay::payload_key(&h.delivery_id))
                .send()
                .await;
        }
    };
    for h in dropped {
        if let Some(mut d) =
            common::deliveries::get(&state.dynamo, table, &pk, &h.delivery_id).await?
        {
            relay::mark_dropped(&mut d);
            common::deliveries::record(&state.dynamo, table, &pk, &d).await;
        }
        forget(h).await;
    }
    let Some(origin) = install_origin(state, install_id).await? else {
        return Ok(());
    };
    let relay_key = sign::relay_key(master, install_id);
    let mut sent = 0usize;
    // Read once, only when a linked Jira site's event waits.
    let jira_link = if send.iter().any(|h| under_jira_link(&h.source, &h.event)) {
        jira_linked_at(state, &pk).await?
    } else {
        None
    };
    for h in send {
        // A linked Jira site's event goes only while the link it came under
        // stands, as for a retry.
        if under_jira_link(&h.source, &h.event)
            && !jira_link
                .as_deref()
                .is_some_and(|at| link_covers(at, &h.held_at))
        {
            if let Some(mut d) =
                common::deliveries::get(&state.dynamo, table, &pk, &h.delivery_id).await?
            {
                d.finish(
                    common::deliveries::Status::Failed,
                    "Unlinked before it was delivered",
                    "relay_not_linked",
                );
                d.next_retry_at = None;
                common::deliveries::record(&state.dynamo, table, &pk, &d).await;
            }
            forget(h).await;
            continue;
        }
        let body = match state
            .s3
            .get_object()
            .bucket(&state.config.bucket_name)
            .key(relay::payload_key(&h.delivery_id))
            .send()
            .await
        {
            Ok(o) => o.body.collect().await?.into_bytes().to_vec(),
            Err(_) => {
                forget(h).await;
                continue;
            }
        };
        let mut d = common::deliveries::get(&state.dynamo, table, &pk, &h.delivery_id)
            .await?
            .unwrap_or_else(|| {
                let mut d = common::deliveries::Delivery::new(
                    common::deliveries::Direction::Outbound,
                    relay::source_for(&h.source),
                    &h.event,
                    install_id,
                );
                d.id = h.delivery_id.clone();
                d
            });
        let attempt = relay::send(&relay::Forward {
            origin: &origin,
            install_id,
            relay_key: &relay_key,
            source: &h.source,
            event: &h.event,
            delivery_id: &h.relay_delivery_id,
            body: &body,
        })
        .await;
        let next = relay::apply(&mut d, attempt);
        common::deliveries::record(&state.dynamo, table, &pk, &d).await;
        relay::note_last(&state.dynamo, table, install_id, &d).await;
        match next {
            relay::Next::RetryIn(secs) => {
                // Keep the order: this one and everything after it wait.
                requeue_replay(state, install_id, secs.max(0) as u64).await?;
                break;
            }
            _ => {
                forget(h).await;
                sent += 1;
            }
        }
    }
    tracing::info!(install = install_id, sent, "held relay events forwarded");
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::{link_covers, under_jira_link};

    #[test]
    fn a_replay_keeps_order_and_only_goes_while_the_relay_serves() {
        let src = include_str!("relay_retry.rs");
        let body = &src[src.find("async fn replay_held(").unwrap()..];
        let body = &body[..body.find("\n}\n").unwrap()];
        // Asked of billing before anything is read or sent.
        let gate = body.find("relay_serves(install_id)").unwrap();
        let send = body.find("relay::send(").unwrap();
        assert!(gate < send);
        // In order, from replay_order; a failure stops the rest.
        assert!(body.contains("relay::replay_order(held"));
        let retry = &body[body.find("relay::Next::RetryIn(secs) =>").unwrap()..];
        assert!(retry.contains("requeue_replay(state, install_id, secs.max(0) as u64)"));
        assert!(retry[..retry.find("_ =>").unwrap()].contains("break;"));
    }

    #[test]
    fn a_replay_holds_the_installs_lease_and_checks_each_jira_link() {
        let src = include_str!("relay_retry.rs");
        let body = &src[src.find("pub async fn replay(").unwrap()..];
        let body = &body[..body.find("\n}\n").unwrap()];
        // The lease comes first; a taken one asks again later; it is given
        // back whatever the replay did.
        let lease = body.find("take_replay_lease(state, install_id)").unwrap();
        let work = body.find("replay_held(state, install_id)").unwrap();
        let back = body
            .find("release_replay_lease(state, install_id, &lease)")
            .unwrap();
        assert!(lease < work && work < back);
        assert!(body.contains("requeue_replay(state, install_id, REPLAY_BUSY_SECS)"));
        let take = &src[src.find("async fn take_replay_lease(").unwrap()..];
        assert!(take.contains(".condition_expression(\"attribute_not_exists(pk) OR #u < :now\")"));
        // Every held Jira site event is checked against the link, before
        // it is sent.
        let held = &src[src.find("async fn replay_held(").unwrap()..];
        let held = &held[..held.find("\n}\n").unwrap()];
        let check = held.find("link_covers(at, &h.held_at)").unwrap();
        let send = held.find("relay::send(").unwrap();
        assert!(check < send);
        assert!(under_jira_link("jira", "site"));
        assert!(under_jira_link("jira", "site_webhook"));
        assert!(!under_jira_link("jira", "app"));
        assert!(!under_jira_link("github", "site"));
    }

    #[test]
    fn a_queued_jira_retry_goes_only_under_the_link_it_came_under() {
        assert!(link_covers(
            "2026-10-30T10:00:00Z",
            "2026-10-30T10:00:00.500Z"
        ));
        assert!(link_covers(
            "2026-10-30T10:00:00Z",
            "2026-10-30T11:00:00.000Z"
        ));
        // Linked again after the event: not sent.
        assert!(!link_covers(
            "2026-10-30T10:00:01Z",
            "2026-10-30T10:00:00.500Z"
        ));
        assert!(!link_covers("", "2026-10-30T10:00:00.500Z"));
    }
}
