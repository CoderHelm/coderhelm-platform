//! The daily billing sweep (EventBridge, 06:00 UTC): reconciles stale and
//! unpaid teams, runs the day 7, 12, 14 and 44 steps, card expiry notices
//! and refunds due, and drains any outbox left behind
//! (`common::billing::sweep`), then the relay's part
//! (`common::billing::relay::sweep`). Nothing on a self-hosted install.

pub async fn run() -> Option<common::billing::sweep::SweepReport> {
    common::billing::refresh_config().await;
    let rec = common::billing::runtime().and_then(|rt| rt.reconciler())?;
    let report = common::billing::sweep::run(&rec).await;
    // The relay's part (task 3): free months and grace that ended, the
    // day-23 reminder, relay checkouts settled, relay-only subscriptions
    // followed.
    let relay =
        common::billing::relay::sweep(rec.table.as_ref(), rec.effects.as_ref(), rec.clock.now())
            .await;
    tracing::info!(
        rows = relay.rows,
        moved = relay.moved,
        errors = relay.errors,
        "Relay billing sweep done"
    );
    Some(report)
}
