//! The daily billing sweep (EventBridge, 06:00 UTC): reconciles stale and
//! unpaid teams, runs the day 7, 12, 14 and 44 steps, card expiry notices
//! and refunds due, and drains any outbox left behind
//! (`common::billing::sweep`). Nothing on a self-hosted install.

pub async fn run() -> Option<common::billing::sweep::SweepReport> {
    common::billing::refresh_config().await;
    let rec = common::billing::runtime().and_then(|rt| rt.reconciler())?;
    Some(common::billing::sweep::run(&rec).await)
}
