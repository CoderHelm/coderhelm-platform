//! The hourly token watch: each team's features, the last hour and the day,
//! against their own usual (`common::token_watch`). A feature over its usual
//! is shown on the Token limits page ("Where tokens went"), never by email.
//! A feature at its daily ceiling is paused (the check before each model call
//! reads the same ceiling). A team's admins get at most ONE email per UTC
//! day, a digest of every feature, and only when a feature hit its ceiling
//! and was paused, or a feature's day is over 3 times its 14 day median and
//! over [`DIGEST_DAY_FLOOR_USD`]. Background features (app map, journey
//! tracing, embeddings) are never in it unless paused.
//!
//! It runs on the review reminder's tick, which is every few minutes; each
//! team is looked at once an hour.

use chrono::Timelike;
use common::token_watch::{self as tw, Flag, Why};
use tracing::{info, warn};

use crate::clients::email::{self, EmailEvent};
use crate::WorkerState;

/// A feature's day must be over this (dollars) as well as over 3 times its
/// 14 day median before it is emailed.
pub const DIGEST_DAY_FLOOR_USD: f64 = 25.0;

/// Features that run on their own budgets: never emailed unless paused.
fn background(feature: &str) -> bool {
    feature == common::usage::feature::APP_MAP
        || feature == common::usage::feature::EMBEDDING
        || feature.contains("journey")
}

/// Whether a flag is worth an email: a pause, or a day far over its usual
/// and over the floor. An hourly spike never is.
fn emailable(f: &Flag) -> bool {
    match f.why {
        Why::Ceiling => true,
        Why::Day => f.usd > DIGEST_DAY_FLOOR_USD && !background(&f.feature),
        Why::Hour => false,
    }
}

/// What the watch needs from the outside, so the whole of it is replayed
/// (`incidents::zi_every_token_spender_is_seen_within_the_hour`) with no AWS.
pub trait Env: Send + Sync {
    fn teams(&self) -> impl std::future::Future<Output = Vec<String>> + Send;
    fn inputs(
        &self,
        team: &str,
        now: chrono::DateTime<chrono::Utc>,
    ) -> impl std::future::Future<Output = Option<tw::Inputs>> + Send;
    /// True for the first caller of `sk` (a once-only marker).
    fn claim(
        &self,
        team: &str,
        sk: &str,
        ttl_secs: u64,
    ) -> impl std::future::Future<Output = bool> + Send;
    fn pause(
        &self,
        team: &str,
        flag: &Flag,
        day: &str,
        now: &str,
    ) -> impl std::future::Future<Output = ()> + Send;
    fn notify(
        &self,
        team: &str,
        head: &str,
        detail: &str,
        link: &str,
    ) -> impl std::future::Future<Output = ()> + Send;
    /// Keeps who spent on the days that finished, before their hour rows
    /// expire (`common::spend_view::keep_subject_days`).
    fn keep_days(
        &self,
        _team: &str,
        _now: chrono::DateTime<chrono::Utc>,
    ) -> impl std::future::Future<Output = ()> + Send {
        async {}
    }
}

/// What one run of the watch did.
#[derive(Debug, Default, Clone, PartialEq)]
pub struct Report {
    pub teams: usize,
    pub notices: Vec<String>,
    pub paused: Vec<String>,
}

/// Looks at every team once for the hour `now` is in.
pub async fn run<E: Env>(env: &E, now: chrono::DateTime<chrono::Utc>, link: &str) -> Report {
    let mut report = Report::default();
    let hour = now.format("%Y%m%d%H").to_string();
    let day = now.format("%Y-%m-%d").to_string();
    for team in env.teams().await {
        // Once an hour per team.
        if !env
            .claim(&team, &format!("TOKEN_WATCH_RUN#{hour}"), 2 * 3600)
            .await
        {
            continue;
        }
        report.teams += 1;
        // Once a day, from 01:00 UTC so that the last calls of the day
        // before are in: who spent on it, for the months the usage page shows.
        if now.hour() >= 1
            && env
                .claim(&team, &format!("TOKEN_WATCH_DAYS#{day}"), 2 * 86_400)
                .await
        {
            env.keep_days(&team, now).await;
        }
        // Rows that could not be read judge nothing this hour.
        let Some(inputs) = env.inputs(&team, now).await else {
            continue;
        };
        let mut digest: Vec<(String, String, String)> = Vec::new();
        for flag in tw::evaluate(&inputs, &day) {
            if flag.why == Why::Ceiling {
                // The pause is written every hour it holds (idempotent); the
                // check before each call already refuses without it.
                env.pause(&team, &flag, &day, &now.to_rfc3339()).await;
                report.paused.push(flag.feature.clone());
            }
            if emailable(&flag) {
                let (head, detail) = tw::notice_text(&flag);
                digest.push((flag.feature.clone(), head, detail));
            }
        }
        // One email per team per UTC day, whoever asks first (a conditional
        // put, so a second tick or a retry finds it taken).
        if digest.is_empty()
            || !env
                .claim(&team, &format!("TOKEN_WATCH#digest#{day}"), 3 * 86_400)
                .await
        {
            continue;
        }
        let head = match digest.as_slice() {
            [one] => one.1.clone(),
            many => format!("{} features need a look today", many.len()),
        };
        let detail: Vec<String> = digest.iter().map(|d| format!("{}. {}", d.1, d.2)).collect();
        env.notify(&team, &head, &detail.join(" "), link).await;
        report
            .notices
            .extend(digest.iter().map(|d| format!("{}: {}", d.0, d.1)));
    }
    report
}

/// The real thing: DynamoDB for the rows, the token warning email for the
/// notice (the daily usage alarm's path).
pub struct Live<'a>(pub &'a WorkerState);

impl Env for Live<'_> {
    async fn teams(&self) -> Vec<String> {
        super::learning_wait::teams(self.0).await
    }
    async fn inputs(&self, team: &str, now: chrono::DateTime<chrono::Utc>) -> Option<tw::Inputs> {
        tw::load_inputs(
            &self.0.dynamo,
            &self.0.config.analytics_table_name,
            &self.0.config.settings_table_name,
            team,
            now,
        )
        .await
    }
    async fn keep_days(&self, team: &str, now: chrono::DateTime<chrono::Utc>) {
        // A day missed here is tried again tomorrow: its hours are kept for
        // weeks, and the page reads them while a day has no row of its own.
        match common::spend_view::keep_subject_days(
            &self.0.dynamo,
            &self.0.config.analytics_table_name,
            team,
            now,
        )
        .await
        {
            Ok(days) if days.is_empty() => {}
            Ok(days) => info!(
                team,
                days = days.len(),
                "Token watch: kept who spent by day"
            ),
            Err(e) => warn!(team, error = %e, "Token watch: could not keep who spent by day"),
        }
    }
    async fn claim(&self, team: &str, sk: &str, ttl_secs: u64) -> bool {
        super::review_pr::claim_once_ttl(self.0, team, sk, ttl_secs).await
    }
    async fn pause(&self, team: &str, flag: &Flag, day: &str, now: &str) {
        if let Err(e) = tw::write_pause(
            &self.0.dynamo,
            &self.0.config.settings_table_name,
            team,
            flag,
            day,
            now,
        )
        .await
        {
            warn!(team, feature = %flag.feature, error = %e, "Token watch: the pause could not be written (the check before each call still holds it)");
        }
    }
    async fn notify(&self, team: &str, head: &str, detail: &str, link: &str) {
        warn!(
            team,
            marker = "TOKEN_WATCH",
            head,
            detail,
            link,
            "Token watch"
        );
        // Admins and owners only, in the notice's own words.
        let event = EmailEvent::TokenSpend {
            headline: head.chars().take(120).collect(),
            detail: detail.chars().take(500).collect(),
        };
        if let Err(e) = email::send_notification(self.0, team, event).await {
            warn!(team, error = %e, "Token watch: the notice email failed");
        }
    }
}

/// One tick: the watch over every team.
pub async fn sweep(state: &WorkerState) -> Report {
    let link = format!(
        "{}/settings/usage/",
        common::public_urls::app_url(&state.config.stage)
    );
    let report = run(&Live(state), chrono::Utc::now(), &link).await;
    if !report.notices.is_empty() {
        info!(teams = report.teams, notices = ?report.notices, paused = ?report.paused, "Token watch done");
    }
    report
}
