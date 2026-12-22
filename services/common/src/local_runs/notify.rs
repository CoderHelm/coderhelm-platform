//! Telling a person about their local runs: which channels a moment goes
//! to now (their grid, quiet hours in their time zone, the digest), and the
//! records the digest and the end of quiet hours read. Delivery itself is
//! [`super::send`].
//!
//! Settings table, under the team's key:
//! - `LOCAL_NOTICE#<person>#<key>`: a desktop notice for the person's
//!   machines, offered until acknowledged ([`super::send`]).
//! - `LOCAL_PENDING#<person>#<id>`: a moment held for the person's daily
//!   digest (`channel` digest), by quiet hours (`channel` desktop or push,
//!   `release_at` their end), or to be emailed if it still needs the person
//!   then (`channel` email). `data` is a [`Pending`]; `ttl` drops it after 3
//!   days.

use aws_sdk_dynamodb::types::AttributeValue;
use aws_sdk_dynamodb::Client;
use chrono::{DateTime, Duration, NaiveTime, TimeZone, Timelike, Utc};
use runner_api::notify::{Channel, LocalNotify, Moment, RunnerNotify};
use serde::{Deserialize, Serialize};

pub const NOTICE_PREFIX: &str = "LOCAL_NOTICE#";
pub const PENDING_PREFIX: &str = "LOCAL_PENDING#";
/// A person's notification choices (`LocalNotify`).
pub const NOTIFY_PREFIX: &str = "LOCAL_NOTIFY#";
/// How long a pending record waits for its digest.
pub const PENDING_DAYS: i64 = 3;

/// A moment kept for the digest, or for the end of quiet hours.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Pending {
    pub id: String,
    /// `USER#...`.
    pub person_id: String,
    pub moment: Moment,
    /// `digest`; `desktop` or `push` when held for the end of quiet hours;
    /// `email` while it waits to see whether the person needs one.
    pub channel: Channel,
    /// The fixed words' code (`needs_answer`, `limit`, `upload_refused`).
    pub kind: String,
    pub ticket_key: String,
    pub run_id: String,
    /// The page, as a path (`/runs/detail?id=...`); made absolute once,
    /// when sent.
    pub link: String,
    /// Epoch seconds.
    pub at: i64,
    /// The moment's key (`runner_api::notify::key`).
    #[serde(default)]
    pub key: String,
    /// Shown, or emailed if it still needs the person, at this time (epoch
    /// seconds); 0 for the digest.
    #[serde(default)]
    pub release_at: i64,
}

/// `HH:MM` as minutes after midnight.
fn minutes(hm: &str) -> Option<u32> {
    let (h, m) = hm.split_once(':')?;
    let (h, m): (u32, u32) = (h.parse().ok()?, m.parse().ok()?);
    (h < 24 && m < 60).then_some(h * 60 + m)
}

fn zone(time_zone: &str) -> chrono_tz::Tz {
    time_zone.parse::<chrono_tz::Tz>().unwrap_or(chrono_tz::UTC)
}

/// The person's local time of day, in minutes, at `now`.
pub fn local_minutes(time_zone: &str, now: DateTime<Utc>) -> u32 {
    let t = now.with_timezone(&zone(time_zone));
    t.hour() * 60 + t.minute()
}

/// The person's local date at `now` (`YYYY-MM-DD`).
pub fn local_date(time_zone: &str, now: DateTime<Utc>) -> String {
    now.with_timezone(&zone(time_zone))
        .format("%Y-%m-%d")
        .to_string()
}

/// The person's day at `now`, as people write it ("Dec 16"); UTC when the
/// zone isn't set.
pub fn local_day(time_zone: &str, now: DateTime<Utc>) -> String {
    now.with_timezone(&zone(time_zone))
        .format("%b %-d")
        .to_string()
}

/// An IANA time zone CoderHelm knows (`Europe/Madrid`).
pub fn known_zone(time_zone: &str) -> bool {
    time_zone.parse::<chrono_tz::Tz>().is_ok()
}

/// In quiet hours at `local` (minutes after midnight); the span may cross
/// midnight (19:00 to 08:00).
pub fn quiet_now(n: &LocalNotify, local: u32) -> bool {
    if !n.quiet.on {
        return false;
    }
    let (Some(from), Some(to)) = (minutes(&n.quiet.from), minutes(&n.quiet.to)) else {
        return false;
    };
    if from == to {
        return false;
    }
    if from < to {
        local >= from && local < to
    } else {
        local >= from || local < to
    }
}

/// Quiet hours hold `m` now.
pub fn holds(n: &LocalNotify, m: Moment, now: DateTime<Utc>) -> bool {
    quiet_now(n, local_minutes(&n.time_zone, now)) && !(m.urgent() && n.quiet.urgent_through)
}

/// When the quiet hours `now` is in end: the next `to` in the person's zone,
/// on the wall clock (a daylight-saving change in between moves it by the
/// hour it should). A `to` that doesn't exist that day (the clocks skipped
/// it) is the first minute after the skip.
pub fn quiet_end(n: &LocalNotify, now: DateTime<Utc>) -> DateTime<Utc> {
    let tz = zone(&n.time_zone);
    let to = minutes(&n.quiet.to).unwrap_or(0);
    let at = NaiveTime::from_hms_opt(to / 60, to % 60, 0).unwrap_or(NaiveTime::MIN);
    let local = now.with_timezone(&tz);
    let mut day = local.date_naive();
    if local.time() >= at {
        day = day.succ_opt().unwrap_or(day);
    }
    let wall = day.and_time(at);
    let resolved = tz.from_local_datetime(&wall).earliest().or_else(|| {
        tz.from_local_datetime(&(wall + Duration::hours(1)))
            .earliest()
    });
    match resolved {
        Some(t) => t.with_timezone(&Utc),
        None => now + Duration::hours(1),
    }
}

/// Where a moment goes now.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Route {
    /// Sent at once.
    pub now: Vec<Channel>,
    /// Emailed later, if it still needs the person then.
    pub email: bool,
    /// A line in the next digest.
    pub digest: bool,
    /// Held by quiet hours: sent on these channels when they end.
    pub later: Vec<Channel>,
    /// When `later` goes.
    pub release_at: Option<DateTime<Utc>>,
}

/// Where moment `m` goes now. Quiet hours hold desktop and push (urgent
/// moments still come through when the person lets them). What they hold
/// waits for their end, or for the digest when it goes there anyway;
/// progress ([`Moment::keeps`]) stays under the bell. An email always waits
/// (`runner_api::notify::EMAIL_AFTER_SECS`), and quiet hours are looked at
/// again when it is due.
pub fn route(n: &LocalNotify, m: Moment, now: DateTime<Utc>) -> Route {
    let held = holds(n, m, now);
    let mut r = Route::default();
    for c in [Channel::Desktop, Channel::Push] {
        if n.wants(m, c) {
            if !held {
                r.now.push(c);
            } else if m.keeps() {
                r.later.push(c);
            }
        }
    }
    r.email = n.wants(m, Channel::Email);
    if n.digest.on && n.wants(m, Channel::Digest) {
        r.digest = true;
        r.later.clear();
    }
    if !r.later.is_empty() {
        r.release_at = Some(quiet_end(n, now));
    }
    r
}

/// The choices a machine follows for its own notifications, now.
pub fn for_runner(n: &LocalNotify, now: DateTime<Utc>) -> RunnerNotify {
    RunnerNotify {
        desktop: n.desktop_moments(),
        quiet_now: quiet_now(n, local_minutes(&n.time_zone, now)),
        urgent_through: n.quiet.urgent_through,
    }
}

fn s(v: &str) -> AttributeValue {
    AttributeValue::S(v.to_string())
}

fn err(e: impl std::error::Error + 'static) -> String {
    aws_sdk_dynamodb::error::DisplayErrorContext(e).to_string()
}

/// The person's saved choices, or the defaults.
pub async fn choices(dynamo: &Client, table: &str, team: &str, person: &str) -> LocalNotify {
    // For sending: a failed read still tells the person (the defaults
    // reach every channel), and says so in the log.
    try_choices(dynamo, table, team, person)
        .await
        .unwrap_or_else(|e| {
            tracing::warn!(error = %e, "Notification choices not read: sent with the defaults");
            LocalNotify::defaults()
        })
}

/// The person's choices: the defaults when none are saved, or why the
/// saved ones couldn't be read. A page or a save uses this, so a failed
/// read is never shown as, or written over with, the defaults.
pub async fn try_choices(
    dynamo: &Client,
    table: &str,
    team: &str,
    person: &str,
) -> Result<LocalNotify, String> {
    let o = dynamo
        .get_item()
        .table_name(table)
        .key("pk", s(team))
        .key("sk", s(&format!("{NOTIFY_PREFIX}{person}")))
        .consistent_read(true)
        .send()
        .await
        .map_err(|e| aws_sdk_dynamodb::error::DisplayErrorContext(&e).to_string())?;
    choices_from(
        o.item
            .as_ref()
            .and_then(|i| i.get("data"))
            .and_then(|v| v.as_s().ok())
            .map(String::as_str),
    )
}

/// Saved choices as stored: none saved is the defaults; saved ones that
/// don't read are an error.
pub fn choices_from(data: Option<&str>) -> Result<LocalNotify, String> {
    match data {
        None | Some("") => Ok(LocalNotify::defaults()),
        Some(d) => serde_json::from_str::<LocalNotify>(d)
            .map_err(|e| format!("saved notification choices don't read: {e}")),
    }
}

/// Keep a moment for the digest, an email or the end of quiet hours.
pub async fn put_pending(
    dynamo: &Client,
    table: &str,
    team: &str,
    p: &Pending,
) -> Result<(), String> {
    write_pending(dynamo, table, team, p, false).await
}

/// Moves a kept moment to its new `release_at`, unless it is gone (sent or
/// dropped meanwhile).
pub async fn move_pending(
    dynamo: &Client,
    table: &str,
    team: &str,
    p: &Pending,
) -> Result<(), String> {
    write_pending(dynamo, table, team, p, true).await
}

async fn write_pending(
    dynamo: &Client,
    table: &str,
    team: &str,
    p: &Pending,
    only_kept: bool,
) -> Result<(), String> {
    let data = serde_json::to_string(p).map_err(|e| e.to_string())?;
    dynamo
        .put_item()
        .table_name(table)
        .item("pk", s(team))
        .item(
            "sk",
            s(&format!("{PENDING_PREFIX}{}#{}", p.person_id, p.id)),
        )
        .item("data", s(&data))
        .item(
            "ttl",
            AttributeValue::N((p.at.max(p.release_at) + PENDING_DAYS * 86_400).to_string()),
        )
        .set_condition_expression(only_kept.then(|| "attribute_exists(sk)".to_string()))
        .send()
        .await
        .map(|_| ())
        .map_err(err)
}

/// A person's pending moments, oldest first (ids are ULIDs), every page.
pub async fn pending(
    dynamo: &Client,
    table: &str,
    team: &str,
    person: &str,
) -> Result<Vec<Pending>, String> {
    let mut out = Vec::new();
    for i in query_all(
        dynamo,
        table,
        team,
        &format!("{PENDING_PREFIX}{person}#"),
        None,
    )
    .await?
    {
        if let Some(p) = i
            .get("data")
            .and_then(|v| v.as_s().ok())
            .and_then(|d| serde_json::from_str::<Pending>(d).ok())
        {
            out.push(p);
        }
    }
    Ok(out)
}

/// The people with anything pending in the team, every page.
pub async fn pending_people(
    dynamo: &Client,
    table: &str,
    team: &str,
) -> Result<Vec<String>, String> {
    let mut people: Vec<String> = Vec::new();
    for i in query_all(dynamo, table, team, PENDING_PREFIX, Some("sk")).await? {
        let sk = i
            .get("sk")
            .and_then(|v| v.as_s().ok())
            .cloned()
            .unwrap_or_default();
        if let Some((person, _)) = sk.trim_start_matches(PENDING_PREFIX).rsplit_once('#') {
            if !people.iter().any(|p| p == person) {
                people.push(person.to_string());
            }
        }
    }
    Ok(people)
}

/// Every item under `team` whose sort key begins with `prefix`, page by page.
pub(crate) async fn query_all(
    dynamo: &Client,
    table: &str,
    team: &str,
    prefix: &str,
    projection: Option<&str>,
) -> Result<Vec<std::collections::HashMap<String, AttributeValue>>, String> {
    let mut out = Vec::new();
    let mut start = None;
    loop {
        let r = dynamo
            .query()
            .table_name(table)
            .key_condition_expression("pk = :pk AND begins_with(sk, :p)")
            .expression_attribute_values(":pk", s(team))
            .expression_attribute_values(":p", s(prefix))
            .set_projection_expression(projection.map(str::to_string))
            .set_exclusive_start_key(start)
            .send()
            .await
            .map_err(err)?;
        out.extend(r.items().iter().cloned());
        start = r.last_evaluated_key().cloned();
        if start.is_none() {
            break;
        }
    }
    Ok(out)
}

pub async fn delete_pending(dynamo: &Client, table: &str, team: &str, p: &Pending) {
    let _ = dynamo
        .delete_item()
        .table_name(table)
        .key("pk", s(team))
        .key(
            "sk",
            s(&format!("{PENDING_PREFIX}{}#{}", p.person_id, p.id)),
        )
        .send()
        .await;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn saved_choices_that_dont_read_are_never_the_defaults() {
        assert_eq!(choices_from(None).unwrap(), LocalNotify::defaults());
        assert_eq!(choices_from(Some("")).unwrap(), LocalNotify::defaults());
        let e = choices_from(Some("{\"grid\": ")).unwrap_err();
        assert!(e.contains("don't read"), "{e}");
    }

    fn madrid() -> LocalNotify {
        let mut n = LocalNotify::defaults();
        n.time_zone = "Europe/Madrid".into();
        n
    }

    #[test]
    fn quiet_hours_hold_all_but_urgent_moments_in_the_persons_zone() {
        let mut n = madrid();
        // 21:30 in Madrid (20:30 UTC in winter): quiet.
        let night = Utc.with_ymd_and_hms(2026, 12, 14, 20, 30, 0).unwrap();
        n.digest.on = true;
        let r = route(&n, Moment::PrReady, night);
        assert!(r.now.is_empty() && r.digest && r.later.is_empty() && !r.email);
        // Urgent comes through; its email waits at any hour.
        let r = route(&n, Moment::NeedsAnswer, night);
        assert_eq!(r.now, vec![Channel::Desktop, Channel::Push]);
        assert!(r.email);
        n.quiet.urgent_through = false;
        let r = route(&n, Moment::NeedsAnswer, night);
        assert!(r.now.is_empty() && r.digest && r.email);
        // Progress someone asked to see stays under the bell at night, and
        // out of the digest.
        n.grid
            .get_mut(&Moment::Started)
            .unwrap()
            .insert(Channel::Desktop, true);
        assert_eq!(route(&n, Moment::Started, night), Route::default());
        // 11:00 in Madrid: as the grid says.
        let day = Utc.with_ymd_and_hms(2026, 12, 14, 10, 0, 0).unwrap();
        let r = route(&n, Moment::PrReady, day);
        assert_eq!(r.now, vec![Channel::Desktop]);
        assert!(r.digest);
        assert_eq!(route(&n, Moment::Started, day).now, [Channel::Desktop]);
    }

    #[test]
    fn with_the_digest_off_quiet_hours_hold_until_they_end() {
        // Gap 16: held moments were dropped.
        let n = madrid();
        let night = Utc.with_ymd_and_hms(2026, 12, 14, 20, 30, 0).unwrap();
        let r = route(&n, Moment::PrReady, night);
        assert!(r.now.is_empty() && !r.digest);
        assert_eq!(r.later, vec![Channel::Desktop]);
        // 08:00 in Madrid the next morning is 07:00 UTC.
        assert_eq!(
            r.release_at,
            Some(Utc.with_ymd_and_hms(2026, 12, 15, 7, 0, 0).unwrap())
        );
        // After midnight, the same morning.
        let late = Utc.with_ymd_and_hms(2026, 12, 15, 2, 0, 0).unwrap();
        assert_eq!(
            quiet_end(&n, late),
            Utc.with_ymd_and_hms(2026, 12, 15, 7, 0, 0).unwrap()
        );
    }

    #[test]
    fn spans_cross_midnight() {
        let mut n = LocalNotify::defaults();
        assert!(quiet_now(&n, 23 * 60));
        assert!(quiet_now(&n, 7 * 60));
        assert!(!quiet_now(&n, 12 * 60));
        n.quiet.from = "09:00".into();
        n.quiet.to = "17:00".into();
        assert!(quiet_now(&n, 12 * 60));
        assert!(!quiet_now(&n, 18 * 60));
    }

    #[test]
    fn a_daylight_saving_change_keeps_the_wall_clock() {
        // New York falls back on 1 November 2026, 02:00 to 01:00. Quiet
        // 19:00 to 08:00: 23:00 on 31 October (03:00 UTC on 1 November, EDT)
        // ends at 08:00 EST, 13:00 UTC: 10 hours, not 9.
        let mut n = LocalNotify::defaults();
        n.time_zone = "America/New_York".into();
        let before = Utc.with_ymd_and_hms(2026, 11, 1, 3, 0, 0).unwrap();
        assert!(holds(&n, Moment::PrReady, before));
        assert_eq!(
            quiet_end(&n, before),
            Utc.with_ymd_and_hms(2026, 11, 1, 13, 0, 0).unwrap()
        );
        // Madrid springs forward on 29 March 2026, 02:00 to 03:00. A quiet
        // end at 02:30 doesn't exist that night: it is 03:30 local, 01:30 UTC.
        let mut m = madrid();
        m.quiet.from = "23:00".into();
        m.quiet.to = "02:30".into();
        let night = Utc.with_ymd_and_hms(2026, 3, 28, 23, 0, 0).unwrap();
        assert!(holds(&m, Moment::PrReady, night));
        assert_eq!(
            quiet_end(&m, night),
            Utc.with_ymd_and_hms(2026, 3, 29, 1, 30, 0).unwrap()
        );
        // And in summer time the hour is local again: 00:30 local is 22:30
        // UTC the day before.
        let summer = Utc.with_ymd_and_hms(2026, 7, 1, 22, 0, 0).unwrap();
        assert_eq!(local_minutes("Europe/Madrid", summer), 0);
    }

    #[test]
    fn the_runner_gets_the_grid_and_quiet_hours_now() {
        let n = madrid();
        let night = Utc.with_ymd_and_hms(2026, 12, 14, 20, 30, 0).unwrap();
        let r = for_runner(&n, night);
        assert!(r.quiet_now && r.urgent_through);
        assert!(r.show_now(Moment::AskStart) && !r.show_now(Moment::Started));
    }
}
