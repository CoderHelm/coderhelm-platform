//! The daily digest for runs on people's machines: on the periodic tick,
//! each person whose digest is on and due (their `digest.at`, in their time
//! zone, once a local day) gets one email with what waited for it
//! (`notify::Pending` with channel digest), oldest first, then those are
//! gone. Nothing pending, no email. Every link comes from
//! `common::local_runs::links`, made absolute once.

use chrono::{DateTime, Utc};
use common::local_runs::api::machines::{Channel, LocalNotify};
use common::local_runs::links::{self, Page};
use common::local_runs::notify::{self, Pending};
use tracing::{info, warn};

use super::s;
use crate::WorkerState;

/// The unsubscribe purpose of the digest's signed link.
pub(crate) const UNSUBSCRIBE_PURPOSE: &str = "local_digest";

const SENT_PREFIX: &str = "LOCAL_DIGEST_SENT#";

/// The person's local date at `now` (`YYYY-MM-DD`).
pub(crate) fn local_date(time_zone: &str, now: DateTime<Utc>) -> String {
    match time_zone.parse::<chrono_tz::Tz>() {
        Ok(tz) => now.with_timezone(&tz).format("%Y-%m-%d").to_string(),
        Err(_) => now.format("%Y-%m-%d").to_string(),
    }
}

/// `HH:MM` as minutes after midnight.
fn minutes(hm: &str) -> Option<u32> {
    let (h, m) = hm.split_once(':')?;
    let (h, m): (u32, u32) = (h.parse().ok()?, m.parse().ok()?);
    (h < 24 && m < 60).then_some(h * 60 + m)
}

/// The digest is due: on, its time of day passed in the person's zone, and
/// not sent yet on their local date.
pub(crate) fn due(n: &LocalNotify, last_sent: &str, now: DateTime<Utc>) -> bool {
    let Some(at) = minutes(&n.digest.at) else {
        return false;
    };
    n.digest.on
        && notify::local_minutes(&n.time_zone, now) >= at
        && last_sent != local_date(&n.time_zone, now)
}

/// The fixed line for a moment.
pub(crate) fn line(p: &Pending) -> String {
    format!(
        "{}: {}",
        p.ticket_key,
        common::local_runs::api::notify::phrase(&p.kind)
    )
}

/// The template's parameters for the items.
pub(crate) fn params(
    team: &str,
    items: &[Pending],
    app: &str,
    unsubscribe: &str,
) -> serde_json::Map<String, serde_json::Value> {
    use common::mail::templates::{fit, LIST_MAX};
    use serde_json::json;
    let mut m = json!({
        "team": fit(if team.is_empty() { "Your team" } else { team }, 80),
        "total": items.len(),
        "link": Page::ForYou.url_on(app),
        "settings": Page::Notifications.url_on(app),
        "unsubscribe": unsubscribe,
    });
    for (i, p) in items.iter().take(LIST_MAX).enumerate() {
        let k = i + 1;
        m[format!("item{k}_title")] = json!(fit(&line(p), 200));
        m[format!("item{k}_link")] = json!(links::absolute(app, &p.link));
    }
    m.as_object().cloned().unwrap_or_default()
}

/// Sends the digest (`template`) to the person, with a signed unsubscribe
/// link that turns off the digest only. `params` gets the link. True when
/// sent.
pub(crate) async fn send_mail(
    state: &WorkerState,
    team: &str,
    person: &str,
    template: &'static str,
    params: impl FnOnce(&str) -> serde_json::Map<String, serde_json::Value>,
) -> bool {
    let table = &state.config.settings_table_name;
    let Some(m) = super::member(state, team, person).await else {
        return false;
    };
    if m.email.is_empty() || state.secrets.jwt_secret.is_empty() {
        return false;
    }
    let token = common::unsubscribe::sign(
        &state.secrets.jwt_secret,
        team,
        person,
        UNSUBSCRIBE_PURPOSE,
        Utc::now().timestamp() + common::unsubscribe::VALID_SECS,
    );
    let link = common::unsubscribe::url(&token);
    let p = params(&link);
    let Some(email) = common::mail::own_email_with_api(template, &p) else {
        warn!(
            team,
            template, "Local runs: an email didn't pass its template's check"
        );
        return false;
    };
    let mail = common::mail::Mail {
        kind: template.into(),
        to: m.email.clone(),
        template,
        params: p,
        ses: common::mail::SesBody::Simple {
            subject: email.subject.clone(),
            text: email.text.clone(),
            html: Some(email.html.clone()),
            headers: crate::passes::weekly_summary::unsubscribe_headers(&link)
                .into_iter()
                .map(|(k, v)| (k.to_string(), v))
                .collect(),
        },
    };
    let clock = common::deliveries::Clock::start();
    let sent = common::mail::send(&crate::clients::email::sender(state), &mail).await;
    common::deliveries::record(
        &state.dynamo,
        table,
        team,
        &common::mail::delivery(template, &m.email, &sent, clock.ms()),
    )
    .await;
    sent.is_ok()
}

/// The periodic tick: every team's pending digests.
pub(crate) async fn sweep(state: &WorkerState) {
    let now = Utc::now();
    let mut sent = 0usize;
    for team in crate::passes::learning_wait::teams(state).await {
        sent += team_digests(state, &team, now).await;
    }
    if sent > 0 {
        info!(sent, "Local runs: daily digests sent");
    }
}

async fn team_digests(state: &WorkerState, team: &str, now: DateTime<Utc>) -> usize {
    // The people with anything pending, every page.
    let people = match notify::pending_people(
        &state.dynamo,
        &state.config.settings_table_name,
        team,
    )
    .await
    {
        Ok(p) => p,
        Err(e) => {
            warn!(team, error = %e, "Local runs: pending digest items unreadable");
            return 0;
        }
    };
    let mut sent = 0;
    for person in people {
        if person_digest(state, team, &person, now).await {
            sent += 1;
        }
    }
    sent
}

async fn person_digest(state: &WorkerState, team: &str, person: &str, now: DateTime<Utc>) -> bool {
    let table = &state.config.settings_table_name;
    let choices = super::notify_choices(state, team, person).await;
    let last = super::land::settings_text(state, team, &format!("{SENT_PREFIX}{person}")).await;
    if !due(&choices, &last, now) {
        return false;
    }
    let items: Vec<Pending> = match notify::pending(&state.dynamo, table, team, person).await {
        Ok(v) => v
            .into_iter()
            .filter(|p| p.channel == Channel::Digest)
            .collect(),
        Err(e) => {
            warn!(team, error = %e, "Local runs: pending digest items unreadable");
            return false;
        }
    };
    // Marked sent for the day whatever follows: one try a day.
    let _ = state
        .dynamo
        .put_item()
        .table_name(table)
        .item("pk", s(team))
        .item("sk", s(&format!("{SENT_PREFIX}{person}")))
        .item("data", s(&local_date(&choices.time_zone, now)))
        .send()
        .await;
    if items.is_empty() {
        return false;
    }
    let app = common::public_urls::app_url_from_env().trim_end_matches('/');
    let sent = send_mail(state, team, person, "local_digest", |unsubscribe| {
        params("", &items, app, unsubscribe)
    })
    .await;
    if !sent {
        return false;
    }
    for item in &items {
        notify::delete_pending(&state.dynamo, table, team, item).await;
    }
    true
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::TimeZone;

    fn choices(at: &str, tz: &str) -> LocalNotify {
        let mut n = LocalNotify::defaults();
        n.digest.at = at.into();
        n.time_zone = tz.into();
        n
    }

    #[test]
    fn the_digest_is_due_once_a_local_day_after_its_time() {
        // 07:45 UTC is 08:45 in Madrid in December.
        let now = Utc.with_ymd_and_hms(2026, 12, 14, 7, 45, 0).unwrap();
        let n = choices("08:30", "Europe/Madrid");
        assert!(due(&n, "", now));
        assert!(!due(&n, "2026-12-14", now));
        assert!(due(&n, "2026-12-13", now));
        let early = choices("09:00", "Europe/Madrid");
        assert!(!due(&early, "", now));
        let mut off = n.clone();
        off.digest.on = false;
        assert!(!due(&off, "", now));
    }

    use common::local_runs::api::machines::Moment;

    fn pending(moment: Moment, kind: &str) -> Pending {
        Pending {
            id: "01J".into(),
            person_id: "USER#priya".into(),
            moment,
            channel: Channel::Digest,
            kind: kind.into(),
            ticket_key: "SHOP-412".into(),
            run_id: "run-1".into(),
            link: Page::Run("run-1").path(),
            at: 0,
            key: String::new(),
            release_at: 0,
        }
    }

    #[test]
    fn items_are_ticket_keys_and_fixed_lines() {
        assert_eq!(
            line(&pending(Moment::PrReady, "finished")),
            "SHOP-412: pull request open"
        );
        assert_eq!(
            line(&pending(Moment::MovedToCloud, "moved_to_cloud")),
            "SHOP-412: moved to CoderHelm's cloud"
        );
        let items: Vec<Pending> = (0..7).map(|_| pending(Moment::Fixed, "fixed")).collect();
        let p = params(
            "Larkspur",
            &items,
            "https://helm.example.org",
            "https://helm.example.org/email/unsubscribe?t=x",
        );
        assert_eq!(p["total"], 7);
        // A real page, with the host once (gaps 5 and 6).
        assert_eq!(
            p["item1_link"],
            "https://helm.example.org/runs/detail?id=run-1"
        );
        for k in ["link", "settings", "item1_link"] {
            assert!(links::page_of(p[k].as_str().unwrap()).is_some(), "{k}");
        }
        assert!(p.contains_key("item5_title") && !p.contains_key("item6_title"));
    }

    #[test]
    fn the_digest_passes_its_template() {
        let items = vec![pending(Moment::PrReady, "finished")];
        let app = common::public_urls::app_url_from_env();
        let app = app.trim_end_matches('/');
        let p = params(
            "Larkspur",
            &items,
            app,
            &format!("{app}/email/unsubscribe?t=x"),
        );
        assert!(common::mail::own_email_with_api("local_digest", &p).is_some());
    }
}
