//! Voyages: the daily digest email and the one-per-moment chat messages.
//!
//! On the periodic tick, for each team's running voyage:
//!
//! - **The daily digest** (`voyage_digest` template) goes to `digest_to`,
//!   else the owner, just after `digest_hour` in the team's time zone, on
//!   the days something waits on a person or is stuck: the forecast and what
//!   moved it, what needs them, stuck items, since yesterday and tokens.
//! - **Moments** (a question, a plan to approve, a stuck item on the longest
//!   chain, a milestone end check failing, the budget reached, a tracker
//!   conflict) post once each to the team's Slack or Teams webhooks, with
//!   the voyage's name and a fixed phrase only. Progress never posts.
//!
//! Model cost is tokens in both; dollars never appear.

use chrono::{DateTime, Utc};
use common::voyage::{Voyage, VoyageState};
use common::voyage_pm::{self as pm, Facts};
use common::voyage_store::{self, DynamoVoyages};
use tracing::{info, warn};

use super::local_run::s;
use crate::WorkerState;

/// The unsubscribe purpose of the digest's signed link.
pub(crate) const UNSUBSCRIBE_PURPOSE: &str = "voyage_digest";
const SENT_PREFIX: &str = "VOYAGE_DIGEST_SENT#";
const WEEKLY_PREFIX: &str = "VOYAGE_WEEKLY_SENT#";
/// A moment's claim lasts this long; the same moment never posts twice.
const MOMENT_SECS: u64 = 30 * 86_400;

fn store(state: &WorkerState) -> DynamoVoyages {
    DynamoVoyages {
        dynamo: state.dynamo.clone(),
        plans_table: state.config.plans_table_name.clone(),
        settings_table: state.config.settings_table_name.clone(),
        jira_config_table: state.config.jira_config_table_name.clone(),
    }
}

fn running(v: &Voyage) -> bool {
    matches!(
        v.state,
        VoyageState::Running | VoyageState::Paused | VoyageState::OverBudget
    )
}

/// The periodic tick: every team's running voyages.
pub(crate) async fn sweep(state: &WorkerState) {
    let now = Utc::now();
    let mut sent = 0usize;
    for team in crate::passes::learning_wait::teams(state).await {
        sent += team_voyages(state, &team, now).await;
    }
    if sent > 0 {
        info!(sent, "Voyages: digests and moments sent");
    }
}

async fn team_voyages(state: &WorkerState, team: &str, now: DateTime<Utc>) -> usize {
    let st = store(state);
    let Ok(heads) = voyage_store::list(&st, team).await else {
        return 0;
    };
    let mut sent = 0;
    for head in heads.iter().filter(|v| v.state == VoyageState::Done) {
        record_quality(state, &st, team, head).await;
    }
    for head in heads.iter().filter(|v| running(v)) {
        let Ok(Some(v)) = voyage_store::load(&st, team, &head.id).await else {
            continue;
        };
        sent += one_voyage(state, &st, team, v, now).await;
    }
    sent
}

/// What the project manager reads, as far as the worker sees it.
async fn facts(st: &DynamoVoyages, team: &str, v: &Voyage, now: i64) -> Facts {
    use common::voyage_store::VoyageStore;
    let since = pm::iso(pm::yesterday_from(now) - 2 * 86_400);
    let (events, decisions, settings, tz) = tokio::join!(
        voyage_store::events_since(st, team, &v.id, &since),
        voyage_store::decisions(st, team, &v.id, None, 50),
        st.team_settings(team),
        pm::team_time_zone(&st.dynamo, &st.settings_table, team, &v.owner),
    );
    Facts {
        now,
        tz,
        events: events.unwrap_or_default(),
        decisions: decisions.unwrap_or_default(),
        budget: if v.settings.token_budget > 0 {
            v.settings.token_budget
        } else {
            settings
                .map(|s| s.default_budget())
                .unwrap_or(voyage_store::DEFAULT_TOKEN_BUDGET)
        },
        ..Facts::default()
    }
}

async fn one_voyage(
    state: &WorkerState,
    st: &DynamoVoyages,
    team: &str,
    v: Voyage,
    now: DateTime<Utc>,
) -> usize {
    let f = facts(st, team, &v, now.timestamp()).await;
    let top = pm::top_stuck(&pm::stuck(&v, &f));
    let needs = pm::needs_you(&v, &f, &top);
    let app = common::public_urls::app_url_from_env().trim_end_matches('/');
    let link = format!("{app}/voyages/detail?id={}", v.id);
    let mut sent = 0;
    // Moments: one post each.
    sent += post_moments(state, team, &v, &needs, &top, &link).await;
    // Items given to people, and their noes: one email per person.
    sent += tell_assignments(state, st, team, &v, app, now).await;
    // The weekly summary, to everyone on the voyage, Monday at the digest hour.
    let wk_sk = format!("{WEEKLY_PREFIX}{}", v.id);
    let last_week = super::local_run::land::settings_text(state, team, &wk_sk).await;
    if let Some(week) = pm::weekly_due(&v, &f.tz, &last_week, now.timestamp()) {
        let _ = state
            .dynamo
            .put_item()
            .table_name(&state.config.settings_table_name)
            .item("pk", s(team))
            .item("sk", s(&wk_sk))
            .item("data", s(&week))
            .send()
            .await;
        let since = pm::iso(now.timestamp() - 7 * 86_400);
        let week_events = voyage_store::events_since(st, team, &v.id, &since)
            .await
            .unwrap_or_default();
        let (mut ids, names) = pm::weekly_people(&v);
        if !names.is_empty() {
            for (id, name) in super::weekly_summary::member_names(state, team).await {
                if names.iter().any(|n| n.eq_ignore_ascii_case(&name)) && !ids.contains(&id) {
                    ids.push(id);
                }
            }
        }
        let settings = format!("{app}/settings/notifications/");
        for person in ids {
            let ok =
                super::weekly_summary::send_voyage_weekly(state, team, &person, |unsubscribe| {
                    pm::weekly_params(
                        &v,
                        &needs,
                        &week_events,
                        f.now,
                        &f.tz,
                        &link,
                        &settings,
                        unsubscribe,
                    )
                })
                .await;
            if ok {
                sent += 1;
            }
        }
    }
    // The daily digest.
    let last =
        super::local_run::land::settings_text(state, team, &format!("{SENT_PREFIX}{}", v.id)).await;
    if !pm::digest_due(v.settings.digest_hour, &f.tz, &last, now.timestamp())
        || !pm::worth_a_digest(&needs, &top)
    {
        return sent;
    }
    let today = super::local_run::digest::local_date(&f.tz, now);
    // Today's mark is taken first, and only if no other tick took it
    // (two ticks at once send one digest); it is given back below if no
    // email went, so the next tick tries again.
    let mark = |value: String, only_new: bool| {
        let mut put = state
            .dynamo
            .put_item()
            .table_name(&state.config.settings_table_name)
            .item("pk", s(team))
            .item("sk", s(&format!("{SENT_PREFIX}{}", v.id)))
            .item("data", s(&value));
        if only_new {
            put = put
                .condition_expression("attribute_not_exists(#d) OR #d <> :today")
                .expression_attribute_names("#d", "data")
                .expression_attribute_values(":today", s(&value));
        }
        put.send()
    };
    if mark(today.clone(), true).await.is_err() {
        return sent;
    }
    let since = pm::since_yesterday(&f.events, f.now);
    let mut off = std::collections::BTreeSet::new();
    for person in pm::digest_to(&v) {
        if digest_off(state, team, &person).await {
            off.insert(person);
        }
    }
    let to = pm::digest_recipients(&v, &off);
    let (recipients, mut digests) = (to.len(), 0usize);
    for person in to {
        let reason = if person == v.owner { "owner" } else { "chosen" };
        let settings = format!("{link}&tab=settings");
        let ok = send(state, team, &person, |unsubscribe| {
            pm::digest_params(
                &v,
                &f,
                &needs,
                &top,
                &since,
                &link,
                &settings,
                unsubscribe,
                reason,
            )
        })
        .await;
        if ok {
            sent += 1;
            digests += 1;
        }
    }
    let keep = pm::digest_mark(&last, &today, digests, recipients);
    if keep != today {
        let _ = mark(keep, false).await;
    }
    sent
}

/// Posts the voyage's moments that haven't posted yet (each once, by its
/// claim): the periodic tick, and the run engine at the moment it happens
/// ([`moments_now`]).
async fn post_moments(
    state: &WorkerState,
    team: &str,
    v: &Voyage,
    needs: &[common::voyage::NeedsYou],
    top: &[pm::ItemStuck],
    link: &str,
) -> usize {
    let mut sent = 0;
    let chain: Vec<String> = {
        let days = |_: &common::voyage::Item| 1.0;
        common::voyage_forecast::longest_chain(&v.items, &days)
    };
    for (key, item_key, moment) in pm::moments(v, needs, top, &chain) {
        let won = common::claim::claim(
            &state.dynamo,
            &state.config.settings_table_name,
            team,
            &key,
            MOMENT_SECS,
        )
        .await;
        if won != common::claim::Claim::Won {
            continue;
        }
        let msg = pm::chat_card(v, &item_key, moment, link);
        let channels = super::security_fixes::team_channels(state, team)
            .await
            .get(common::notify::route::Kind::Update);
        let ok = common::notify::deliver_recorded(
            &common::notify::Http(&state.http),
            &channels,
            &msg,
            "voyage_moment",
            &state.dynamo,
            &state.config.settings_table_name,
            team,
        )
        .await
        .any_ok();
        if ok {
            sent += 1;
        } else {
            warn!(team, moment, "Voyages: a moment reached no chat channel");
        }
    }
    sent
}

/// The run engine's "tell": the voyage's moments post now, not at the next
/// tick (the same claims, so nothing posts twice).
pub(crate) async fn moments_now(state: &WorkerState, team: &str, voyage_id: &str) -> usize {
    let st = store(state);
    let Ok(Some(v)) = voyage_store::load(&st, team, voyage_id).await else {
        return 0;
    };
    let f = facts(&st, team, &v, Utc::now().timestamp()).await;
    let top = pm::top_stuck(&pm::stuck(&v, &f));
    let needs = pm::needs_you(&v, &f, &top);
    let app = common::public_urls::app_url_from_env().trim_end_matches('/');
    let link = format!("{app}/voyages/detail?id={}", v.id);
    post_moments(state, team, &v, &needs, &top, &link).await
}

/// Sends the digest to one person, with a signed unsubscribe link.
/// Tells each assignee, once, about the items someone gave them (one email
/// per person per voyage, however many items), and whoever gave an item
/// about a no. An item is marked told only when its email went out; a
/// person who turned voyage emails off is marked told without one (For you
/// still shows it).
async fn tell_assignments(
    state: &WorkerState,
    st: &DynamoVoyages,
    team: &str,
    v: &Voyage,
    app: &str,
    now: DateTime<Utc>,
) -> usize {
    use common::voyage_assign as va;
    let at = now.to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
    let mut sent = 0;
    let mut told: Vec<String> = Vec::new();
    for (person, items) in va::untold(v) {
        let ok = digest_off(state, team, &person).await
            || send_template(state, team, &person, "voyage_assignment", |unsubscribe| {
                let mut p = va::asked_params(v, &items, app);
                p.insert("unsubscribe".into(), unsubscribe.into());
                p
            })
            .await;
        if ok {
            sent += 1;
            told.extend(items.iter().map(|i| i.id.clone()));
        }
    }
    for it in va::untold_declines(v) {
        let to = if it.assigned_by_id.is_empty() {
            v.owner.clone()
        } else {
            it.assigned_by_id.clone()
        };
        let ok = digest_off(state, team, &to).await
            || send_template(state, team, &to, "voyage_assignment", |unsubscribe| {
                let mut p = va::declined_params(v, it, app);
                p.insert("unsubscribe".into(), unsubscribe.into());
                p
            })
            .await;
        if ok {
            sent += 1;
            told.push(it.id.clone());
        }
    }
    for id in told {
        let r = voyage_store::patch_item(st, team, &v.id, &id, |it| {
            it.told_at = at.clone();
        })
        .await;
        if let Err(e) = r {
            warn!(team, voyage = %v.id, error = %e, "Voyages: an item told about its assignment wasn't marked");
        }
    }
    sent
}

async fn send(
    state: &WorkerState,
    team: &str,
    person: &str,
    params: impl FnOnce(&str) -> serde_json::Map<String, serde_json::Value>,
) -> bool {
    send_template(state, team, person, "voyage_digest", params).await
}

async fn send_template(
    state: &WorkerState,
    team: &str,
    person: &str,
    template: &'static str,
    params: impl FnOnce(&str) -> serde_json::Map<String, serde_json::Value>,
) -> bool {
    let Some(m) = super::local_run::member(state, team, person).await else {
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
    let Some(email) = common::mail::own_email(template, &p) else {
        warn!(team, "Voyages: the digest didn't pass its template's check");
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
        &state.config.settings_table_name,
        team,
        &common::mail::delivery(template, &m.email, &sent, clock.ms()),
    )
    .await;
    sent.is_ok()
}

/// Where a finished voyage's breakdown-quality record is kept.
pub(crate) fn quality_sk(voyage_id: &str) -> String {
    format!("{}{voyage_id}", pm::QUALITY_PREFIX)
}

/// Once, when a voyage is done: its breakdown-quality record, with the
/// lesson it teaches the planner when there is one. The next voyage's
/// earned room is read from these records.
async fn record_quality(state: &WorkerState, st: &DynamoVoyages, team: &str, head: &Voyage) {
    let table = &state.config.settings_table_name;
    let have = state
        .dynamo
        .get_item()
        .table_name(table)
        .key("pk", s(team))
        .key("sk", s(&quality_sk(&head.id)))
        .send()
        .await
        .ok()
        .and_then(|r| r.item)
        .is_some();
    if have {
        return;
    }
    let Ok(Some(v)) = voyage_store::load(st, team, &head.id).await else {
        return;
    };
    let decisions = voyage_store::decisions(st, team, &v.id, None, voyage_store::MAX_DECISIONS)
        .await
        .unwrap_or_default();
    let date = |s: &str| DateTime::parse_from_rfc3339(s).map(|d| d.date_naive()).ok();
    let done = date(&v.done_at).unwrap_or_else(|| Utc::now().date_naive());
    let first = chrono::NaiveDate::parse_from_str(&v.forecast.likely, "%Y-%m-%d").ok();
    let q = pm::breakdown_quality(&v, &decisions, first, done, &Default::default());
    let Ok(doc) = serde_json::to_string(&q) else {
        return;
    };
    let mut put = state
        .dynamo
        .put_item()
        .table_name(table)
        .item("pk", s(team))
        .item("sk", s(&quality_sk(&v.id)))
        .item("data", s(&doc))
        .item("done_at", s(&q.done_at))
        .condition_expression("attribute_not_exists(sk)");
    if let Some(lesson) = q.lesson() {
        put = put.item("lesson", s(&lesson));
    }
    if put.send().await.is_ok() {
        info!(team, voyage = %v.id, "Voyages: breakdown quality recorded");
    }
}

/// The person turned voyage digests off from an email link
/// (`voyage_pm::digest_off_sk`).
async fn digest_off(state: &WorkerState, team: &str, person: &str) -> bool {
    state
        .dynamo
        .get_item()
        .table_name(&state.config.settings_table_name)
        .key("pk", s(team))
        .key("sk", s(&pm::digest_off_sk(person)))
        .send()
        .await
        .ok()
        .and_then(|r| r.item)
        .is_some()
}
