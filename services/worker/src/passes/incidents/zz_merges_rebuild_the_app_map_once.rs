//! zz. A busy org's merges rebuilt the App map dozens of times a day. Every
//! push to a default branch queued a whole rebuild two minutes later, so a
//! day of forty merges was some twenty rebuilds, each reading every
//! repository and asking the model to work out and describe the parts
//! again. The journeys had their own small daily budget, but the build and
//! its descriptions had none: only the App map's daily ceiling held them,
//! and by default that is four times the feature's own 14 day median, never
//! under $25, so a week of costly rebuilds raised the very ceiling meant to
//! catch them. The team had no way to set a daily limit of its own, and a
//! feature an admin resumed ran with no limit for the rest of the day.
//!
//! Guarantees:
//! - pushes close together are one rebuild: after the default branches are
//!   quiet for a spell, at most once every few hours (both the team's own
//!   numbers), and a rebuild works only on the repositories that moved;
//! - every automatic model call asks the daily limits first: the feature's
//!   own (or the default), the team's on all automatic work together, and
//!   features turned off. A person's own ask (chat, a question to a team
//!   agent) never is;
//! - at a limit the work waits whole and says why and until when (the App
//!   map's build stops before its first call; a run pauses and goes on
//!   from its checkpoint), and it goes on by itself when the UTC day turns;
//! - a resume gives one more day's limit from where it stood, never the
//!   rest of the day without one.

use std::collections::BTreeMap;
use std::sync::Arc;

use common::app_map::{self as am, Rebuilds, Settle, Status};
use common::model_retry::ModelErrorKind;
use common::token_room::PauseKind;
use common::token_watch::{self as tw, PauseCache, Resume, Rows, Spend, WatchSettings};
use common::usage::{feature, with_feature, LimitCheck, UsageMeter};

const APP_MAP: &str = include_str!("../app_map.rs");

const HOUR: i64 = 3600;
const MIN: i64 = 60;

/// The day the busy org merged forty pull requests, 09:00 to 18:45 UTC.
fn merges() -> Vec<i64> {
    (0..40).map(|i| 9 * HOUR + i * 15 * MIN).collect()
}

/// Replays a day of pushes through the settle chain, as the worker runs it
/// (one chain per wait, a build taking a quarter of an hour): the builds
/// asked for, at what minute.
fn replay(pushes: &[i64], r: &Rebuilds) -> Vec<i64> {
    let mut st = Status {
        state: "ready".into(),
        ..Default::default()
    };
    let mut builds = Vec::new();
    // Minute by minute: a push notes itself; a settle chain looks when due.
    let mut next_look: Option<i64> = None;
    for now in (0..36 * HOUR).step_by(MIN as usize) {
        if st.state == "building" && now - st.at >= 15 * MIN {
            st = am::finished(Some(&st), &st.build.clone(), 3, "", now).unwrap();
        }
        if pushes.contains(&now) {
            let started_wait = st.waiting_since == 0;
            st = am::note_push(Some(&st), now, "chain").unwrap();
            if started_wait {
                next_look = Some(now + (r.quiet_minutes as i64 * MIN).min(900));
            }
        }
        if next_look.is_some_and(|t| now >= t) {
            next_look = match am::settle(now, Some(&st), r) {
                Settle::Drop => None,
                Settle::Wait(secs) => Some(now + secs.clamp(60, 900)),
                Settle::Build => {
                    let id = format!("b{}", builds.len());
                    let mut q = am::queue_next(Some(&st), now, &id).unwrap();
                    q.state = "building".into();
                    st = q;
                    builds.push(now);
                    None
                }
            };
        }
    }
    builds
}

#[test]
fn forty_merges_in_a_day_are_a_handful_of_rebuilds_not_one_each() {
    let r = Rebuilds::default();
    let builds = replay(&merges(), &r);
    // Before: one rebuild per push that found no build running (about one
    // in every two merges). Now: one every few hours while merges land, and
    // one after the last of them.
    assert!(
        (2..=5).contains(&builds.len()),
        "{} rebuilds at {builds:?}",
        builds.len()
    );
    for w in builds.windows(2) {
        assert!(
            w[1] - w[0] >= r.every_hours as i64 * HOUR,
            "two rebuilds closer than the team's spacing: {builds:?}"
        );
    }
    // The last merge is in the map the same evening, after the quiet spell.
    let last = *merges().last().unwrap();
    assert!(builds
        .iter()
        .any(|b| *b > last && *b <= last + r.every_hours as i64 * HOUR));
    // A team that wants it sooner says so on the App map's settings.
    let eager = Rebuilds {
        quiet_minutes: 10,
        every_hours: 1,
    };
    assert!(replay(&merges(), &eager).len() > builds.len());
    // One push on a quiet day is one rebuild, after the quiet spell.
    let one = replay(&[14 * HOUR], &r);
    assert_eq!(one, [14 * HOUR + r.quiet_minutes as i64 * MIN]);
}

#[test]
fn the_rebuild_settings_are_checked() {
    let ok = serde_json::json!({"quiet_minutes": 45, "every_hours": 6});
    assert_eq!(
        Rebuilds::from_body(&ok).unwrap(),
        Rebuilds {
            quiet_minutes: 45,
            every_hours: 6
        }
    );
    for bad in [
        serde_json::json!({"quiet_minutes": 0, "every_hours": 6}),
        serde_json::json!({"quiet_minutes": 45, "every_hours": 0}),
        serde_json::json!({"quiet_minutes": 45, "every_hours": 9999}),
        serde_json::json!({"quiet_minutes": "soon", "every_hours": 6}),
    ] {
        assert!(Rebuilds::from_body(&bad).is_err(), "{bad}");
    }
}

#[test]
fn a_rebuild_redoes_only_the_repositories_that_moved() {
    let heads = |pairs: &[(&str, &str)]| -> BTreeMap<String, String> {
        pairs
            .iter()
            .map(|(r, h)| (r.to_string(), h.to_string()))
            .collect()
    };
    let job = crate::passes::app_map::Job {
        heads: heads(&[("acme/web", "b2"), ("acme/api", "a1"), ("acme/jobs", "c1")]),
        built: heads(&[("acme/web", "b1"), ("acme/api", "a1"), ("acme/jobs", "c1")]),
        extractor: am::EXTRACTOR_VERSION.to_string(),
        ..Default::default()
    };
    assert_eq!(crate::passes::app_map::moved_repos(&job), ["acme/web"]);
    // A first map is every repository.
    let first = crate::passes::app_map::Job {
        built: BTreeMap::new(),
        ..job.clone()
    };
    assert_eq!(crate::passes::app_map::moved_repos(&first).len(), 3);
}

#[test]
fn what_each_rebuild_used_is_kept_for_the_week() {
    let now = 10 * 86_400;
    let mut st = am::queue_next(None, now - 2 * HOUR, "b1").unwrap();
    st.state = "building".into();
    st = am::add_spend(Some(&st), "b1", 1.25, 300_000).unwrap();
    st = am::add_spend(Some(&st), "b1", 0.5, 120_000).unwrap();
    // Another build's spend never lands on this one.
    assert!(am::add_spend(Some(&st), "b9", 3.0, 9_000).is_none());
    st = am::finished(Some(&st), "b1", 3, "", now - HOUR).unwrap();
    assert_eq!(st.history.len(), 1);
    assert_eq!(st.history[0].usd(), 1.75);
    assert_eq!(st.history[0].tokens, 420_000);
    assert_eq!((st.spent_micros, st.spent_tokens), (0, 0));
    // The week is told in tokens: dollars stay on Settings, Budget.
    let (builds, each, total) = am::week_of(&st.history, now);
    assert_eq!((builds, each, total), (1, 420_000, 420_000));
    // A week later it has left the week.
    assert_eq!(am::week_of(&st.history, now + 8 * 86_400).0, 0);
}

// ── The daily limits, before every automatic call ───────────────────────────

/// The analytics and settings tables of a team whose automatic work spent
/// `today` so far.
struct Day {
    today: BTreeMap<String, Spend>,
    settings: WatchSettings,
}

impl Rows for Day {
    async fn day(&self, _team: &str, day: &str) -> Result<BTreeMap<String, Spend>, String> {
        let now = chrono::Utc::now().format("%Y-%m-%d").to_string();
        Ok(if day == now {
            self.today.clone()
        } else {
            BTreeMap::new()
        })
    }
    async fn settings(&self, _team: &str) -> WatchSettings {
        self.settings.clone()
    }
}

/// The check before each call, over [`Day`]: the real `PauseCache`.
struct Check {
    rows: Day,
    cache: PauseCache,
}

#[async_trait::async_trait]
impl LimitCheck for Check {
    async fn reached(&self, _team_id: &str) -> Option<String> {
        None
    }
    async fn feature_paused(&self, team_id: &str, f: &str) -> Option<String> {
        self.cache.refusal(&self.rows, team_id, f).await
    }
}

fn spend(pairs: &[(&str, f64)]) -> BTreeMap<String, Spend> {
    pairs
        .iter()
        .map(|(f, u)| {
            (
                f.to_string(),
                Spend {
                    usd: *u,
                    calls: 10,
                    tokens: 0,
                },
            )
        })
        .collect()
}

/// Whether a call under `f` may start, through the meter every model client
/// holds (`UsageMeter::admit`).
async fn admitted(check: &Arc<Check>, f: &'static str) -> Result<(), ModelErrorKind> {
    let (meter, _) = UsageMeter::memory("TEAM#acme");
    let meter = meter.with_limits(check.clone());
    with_feature(f, meter.admit()).await.map_err(|e| e.kind)
}

#[tokio::test]
async fn a_feature_at_its_daily_limit_makes_no_model_call_whatever_the_path() {
    // Every automatic feature at a limit of its own of $5, spent $5 today.
    let all = tw::limited_features();
    let mut settings = WatchSettings::default();
    for f in &all {
        settings.ceilings.insert(f.to_string(), 5.0);
    }
    let today: Vec<(&str, f64)> = all.iter().map(|f| (*f, 5.0)).collect();
    let check = Arc::new(Check {
        rows: Day {
            today: spend(&today),
            settings,
        },
        cache: PauseCache::default(),
    });
    // The App map build, describe and journeys, reviews, follow-ups,
    // security fixes, runs: no call starts.
    for f in &all {
        assert_eq!(
            admitted(&check, f).await,
            Err(ModelErrorKind::LimitReached),
            "{f} made a call at its limit"
        );
    }
    // A person's own ask is never held.
    for f in tw::exempt() {
        assert_eq!(admitted(&check, f).await, Ok(()), "{f}");
    }
}

#[tokio::test]
async fn the_teams_limit_holds_all_automatic_work_and_never_chat() {
    let check = Arc::new(Check {
        rows: Day {
            // $30 of app map and $30 of reviews: each under its default.
            today: spend(&[
                (feature::APP_MAP, 30.0),
                (feature::REVIEW, 30.0),
                (feature::BRAIN, 500.0),
            ]),
            settings: WatchSettings {
                team_ceiling: Some(60.0),
                ..Default::default()
            },
        },
        cache: PauseCache::default(),
    });
    for f in [feature::APP_MAP, feature::RUN, feature::SECURITY_FIX] {
        assert_eq!(admitted(&check, f).await, Err(ModelErrorKind::LimitReached));
    }
    assert_eq!(admitted(&check, feature::BRAIN).await, Ok(()));
    assert_eq!(admitted(&check, feature::CHAT).await, Ok(()));
}

#[tokio::test]
async fn a_feature_turned_off_makes_no_call_even_with_nothing_spent() {
    let mut settings = WatchSettings::default();
    settings.off.insert(feature::APP_MAP.into());
    let check = Arc::new(Check {
        rows: Day {
            today: BTreeMap::new(),
            settings,
        },
        cache: PauseCache::default(),
    });
    assert_eq!(
        admitted(&check, feature::APP_MAP).await,
        Err(ModelErrorKind::LimitReached)
    );
    assert_eq!(admitted(&check, feature::REVIEW).await, Ok(()));
}

#[test]
fn the_day_turning_lifts_every_daily_limit_and_a_resume_is_one_more_day() {
    let mut s = WatchSettings {
        team_ceiling: Some(40.0),
        ..Default::default()
    };
    s.ceilings.insert("app_map".into(), 8.0);
    assert!(s.refusal("app_map", "2026-12-10", 8.0, 0.0).is_some());
    assert!(s.team_refusal("2026-12-10", 40.0).is_some());
    // 00:00 UTC: a new day row, nothing spent.
    assert!(s.refusal("app_map", "2026-12-11", 0.0, 0.0).is_none());
    assert!(s.team_refusal("2026-12-11", 0.0).is_none());
    // An admin resumes the App map at $8: it has $8 more today, not the
    // rest of the day without a limit.
    s.resumed.insert(
        "app_map".into(),
        Resume {
            day: "2026-12-10".into(),
            from_usd: Some(8.0),
        },
    );
    assert!(s.refusal("app_map", "2026-12-10", 15.0, 0.0).is_none());
    assert!(s.refusal("app_map", "2026-12-10", 16.0, 0.0).is_some());
}

#[test]
fn the_default_limit_rose_with_the_maps_own_spend() {
    // What the busy org's App map had: a quiet month, then $19 a day.
    let quiet: Vec<BTreeMap<String, Spend>> = (0..14).map(|_| spend(&[("app_map", 0.3)])).collect();
    let busy: Vec<BTreeMap<String, Spend>> = (0..14).map(|_| spend(&[("app_map", 19.0)])).collect();
    let before = tw::ceiling_usd(None, tw::feature_day_median(&quiet, "app_map"));
    let after = tw::ceiling_usd(None, tw::feature_day_median(&busy, "app_map"));
    assert_eq!(before, tw::CEILING_FLOOR_USD);
    assert_eq!(
        after, 76.0,
        "the default follows the feature's own spend up"
    );
    // A limit the team sets does not move.
    assert_eq!(
        tw::ceiling_usd(Some(10.0), tw::feature_day_median(&busy, "app_map")),
        10.0
    );
}

#[test]
fn at_a_limit_the_map_and_runs_wait_whole_and_say_until_when() {
    // The App map asks before every step and before a settled rebuild, so
    // a held map makes no call, and says why on its page.
    let run = &APP_MAP[APP_MAP.find("pub async fn run(").unwrap()..];
    let run = &run[..run.find("\n}\n").unwrap()];
    // `limit_hold` asks both the month's token limit and the daily one.
    let lh = &APP_MAP[APP_MAP.find("async fn limit_hold(").unwrap()..];
    let lh = &lh[..lh.find("\n}\n").unwrap()];
    assert!(lh.contains("month_refusal") && lh.contains("feature_refusal"));
    let asked = run.find("limit_hold").expect("the step asks the limit");
    assert!(
        asked < run.find("step(state, msg").unwrap(),
        "asked before the step's calls"
    );
    let settle = &APP_MAP[APP_MAP.find("async fn settle_step(").unwrap()..];
    assert!(
        settle.find("limit_hold").unwrap() < settle.find("am::queue_build").unwrap(),
        "a settled rebuild asks first"
    );
    let now = 10 * 86_400 + 15 * HOUR;
    let mut st = am::queue_next(None, now - MIN, "b1").unwrap();
    st.state = "building".into();
    let why = tw::refusal_text("App map", 8.0);
    let until = 11 * 86_400;
    let held = am::hold(Some(&st), "b1", &why, "", until, now, "c1").unwrap();
    assert_eq!(held.state, "failed");
    assert_eq!(held.held, why);
    assert_eq!(held.held_until, until);
    assert!(held.waiting_since > 0, "the pushes wait to be rebuilt");
    assert_eq!(held.history.last().unwrap().state, "held");
    // The next build clears it.
    let next = am::queue_next(Some(&held), until + MIN, "b2").unwrap();
    assert!(next.held.is_empty() && next.waiting_since == 0);
    // A run refused by a daily limit pauses and goes on at the day's turn.
    let at = chrono::DateTime::from_timestamp(now, 0).unwrap();
    let needs = common::run_recovery::usage_limit_at(&format!("Review failed: {why}"), at);
    let p = needs.pause.unwrap();
    assert_eq!(p.kind, PauseKind::DailyLimit);
    assert_eq!(p.resumes_at, "1970-01-12T00:00:00+00:00");
    assert!(p.line.contains("Resumes by itself"), "{}", p.line);
}
