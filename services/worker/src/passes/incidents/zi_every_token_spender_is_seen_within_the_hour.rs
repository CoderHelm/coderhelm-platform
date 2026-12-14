//! zi. A review fix loop spent tens of millions of input tokens in a day and
//! nobody knew until the bill: only runs had a cap, the one alarm looked at
//! whole days and only after a run ended, and reviews, the app map and alerts
//! had neither. The audit that followed found more of the same shape that no
//! alarm would have caught: the app map spent its whole daily tracing budget
//! every day, weekends included, because a queue of changed entries was never
//! empty, and reviews paid again for commits they had already reviewed.
//!
//! Guarantee: every model call lands on its hour's row with its feature and
//! its subject (a run or a pull request). Once an hour the watch compares each
//! feature's last hour with the same hour on past days, and its day with its
//! 14 day median; a feature over three times its usual is told to the team's
//! admins in the hour that follows, naming the feature, the dollars, the top
//! spenders and a link. A feature's daily ceiling (the team's own, or four
//! times its 14 day median and never under a floor) pauses its automatic
//! work: the check before each model call refuses it for the rest of the UTC
//! day, until a person resumes it. Chat, the brain and a question to a team
//! agent are never paused.

use std::collections::{BTreeMap, HashSet};
use std::sync::Mutex;

use common::token_watch::{self as tw, Flag, Inputs, Spend, WatchSettings};

/// One call's spend in an hour: feature, subject, dollars.
type Row = (String, String, f64);
use common::usage::{with_feature, LimitCheck, UsageMeter};

use crate::passes::token_watch::{run, Env};

const LINK: &str = "https://app.example.test/settings/usage/";

/// A team's usage over hours, as the rows would hold it.
#[derive(Default)]
struct Sim {
    /// Hours since the start of the replay: per feature, subject, dollars.
    hours: Mutex<BTreeMap<i64, Vec<Row>>>,
    /// The 14 quiet days before, per feature a day's dollars.
    quiet_day: Vec<(String, f64)>,
    settings: Mutex<WatchSettings>,
    claims: Mutex<HashSet<String>>,
    notices: Mutex<Vec<(i64, String, String, String)>>,
    clock: Mutex<i64>,
    /// The tables can't be read.
    unreadable: std::sync::atomic::AtomicBool,
}

impl Sim {
    fn add(&self, hour: i64, feature: &str, subject: &str, usd: f64) {
        self.hours.lock().unwrap().entry(hour).or_default().push((
            feature.into(),
            subject.into(),
            usd,
        ));
    }
}

impl Env for Sim {
    async fn teams(&self) -> Vec<String> {
        vec!["TEAM#acme".into()]
    }
    async fn inputs(&self, _team: &str, now: chrono::DateTime<chrono::Utc>) -> Option<Inputs> {
        // Rows that could not be read judge nothing.
        if self.unreadable.load(std::sync::atomic::Ordering::SeqCst) {
            return None;
        }
        let h = *self.clock.lock().unwrap();
        let hours = self.hours.lock().unwrap();
        let mut last = BTreeMap::new();
        let mut hour_top: BTreeMap<String, Vec<(String, f64, u64)>> = BTreeMap::new();
        for (f, s, u) in hours.get(&(h - 1)).cloned().unwrap_or_default() {
            last.entry(f.clone()).or_insert(Spend {
                usd: 0.0,
                calls: 0,
                tokens: 0,
            });
            let e = last.get_mut(&f).unwrap();
            e.usd += u;
            e.calls += 1;
            hour_top.entry(f).or_default().push((s, u, 1));
        }
        // The day so far: the hours since midnight (hour 0 is midnight).
        let mut today = BTreeMap::new();
        let mut day_top: BTreeMap<String, BTreeMap<String, f64>> = BTreeMap::new();
        for (_, rows) in hours.range(0..h) {
            for (f, s, u) in rows {
                *day_top
                    .entry(f.clone())
                    .or_default()
                    .entry(s.clone())
                    .or_default() += u;
                let e: &mut Spend = today.entry(f.clone()).or_insert(Spend {
                    usd: 0.0,
                    calls: 0,
                    tokens: 0,
                });
                e.usd += u;
                e.calls += 1;
            }
        }
        let _ = now;
        Some(Inputs {
            last_hour: last,
            today,
            past_days: (0..14)
                .map(|_| {
                    self.quiet_day
                        .iter()
                        .map(|(f, u)| {
                            (
                                f.clone(),
                                Spend {
                                    usd: *u,
                                    calls: 10,
                                    tokens: 0,
                                },
                            )
                        })
                        .collect()
                })
                .collect(),
            past_same_hour: vec![],
            settings: self.settings.lock().unwrap().clone(),
            hour_top,
            day_top: day_top
                .into_iter()
                .map(|(f, m)| {
                    let mut v: Vec<(String, f64, u64)> =
                        m.into_iter().map(|(s, u)| (s, u, 1)).collect();
                    v.sort_by(|a, b| b.1.partial_cmp(&a.1).unwrap());
                    (f, v)
                })
                .collect(),
        })
    }
    async fn claim(&self, _team: &str, sk: &str, _ttl: u64) -> bool {
        self.claims.lock().unwrap().insert(sk.to_string())
    }
    async fn pause(&self, _team: &str, flag: &Flag, day: &str, now: &str) {
        self.settings.lock().unwrap().paused.insert(
            flag.feature.clone(),
            tw::Pause {
                day: day.into(),
                since: now.into(),
                usd: flag.usd,
                ceiling: flag.ceiling,
            },
        );
    }
    async fn notify(&self, _team: &str, head: &str, detail: &str, link: &str) {
        let h = *self.clock.lock().unwrap();
        self.notices.lock().unwrap().push((
            h,
            head.to_string(),
            detail.to_string(),
            link.to_string(),
        ));
    }
}

/// The check before each call, from the sim's settings and the day's spend.
struct SimLimit {
    sim: std::sync::Arc<Sim>,
    today: &'static str,
}

#[async_trait::async_trait]
impl LimitCheck for SimLimit {
    async fn reached(&self, _team_id: &str) -> Option<String> {
        None
    }
    async fn feature_paused(&self, _team_id: &str, feature: &str) -> Option<String> {
        let h = *self.sim.clock.lock().unwrap();
        let spent: f64 = self
            .sim
            .hours
            .lock()
            .unwrap()
            .range(0..=h)
            .flat_map(|(_, r)| r.iter())
            .filter(|(f, _, _)| f == feature)
            .map(|(_, _, u)| u)
            .sum();
        let median = self
            .sim
            .quiet_day
            .iter()
            .find(|(f, _)| f == feature)
            .map(|(_, u)| *u)
            .unwrap_or(0.0);
        self.sim
            .settings
            .lock()
            .unwrap()
            .refusal(feature, self.today, spent, median)
    }
}

fn at(h: i64) -> chrono::DateTime<chrono::Utc> {
    use chrono::TimeZone;
    chrono::Utc.with_ymd_and_hms(2026, 12, 7, 0, 0, 0).unwrap() + chrono::Duration::hours(h)
}

async fn tick(sim: &Sim, h: i64) -> crate::passes::token_watch::Report {
    *sim.clock.lock().unwrap() = h;
    run(sim, at(h), LINK).await
}

/// The Dec 7 shape: one run on the review fix loop spends far more than the
/// feature's usual, hour after hour.
#[tokio::test]
async fn a_loop_is_told_within_the_hour_it_starts_and_is_paused_at_its_ceiling() {
    let sim = std::sync::Arc::new(Sim {
        quiet_day: vec![("run".into(), 6.0), ("review".into(), 5.0)],
        ..Default::default()
    });
    // Quiet hours first, then run "run-loop" spends $18 an hour from hour 9.
    for h in 0..9 {
        sim.add(h, "run", "run_a", 0.4);
        sim.add(h, "review", "pr_acme/web#3", 0.2);
    }
    let mut first_notice = None;
    let mut paused_at = None;
    let day: &'static str = "2026-12-07";
    for h in 1..=14 {
        if h > 9 {
            sim.add(h - 1, "run", "run_loop", 18.0);
        }
        let report = tick(&sim, h).await;
        if first_notice.is_none() && report.notices.iter().any(|n| n.starts_with("run:")) {
            first_notice = Some(h);
        }
        if paused_at.is_none() && report.paused.iter().any(|f| f == "run") {
            paused_at = Some(h);
        }
    }
    // The loop started spending in hour 9; the tick that closes hour 9 tells.
    // An hourly spike alone is never mailed: the first email is the tick
    // where the day reaches the ceiling and the feature is paused.
    assert_eq!(first_notice, Some(11), "told when it was paused");
    let notices = sim.notices.lock().unwrap().clone();
    let first = &notices
        .iter()
        .find(|n| n.1.starts_with("Ticket runs "))
        .unwrap();
    assert!(first.2.contains("run loop ("), "names the run: {}", first.2);
    // Tokens and multiples, never dollars: those are on Settings, Budget.
    assert!(
        !first.1.contains('$') && !first.2.contains('$'),
        "{first:?}"
    );
    assert_eq!(first.3, LINK, "links to the usage page");
    // The default ceiling is four times the usual day (floor $25): the third
    // loop hour crosses it and the feature is paused, once told.
    assert!(paused_at.is_some(), "paused at the ceiling");
    let limit = SimLimit {
        sim: sim.clone(),
        today: day,
    };
    let meter = UsageMeter::with_store(
        "TEAM#acme",
        std::sync::Arc::new(common::usage::MemoryStore::default()),
    )
    .with_limits(std::sync::Arc::new(limit));
    let refused = with_feature("run", meter.admit()).await;
    assert!(refused.is_err(), "the next run call is refused");
    // Review is not paused by the run's ceiling, and chat never is.
    assert!(with_feature("review", meter.admit()).await.is_ok());
    assert!(with_feature("chat", meter.admit()).await.is_ok());
    // A person resumes it at what it had spent: calls go again, with one
    // more day's limit from there.
    let spent: f64 = sim
        .hours
        .lock()
        .unwrap()
        .values()
        .flatten()
        .filter(|(f, _, _)| f == "run")
        .map(|(_, _, u)| u)
        .sum();
    sim.settings.lock().unwrap().resumed.insert(
        "run".into(),
        tw::Resume {
            day: day.into(),
            from_usd: Some(spent),
        },
    );
    assert!(with_feature("run", meter.admit()).await.is_ok());
}

/// An hourly spike is shown on the usage page, never mailed, and the app
/// map (a background feature with its own budget) is not mailed for being over
/// its usual day unless it is paused.
#[tokio::test]
async fn an_hourly_spike_and_an_app_map_over_its_usual_send_nothing_unless_paused() {
    let sim = Sim {
        quiet_day: vec![("app_map".into(), 0.5)],
        settings: Mutex::new(WatchSettings {
            ceilings: BTreeMap::from([("app_map".to_string(), 100.0)]),
            ..Default::default()
        }),
        ..Default::default()
    };
    sim.add(3, "app_map", "run_x", 3.4);
    sim.add(4, "app_map", "run_x", 30.0);
    for h in 1..=8 {
        let r = tick(&sim, h).await;
        assert!(r.notices.is_empty(), "hour {h}: {r:?}");
    }
    assert!(sim.notices.lock().unwrap().is_empty());
    // Over its own ceiling it is paused, and that is told.
    sim.settings.lock().unwrap().ceilings.clear();
    let r = tick(&sim, 9).await;
    assert_eq!(r.paused, vec!["app_map".to_string()]);
    assert_eq!(sim.notices.lock().unwrap().len(), 1);
}

/// Two watch ticks the same day, with two features over, send one digest.
#[tokio::test]
async fn two_ticks_the_same_day_send_one_digest_for_every_feature() {
    let sim = Sim {
        quiet_day: vec![("run".into(), 6.0), ("review".into(), 6.0)],
        ..Default::default()
    };
    for h in 0..6 {
        sim.add(h, "run", "run_a", 15.0);
        sim.add(h, "review", "pr_acme/web#3", 15.0);
    }
    let first = tick(&sim, 3).await;
    let again = tick(&sim, 6).await;
    assert_eq!(first.notices.len(), 2, "{first:?}");
    assert!(again.notices.is_empty(), "{again:?}");
    let n = sim.notices.lock().unwrap().clone();
    assert_eq!(n.len(), 1, "one email");
    assert!(n[0].1.contains("2 features"), "{}", n[0].1);
}

/// Hourly rows hold the spend by subject, and a feature outside any scope is
/// counted as unattributed.
#[test]
fn the_hour_row_names_who_spent_and_counts_unscoped_calls() {
    use common::usage::{BilledTo, CallUsage};
    let mk = |feature: &str, subject: &str, run: &str| {
        let mut r = common::usage::CallRecord::now(
            "TEAM#acme",
            feature,
            "claude-sonnet-5-5",
            CallUsage {
                uncached_input: 1_000,
                output: 100,
                ..Default::default()
            },
        );
        r.subject = subject.into();
        r.run_id = run.into();
        r.billed_to = BilledTo::Team;
        r
    };
    let (_, names, _) = common::usage::hour_expression(&mk("review", "pr_acme/web#3", ""), false);
    assert!(names
        .values()
        .any(|n| n == "by#review#pr_acme_web_3#cost_usd"));
    // A call made for a run is named by its run when no subject is set.
    let (_, names, _) = common::usage::hour_expression(&mk("run", "", "01ABC"), false);
    assert!(names.values().any(|n| n == "by#run#run_01abc#cost_usd"));
    // No feature scope: counted as other, and as unattributed.
    let (_, names, _) = common::usage::record_expression(&mk("other", "", ""), false);
    assert!(names.values().any(|n| n == "unattributed#cost_usd"));
    let (_, names, _) = common::usage::record_expression(&mk("review", "", ""), false);
    assert!(!names.values().any(|n| n == "unattributed#cost_usd"));
}

/// A person resumes a paused feature: the watch does not pause it again while
/// what it spent since stays under one more day's limit, and pauses it again
/// once that is spent too (a resume is never the rest of the day with no
/// limit). And rows it could not read are not a quiet day: it says nothing.
#[tokio::test]
async fn a_resumed_feature_is_not_paused_again_and_unreadable_rows_judge_nothing() {
    let sim = Sim {
        quiet_day: vec![("app_map".into(), 6.0)],
        ..Default::default()
    };
    for h in 0..6 {
        sim.add(h, "app_map", "run_x", 12.0);
    }
    let first = tick(&sim, 3).await;
    assert!(first.paused.iter().any(|f| f == "app_map"), "{first:?}");
    // A person resumes it at what it had spent then.
    sim.settings.lock().unwrap().resumed.insert(
        "app_map".into(),
        tw::Resume {
            day: "2026-12-07".into(),
            from_usd: Some(36.0),
        },
    );
    sim.settings.lock().unwrap().paused.clear();
    let later = tick(&sim, 4).await;
    assert!(later.paused.is_empty(), "not paused again: {later:?}");
    assert!(sim.settings.lock().unwrap().paused.is_empty());
    // One more day's limit ($25) spent since the resume: paused again.
    let again = tick(&sim, 6).await;
    assert!(again.paused.iter().any(|f| f == "app_map"), "{again:?}");
    // The tables are down for an hour: nothing is flagged, nothing paused.
    sim.unreadable
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let blind = tick(&sim, 7).await;
    assert_eq!(
        (blind.teams, blind.notices.len(), blind.paused.len()),
        (1, 0, 0)
    );
}
