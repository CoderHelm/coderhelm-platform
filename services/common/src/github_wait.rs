//! A run that GitHub can't serve for a while waits, then goes on by itself.
//!
//! A ticket run once hit the installation's hourly GitHub limit in a fix
//! round: fifteen `batch_write` and fourteen `edit_file` calls came back
//! "403 ... API rate limit exceeded", the branch's diff couldn't be read
//! either, and the run ended "the coder wrote no file ... That is CoderHelm's
//! miss". The coder had written; GitHub had refused, for an hour.
//!
//! The rules:
//!
//! - GitHub refusing for a while (its rate limit, a 5xx, a dropped
//!   connection) is never the coder's fault and never ends a run. The tool
//!   call gets [`tool_result`], the pass ends, and the run is sent again with
//!   an SQS delay until GitHub's reset ([`hop`] chains delays past the 900
//!   seconds one message holds). It goes on from its checkpoint, plan and
//!   branch, as the same run.
//! - The run page says [`waiting_text`] while it waits.
//! - The wait isn't work: it adds no step, no worked time and no pass to the
//!   run's progress guard or its ceiling.
//! - [`MAX_WAITS`] bounds the waits for an outage: a GitHub that fails
//!   through that many ends the run with [`gave_up_reason`], which says it
//!   was GitHub. Its rate limit is never why a run ends inside a day: a run
//!   waits for it up to [`MAX_LIMIT_WAITS`] times, each wait at least
//!   [`paced`] (a minute, doubling to one SQS delay), so a limit that
//!   answers "try in a minute" over and over can't use the waits up.

use serde::{Deserialize, Serialize};

/// The longest delay one SQS message carries.
pub const MAX_HOP_SECS: u64 = 900;

/// Waits one run takes for GitHub before it stops (about eight hours of
/// hourly limits): far above a real limit, which resets within the hour.
pub const MAX_WAITS: u32 = 8;

/// Waits one run takes for GitHub's rate limit: two days of hourly limits,
/// and at least half a day of a secondary limit that keeps answering "in a
/// minute" (see [`paced`]).
pub const MAX_LIMIT_WAITS: u32 = 48;

/// Whether a run that waited `waits` times may wait once more for `cause`.
pub fn may_wait(cause: Cause, waits: u32) -> bool {
    match cause {
        Cause::RateLimit => waits < MAX_LIMIT_WAITS,
        Cause::Outage => waits < MAX_WAITS,
    }
}

/// The wait a run takes for GitHub's rate limit after `waits` earlier ones:
/// what GitHub asked for, and never less than a minute doubled per earlier
/// wait (60, 120, 240, 480, then one SQS delay). An outage waits what it
/// was given.
pub fn paced(cause: Cause, wait_secs: u64, waits: u32) -> u64 {
    match cause {
        Cause::RateLimit => wait_secs.max((60u64 << waits.min(4)).min(MAX_HOP_SECS)),
        Cause::Outage => wait_secs,
    }
}

/// Seconds added after GitHub's reset time, so the run starts after it.
pub const RESET_SLACK_SECS: u64 = 5;

/// Why GitHub can't be used right now.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum Cause {
    /// The installation's rate limit (hourly, or a secondary limit).
    #[default]
    RateLimit,
    /// GitHub failed for a moment: a 5xx, or no answer at all.
    Outage,
}

/// A run waiting for GitHub, carried on the run's next message.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct GitHubWait {
    /// When the run may go on (epoch seconds). 0 when it isn't waiting.
    #[serde(default)]
    pub until: u64,
    /// Waits this run took so far.
    #[serde(default)]
    pub waits: u32,
    /// The pass the run was in when it paused: going on with it again is not
    /// a new pass for the progress guard.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub pass: String,
    #[serde(default)]
    pub cause: Cause,
    /// Looks a run parked on an outage has taken ([`look`]): each time its
    /// message comes back it asks whether GitHub can be reached again
    /// before any step starts, and is sent on when it can't.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub looks: u32,
}

fn is_zero(n: &u32) -> bool {
    *n == 0
}

impl GitHubWait {
    /// Nothing to carry: the run never waited.
    pub fn is_idle(&self) -> bool {
        self.until == 0 && self.waits == 0 && self.looks == 0
    }
}

/// Looks one run takes while the service that gives it GitHub stays
/// unreachable: about a week at one SQS delay each. An outage ends long
/// before; past it the run's step starts and its own error path decides.
pub const MAX_LOOKS: u32 = 7 * 24 * 4;

/// The shortest wait between two looks.
pub const MIN_LOOK_SECS: u64 = 60;

/// The wait a run parked on an outage carries to its next look: the same
/// run and step, the waits it took unchanged (a look is not a wait for a
/// reset: nobody said when the outage ends), one more look, and `until`
/// no sooner than `retry_in` seconds (when the service is asked again) and
/// at most one SQS delay away. `None` once it looked [`MAX_LOOKS`] times.
pub fn look(prior: &GitHubWait, pass: &str, retry_in: u64, now: u64) -> Option<GitHubWait> {
    if prior.looks >= MAX_LOOKS {
        return None;
    }
    Some(GitHubWait {
        until: now + retry_in.clamp(MIN_LOOK_SECS, MAX_HOP_SECS),
        waits: prior.waits,
        pass: if pass.is_empty() {
            prior.pass.clone()
        } else {
            pass.to_string()
        },
        cause: Cause::Outage,
        looks: prior.looks + 1,
    })
}

/// [`GitHubWait::is_idle`] for a boxed field (serde passes the field).
#[allow(clippy::borrowed_box)]
pub fn is_idle_boxed(w: &Box<GitHubWait>) -> bool {
    w.is_idle()
}

/// The delay of the next hop of a wait that ends at `until`, at `now`: None
/// once it is (about) over and the run should go on.
pub fn hop(until: u64, now: u64) -> Option<u64> {
    let left = until.saturating_sub(now);
    (left > RESET_SLACK_SECS).then(|| left.min(MAX_HOP_SECS))
}

/// When a wait of `wait_secs` from `now` ends, with the slack.
pub fn until(now: u64, wait_secs: u64) -> u64 {
    now + wait_secs.max(1) + RESET_SLACK_SECS
}

/// The wait a job takes after GitHub held or refused it for `wait_secs`
/// (`cause`), when it already waited as `prior` says: the wait its next
/// message carries, or None once it waited as often as [`may_wait`] allows.
/// Background jobs (learning from a closed pull request) use it the way a
/// run does: a held call is a wait, never the end of the job.
pub fn next_wait(cause: Cause, wait_secs: u64, prior: &GitHubWait, now: u64) -> Option<GitHubWait> {
    if !may_wait(cause, prior.waits) {
        return None;
    }
    let wait = paced(cause, wait_secs.max(1), prior.waits);
    Some(GitHubWait {
        until: until(now, wait),
        waits: prior.waits + 1,
        pass: prior.pass.clone(),
        cause,
        looks: prior.looks,
    })
}

/// The delay of the first message of a wait that ends at `until`: one hop,
/// or a few seconds when the wait is already about over.
pub fn first_hop(until: u64, now: u64) -> u64 {
    hop(until, now).unwrap_or(RESET_SLACK_SECS + 1)
}

/// `HH:MM UTC` of an epoch time.
pub fn clock(epoch: u64) -> String {
    chrono::DateTime::from_timestamp(epoch as i64, 0)
        .map(|t| t.format("%H:%M UTC").to_string())
        .unwrap_or_else(|| "soon".to_string())
}

/// What the run page says while the run waits.
pub fn waiting_text(cause: Cause, until: u64) -> String {
    match cause {
        Cause::RateLimit => format!(
            "Waiting for GitHub's hourly limit; continues by itself at {}",
            clock(until)
        ),
        Cause::Outage => format!(
            "Waiting for GitHub to answer again; tries at {} and continues by itself",
            clock(until)
        ),
    }
}

/// The tool result the model gets for a call GitHub refused this way, in
/// place of the raw error it would retry.
pub fn tool_result(cause: Cause, until: u64) -> String {
    let what = match cause {
        Cause::RateLimit => "GitHub's rate limit is reached",
        Cause::Outage => "GitHub isn't answering right now",
    };
    format!(
        "{what}; the run will pause and continue at {}. Do not retry this or any other call: \
         nothing is wrong with your change, and the work so far is kept.",
        clock(until)
    )
}

/// What a tool call the loop didn't run (after GitHub refused an earlier one
/// in the same turn) returns.
pub fn not_run(cause: Cause, until: u64) -> String {
    format!("Not run: {}", tool_result(cause, until))
}

/// Why a run stops when GitHub kept refusing through every wait. It names
/// GitHub, never the coder.
pub fn gave_up_reason(cause: Cause, waits: u32) -> String {
    let what = match cause {
        Cause::RateLimit => "GitHub's rate limit for this installation",
        Cause::Outage => "GitHub failing to answer",
    };
    format!(
        "Stopped after waiting {waits} times for {what}: GitHub refused the run's requests each \
         time. Nothing was wrong with the work, which is kept on the branch. Retry goes on from \
         it once GitHub is back."
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_wait_past_one_delay_is_sent_on_in_hops() {
        let now = 1_000_000;
        let until = until(now, 3_000);
        assert_eq!(until, now + 3_005);
        let mut t = now;
        let mut hops = Vec::new();
        while let Some(h) = hop(until, t) {
            assert!(h <= MAX_HOP_SECS);
            hops.push(h);
            t += h;
        }
        assert_eq!(hops, vec![900, 900, 900, 305]);
        assert!(hop(until, t).is_none());
        // A wait that is already over goes on at once.
        assert!(hop(now, now + 1).is_none());
        assert!(hop(now + 3, now).is_none(), "within the slack: go on");
    }

    #[test]
    fn the_waiting_text_names_the_reset_in_plain_words() {
        // 2026-11-06 21:05:00 UTC.
        let reset = 1_793_999_100;
        assert_eq!(clock(reset), "21:05 UTC");
        assert_eq!(
            waiting_text(Cause::RateLimit, reset),
            "Waiting for GitHub's hourly limit; continues by itself at 21:05 UTC"
        );
        assert!(waiting_text(Cause::Outage, reset).contains("continues by itself"));
        // Nothing in it asks a person for anything.
        for cause in [Cause::RateLimit, Cause::Outage] {
            let t = waiting_text(cause, reset).to_lowercase();
            assert!(!t.contains("resume") && !t.contains("retry"), "{t}");
        }
    }

    #[test]
    fn the_tool_result_tells_the_model_not_to_retry() {
        let reset = 1_793_999_100;
        let r = tool_result(Cause::RateLimit, reset);
        assert!(r.starts_with(
            "GitHub's rate limit is reached; the run will pause and continue at 21:05 UTC"
        ));
        assert!(r.contains("Do not retry"));
        assert!(!r.contains("403"));
        assert!(not_run(Cause::RateLimit, reset).starts_with("Not run: GitHub's rate limit"));
    }

    #[test]
    fn giving_up_names_github_never_the_coder() {
        let r = gave_up_reason(Cause::RateLimit, MAX_WAITS);
        assert!(r.contains("GitHub's rate limit"));
        assert!(!r.contains("CoderHelm's miss"));
        assert!(!r.to_lowercase().contains("coder wrote no file"));
    }

    #[test]
    fn a_rate_limit_is_waited_far_longer_than_an_outage_and_never_in_a_tight_loop() {
        assert!(may_wait(Cause::Outage, MAX_WAITS - 1));
        assert!(!may_wait(Cause::Outage, MAX_WAITS));
        assert!(may_wait(Cause::RateLimit, MAX_WAITS));
        assert!(may_wait(Cause::RateLimit, MAX_LIMIT_WAITS - 1));
        assert!(!may_wait(Cause::RateLimit, MAX_LIMIT_WAITS));
        // GitHub's own wait stands when it is longer.
        assert_eq!(paced(Cause::RateLimit, 731, 0), 731);
        assert_eq!(paced(Cause::RateLimit, 2_400, 7), 2_400);
        // "In a minute", again and again, is paced out.
        let waits: Vec<u64> = (0..6).map(|n| paced(Cause::RateLimit, 60, n)).collect();
        assert_eq!(waits, vec![60, 120, 240, 480, 900, 900]);
        // Every wait a run may take for the limit, at its shortest: over
        // eleven hours, never a loop of minutes.
        let least: u64 = (0..MAX_LIMIT_WAITS)
            .map(|n| paced(Cause::RateLimit, 1, n))
            .sum();
        assert!(least > 11 * 3600, "{least}");
        assert_eq!(paced(Cause::Outage, 60, 5), 60);
    }

    #[test]
    fn a_background_job_waits_paced_and_then_stops_waiting() {
        let now = 1_000_000;
        let w = next_wait(Cause::RateLimit, 1_800, &GitHubWait::default(), now).unwrap();
        assert_eq!(
            (w.until, w.waits, w.cause),
            (now + 1_805, 1, Cause::RateLimit)
        );
        assert_eq!(first_hop(w.until, now), MAX_HOP_SECS);
        assert_eq!(first_hop(now, now), RESET_SLACK_SECS + 1);
        // "In a minute" again and again is paced out like a run's.
        let w2 = next_wait(Cause::RateLimit, 60, &w, now).unwrap();
        assert_eq!(w2.until, now + 120 + RESET_SLACK_SECS);
        let spent = GitHubWait {
            waits: MAX_LIMIT_WAITS,
            ..Default::default()
        };
        assert!(next_wait(Cause::RateLimit, 60, &spent, now).is_none());
    }

    #[test]
    fn an_idle_wait_is_not_carried() {
        assert!(GitHubWait::default().is_idle());
        let w = GitHubWait {
            until: 5,
            waits: 1,
            pass: "implement".into(),
            cause: Cause::RateLimit,
            looks: 0,
        };
        assert!(!serde_json::to_string(&w).unwrap().contains("looks"));
        let back: GitHubWait = serde_json::from_str(&serde_json::to_string(&w).unwrap()).unwrap();
        assert_eq!(back, w);
        let old: GitHubWait = serde_json::from_str("{}").unwrap();
        assert!(old.is_idle());
    }

    /// A run parked on an outage looks again no sooner than the service is
    /// asked again and at most one SQS delay later; a look takes none of
    /// the run's waits, and the looks are bounded.
    #[test]
    fn a_parked_run_looks_again_paced_by_the_service_and_bounded() {
        let now = 1_000_000;
        let first = look(&GitHubWait::default(), "implement", 30, now).unwrap();
        assert_eq!(
            (first.until, first.waits, first.looks),
            (now + MIN_LOOK_SECS, 0, 1)
        );
        assert_eq!(
            (first.cause, first.pass.as_str()),
            (Cause::Outage, "implement")
        );
        assert!(!first.is_idle());
        // The service says ten minutes: the look comes after them.
        let second = look(&first, "", 600, now).unwrap();
        assert_eq!((second.until, second.looks), (now + 600, 2));
        assert_eq!(second.pass, "implement", "the pass it was in is kept");
        // Never further than one SQS delay, so it is seen within minutes
        // of the service coming back.
        assert_eq!(
            look(&second, "", 3_600, now).unwrap().until,
            now + MAX_HOP_SECS
        );
        // It round-trips, and an older worker's message reads as no looks.
        let back: GitHubWait =
            serde_json::from_str(&serde_json::to_string(&second).unwrap()).unwrap();
        assert_eq!(back, second);
        let spent = GitHubWait {
            looks: MAX_LOOKS,
            ..Default::default()
        };
        assert!(look(&spent, "implement", 30, now).is_none());
    }
}
