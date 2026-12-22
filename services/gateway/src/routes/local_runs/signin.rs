//! When a machine's refresh token is taken, refused for now, or means
//! somebody else has a copy.
//!
//! A refresh token works once: using it gives the next one. One that was
//! already replaced can come back for three reasons, and only the last is an
//! attack:
//!
//! 1. Two commands on the machine refreshed at the same moment.
//! 2. The answer with the new token never arrived (the network dropped, the
//!    program was stopped), so the machine still has only the old one.
//! 3. Somebody copied it.
//!
//! The rule, in order:
//!
//! - **The current token**: replaced by a new one.
//! - **Replaced less than [`JUST_REPLACED_SECS`] ago**: refused for now.
//!   Nothing is given out and nothing is removed; the machine tries again
//!   with the token it has by then.
//! - **Replaced longer ago, by a token that is still the current one and
//!   that nobody has ever used**: the answer never arrived. The machine gets
//!   a new token and the one that got lost stops working, with its access
//!   token. The audit log says so and the person is told, in the dashboard
//!   and on their machines. Once: until the new token has been used, the old
//!   one gives nothing more, and the machine has to be connected again.
//! - **Any other token CoderHelm gave this machine**: a copy. The machine is
//!   removed. It is one when it is among the tokens replaced lately, or when
//!   its signature is this machine's (`token::refresh_for`).
//! - **Unknown**: refused, and only so many times an hour. It never removes
//!   the machine: this route takes no sign-in, so anybody can send one. A
//!   token from before tokens were signed is unknown once it has left the
//!   list.
//!
//! "Used" is any call accepted with an access token given out together with
//! the current refresh token. The first one is noted before it is answered
//! (`first_use`), and only the first: it costs one write per refresh. Using
//! the refresh token itself replaces it, so an older one is a copy then too.
//!
//! What somebody with a copied token gets from this:
//!
//! - A copy of the current token works, as any copy of a sign-in does, until
//!   the machine comes back with its own: that one is replaced by then, and
//!   used, so the machine is removed and the copy's access with it.
//! - A copy of a replaced token removes the machine, or is refused in the
//!   first minute. Only while the newer token has never been used does it
//!   give one more token: the person is told at once, and the machine's own
//!   next refresh removes the machine and the copy's access with it.
//!
//! A token is never good for longer than its own 7 days.

use common::local_runs::store::{Device, Replaced};
use subtle::ConstantTimeEq;

/// How long two refreshes count as the same moment: longer than a runner
/// waits for an answer (45 seconds).
pub const JUST_REPLACED_SECS: i64 = 60;
/// The replaced tokens kept per machine. A script can run many commands in
/// a minute, each with its own refresh.
const KEPT: usize = 32;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Given {
    /// The current token, or one whose replacement never arrived; `until`
    /// is when it runs out.
    Good { until: i64 },
    /// Replaced a moment ago.
    JustReplaced,
    /// Its answer was lost, and so was the one given for it again.
    LostTwice,
    /// This machine's, replaced and used again.
    Reused,
    /// Never this machine's, as far as can be proven.
    Unknown,
}

fn same(a: &str, b: &str) -> bool {
    bool::from(a.as_bytes().ct_eq(b.as_bytes()))
}

/// What the refresh token with this hash means for the machine now.
/// `signed`: its signature is this machine's.
pub fn judge(d: &Device, given: &str, signed: bool, now: i64) -> Given {
    if same(given, &d.refresh_hash) {
        return Given::Good {
            until: d.refresh_until,
        };
    }
    match d.refresh_replaced.iter().find(|r| same(given, &r.hash)) {
        Some(r) if now - r.at < JUST_REPLACED_SECS => Given::JustReplaced,
        Some(r) if same(&r.by, &d.refresh_hash) && d.refresh_used.is_empty() => {
            if r.again {
                Given::LostTwice
            } else {
                Given::Good { until: r.until }
            }
        }
        Some(_) => Given::Reused,
        None if signed => Given::Reused,
        None => Given::Unknown,
    }
}

/// The replaced tokens to keep once `given` (which [`judge`] called good) is
/// replaced by `next`.
pub fn replaced(d: &Device, given: &str, next: &str, until: i64, now: i64) -> Vec<Replaced> {
    // As long as an access token lasts, so a lost one's stays refused.
    let keep = runner_api::enrol::ACCESS_SECS as i64;
    let mut v: Vec<Replaced> = d
        .refresh_replaced
        .iter()
        .filter(|r| now - r.at < keep && !same(&r.hash, given))
        .cloned()
        .collect();
    let again = !same(given, &d.refresh_hash);
    if again {
        // The one that never arrived: replaced by nothing, so never good.
        v.push(Replaced {
            hash: d.refresh_hash.clone(),
            by: String::new(),
            at: now,
            until: 0,
            again: false,
        });
    }
    v.push(Replaced {
        hash: given.to_string(),
        by: next.to_string(),
        at: now,
        until,
        again,
    });
    let over = v.len().saturating_sub(KEPT);
    v.drain(..over);
    v
}

/// Which refresh token an access token was given out with: the start of its
/// hash, no secret.
pub fn mark(refresh_hash: &str) -> String {
    refresh_hash.chars().take(16).collect()
}

/// This access token came with the current refresh token, and is the first
/// of it seen.
pub fn first_use(d: &Device, mark_of_token: &str) -> bool {
    !mark_of_token.is_empty()
        && d.refresh_used != mark_of_token
        && mark(&d.refresh_hash) == mark_of_token
}

/// This access token came with a refresh token that never arrived and was
/// given out again.
pub fn never_arrived(d: &Device, mark_of_token: &str) -> bool {
    !mark_of_token.is_empty()
        && d.refresh_replaced
            .iter()
            .any(|r| r.by.is_empty() && mark(&r.hash) == mark_of_token)
}

#[cfg(test)]
mod tests {
    use super::*;

    const T: i64 = 1_800_000_000;
    const WEEK: i64 = 7 * 86_400;

    fn judge(d: &Device, given: &str, now: i64) -> Given {
        super::judge(d, given, false, now)
    }

    fn h(n: &str) -> String {
        super::super::token::hash(n)
    }

    fn machine() -> Device {
        Device {
            state: "active".into(),
            refresh_hash: h("one"),
            refresh_until: T + WEEK,
            ..Default::default()
        }
    }

    /// Replaces `given` by `next`, as the route and the table do.
    fn turn(d: &mut Device, given: &str, next: &str, now: i64) {
        let Given::Good { until } = judge(d, &h(given), now) else {
            panic!("{given} isn't good");
        };
        d.refresh_replaced = replaced(d, &h(given), &h(next), until, now);
        d.refresh_hash = h(next);
        d.refresh_until = now + WEEK;
        d.refresh_used = String::new();
    }

    fn used(d: &mut Device) {
        d.refresh_used = mark(&d.refresh_hash);
    }

    #[test]
    fn two_refreshes_at_once_remove_nothing() {
        let mut d = machine();
        turn(&mut d, "one", "two", T);
        // Used or not, the other command's token is only refused.
        assert_eq!(judge(&d, &h("one"), T), Given::JustReplaced);
        used(&mut d);
        assert_eq!(judge(&d, &h("one"), T + 1), Given::JustReplaced);
        // A third command moved on already: still the same moment.
        turn(&mut d, "two", "three", T + 1);
        used(&mut d);
        assert_eq!(judge(&d, &h("one"), T + 2), Given::JustReplaced);
        assert_eq!(judge(&d, &h("two"), T + 2), Given::JustReplaced);
    }

    #[test]
    fn a_copy_used_after_the_new_token_was_used_removes_the_machine() {
        let mut d = machine();
        turn(&mut d, "one", "two", T);
        used(&mut d);
        assert_eq!(judge(&d, &h("one"), T + JUST_REPLACED_SECS), Given::Reused);
        // An older one too.
        turn(&mut d, "two", "three", T + 100);
        assert_eq!(judge(&d, &h("one"), T + 101), Given::Reused);
    }

    #[test]
    fn only_a_token_given_to_the_machine_can_remove_it() {
        let mut d = machine();
        turn(&mut d, "one", "two", T);
        used(&mut d);
        assert_eq!(judge(&d, &h("made up"), T + 101), Given::Unknown);
        assert_eq!(judge(&d, "", T + 101), Given::Unknown);
        // Long after, the list no longer has it: its signature says so.
        turn(&mut d, "two", "three", T + 86_400);
        turn(&mut d, "three", "four", T + 2 * 86_400);
        let later = T + 2 * 86_400 + 1;
        assert_eq!(judge(&d, &h("one"), later), Given::Unknown);
        assert_eq!(super::judge(&d, &h("one"), true, later), Given::Reused);
        // A signature never makes a token good.
        assert_eq!(super::judge(&d, &h("two"), true, later), Given::Reused);
    }

    #[test]
    fn an_answer_that_never_arrived_is_given_again() {
        let mut d = machine();
        turn(&mut d, "one", "lost", T);
        assert_eq!(judge(&d, &h("one"), T + 59), Given::JustReplaced);
        // Hours later (the lid was closed) still, but not past its week.
        let later = T + 6 * 3600;
        assert_eq!(judge(&d, &h("one"), later), Given::Good { until: T + WEEK });
        turn(&mut d, "one", "three", later);
        assert_eq!(judge(&d, &h("one"), later + 1), Given::JustReplaced);
        // Once only: the old token gives nothing more, and removes nothing
        // while the new one hasn't been used.
        assert_eq!(judge(&d, &h("one"), later + 60), Given::LostTwice);
        assert_eq!(judge(&d, &h("one"), later + 86_400), Given::LostTwice);
        used(&mut d);
        assert_eq!(judge(&d, &h("one"), later + 60), Given::Reused);
        // The lost token is dead, and its access token with it.
        assert!(never_arrived(&d, &mark(&h("lost"))));
        assert_eq!(judge(&d, &h("lost"), later + 200), Given::Reused);
        assert!(!never_arrived(&d, &mark(&h("one"))));
        assert!(!never_arrived(&d, &mark(&h("three"))));
        assert!(!never_arrived(&d, ""));
    }

    #[test]
    fn a_lost_answer_after_the_token_was_used_is_given_again_too() {
        let mut d = machine();
        turn(&mut d, "one", "lost", T);
        turn(&mut d, "one", "two", T + 60);
        used(&mut d);
        turn(&mut d, "two", "lost too", T + 1000);
        assert_eq!(
            judge(&d, &h("two"), T + 1060),
            Given::Good {
                until: T + 60 + WEEK
            }
        );
    }

    #[test]
    fn a_copy_of_the_current_token_used_first_ends_with_the_machines_refresh() {
        let mut d = machine();
        turn(&mut d, "one", "the copy's", T);
        used(&mut d);
        assert_eq!(judge(&d, &h("one"), T + 5), Given::JustReplaced);
        assert_eq!(judge(&d, &h("one"), T + 900), Given::Reused);
        // A copy that keeps quiet gets nothing either: the machine takes
        // over and the copy's tokens are dead.
        let mut d = machine();
        turn(&mut d, "one", "the copy's", T);
        turn(&mut d, "one", "two", T + 900);
        assert!(never_arrived(&d, &mark(&h("the copy's"))));
        assert_eq!(judge(&d, &h("the copy's"), T + 2000), Given::Reused);
    }

    #[test]
    fn whoever_takes_a_lost_answer_is_found_out_by_the_machine() {
        // The machine did get "two" but hadn't used it when a copy of "one"
        // came: the copy gets "three", and the machine's next refresh with
        // "two" removes the machine, the copy's token with it.
        let mut d = machine();
        turn(&mut d, "one", "two", T);
        turn(&mut d, "one", "three", T + 90);
        used(&mut d);
        assert!(never_arrived(&d, &mark(&h("two"))));
        assert_eq!(judge(&d, &h("two"), T + 91), Given::JustReplaced);
        assert_eq!(judge(&d, &h("two"), T + 150), Given::Reused);
    }

    #[test]
    fn the_first_use_is_the_current_tokens_only() {
        let mut d = machine();
        turn(&mut d, "one", "two", T);
        assert!(first_use(&d, &mark(&h("two"))));
        // Another command's access token from before, or one given out by an
        // older server, says nothing about the new token.
        assert!(!first_use(&d, &mark(&h("one"))));
        assert!(!first_use(&d, ""));
        used(&mut d);
        assert!(!first_use(&d, &mark(&h("two"))));
    }

    #[test]
    fn an_older_servers_turn_in_between_is_not_a_lost_answer() {
        // While servers update, an older one may replace the token without
        // noting it: the record then points at a token no longer current.
        let mut d = machine();
        turn(&mut d, "one", "two", T);
        d.refresh_hash = h("by an older server");
        assert_eq!(judge(&d, &h("one"), T + 90), Given::Reused);
    }

    #[test]
    fn the_list_stays_short() {
        let mut d = machine();
        for i in 0..100 {
            let (a, b) = (
                if i == 0 {
                    "one".into()
                } else {
                    format!("t{i}")
                },
                format!("t{}", i + 1),
            );
            turn(&mut d, &a, &b, T);
        }
        assert_eq!(d.refresh_replaced.len(), KEPT);
        assert_eq!(judge(&d, &h("t99"), T), Given::JustReplaced);
        turn(&mut d, "t100", "last", T + 86_400);
        assert_eq!(d.refresh_replaced.len(), 1);
    }
}
