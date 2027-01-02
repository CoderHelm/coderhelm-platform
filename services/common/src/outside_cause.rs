//! A red check only something outside the code can turn green, for as long
//! as it holds the pull request.
//!
//! A CI fix round that finds its check waits on a change outside the
//! repository, or on a GitHub permission the app lacks, ends the run's fix
//! rounds (`red_reach`). The reading is kept on the run ([`Kept`]) with the
//! commit and the checks it was made on, so every place that says where the
//! pull request stands names the cause and the one thing to do about it
//! (`merge_standing`, code [`CODE`]).
//!
//! - **It holds for one commit and for its own checks.** [`Cause::holds`]:
//!   another head, another failing check, or the check green, and the
//!   pull request is read as any other.
//! - **Who acts is typed.** [`Cause::person_only`] goes through
//!   `person_only`. Words that name something CoderHelm owns hand nothing
//!   to a person.
//! - **Running the check again is CoderHelm's.** [`Kept::due`] says when.

use serde::{Deserialize, Serialize};

use crate::person_only::{admit, Grantor, PersonOnly, Want};
use crate::red_reach::{Reach, DEFAULT_BRANCH, ELSEWHERE};

/// The run record's field holding the reading, as JSON.
pub const FIELD: &str = "ci_outside";
/// The run record's field holding the cause a person was told of.
pub const TOLD_FIELD: &str = "ci_outside_told";
/// The same, told with the check being theirs to start.
pub const TOLD_HELD_FIELD: &str = "ci_outside_told_held";
/// The standing's code.
pub const CODE: &str = "checks_wait_outside";

/// Hours before each re-run of the check; the last repeats.
const AGAIN_HOURS: [i64; 4] = [2, 6, 12, 24];
/// Most re-runs of one reading.
pub const MAX_RERUNS: u32 = 14;
/// How long a re-run may take and still be the one CoderHelm started.
const RERUN_HOURS: i64 = 3;
/// How long the answer on where a re-run could deploy is shown before it is
/// read again. It is always read again right before a re-run.
const REACH_HOURS: i64 = 6;

/// What kind of thing the check waits on.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Class {
    /// A change outside the repository.
    #[default]
    Outside,
    /// A GitHub permission the app lacks.
    Permission,
}

impl Class {
    /// Its name in the API.
    pub fn as_str(self) -> &'static str {
        match self {
            Class::Outside => "outside",
            Class::Permission => "permission",
        }
    }
}

/// The cause, as the standing carries it.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Cause {
    /// The commit it was read on.
    pub head: String,
    /// The check, as CI names it to people.
    pub check: String,
    pub class: Class,
    /// What must change, or the permission.
    pub what: String,
    /// Where the change is made, or what the permission is for.
    pub place: String,
    /// The failing check runs on the head it is about. Empty until read.
    #[serde(default)]
    pub checks: Vec<String>,
    /// CoderHelm can start the check again itself.
    #[serde(default)]
    pub starts_again: bool,
    /// Why CoderHelm doesn't start it, when running it again could deploy to
    /// production; "" otherwise.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub held: String,
}

fn clean(s: &str) -> &str {
    s.trim().trim_end_matches('.')
}

impl Cause {
    /// Whether it is why the pull request is red at `head`: the same
    /// commit, and every failing check one it is about. While a re-run
    /// CoderHelm started is on (`rerunning`) it still is.
    pub fn holds(&self, head: &str, failing: &[String], running: bool, rerunning: bool) -> bool {
        if head.is_empty() || self.head != head || self.checks.is_empty() {
            return false;
        }
        let about = failing.iter().all(|f| self.checks.contains(f));
        if running {
            return rerunning && about;
        }
        !failing.is_empty() && about
    }

    /// The same cause on another commit has the same key: a person is told
    /// of it once.
    pub fn key(&self) -> String {
        format!("{}|{}|{}", self.class.as_str(), self.what, self.place)
    }

    /// The place, when it names one.
    fn named_place(&self) -> Option<&str> {
        Some(clean(&self.place)).filter(|p| !p.is_empty() && *p != ELSEWHERE)
    }

    /// What is true, one sentence.
    pub fn text(&self) -> String {
        let (check, what) = (&self.check, clean(&self.what));
        match self.class {
            Class::Permission => format!(
                "`{check}` needs the GitHub permission `{what}`{}, which CoderHelm's GitHub App \
                 doesn't have.",
                match clean(&self.place) {
                    "" => String::new(),
                    p => format!(" to {p}"),
                }
            ),
            Class::Outside if self.place == DEFAULT_BRANCH => {
                format!("`{check}` fails the same way on the default branch, without this change.")
            }
            Class::Outside => format!(
                "`{check}` waits on a change outside this repository: {what}{}.",
                self.named_place()
                    .map(|p| format!(" (in {p})"))
                    .unwrap_or_default()
            ),
        }
    }

    /// What to do, then what CoderHelm does, in two or three sentences.
    pub fn next(&self) -> String {
        let asked = self.person_only().is_some();
        let there = match self.named_place() {
            Some(_) => " there",
            None => "",
        };
        let what = clean(&self.what);
        if !self.held.is_empty() {
            let todo = match self.class {
                _ if !asked => "No code change on this branch fixes it.".to_string(),
                Class::Permission => format!(
                    "An organization owner grants `{what}` to the app once. Then run the check \
                     again on GitHub."
                ),
                Class::Outside if self.place == DEFAULT_BRANCH => {
                    "Fix it on the default branch, then run the check again on GitHub.".to_string()
                }
                Class::Outside => {
                    format!("Make that change{there}, then run the check again on GitHub.")
                }
            };
            return format!("{todo} CoderHelm doesn't start it because {}.", self.held);
        }
        let todo = match self.class {
            _ if !asked => "No code change on this branch fixes it.".to_string(),
            Class::Permission => {
                format!("An organization owner grants `{what}` to the app once.")
            }
            Class::Outside if self.place == DEFAULT_BRANCH => {
                "Fix it on the default branch: no code change on this branch does.".to_string()
            }
            Class::Outside => {
                format!("Make that change{there}: no code change on this branch fixes it.")
            }
        };
        let then = if !self.starts_again {
            "CoderHelm can't start this check itself. It reads each new result and goes on when \
             the check passes."
        } else if self.class == Class::Permission {
            "CoderHelm runs the check again as soon as the permission is there, and goes on when \
             it passes."
        } else {
            "CoderHelm runs the check again by itself, about once a day, and goes on when it \
             passes."
        };
        format!("{todo} {then}")
    }

    /// The typed hand-off: the permission an owner grants, or the change
    /// somebody else holds. `None` when the words name what CoderHelm owns.
    pub fn person_only(&self) -> Option<PersonOnly> {
        let what = clean(&self.what);
        if what.is_empty() {
            return None;
        }
        match self.class {
            Class::Permission => admit(
                Want::Grant(Grantor::OrgOwner),
                &format!("`{what}` on the GitHub App"),
            ),
            Class::Outside => admit(
                Want::HeldByAnother,
                &match self.named_place() {
                    Some(p) => format!("{what} (in {p})"),
                    None => what.to_string(),
                },
            ),
        }
        .ok()
    }
}

/// The reading, as the run keeps it.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Kept {
    pub cause: Cause,
    /// The failure's own words (`red_reach::sig`), "" when not known.
    #[serde(default)]
    pub sig: String,
    /// The workflow runs its checks belong to.
    #[serde(default)]
    pub runs: Vec<u64>,
    /// When it was read (RFC 3339).
    #[serde(default)]
    pub at: String,
    /// Re-runs CoderHelm started, and when the last one was.
    #[serde(default)]
    pub reruns: u32,
    #[serde(default)]
    pub rerun_at: String,
    /// When where a re-run could deploy was last read (`cause.held` is what
    /// it came to). Empty: not read.
    #[serde(default)]
    pub reach_at: String,
    /// The check failed for another reason since: the reading is over.
    #[serde(default)]
    pub over: bool,
}

fn hours(from: &str, now: &str) -> Option<i64> {
    let at = |s: &str| chrono::DateTime::parse_from_rfc3339(s).ok();
    Some((at(now)? - at(from)?).num_hours())
}

impl Kept {
    /// The reading of `reach`, when it is one (`Reach::Here` is not).
    pub fn of(reach: &Reach, check: &str, error: &str, head: &str, at: &str) -> Option<Kept> {
        let (class, what, place) = match reach {
            Reach::Here { .. } => return None,
            Reach::Outside { what, place } => (Class::Outside, what, place),
            Reach::Permission { grant, what } => (Class::Permission, grant, what),
        };
        (!head.is_empty()).then(|| Kept {
            cause: Cause {
                head: head.into(),
                check: check.into(),
                class,
                what: what.clone(),
                place: place.clone(),
                ..Default::default()
            },
            sig: crate::red_reach::sig(error),
            at: at.into(),
            ..Default::default()
        })
    }

    /// The reading a run holds now: only while it ended on one
    /// (`red_reach::ends_done`), from the kept record, or from the cause's
    /// sentence and the commit it was marked on for a run that ended
    /// before the record was kept.
    pub fn of_run(ci_end: &str, kept: &str, ci_cause: &str, ci_head: &str) -> Option<Kept> {
        if !crate::red_reach::ends_done(ci_end) {
            return None;
        }
        if !kept.is_empty() {
            return Kept::from_json(kept).filter(|k| !k.over);
        }
        let (check, reach) = crate::red_reach::of_note(ci_cause)?;
        Kept::of(&reach, &check, "", ci_head, "")
    }

    pub fn to_json(&self) -> String {
        serde_json::to_string(self).unwrap_or_default()
    }

    pub fn from_json(s: &str) -> Option<Kept> {
        serde_json::from_str(s).ok()
    }

    /// Whether a re-run CoderHelm started may still be on.
    pub fn rerunning(&self, now: &str) -> bool {
        hours(&self.rerun_at, now).is_some_and(|h| h < RERUN_HOURS)
    }

    /// Whether where a re-run could deploy is to be read.
    pub fn reach_due(&self, now: &str) -> bool {
        self.can_start() && hours(&self.reach_at, now).is_none_or(|h| h >= REACH_HOURS)
    }

    /// Whether the check has something to start again, and turns left.
    pub fn can_start(&self) -> bool {
        !self.runs.is_empty() && self.reruns < MAX_RERUNS
    }

    /// Whether the check is run again now. `granted`: for a permission,
    /// whether the app has it (`None`: not known). It is run at once when
    /// the permission arrives, and not while it is known to be missing.
    pub fn due(&self, now: &str, granted: Option<bool>) -> bool {
        if !self.can_start() {
            return false;
        }
        if self.cause.class == Class::Permission {
            match granted {
                Some(false) => return false,
                Some(true) if self.reruns == 0 => return true,
                _ => {}
            }
        }
        let gap = AGAIN_HOURS[(self.reruns as usize).min(AGAIN_HOURS.len() - 1)];
        let last = if self.rerun_at.is_empty() {
            &self.at
        } else {
            &self.rerun_at
        };
        // A reading with no time on it is an old one.
        hours(last, now).is_none_or(|h| h >= gap)
    }

    /// Whether `failing` with `log` is this same red again. A failure whose
    /// words can't be compared is taken as the same: its checks are.
    pub fn same_red(&self, failing: &[String], log: &str) -> bool {
        if failing.is_empty() || !failing.iter().all(|f| self.cause.checks.contains(f)) {
            return false;
        }
        let words = |l: &str| {
            crate::red_reach::sig(l)
                .trim_start_matches("# ")
                .to_string()
        };
        let was = self.sig.trim_start_matches("# ");
        let lines: Vec<String> = log.lines().map(words).filter(|l| !l.is_empty()).collect();
        // An excerpt joins a few lines: its first is compared.
        let first = was.split(" / ").next().unwrap_or(was);
        was.is_empty() || lines.is_empty() || lines.iter().any(|l| l.contains(first))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const HEAD: &str = "9f8e7d6c5b4a39281706f5e4d3c2b1a098765432";

    fn outside() -> Reach {
        Reach::Outside {
            what: "keep `panel` in the CDN cache key".into(),
            place: "the acme-infra repository".into(),
        }
    }

    fn kept(reach: &Reach) -> Kept {
        let mut k = Kept::of(
            reach,
            "E2E",
            "Error: 2 tabs expected, 1 shown",
            HEAD,
            "2030-01-01T00:00:00Z",
        )
        .unwrap();
        k.cause.checks = vec!["e2e / tabs".into()];
        k.cause.starts_again = true;
        k.runs = vec![7];
        k
    }

    #[test]
    fn it_holds_only_for_its_commit_and_its_checks() {
        let c = kept(&outside()).cause;
        let red = vec!["e2e / tabs".to_string()];
        assert!(c.holds(HEAD, &red, false, false));
        // The head moved, another check is red too, or it went green.
        assert!(!c.holds("1111111", &red, false, false));
        assert!(!c.holds(HEAD, &["e2e / tabs".into(), "unit".into()], false, false));
        assert!(!c.holds(HEAD, &[], false, false));
        // Checks running: only its own re-run keeps it.
        assert!(!c.holds(HEAD, &[], true, false));
        assert!(c.holds(HEAD, &[], true, true));
        assert!(!c.holds(HEAD, &["unit".into()], true, true));
        // Not yet read which checks it is about.
        let mut none = c.clone();
        none.checks.clear();
        assert!(!none.holds(HEAD, &red, false, false));
    }

    #[test]
    fn the_cause_and_the_one_thing_to_do_are_named() {
        let c = kept(&outside()).cause;
        assert!(c.text().contains("keep `panel` in the CDN cache key"));
        assert!(c.text().contains("the acme-infra repository"));
        assert!(c.next().contains("Make that change there"));
        assert!(c.next().contains("runs the check again by itself"));
        assert_eq!(c.person_only().unwrap().code(), "held_by_another");

        let p = kept(&Reach::Permission {
            grant: "actions:write".into(),
            what: "re-run the failed jobs".into(),
        })
        .cause;
        assert!(p
            .text()
            .contains("`actions:write` to re-run the failed jobs"));
        assert!(p
            .next()
            .contains("An organization owner grants `actions:write`"));
        assert!(p.next().contains("as soon as the permission is there"));
        assert!(!p.next().contains("once a day"));
        let h = p.person_only().unwrap();
        assert_eq!(h.code(), "grant");
        assert!(h.line().contains("`actions:write` on the GitHub App"));

        let d = kept(&Reach::Outside {
            what: "`E2E` fails the same way on the default branch".into(),
            place: DEFAULT_BRANCH.into(),
        })
        .cause;
        assert!(d.next().contains("Fix it on the default branch"));
        for c in [c, p, d] {
            for t in [c.text(), c.next()] {
                assert_eq!(crate::rendered::person_text(&t), None, "{t}");
            }
        }
    }

    #[test]
    fn what_coderhelm_owns_is_never_handed_to_a_person() {
        let c = kept(&Reach::Outside {
            what: "add the preview host to the sandbox's network allowlist".into(),
            place: "CoderHelm".into(),
        })
        .cause;
        assert!(c.person_only().is_none());
        assert!(!c.next().contains("Make that change"), "{}", c.next());
    }

    #[test]
    fn a_check_coderhelm_must_not_start_is_said_to_be_the_persons() {
        for (reach, after) in [
            (
                outside(),
                "Make that change there, then run the check again",
            ),
            (
                Reach::Permission {
                    grant: "packages:write".into(),
                    what: "push the image".into(),
                },
                "to the app once. Then run the check again",
            ),
        ] {
            let mut c = kept(&reach).cause;
            c.held = "running it again could deploy to production (`out`)".into();
            let t = c.next();
            assert!(
                t.contains("doesn't start it because running it again could deploy to production"),
                "{t}"
            );
            assert!(t.contains(after), "{t}");
            assert!(!t.contains("CoderHelm runs the check again"), "{t}");
            let all = format!("{} {t}", c.text());
            assert_eq!(crate::rendered::person_text(&all), None, "{all}");
        }
    }

    #[test]
    fn where_it_goes_is_read_again_after_a_while() {
        let mut k = kept(&outside());
        assert!(k.reach_due("2030-01-01T00:01:00Z"));
        k.reach_at = "2030-01-01T00:00:00Z".into();
        assert!(!k.reach_due("2030-01-01T05:00:00Z"));
        assert!(k.reach_due("2030-01-01T06:00:00Z"));
    }

    #[test]
    fn a_person_is_never_asked_to_run_a_check_coderhelm_may() {
        let mut c = kept(&outside()).cause;
        c.starts_again = false;
        assert!(!c.next().contains("by itself"));
        for again in [true, false] {
            c.starts_again = again;
            let t = c.next().to_lowercase();
            for w in ["re-run", "rerun", "yourself", "please"] {
                assert!(!t.contains(w), "{t}");
            }
        }
    }

    #[test]
    fn the_check_is_run_again_on_a_slowing_schedule_that_ends() {
        let mut k = kept(&outside());
        assert!(!k.due("2030-01-01T01:59:00Z", None));
        assert!(k.due("2030-01-01T02:00:00Z", None));
        k.reruns = 1;
        k.rerun_at = "2030-01-01T02:00:00Z".into();
        assert!(k.rerunning("2030-01-01T03:00:00Z"));
        assert!(!k.rerunning("2030-01-01T05:00:00Z"));
        assert!(!k.due("2030-01-01T07:00:00Z", None));
        assert!(k.due("2030-01-01T08:00:00Z", None));
        k.reruns = 9;
        assert!(!k.due("2030-01-02T01:00:00Z", None));
        assert!(k.due("2030-01-02T02:00:00Z", None));
        k.reruns = MAX_RERUNS;
        assert!(!k.due("2031-01-01T00:00:00Z", None));
        // Nothing GitHub Actions can start.
        let mut none = kept(&outside());
        none.runs.clear();
        assert!(!none.due("2031-01-01T00:00:00Z", None));
    }

    #[test]
    fn a_granted_permission_runs_the_check_at_once_and_a_missing_one_never() {
        let k = kept(&Reach::Permission {
            grant: "packages:write".into(),
            what: "publish the image".into(),
        });
        assert!(k.due("2030-01-01T00:01:00Z", Some(true)));
        assert!(!k.due("2030-02-01T00:00:00Z", Some(false)));
        assert!(k.due("2030-01-01T02:00:00Z", None));
    }

    #[test]
    fn a_rerun_that_fails_differently_is_another_red() {
        let k = kept(&outside());
        let red = vec!["e2e / tabs".to_string()];
        let same = "2030-01-01T02:09:00.1234567Z Error: 2 tabs expected, 1 shown\n";
        assert!(k.same_red(&red, same));
        assert!(!k.same_red(&red, "Error: cannot find module cart\n"));
        assert!(!k.same_red(&["unit".into()], same));
        assert!(!k.same_red(&[], same));
    }

    #[test]
    fn a_run_that_ended_before_the_record_was_kept_is_read_from_its_sentence() {
        for reach in [
            outside(),
            Reach::Permission {
                grant: "actions:write".into(),
                what: "start it".into(),
            },
        ] {
            let note = crate::red_reach::run_note(&reach, "E2E", false);
            let k = Kept::of_run(crate::red_reach::CI_END_OUTSIDE, "", &note, HEAD).unwrap();
            assert_eq!(k.cause.head, HEAD);
            assert_eq!(k.cause.check, "E2E");
            assert_eq!(k.cause.key(), kept(&reach).cause.key());
        }
        // Retry, or another ending, and the reading is over.
        let json = kept(&outside()).to_json();
        assert!(Kept::of_run("", &json, "", HEAD).is_none());
        assert!(Kept::of_run(crate::red_reach::CI_END_OUTSIDE, &json, "", "").is_some());
        let mut over = kept(&outside());
        over.over = true;
        assert!(
            Kept::of_run(crate::red_reach::CI_END_OUTSIDE, &over.to_json(), "", HEAD).is_none()
        );
    }
}
