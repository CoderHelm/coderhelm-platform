//! Where a red check's fix lives, read from evidence before and after a CI
//! fix round, so a round that can't change anything is never spent twice.
//!
//! Runs met red checks no change to their branch could fix: a staging
//! infrastructure apply that failed on shared state another pull request
//! had changed, and an end-to-end test that failed because a CDN in another
//! repository dropped a query string from its cache key. Each CI fix round
//! read the failure correctly, wrote that the fix lived elsewhere, and
//! changed no code. The loop then asked the model again "with a different
//! approach", met the same answer, and ended the run failed with "an error
//! it doesn't know how to repair". A second run on the same ticket did it
//! all again, and two runs read the same red two ways because the job's
//! name differed between them. The earlier content gap fix never caught
//! these: it reads a word list for missing content, and after a round it
//! only ends the loop on a content verdict for a failing test.
//!
//! The rules, each enforced in code:
//!
//! - **The round's verdict is typed and read, never searched for words.**
//!   Every CI fix round ends its account with one `Cause:` line ([`ASK`],
//!   on top of `content_gap::CAUSE_ASK`): code here, content, a change
//!   outside the repository and where, or a GitHub permission CoderHelm
//!   lacks and what for ([`verdict_of`]).
//! - **The evidence checks the verdict.** [`after_round`]: an outside
//!   change or a permission is believed only when the branch's diff can't
//!   reach it (it names no file the branch changes, and its place is not
//!   this repository: [`reaches`]). A round that wrote no verdict is read
//!   from whether the same job is red on the default branch.
//! - **A round that changed no code ends the loop.** Its reading is the
//!   run's ending, said once: a change outside the repository or a missing
//!   permission is named on the pull request with what and where
//!   ([`section`], [`run_note`]), the pull request goes ready and the run
//!   is completed ([`CI_END_OUTSIDE`], [`CI_END_PERMISSION`]). A fix that
//!   lives here but wasn't made goes to a person with the round's reason.
//!   There is no next round asked to retry the same approach.
//! - **One reading per ticket.** The reading is kept on the ticket
//!   ([`Reading`], [`sk`]) under the failure's own words ([`sig`], never the
//!   job's name). A later run on the ticket that meets the same failure
//!   reads it before any fix round ([`before_round`]), unless its branch now
//!   changes what the reading names.

use serde::{Deserialize, Serialize};

/// The run's `ci_end` when its red check waits on a change outside the
/// repository.
pub const CI_END_OUTSIDE: &str = "needs_outside";

/// The run's `ci_end` when its red check needs a GitHub permission the app
/// lacks.
pub const CI_END_PERMISSION: &str = "needs_permission";

/// The place of an outside change whose round named none.
pub const ELSEWHERE: &str = "outside this repository";

/// The place of a failure the default branch has too.
pub const DEFAULT_BRANCH: &str = "the default branch";

/// Whether a `ci_end` is one of this module's endings, which let a run be
/// completed with the check red and the step named before merge.
pub fn ends_done(ci_end: &str) -> bool {
    matches!(ci_end, CI_END_OUTSIDE | CI_END_PERMISSION)
}

/// What every CI fix round is told on top of `content_gap::CAUSE_ASK`.
pub const ASK: &str =
    "\n\nWrite an outside change as `Cause: outside_change: <what must change> | \
     where: <the system, environment or repository it lives in>`. When the failure needs a GitHub \
     permission CoderHelm's app lacks, end instead with `Cause: permission: <the permission, for \
     example actions:write> | for: <what it would do>`.\n\
     Before you name an outside change or a permission, do every part CoderHelm's own tools can \
     do in this round (a file in this repository, the pull request's text, a label, a thread \
     reply), and name only what needs access or an approval CoderHelm lacks. A round that changes \
     no code ends the CI fix loop with its `Cause:` line: no later round is asked to retry the \
     same approach, so make the line exact.";

/// What a CI fix round wrote it found, from its last `Cause:` line.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Verdict {
    /// A code change in this repository fixes it.
    Code,
    /// Data the check reads isn't there.
    Content(String),
    /// A change outside the repository: what, and where it lives.
    Outside { what: String, place: String },
    /// A GitHub permission the app lacks, and what it would do with it.
    Permission { grant: String, what: String },
}

/// The round's verdict, from the last `Cause:` line of its account.
pub fn verdict_of(account: &str) -> Option<Verdict> {
    let line = account
        .lines()
        .rev()
        .map(|l| l.trim().trim_matches('`').trim())
        .find(|l| l.starts_with(crate::content_gap::CAUSE_LINE))?;
    let rest = line[crate::content_gap::CAUSE_LINE.len()..].trim();
    let (kind, body) = rest.split_once(':').unwrap_or((rest, ""));
    let body = body.trim().trim_matches('`').trim();
    let (first, second) = match body.split_once('|') {
        Some((a, b)) => {
            let b = b.trim();
            let b = b
                .split_once(':')
                .filter(|(label, _)| !label.contains(' ') && label.len() <= 8)
                .map_or(b, |(_, v)| v);
            (a.trim().to_string(), b.trim().to_string())
        }
        None => (body.to_string(), String::new()),
    };
    match kind.trim().to_ascii_lowercase().as_str() {
        "code" => Some(Verdict::Code),
        "content" if !first.is_empty() => Some(Verdict::Content(first)),
        "outside_change" | "outside" if !first.is_empty() => Some(Verdict::Outside {
            what: first,
            place: second,
        }),
        "permission" if !first.is_empty() => Some(Verdict::Permission {
            grant: first,
            what: second,
        }),
        _ => None,
    }
}

/// A red check, as the reading needs it.
#[derive(Debug, Clone, Default)]
pub struct Red<'a> {
    /// The failing check.
    pub check: &'a str,
    /// The failing job's error, as the report or the log gave it.
    pub error: &'a str,
    /// This repository's name (`owner/name` or `name`).
    pub repo: &'a str,
    /// The files the branch changes against its base.
    pub changed: &'a [String],
    /// The same check is red on the default branch's head.
    pub red_on_default: bool,
}

/// Where the fix lives.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Reach {
    /// This repository's code: a person picks it up with the round's
    /// reason when the round made no change.
    Here { why: String },
    /// Outside the repository: what must change, and where.
    Outside { what: String, place: String },
    /// A GitHub permission the app lacks, and what it is needed for.
    Permission { grant: String, what: String },
}

fn norm_path(p: &str) -> &str {
    p.trim().trim_start_matches("./").trim_matches('`')
}

/// Whether the branch's diff can reach what `text` names: it names a file
/// the branch changes, or `place` is this repository.
pub fn reaches(text: &str, place: &str, red: &Red) -> bool {
    let low = text.to_lowercase();
    let names_changed = red.changed.iter().map(|c| norm_path(c)).any(|c| {
        !c.is_empty() && {
            let c = c.to_lowercase();
            low.contains(&c)
        }
    });
    if names_changed {
        return true;
    }
    let repo = red.repo.trim().to_lowercase();
    let short = repo.rsplit('/').next().unwrap_or(&repo).to_string();
    let place = place.trim().trim_matches('`').to_lowercase();
    let place_repo = place.split_whitespace().find(|w| {
        let w = w.trim_matches(|c: char| !c.is_alphanumeric() && c != '/' && c != '-' && c != '_');
        !short.is_empty() && (w == short || w == repo || w.ends_with(&format!("/{short}")))
    });
    place_repo.is_some()
}

/// The reading after a CI fix round that changed no code (`account`, its
/// own words). Never "try again": every reading ends the loop.
pub fn after_round(red: &Red, account: &str) -> Reach {
    match verdict_of(account) {
        Some(Verdict::Outside { what, place }) => {
            if reaches(&format!("{what} {place}"), &place, red) {
                Reach::Here {
                    why: format!(
                        "the round named a change outside the repository ({}), but it names \
                         what this branch can change",
                        crate::truncate_str(&what, 200)
                    ),
                }
            } else {
                Reach::Outside {
                    what: crate::truncate_str(&what, 300).to_string(),
                    place: if place.is_empty() {
                        ELSEWHERE.to_string()
                    } else {
                        crate::truncate_str(&place, 160).to_string()
                    },
                }
            }
        }
        Some(Verdict::Content(what)) => {
            if reaches(&what, "", red) {
                Reach::Here {
                    why: format!(
                        "the round named missing content ({}) that a file this branch changes \
                         supplies",
                        crate::truncate_str(&what, 200)
                    ),
                }
            } else {
                Reach::Outside {
                    what: crate::truncate_str(&what, 300).to_string(),
                    place: format!("the environment `{}` runs against", red.check),
                }
            }
        }
        Some(Verdict::Permission { grant, what }) => Reach::Permission {
            grant: crate::truncate_str(&grant, 60).to_string(),
            what: crate::truncate_str(&what, 200).to_string(),
        },
        Some(Verdict::Code) => Reach::Here {
            why: "the round found the fix is a code change here but made none".to_string(),
        },
        None if red.red_on_default => Reach::Outside {
            what: format!("`{}` fails the same way on the default branch", red.check),
            place: DEFAULT_BRANCH.to_string(),
        },
        None => Reach::Here {
            why: "the round changed no code and wrote no verdict".to_string(),
        },
    }
}

/// A failure's own words, for matching it across runs: the first line
/// with letters in it, its escape codes out, every token that carries a
/// digit (ids, counts, times, request ids) as `#`, lowercased. Never the
/// job's name, which can differ between runs for the same failure.
pub fn sig(error: &str) -> String {
    let mut clean = String::with_capacity(error.len());
    let mut chars = error.chars().peekable();
    while let Some(c) = chars.next() {
        if c == '\u{1b}' {
            // An ANSI escape: `ESC [ ... letter`.
            if chars.peek() == Some(&'[') {
                chars.next();
                for d in chars.by_ref() {
                    if d.is_ascii_alphabetic() {
                        break;
                    }
                }
            }
            continue;
        }
        clean.push(c);
    }
    let line = clean
        .lines()
        .map(|l| l.trim_matches(|c: char| !c.is_alphanumeric()))
        .find(|l| l.chars().filter(|c| c.is_alphabetic()).count() >= 6)
        .unwrap_or("");
    let words: Vec<String> = line
        .split_whitespace()
        .map(|w| {
            if w.chars().any(|c| c.is_ascii_digit()) {
                "#".to_string()
            } else {
                w.to_lowercase()
            }
        })
        .collect();
    crate::truncate_str(&words.join(" "), 200).to_string()
}

/// A reading kept on the ticket, so every run on it reads the same red the
/// same way.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Reading {
    /// The failure's own words ([`sig`]).
    pub sig: String,
    /// The check it was read on, for people.
    pub check: String,
    /// `outside` or `permission`.
    pub class: String,
    pub what: String,
    pub place: String,
    #[serde(default)]
    pub run_id: String,
    #[serde(default)]
    pub at: String,
}

/// The settings-table sort key of a ticket's readings (`pk` = team).
pub fn sk(ticket_id: &str) -> String {
    format!("CIREACH#{}", ticket_id.trim().to_ascii_uppercase())
}

/// The field that keeps the readings, as JSON.
pub const FIELD: &str = "readings";

/// Most readings kept on a ticket.
pub const MAX_READINGS: usize = 8;

impl Reading {
    /// The reading of `reach` for this red, when it is one to keep (a fix
    /// that lives here is the next run's to try).
    pub fn of(red: &Red, reach: &Reach, run_id: &str, at: &str) -> Option<Reading> {
        let (class, what, place) = match reach {
            Reach::Here { .. } => return None,
            Reach::Outside { what, place } => ("outside", what, place),
            Reach::Permission { grant, what } => ("permission", grant, what),
        };
        let sig = sig(red.error);
        (!sig.is_empty()).then(|| Reading {
            sig,
            check: red.check.to_string(),
            class: class.to_string(),
            what: what.clone(),
            place: place.clone(),
            run_id: run_id.to_string(),
            at: at.to_string(),
        })
    }

    /// The reach this reading stands for.
    pub fn reach(&self) -> Reach {
        match self.class.as_str() {
            "permission" => Reach::Permission {
                grant: self.what.clone(),
                what: self.place.clone(),
            },
            _ => Reach::Outside {
                what: self.what.clone(),
                place: self.place.clone(),
            },
        }
    }
}

pub fn readings_from_json(s: &str) -> Vec<Reading> {
    serde_json::from_str(s).unwrap_or_default()
}

/// The ticket's readings with `new` in place of any for the same failure,
/// newest last, at most [`MAX_READINGS`].
pub fn with_reading(mut all: Vec<Reading>, new: Reading) -> String {
    all.retain(|r| r.sig != new.sig);
    all.push(new);
    let skip = all.len().saturating_sub(MAX_READINGS);
    serde_json::to_string(&all[skip..]).unwrap_or_default()
}

/// Before any fix round: a reading an earlier run on this ticket made of
/// this same failure, when the branch's diff still can't reach what it
/// names.
pub fn before_round(red: &Red, readings: &[Reading]) -> Option<Reach> {
    let here = sig(red.error);
    if here.is_empty() {
        return None;
    }
    let r = readings.iter().rev().find(|r| r.sig == here)?;
    let reach = r.reach();
    let blocked = match &reach {
        Reach::Outside { what, place } => !reaches(&format!("{what} {place}"), place, red),
        Reach::Permission { .. } => true,
        Reach::Here { .. } => false,
    };
    blocked.then_some(reach)
}

/// The pull request's section for an outside change or a permission (its
/// inner text; `ci_lines::failing_section` names the head around it).
/// `None` for a fix that lives here.
pub fn section(reach: &Reach, check: &str) -> Option<String> {
    let lines = match reach {
        Reach::Here { .. } => return None,
        Reach::Outside { what, place } => vec![
            "## Before merge: a change outside this repository".to_string(),
            format!(
                "`{check}` fails on something this branch can't change: {}.",
                what.trim_end_matches('.')
            ),
            format!("- Where: {place}"),
            "- CoderHelm read the failure, changed no code for it, and stopped its CI fix rounds \
             here instead of retrying the same approach."
                .to_string(),
            "- Once that change is made, CoderHelm runs the check again by itself when it can, \
             and goes on when it passes: it needs no code change here."
                .to_string(),
            "The pull request is ready for review. It isn't merged while this check fails."
                .to_string(),
        ],
        Reach::Permission { grant, what } => vec![
            "## Before merge: a GitHub permission CoderHelm lacks".to_string(),
            format!(
                "`{check}` needs `{grant}`{}. CoderHelm's GitHub App doesn't have it, so it did \
                 what it could without it and changed no code for this check.",
                if what.is_empty() {
                    String::new()
                } else {
                    format!(" to {}", what.trim_end_matches('.'))
                }
            ),
            format!(
                "- Grant `{grant}` to the app once (it holds for every run), or do that step by \
                 hand. CoderHelm runs the check again by itself when it can, and goes on when it \
                 passes."
            ),
            "The pull request is ready for review. It isn't merged while this check fails."
                .to_string(),
        ],
    };
    Some(lines.join("\n"))
}

/// The run's outcome line for an outside change or a permission. `earlier`:
/// the reading came from an earlier run on the ticket, so no round ran.
pub fn run_note(reach: &Reach, check: &str, earlier: bool) -> String {
    let how = if earlier {
        "An earlier run on this ticket read this same failure; CoderHelm spent no CI fix round on it"
    } else {
        "CoderHelm's CI fix round changed no code and the fix rounds stop here"
    };
    match reach {
        Reach::Here { why } => format!("`{check}` stays red: {why}."),
        Reach::Outside { what, place } => format!(
            "`{check}` waits on a change outside this repository: {} (where: {place}). {how}; \
             the pull request is ready and says what to change before merge.",
            what.trim_end_matches('.')
        ),
        Reach::Permission { grant, what } => format!(
            "`{check}` needs the GitHub permission `{grant}`{}. {how}; the pull request is ready \
             and names the permission once.",
            if what.is_empty() {
                String::new()
            } else {
                format!(" to {}", what.trim_end_matches('.'))
            }
        ),
    }
}

/// The check and the reading a [`run_note`] says; `None` for any other
/// text.
pub fn of_note(note: &str) -> Option<(String, Reach)> {
    let end = [
        "CoderHelm's CI fix round changed no code",
        "An earlier run on this ticket read this same failure",
    ]
    .iter()
    .filter_map(|h| note.find(&format!(". {h}")))
    .min()?;
    let (check, rest) = note[..end].strip_prefix('`')?.split_once("` ")?;
    let reach = if let Some(b) = rest.strip_prefix("waits on a change outside this repository: ") {
        let (what, place) = b.strip_suffix(')')?.rsplit_once(" (where: ")?;
        Reach::Outside {
            what: what.into(),
            place: place.into(),
        }
    } else {
        let b = rest.strip_prefix("needs the GitHub permission `")?;
        let (grant, what) = b.split_once('`')?;
        Reach::Permission {
            grant: grant.into(),
            what: what.trim_start().trim_start_matches("to ").into(),
        }
    };
    Some((check.into(), reach))
}

#[cfg(test)]
mod tests {
    use super::*;

    const INFRA: &str = "\u{1b}[31m│\u{1b}[0m \u{1b}[1mError: deleting storage bucket (acme-staging-logs): operation DeleteBucket, status 4091, RequestID: K2QX9, the bucket still holds objects";

    fn red<'a>(changed: &'a [String], error: &'a str) -> Red<'a> {
        Red {
            check: "Deploy Staging",
            error,
            repo: "acme/acme-web",
            changed,
            red_on_default: false,
        }
    }

    #[test]
    fn the_verdict_is_read_from_its_typed_line() {
        assert_eq!(
            verdict_of("I changed it.\nCause: code"),
            Some(Verdict::Code)
        );
        assert_eq!(
            verdict_of(
                "Cause: outside_change: add `panel` to the CDN cache key | where: acme-infra"
            ),
            Some(Verdict::Outside {
                what: "add `panel` to the CDN cache key".into(),
                place: "acme-infra".into()
            })
        );
        // The older form, with no place.
        assert_eq!(
            verdict_of("`Cause: outside_change: empty the shared bucket`"),
            Some(Verdict::Outside {
                what: "empty the shared bucket".into(),
                place: String::new()
            })
        );
        assert_eq!(
            verdict_of("Cause: permission: actions:write | for: re-run the failed jobs"),
            Some(Verdict::Permission {
                grant: "actions:write".into(),
                what: "re-run the failed jobs".into()
            })
        );
        assert_eq!(verdict_of("no line here"), None);
        assert_eq!(verdict_of("Cause: outside_change:"), None);
    }

    #[test]
    fn an_outside_change_the_diff_cant_reach_ends_the_loop() {
        let changed = vec!["apps/web/src/tabs.tsx".to_string()];
        let r = red(&changed, INFRA);
        let reach = after_round(
            &r,
            "The cache key drops `panel`.\nCause: outside_change: keep `panel` in the CDN cache key | where: the acme-infra repository",
        );
        assert_eq!(
            reach,
            Reach::Outside {
                what: "keep `panel` in the CDN cache key".into(),
                place: "the acme-infra repository".into()
            }
        );
        let sec = section(&reach, "Deploy Staging").unwrap();
        assert!(sec.contains("Before merge: a change outside this repository"));
        assert!(sec.contains("Where: the acme-infra repository"));
        assert!(sec.contains("ready for review"));
    }

    #[test]
    fn a_claim_the_diff_can_reach_is_the_branchs() {
        let changed = vec!["infra/cdn.tf".to_string()];
        let r = red(&changed, INFRA);
        // It names a file the branch changes.
        assert!(matches!(
            after_round(
                &r,
                "Cause: outside_change: keep `panel` in infra/cdn.tf | where: CDN"
            ),
            Reach::Here { .. }
        ));
        // Its place is this repository.
        assert!(matches!(
            after_round(&r, "Cause: outside_change: a setting | where: acme-web"),
            Reach::Here { .. }
        ));
        // A code verdict, or none, with no change made.
        assert!(matches!(after_round(&r, "Cause: code"), Reach::Here { .. }));
        assert!(matches!(after_round(&r, "nothing"), Reach::Here { .. }));
    }

    #[test]
    fn no_verdict_and_red_on_the_default_branch_is_outside() {
        let changed: Vec<String> = vec![];
        let mut r = red(&changed, INFRA);
        r.red_on_default = true;
        assert!(matches!(after_round(&r, "hm"), Reach::Outside { .. }));
    }

    #[test]
    fn a_permission_is_named_once_with_what_for() {
        let changed: Vec<String> = vec![];
        let r = red(&changed, INFRA);
        let reach = after_round(
            &r,
            "Cause: permission: actions:write | for: re-run the failed jobs",
        );
        let sec = section(&reach, "E2E").unwrap();
        assert!(sec.contains("`E2E` needs `actions:write` to re-run the failed jobs"));
        assert_eq!(sec.matches("actions:write").count(), 2, "{sec}");
        assert!(run_note(&reach, "E2E", false).contains("names the permission once"));
    }

    #[test]
    fn the_signature_ignores_ids_escapes_and_the_jobs_name() {
        let a = sig(INFRA);
        let b = sig("Error: deleting storage bucket (acme-staging-logs): operation DeleteBucket, status 4091, RequestID: ZZ81Q, the bucket still holds objects");
        assert_eq!(a, b);
        assert!(a.starts_with("error: deleting storage bucket (acme-staging-logs): operation deletebucket, status #"), "{a}");
        assert_ne!(a, sig("Error: expect(received).toEqual(expected)"));
        assert_eq!(sig(""), "");
    }

    #[test]
    fn a_later_run_on_the_ticket_reads_the_same_failure_the_same_way() {
        let changed = vec!["apps/web/src/tabs.tsx".to_string()];
        let r = red(&changed, INFRA);
        let reach = Reach::Outside {
            what: "empty the shared logs bucket".into(),
            place: "staging".into(),
        };
        let kept = Reading::of(&r, &reach, "R1", "now").unwrap();
        let json = with_reading(vec![], kept.clone());
        let all = readings_from_json(&json);
        // The next run names the job differently; the failure is the same.
        let mut next = red(&changed, "Error: deleting storage bucket (acme-staging-logs): operation DeleteBucket, status 4091, RequestID: 77, the bucket still holds objects");
        next.check = "Deploy Infrastructure Staging";
        assert_eq!(before_round(&next, &all), Some(reach.clone()));
        // A branch that now changes what the reading names gets its round.
        let touches = vec!["staging".to_string()];
        let mut reaches_it = next.clone();
        reaches_it.changed = &touches;
        assert_eq!(before_round(&reaches_it, &all), None);
        // Another failure has no reading.
        let other = red(&changed, "Error: boom happened here");
        assert_eq!(before_round(&other, &all), None);
        // A fix that lives here is never kept.
        assert!(Reading::of(&r, &Reach::Here { why: "x".into() }, "R1", "now").is_none());
        // One reading per failure, at most MAX_READINGS.
        let mut many = Vec::new();
        for i in 0..12 {
            let mut k = kept.clone();
            k.sig = format!("s{i}");
            many = readings_from_json(&with_reading(many, k));
        }
        assert_eq!(many.len(), MAX_READINGS);
        let again = readings_from_json(&with_reading(all.clone(), kept));
        assert_eq!(again.len(), 1);
    }

    #[test]
    fn the_runs_sentence_reads_back_to_the_same_reading() {
        for reach in [
            Reach::Outside {
                what: "empty the (shared) bucket".into(),
                place: "staging".into(),
            },
            Reach::Permission {
                grant: "actions:write".into(),
                what: "start the job".into(),
            },
            Reach::Permission {
                grant: "actions:write".into(),
                what: String::new(),
            },
        ] {
            for earlier in [true, false] {
                let note = run_note(&reach, "Deploy Staging", earlier);
                assert_eq!(
                    of_note(&note),
                    Some(("Deploy Staging".to_string(), reach.clone())),
                    "{note}"
                );
            }
        }
        assert_eq!(of_note("Error: 2 tabs expected"), None);
        assert_eq!(
            of_note(&run_note(&Reach::Here { why: "x".into() }, "c", false)),
            None
        );
    }

    #[test]
    fn nobody_is_asked_to_run_the_check_again() {
        for reach in [
            Reach::Outside {
                what: "empty the bucket".into(),
                place: "staging".into(),
            },
            Reach::Permission {
                grant: "actions:write".into(),
                what: String::new(),
            },
        ] {
            let s = section(&reach, "Deploy Staging").unwrap();
            assert!(!s.contains("re-run the check"), "{s}");
            assert!(
                s.contains("CoderHelm runs the check again by itself"),
                "{s}"
            );
        }
    }

    #[test]
    fn the_endings_let_the_run_be_done() {
        assert!(ends_done(CI_END_OUTSIDE) && ends_done(CI_END_PERMISSION));
        assert!(!ends_done("no_change") && !ends_done(""));
        assert!(crate::content_gap::allows_done(CI_END_OUTSIDE));
        assert!(crate::content_gap::allows_done(CI_END_PERMISSION));
        assert!(section(&Reach::Here { why: "x".into() }, "c").is_none());
    }
}
