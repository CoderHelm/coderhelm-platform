//! What happens when a wait on a finished run's pull request runs past its
//! deadline, for each kind of wait that is not a draft hold or a check wait
//! ([`crate::wait_model`] covers those).
//!
//! A run could rest for days on "has a merge conflict", "the review asks for
//! changes", "waiting for an approval" or a question nobody answered, and
//! nothing ever moved it. Each of those waits now has a deadline and a next
//! step, kept in the run's [`Escalation`] record:
//!
//! - a merge conflict is tried again by merging the base into the branch
//!   (never a reset), a few times, then handed to the team;
//! - a review asking for changes is asked for again once, then handed to
//!   the team;
//! - an approval, or a question, waits for the named person; they are
//!   reminded once, then it is handed to the team with a notification;
//! - a check that waits on something outside the code is told to its person
//!   when it is found (`outside_wait`), so it has no reminder: the team is
//!   told once.
//!
//! [`next`] is pure: the same facts give the same step, so the worker's
//! sweep can run it every fifteen minutes and a replay can run it over old
//! runs.

use serde::{Deserialize, Serialize};

/// The run record's field holding the escalation, as JSON.
pub const FIELD: &str = "wait_escalation";

/// The kinds of wait that have a deadline step here, by the standing's
/// code (`merge_standing`); a run question is `needs_input`.
pub const KINDS: &[&str] = &[
    "conflict",
    "conflict_refused",
    "review_changes_requested",
    "needs_person_approval",
    "repo_requires_person_review",
    "needs_input",
    "auto_merge_off",
    "plan_needs_access",
    crate::outside_cause::CODE,
];

/// Seconds a conflict waits before the base is merged in again.
pub const CONFLICT_SECS: i64 = 30 * 60;
/// How many times a conflict is retried before it is handed to the team.
pub const CONFLICT_TRIES: u32 = 3;
/// Seconds a review asking for changes waits before it is asked for again,
/// and again before it is handed to the team.
pub const REVIEW_SECS: i64 = 12 * 3600;
/// Seconds a person is given before the reminder, and again before the
/// team is told.
pub const PERSON_SECS: i64 = 24 * 3600;

/// Where one wait stands in its steps.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Escalation {
    /// The wait's code; a different code starts over.
    pub code: String,
    /// When this wait began or last moved to its next step (epoch seconds).
    pub since: i64,
    /// Retries and re-requests made.
    #[serde(default)]
    pub tries: u32,
    /// The named person was reminded.
    #[serde(default)]
    pub reminded: bool,
    /// The team was told: nothing more is done until something changes.
    #[serde(default)]
    pub handed: bool,
}

impl Escalation {
    pub fn to_json(&self) -> String {
        serde_json::to_string(self).unwrap_or_default()
    }
    pub fn from_json(s: &str) -> Option<Escalation> {
        serde_json::from_str(s)
            .ok()
            .filter(|e: &Escalation| !e.code.is_empty())
    }
}

/// The next thing to do for a wait.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Step {
    /// Not due.
    Nothing,
    /// Merge the base into the branch again (the watch starts a conflict round).
    RetryConflict,
    /// Ask CoderHelm's reviewer for its verdict on the head again.
    AskReviewAgain,
    /// Remind the named person once.
    Remind,
    /// Tell the team, with a notification, that this needs them.
    HandToTeam,
}

/// The code of the wait a run is in: the standing's code (the run's
/// `merge_standing` JSON), or `needs_input` for a run waiting on a
/// question. `None` for a run in none of the waits with a deadline step,
/// and for a run that ended.
pub fn code_of(status: &str, standing_json: &str) -> Option<String> {
    if crate::wait_model::ENDED.contains(&status) {
        return None;
    }
    if let Some(s) = crate::merge_standing::Standing::from_json(standing_json) {
        if KINDS.contains(&s.code.as_str()) {
            return Some(s.code);
        }
    }
    (status == "needs_input").then(|| "needs_input".to_string())
}

/// What a wait is, in plain words, for the team's list.
pub fn what_words(code: &str) -> &'static str {
    match code {
        "conflict" => "The pull request has a merge conflict with its base.",
        "conflict_refused" => {
            "The pull request has a merge conflict CoderHelm refused to resolve; a person resolves it."
        }
        "review_changes_requested" => "CoderHelm's review asks for changes.",
        "needs_person_approval" => "A person's approval is required before it merges.",
        "repo_requires_person_review" => "The repository requires a person's review.",
        "auto_merge_off" => "The team's rule leaves the merge to a person.",
        "plan_needs_access" => "A repository of the plan needs access CoderHelm does not have.",
        crate::outside_cause::CODE => "A failing check waits on something outside the code.",
        _ => "CoderHelm asked a question and is waiting for the answer.",
    }
}

/// How long a wait of `code` is given before its next step, `None` for a
/// code with no step here.
pub fn deadline_secs(code: &str) -> Option<i64> {
    match code {
        "conflict" => Some(CONFLICT_SECS),
        "review_changes_requested" => Some(REVIEW_SECS),
        "needs_person_approval"
        | "repo_requires_person_review"
        | "needs_input"
        | "auto_merge_off"
        | "plan_needs_access"
        | crate::outside_cause::CODE
        | "conflict_refused" => Some(PERSON_SECS),
        _ => None,
    }
}

/// The escalation to keep for `code` now: the one kept if it is for the
/// same wait, a fresh one (starting `now`) otherwise.
pub fn track(prev: Option<&Escalation>, code: &str, now: i64) -> Escalation {
    match prev {
        Some(p) if p.code == code => p.clone(),
        _ => Escalation {
            code: code.to_string(),
            since: now,
            ..Escalation::default()
        },
    }
}

/// The next step for a wait of `esc.code` at `now`.
pub fn next(esc: &Escalation, now: i64) -> Step {
    if esc.handed {
        return Step::Nothing;
    }
    let Some(limit) = deadline_secs(&esc.code) else {
        return Step::Nothing;
    };
    if now - esc.since < limit {
        return Step::Nothing;
    }
    match esc.code.as_str() {
        "conflict" if esc.tries < CONFLICT_TRIES => Step::RetryConflict,
        "review_changes_requested" if esc.tries == 0 => Step::AskReviewAgain,
        "needs_person_approval"
        | "repo_requires_person_review"
        | "needs_input"
        | "auto_merge_off"
        | "plan_needs_access"
        | "conflict_refused"
            if !esc.reminded =>
        {
            Step::Remind
        }
        _ => Step::HandToTeam,
    }
}

/// The escalation after `step` was done at `now`.
pub fn after(esc: &Escalation, step: &Step, now: i64) -> Escalation {
    let mut e = esc.clone();
    match step {
        Step::Nothing => return e,
        Step::RetryConflict | Step::AskReviewAgain => e.tries += 1,
        Step::Remind => e.reminded = true,
        Step::HandToTeam => e.handed = true,
    }
    e.since = now;
    e
}

/// One wait the sweep looks at.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Input {
    pub run_id: String,
    pub code: String,
    /// The escalation the run already keeps; `None` for a wait that
    /// predates this code (it is adopted, never announced wait by wait).
    pub recorded: Option<Escalation>,
    /// When the wait began, for a wait with no record (epoch seconds).
    pub since: i64,
    /// Who is waited on (their login), empty when not known.
    pub person: String,
    /// The run has a pull request a note can go on.
    pub has_pr: bool,
}

/// A reminder to one person, covering every wait of theirs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Reminder {
    pub person: String,
    /// Their waits, oldest first; the note goes on the first with a pull request.
    pub run_ids: Vec<String>,
}

/// What one sweep does.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Plan {
    /// Escalations to keep.
    pub records: Vec<(String, Escalation)>,
    /// Steps code does by itself, never a message: a conflict retried, a
    /// review asked for again.
    pub code_steps: Vec<(String, Step)>,
    /// At most one per person.
    pub reminders: Vec<Reminder>,
    /// The waits the one team digest covers: backlog adopted at first
    /// sight, and waits handed to the team.
    pub digest: Vec<String>,
}

impl Plan {
    /// Messages a sweep sends: one per reminded person and at most one digest.
    pub fn messages(&self) -> usize {
        self.reminders.len() + usize::from(!self.digest.is_empty())
    }
}

/// Seconds between two reminders to the same person.
pub const REMIND_GAP_SECS: i64 = 24 * 3600;

/// What a sweep does with these waits. Pure. The first sweep after this
/// code meets waits it has no record of, some weeks old: code retries
/// what code can, and the rest go in one team digest, never a message
/// each. After that a person gets at most one reminder per
/// [`REMIND_GAP_SECS`] covering all their waits, and the team at most one
/// digest per sweep (`digest_due`: false when one went out too recently,
/// then those waits stay due for the next sweep).
pub fn plan(
    inputs: &[Input],
    now: i64,
    reminded_at: &std::collections::HashMap<String, i64>,
    digest_due: bool,
) -> Plan {
    let mut out = Plan::default();
    let mut ordered: Vec<&Input> = inputs.iter().collect();
    ordered.sort_by_key(|i| {
        (
            i.recorded.as_ref().map_or(i.since, |e| e.since),
            i.run_id.clone(),
        )
    });
    let mut by_person: Vec<(String, Vec<&Input>)> = Vec::new();
    for i in ordered {
        let adopted = i.recorded.is_none();
        let mut esc = track(i.recorded.as_ref(), &i.code, now);
        if adopted {
            esc.since = i.since.min(now);
        }
        match next(&esc, now) {
            Step::Nothing => {
                if adopted {
                    out.records.push((i.run_id.clone(), esc));
                }
            }
            step @ (Step::RetryConflict | Step::AskReviewAgain) => {
                out.records
                    .push((i.run_id.clone(), after(&esc, &step, now)));
                out.code_steps.push((i.run_id.clone(), step));
            }
            Step::Remind if adopted => {
                // Weeks old and never reminded: one digest line, not a note.
                if digest_due {
                    out.records
                        .push((i.run_id.clone(), after(&esc, &Step::Remind, now)));
                    out.digest.push(i.run_id.clone());
                }
            }
            Step::Remind => {
                let reachable = !i.person.is_empty() && i.has_pr;
                let gap_ok = reminded_at
                    .get(&i.person)
                    .is_none_or(|t| now - t >= REMIND_GAP_SECS);
                if reachable && gap_ok {
                    match by_person.iter_mut().find(|(p, _)| *p == i.person) {
                        Some((_, v)) => v.push(i),
                        None => by_person.push((i.person.clone(), vec![i])),
                    }
                } else if !reachable && digest_due {
                    out.records
                        .push((i.run_id.clone(), after(&esc, &Step::Remind, now)));
                    out.digest.push(i.run_id.clone());
                }
            }
            Step::HandToTeam => {
                if digest_due {
                    out.records
                        .push((i.run_id.clone(), after(&esc, &Step::HandToTeam, now)));
                    out.digest.push(i.run_id.clone());
                }
            }
        }
    }
    for (person, waits) in by_person {
        for i in &waits {
            let esc = track(i.recorded.as_ref(), &i.code, now);
            out.records
                .push((i.run_id.clone(), after(&esc, &Step::Remind, now)));
        }
        out.reminders.push(Reminder {
            person,
            run_ids: waits.iter().map(|i| i.run_id.clone()).collect(),
        });
    }
    out
}

/// The one note to a person, covering all their waits.
pub fn reminder_note(person: &str, lines: &[String]) -> String {
    let mut out = format!(
        "@{person}, {} still {} you:",
        if lines.len() == 1 {
            "one wait is"
        } else {
            "these waits are"
        },
        "waiting on"
    );
    for l in lines {
        out.push_str(&format!("\n- {l}"));
    }
    out
}

/// The waits a digest covers, counted by what they wait for, biggest first.
pub fn digest_counts<'a>(codes: impl IntoIterator<Item = &'a str>) -> Vec<(String, usize)> {
    let mut counts: Vec<(String, usize)> = Vec::new();
    for c in codes {
        let what = what_words(c).to_string();
        match counts.iter_mut().find(|(w, _)| *w == what) {
            Some((_, n)) => *n += 1,
            None => counts.push((what, 1)),
        }
    }
    counts.sort_by(|a, b| b.1.cmp(&a.1).then(a.0.cmp(&b.0)));
    counts
}

/// The digest's one-line summary.
pub fn digest_summary(total: usize) -> String {
    format!(
        "{total} {} waited past {} deadline",
        if total == 1 { "wait has" } else { "waits have" },
        if total == 1 { "its" } else { "their" }
    )
}

/// What the team's notification says, plain words.
pub fn team_words(code: &str) -> &'static str {
    match code {
        "conflict" => "still conflicts with its base after CoderHelm merged the base in again",
        "review_changes_requested" => {
            "still has a review asking for changes after CoderHelm asked again"
        }
        "needs_input" => "has a question nobody has answered",
        "auto_merge_off" => {
            "is waiting for someone on the team to merge it, as the team's rule asks"
        }
        "plan_needs_access" => "is waiting for access to a repository CoderHelm cannot write to",
        crate::outside_cause::CODE => {
            "has a failing check that waits on something outside the code"
        }
        "conflict_refused" => {
            "still has a merge conflict CoderHelm refused to resolve, waiting for a person"
        }
        _ => "is still waiting for an approval after a reminder",
    }
}

/// The reminder to the named person, plain words.
pub fn reminder_words(code: &str) -> &'static str {
    match code {
        "needs_input" => "CoderHelm asked a question on this run a day ago and is still waiting for the answer.",
        "auto_merge_off" => "This pull request has waited a day for someone to merge it; the team's rule leaves the merge to a person.",
        "plan_needs_access" => "This run has waited a day for access to a repository CoderHelm cannot write to.",
        "conflict_refused" => "This pull request has waited a day for a person to resolve a merge conflict CoderHelm refused to resolve.",
        _ => "This pull request has waited a day for your approval; CoderHelm cannot merge it without it.",
    }
}

/// One open wait, as the team's list shows it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct OpenWait {
    pub run_id: String,
    pub title: String,
    pub repo: String,
    pub pr_number: u64,
    pub code: String,
    /// Plain words for what it waits on.
    pub what: String,
    /// Why, in the run's own words (the merge standing's sentence), empty
    /// when the record does not say.
    pub why: String,
    /// When its next step is due (epoch seconds).
    pub until: i64,
    /// When it began (epoch seconds), oldest first in the list.
    pub since: i64,
    /// Said by the next step: what happens next and when, or that the team
    /// was told.
    pub next: String,
}

/// What happens next for a wait, one sentence.
pub fn next_words(esc: &Escalation, now: i64) -> String {
    if esc.handed {
        return "The team was told. Nothing more happens until someone acts.".into();
    }
    let Some(limit) = deadline_secs(&esc.code) else {
        return String::new();
    };
    let left = (esc.since + limit - now).max(0);
    let when = if left < 3600 {
        format!("in {} min", (left / 60).max(1))
    } else {
        format!("in {} h", left / 3600)
    };
    match esc.code.as_str() {
        "conflict" => format!("CoderHelm merges the base in again {when}."),
        "review_changes_requested" => format!("CoderHelm asks for the review again {when}."),
        _ if esc.reminded || esc.code == crate::outside_cause::CODE => {
            format!("The team is told {when}.")
        }
        _ => format!("The named person is reminded {when}."),
    }
}

/// The team's open waits, oldest first.
pub fn oldest_first(mut waits: Vec<OpenWait>) -> Vec<OpenWait> {
    waits.sort_by(|a, b| a.since.cmp(&b.since).then(a.run_id.cmp(&b.run_id)));
    waits
}

#[cfg(test)]
mod tests {
    use super::*;

    fn esc(code: &str) -> Escalation {
        Escalation {
            code: code.into(),
            since: 1000,
            ..Default::default()
        }
    }

    #[test]
    fn nothing_is_due_before_the_deadline() {
        for k in KINDS {
            let limit = deadline_secs(k).unwrap();
            assert_eq!(next(&esc(k), 1000 + limit - 1), Step::Nothing, "{k}");
        }
    }

    #[test]
    fn a_conflict_is_retried_then_handed_to_the_team() {
        let mut e = esc("conflict");
        let mut now = 1000;
        for _ in 0..CONFLICT_TRIES {
            now += CONFLICT_SECS;
            let s = next(&e, now);
            assert_eq!(s, Step::RetryConflict);
            e = after(&e, &s, now);
        }
        now += CONFLICT_SECS;
        assert_eq!(next(&e, now), Step::HandToTeam);
        e = after(&e, &Step::HandToTeam, now);
        assert_eq!(next(&e, now + 10 * CONFLICT_SECS), Step::Nothing);
    }

    #[test]
    fn a_review_is_asked_again_once_then_handed_on() {
        let mut e = esc("review_changes_requested");
        let now = 1000 + REVIEW_SECS;
        assert_eq!(next(&e, now), Step::AskReviewAgain);
        e = after(&e, &Step::AskReviewAgain, now);
        assert_eq!(next(&e, now + REVIEW_SECS - 1), Step::Nothing);
        assert_eq!(next(&e, now + REVIEW_SECS), Step::HandToTeam);
    }

    #[test]
    fn a_person_is_reminded_once_then_the_team_is_told() {
        for code in [
            "needs_person_approval",
            "repo_requires_person_review",
            "needs_input",
        ] {
            let mut e = esc(code);
            let now = 1000 + PERSON_SECS;
            assert_eq!(next(&e, now), Step::Remind, "{code}");
            e = after(&e, &Step::Remind, now);
            assert_eq!(next(&e, now + PERSON_SECS), Step::HandToTeam, "{code}");
        }
    }

    #[test]
    fn every_kind_ends_in_the_team_being_told() {
        // Whatever the kind, following the steps reaches HandToTeam and then rests.
        for k in KINDS {
            let mut e = esc(k);
            let mut now = 1000;
            let mut told = false;
            for _ in 0..10 {
                now += deadline_secs(k).unwrap();
                let s = next(&e, now);
                if s == Step::HandToTeam {
                    told = true;
                }
                e = after(&e, &s, now);
            }
            assert!(told && e.handed, "{k} never reaches the team");
            assert_eq!(next(&e, now + 100 * PERSON_SECS), Step::Nothing);
        }
    }

    fn input(id: &str, code: &str, person: &str, since: i64, recorded: bool) -> Input {
        Input {
            run_id: id.into(),
            code: code.into(),
            recorded: recorded.then(|| Escalation {
                code: code.into(),
                since,
                ..Default::default()
            }),
            since,
            person: person.into(),
            has_pr: true,
        }
    }

    #[test]
    fn a_backlog_of_old_waits_sends_one_message_not_one_each() {
        let now = 60 * 24 * 3600;
        // Sixty waits, weeks old, none recorded yet, three people.
        let mut waits = Vec::new();
        for n in 0..60 {
            let code = ["needs_person_approval", "needs_input", "auto_merge_off"][n % 3];
            let person = ["ann", "bo", "cy"][n % 3];
            waits.push(input(
                &format!("r{n:02}"),
                code,
                person,
                10 * 24 * 3600,
                false,
            ));
        }
        let first = plan(&waits, now, &Default::default(), true);
        assert!(first.reminders.is_empty(), "no reminder for a backlog");
        assert_eq!(first.digest.len(), 60);
        assert_eq!(first.messages(), 1, "one digest, nothing else");
        assert_eq!(first.records.len(), 60);
    }

    #[test]
    fn a_person_is_reminded_once_a_day_covering_all_their_waits() {
        let now = 10 * 24 * 3600;
        let since = now - 2 * PERSON_SECS;
        let waits: Vec<Input> = (0..5)
            .map(|n| {
                input(
                    &format!("r{n}"),
                    "needs_person_approval",
                    "ann",
                    since,
                    true,
                )
            })
            .chain(
                (5..8).map(|n| input(&format!("r{n}"), "needs_person_approval", "bo", since, true)),
            )
            .collect();
        let p = plan(&waits, now, &Default::default(), true);
        assert_eq!(p.reminders.len(), 2, "one per person, not one per wait");
        assert_eq!(p.reminders[0].run_ids.len(), 5);
        assert_eq!(p.messages(), 2);
        // Reminded an hour ago: nobody is reminded again today.
        let recent = std::collections::HashMap::from([
            ("ann".to_string(), now - 3600),
            ("bo".to_string(), now - 3600),
        ]);
        let again = plan(&waits, now, &recent, true);
        assert_eq!(again.messages(), 0);
        assert!(
            again.records.is_empty(),
            "left due, not recorded, for tomorrow"
        );
    }

    #[test]
    fn code_steps_send_no_message_and_the_digest_waits_for_its_day() {
        let now = 100 * 24 * 3600;
        let waits = vec![
            input("c1", "conflict", "", now - 4 * CONFLICT_SECS, true),
            input(
                "v1",
                "review_changes_requested",
                "",
                now - 2 * REVIEW_SECS,
                true,
            ),
            input("h1", "needs_input", "", now - 9 * PERSON_SECS, false),
        ];
        let p = plan(&waits, now, &Default::default(), false);
        assert_eq!(p.code_steps.len(), 2);
        assert_eq!(p.messages(), 0, "no digest yet: the third stays due");
        assert!(p.records.iter().all(|(id, _)| id != "h1"));
    }

    #[test]
    fn a_different_wait_starts_over() {
        let mut e = esc("conflict");
        e.tries = 2;
        let t = track(Some(&e), "needs_person_approval", 5000);
        assert_eq!(
            (t.code.as_str(), t.since, t.tries),
            ("needs_person_approval", 5000, 0)
        );
        assert_eq!(track(Some(&e), "conflict", 5000), e);
    }

    #[test]
    fn the_list_is_oldest_first_and_words_are_plain() {
        let w = |id: &str, since| OpenWait {
            run_id: id.into(),
            title: String::new(),
            repo: String::new(),
            pr_number: 1,
            code: "conflict".into(),
            what: String::new(),
            why: String::new(),
            until: 0,
            since,
            next: String::new(),
        };
        let l = oldest_first(vec![w("b", 20), w("a", 10), w("c", 10)]);
        assert_eq!(
            l.iter().map(|x| x.run_id.as_str()).collect::<Vec<_>>(),
            ["a", "c", "b"]
        );
        assert!(next_words(&esc("conflict"), 1000).contains("merges the base in again"));
        let mut e = esc("needs_input");
        e.handed = true;
        assert!(next_words(&e, 0).contains("The team was told"));
    }
}
