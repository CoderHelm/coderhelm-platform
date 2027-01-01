//! A CI fix the push gate held, kept for the round's next step.
//!
//! A fix was held on a suite the sandbox can't pass, dropped, and the run
//! ended saying it had changed no code. Now the round's facts are on the run
//! record ([`FIELD`]): what CI reported (a failure the fix is there for is
//! never excused as an old one), what held the last attempt, and the result
//! it was held on. The next step goes on from the fix's own branch and is
//! told what held it; a step that was too short to compare a red check with
//! the code before the fix does that first, without another model call; and
//! the same failures holding a fix twice end the round, so nothing spends a
//! third one on a check it can't pass. The run's words come from here too
//! ([`HeldFix::why`]).

use aws_sdk_dynamodb::types::AttributeValue;
use common::run_round::{self, HELD_HEADING as HELD_START, TRIED_HEADING as TRIED_START};
use common::whose_failure::{self, Seen, StepRun};
use serde::{Deserialize, Serialize};

use super::proof::SandboxRecord;
use crate::WorkerState;

/// The run record's field.
pub(crate) const FIELD: &str = "ci_held_fix";

/// The same failures holding a fix this many times in a row end the round.
pub(crate) const MAX_SAME: u32 = 2;

/// A CI fix round's facts, and the fix it holds.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub(crate) struct HeldFix {
    /// The repository the round is on (`owner/name`).
    pub repo: String,
    /// The failures CI reported, normalised (`whose_failure::reported`).
    pub asked: Vec<String>,
    /// CI's report could be read.
    pub asked_known: bool,
    /// What a pushed fix is counted under (`push_gate::FixLedger`).
    pub keys: Vec<String>,
    /// What held the last fix, in a person's words. Empty when none was.
    pub why: String,
    /// The failures it was held on.
    pub failures: Vec<String>,
    /// How many times in a row the same failures held it.
    pub same: u32,
    /// A fix whose red steps still wait to be compared with the code before
    /// it: its result, as the last step left it.
    pub waiting: Option<Waiting>,
    /// The fix in `waiting` was written and its checks never ran on its
    /// last edit: the round's next step runs them and the push gate alone,
    /// with no model call (`round::TimeUp::Check`).
    pub checks_owed: bool,
    /// Steps the code at `check_head` had for its checks alone: one.
    pub check_steps: u32,
    /// The WIP branch's head that step was for. Newer edits get a step of
    /// their own, in this round or after a Retry.
    pub check_head: String,
    /// A round ran out of time before it had a fix: what the run says
    /// instead of "found no change to make" (`ci_unrelated::rounds_said`).
    pub out_of_time: bool,
    /// What the run's fix rounds learned, one line per pushed fix: what it
    /// changed and what CI said after it. Kept across rounds and steps, so a
    /// round never reads everything again or repeats a fix
    /// ([`HeldFix::tried_brief`]).
    pub learned: Vec<String>,
    /// What CI said last while it was red, for the fix made for it.
    pub red: String,
    /// The pushed fixes every check passed after, with the error before
    /// each: why the code is as it is (`green_fix`).
    pub green: Vec<GreenNote>,
    /// The red result it was held on. It stands for that code until its
    /// checks run again ([`HeldFix::stands`]).
    pub red_on: Option<Waiting>,
    /// The `whose_failure::READING` its results were read under.
    pub reading: u32,
    /// What held it may be no result any more: the round's next step runs the
    /// checks again before anything else. It was read an earlier way
    /// ([`HeldFix::read_anew`]), nobody changed anything for it
    /// ([`HeldFix::run_again`]), or a person pressed Retry. Holds the fix's
    /// own account.
    pub recheck: Option<String>,
    /// The WIP branch's head whose red checks ran once more, or were to: a
    /// red on it stands from then on, until a Retry.
    pub again_head: String,
    /// With `checks_owed`: a result kept for that code is no answer, the
    /// checks run.
    pub checks_anew: bool,
    /// The round took its last look: the one step past its count that works
    /// on a red its last step ended with ([`HeldFix::last_look`]).
    pub looked: bool,
    /// The WIP branch's head a step began on with no check result known for
    /// it, until its checks run.
    pub owed_at: String,
}

/// A fix every check passed after.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub(crate) struct GreenNote {
    /// The fix's commit.
    pub sha: String,
    /// What CI said before it.
    pub before: String,
}

/// Why a round's fix waits when nothing but its checks holds it.
const OWED: &str = "its checks haven't run yet";
/// Why a round's fix waits when GitHub didn't say what it changes.
pub(crate) const UNREAD: &str = "GitHub didn't answer what the fix changes";
/// Why a round that had a fix has none to push.
pub(crate) const GONE: &str = "the fix is gone from its branch";

/// The most lines of [`HeldFix::learned`] kept: the newest.
const MAX_LEARNED: usize = 8;
/// Marks a [`HeldFix::learned`] line whose CI result isn't in yet.
const CI_PENDING: &str = " CI after it: not read yet.";

/// The last step's result on a held fix.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub(crate) struct Waiting {
    /// The WIP branch's head it was run on.
    pub head: String,
    pub sandbox: SandboxRecord,
    pub checks: Vec<String>,
    pub notes: String,
}

impl HeldFix {
    /// A result kept from an earlier way of reading the checks holds
    /// nothing: the fix stays, and its checks run again. Red again, it is
    /// held again.
    fn read_anew(mut self) -> Self {
        if self.reading == whose_failure::READING {
            return self;
        }
        self.reading = whose_failure::READING;
        self.red_on = None;
        let red = |w: &Waiting| !w.sandbox.holding().is_empty();
        let notes = if self.waiting.as_ref().is_some_and(red) {
            self.checks_owed = false;
            self.waiting.take().map(|w| w.notes)
        } else {
            None
        };
        if self.waiting.is_none() && !self.why.is_empty() {
            self.recheck = Some(notes.unwrap_or_default());
            self.failures.clear();
            self.same = 0;
        }
        self
    }

    /// The facts of a round starting now. `going_on`: it continues an
    /// earlier one's unlanded work, so what held that stays known.
    pub fn begin(
        self,
        repo: &str,
        tests: &[String],
        logs: &str,
        keys: &[String],
        going_on: bool,
    ) -> Self {
        let (asked, asked_known) = whose_failure::reported(tests, logs);
        let kept = if self.repo == repo {
            self
        } else {
            Self::default()
        };
        let kept = if going_on {
            kept
        } else {
            // The words stay (a fix was made and held), and what the
            // rounds learned; the work is gone.
            Self {
                why: kept.why,
                out_of_time: kept.out_of_time,
                learned: kept.learned,
                green: kept.green,
                ..Self::default()
            }
        };
        Self {
            repo: repo.to_string(),
            asked,
            asked_known,
            keys: keys.to_vec(),
            looked: false,
            ..kept
        }
    }

    /// The fix held again, for `why` and on `failures`.
    pub fn held(mut self, why: &str, failures: &[String], waiting: Option<Waiting>) -> Self {
        let again = !failures.is_empty() && self.failures == failures;
        // A step that only ran out of time to compare is no verdict on the fix.
        if waiting.is_none() {
            self.same = if again { self.same + 1 } else { 1 };
            self.failures = failures.to_vec();
        }
        self.why = why.trim().to_string();
        self.waiting = waiting;
        self.checks_owed = false;
        self.recheck = None;
        self
    }

    /// The fix held still, by a step that ran no check of its own: no second
    /// time the same failures held it.
    pub fn still_held(mut self, why: &str) -> Self {
        self.why = why.trim().to_string();
        self.waiting = None;
        self.checks_owed = false;
        self.recheck = None;
        self
    }

    /// The code at `head` is held on a red a step changed nothing for: the
    /// round's next step runs its checks once more, with no model call,
    /// before the red stands. `notes`: that step's account.
    pub fn run_again(mut self, head: &str, notes: &str) -> Self {
        let of_the_fix = self
            .red_on
            .as_ref()
            .filter(|r| r.head == head && !r.notes.trim().is_empty());
        self.recheck = Some(of_the_fix.map_or(notes.to_string(), |r| r.notes.clone()));
        self.again_head = head.to_string();
        self.waiting = None;
        self
    }

    /// What the round changes couldn't be read, so the push gate couldn't
    /// decide on the step's `result`: it is kept, and the next step goes to
    /// the gate with it. A red one holds the fix as any other.
    pub fn read_again(mut self, mut result: Waiting) -> Self {
        let sandbox = &mut result.sandbox;
        let again = std::mem::take(&mut sandbox.again);
        sandbox.kept = false;
        let (said, _) = super::push_checks::red_said(sandbox, "");
        let green = said.is_empty() && !sandbox.ran.is_empty() && sandbox.failure.is_none();
        if again {
            self.again_head = result.head.clone();
        }
        if !said.is_empty() {
            self.why = said;
            self.red_on = Some(result.clone());
        } else if self.why.is_empty() {
            self.why = UNREAD.into();
        }
        if green {
            self.red_on = None;
        }
        self.waiting = Some(result);
        self.checks_owed = false;
        self.recheck = None;
        self
    }

    /// The branch's head, for a result kept while GitHub didn't say it
    /// ([`HeldFix::read_again`]): the one its checks ran on (`source`,
    /// `sandbox::source_key`). Whether it was missing and is this one.
    pub fn is_on(&mut self, head: &str, source: &str) -> bool {
        let mut named = false;
        for kept in [&mut self.waiting, &mut self.red_on].into_iter().flatten() {
            if kept.head.is_empty() && !head.is_empty() && kept.sandbox.on == source {
                kept.head = head.to_string();
                named = true;
            }
        }
        named
    }

    /// A fix is held on the round's branch, by what the last steps kept.
    /// (`why` alone may be the words of one whose work went before, and a
    /// step that ran nothing may have changed nothing.)
    pub fn has_fix(&self) -> bool {
        let checked = |w: &Waiting| !w.sandbox.ran.is_empty() || w.sandbox.failure.is_some();
        self.recheck.is_some()
            || self.checks_owed
            || self.waiting.as_ref().is_some_and(checked)
            || self.red_on.is_some()
            || self.same > 0
            || !self.failures.is_empty()
    }

    /// The branch holds no fix any more: nothing is held, and what the rounds
    /// learned stays.
    pub fn gone(self) -> Self {
        Self {
            why: String::new(),
            failures: Vec::new(),
            same: 0,
            waiting: None,
            checks_owed: false,
            checks_anew: false,
            red_on: None,
            recheck: None,
            again_head: String::new(),
            ..self
        }
    }

    /// What held the code at `head` before, when the step's own run of its
    /// checks (`sandbox`) broke. An earlier version kept only the words.
    pub fn held_before(&self, head: &str, sandbox: &SandboxRecord) -> Option<String> {
        sandbox.failure.as_ref()?;
        match &self.red_on {
            Some(r) => (!head.is_empty() && r.head == head)
                .then(|| super::push_checks::red_said(&r.sandbox, &self.why).0),
            None => (self.recheck.is_some() && !self.why.is_empty() && self.why != UNREAD)
                .then(|| self.why.clone()),
        }
    }

    /// The fix in `waiting` was written and not checked on its last edit:
    /// the next step runs its checks and the push gate, no model call.
    pub fn owe_checks(mut self, why: &str, waiting: Waiting) -> Self {
        self.why = why.trim().to_string();
        if self.check_head != waiting.head {
            self.check_steps = 0;
            self.check_head = waiting.head.clone();
        }
        self.waiting = Some(waiting);
        // A second run of its checks that had no time is still owed.
        self.checks_anew = self.recheck.take().is_some();
        self.checks_owed = true;
        self.check_steps += 1;
        self
    }

    /// The fix in `waiting` passed its checks and the invocation had no
    /// time left to push it: the next step pushes it, no model call.
    pub fn owe_push(mut self, waiting: Waiting) -> Self {
        self.waiting = Some(waiting);
        self.checks_owed = false;
        self.recheck = None;
        self
    }

    /// A person pressed Retry: the counts that end a round start again. The
    /// kept fix, why it was held and what the rounds learned stay. What held
    /// it is no result any more: the checks run again first.
    pub fn retried(self) -> Self {
        let held = self.waiting.is_none() && !self.why.is_empty();
        let notes = self.red_on.as_ref().map(|r| r.notes.clone());
        let recheck = self
            .recheck
            .clone()
            .or_else(|| held.then(|| notes.unwrap_or_default()));
        Self {
            failures: Vec::new(),
            same: 0,
            check_steps: 0,
            check_head: String::new(),
            again_head: String::new(),
            checks_anew: self.checks_owed,
            looked: false,
            recheck,
            ..self
        }
    }

    /// The code at `head` hasn't had its one step for the checks alone. An
    /// unread head ("") is no newer code.
    pub fn check_left(&self, head: &str) -> bool {
        self.check_steps == 0 || (!head.is_empty() && self.check_head != head)
    }

    /// The red result that still holds the code at `head`, after a step that
    /// ran no check of its own (`sandbox`): a step that changes nothing
    /// proves nothing about the red before it. It stands only once the checks
    /// ran again ([`HeldFix::again_left`]).
    pub fn stands(&self, head: &str, sandbox: &SandboxRecord) -> Option<&Waiting> {
        let none = sandbox.ran.is_empty() && sandbox.failure.is_none() && !sandbox.refused_for_time;
        self.red_on
            .as_ref()
            .filter(|w| none && !head.is_empty() && w.head == head)
    }

    /// The code at `head` is held on a red that is on record: a step that
    /// begins there needs no other result before it ([`HeldFix::stands`]).
    pub fn is_red_at(&self, head: &str) -> bool {
        !head.is_empty() && self.red_on.as_ref().is_some_and(|w| w.head == head)
    }

    /// What holds the code at `head` when a step on it broke: the red, the
    /// comparison or the checks it waits for. `None` for any other code, and
    /// for a result that holds nothing.
    pub fn holds_at(&self, head: &str) -> Option<String> {
        let here = |w: &Waiting| !head.is_empty() && w.head == head;
        let open = |w: &Waiting| self.checks_owed || !w.sandbox.holding().is_empty();
        let said = !self.why.trim().is_empty();
        if said
            && (self.is_red_at(head) || self.waiting.as_ref().is_some_and(|w| here(w) && open(w)))
        {
            return Some(self.why.clone());
        }
        (!head.is_empty() && self.owed_at == head).then(|| OWED.to_string())
    }

    /// The red checks of the code at `head` haven't run once more.
    pub fn again_left(&self, head: &str) -> bool {
        self.again_head != head
    }

    /// A round ran out of time before it had a fix.
    pub fn ran_out(mut self) -> Self {
        self.out_of_time = true;
        self
    }

    /// A fix was pushed: what it changed, in the round's own words (its
    /// first lines), until CI says what came of it ([`HeldFix::ci_said`]).
    pub fn pushed(mut self, account: &str) -> Self {
        let what = account
            .lines()
            .map(str::trim)
            .filter(|l| !l.is_empty() && !l.starts_with('#'))
            .take(2)
            .collect::<Vec<_>>()
            .join(" ");
        let what = if what.is_empty() {
            "a fix (no account)".to_string()
        } else {
            common::truncate_str(&what, 240).to_string()
        };
        self.learned.push(format!(
            "Push {}: {what}.{CI_PENDING}",
            self.learned.len() + 1
        ));
        let over = self.learned.len().saturating_sub(MAX_LEARNED);
        self.learned.drain(..over);
        self
    }

    /// CI's result after the last pushed fix, read at the next cycle.
    pub fn ci_said(mut self, excerpt: &str) -> Self {
        self.red = common::truncate_str(excerpt.trim(), 600).to_string();
        if let Some(last) = self.learned.last_mut() {
            if let Some(i) = last.find(CI_PENDING) {
                let said = excerpt.trim();
                let said = if said.is_empty() {
                    "still failing, with no readable error".to_string()
                } else {
                    format!("`{}`", common::truncate_str(said, 240))
                };
                last.replace_range(i.., &format!(" CI after it: {said}."));
            }
        }
        self
    }

    /// Every check passed on `sha`, the last pushed fix: that is its result,
    /// kept with the error it was made for. Nothing changes when no pushed
    /// fix waits for one.
    pub fn went_green(mut self, sha: &str) -> Self {
        let Some(last) = self.learned.last_mut() else {
            return self;
        };
        let Some(i) = last.find(CI_PENDING) else {
            return self;
        };
        last.replace_range(i.., " CI after it: every check passed.");
        self.green.push(GreenNote {
            sha: sha.to_string(),
            before: std::mem::take(&mut self.red),
        });
        let over = self.green.len().saturating_sub(MAX_LEARNED);
        self.green.drain(..over);
        self
    }

    /// What a round is told of the fixes before it: never to repeat one,
    /// and that refining the same value is one approach, worth going on
    /// with only while CI's measured result moves toward the goal.
    pub fn tried_brief(&self) -> String {
        if self.learned.is_empty() {
            return String::new();
        }
        format!(
            "{TRIED_START}{}\nNever push one of these again. Another value for the same number or \
             selector is the same approach refined: worth it only while CI's measured result \
             moves toward what the check wants; when it doesn't, name a different cause.",
            self.learned
                .iter()
                .map(|l| format!("- {l}"))
                .collect::<Vec<_>>()
                .join("\n")
        )
    }

    /// The same failures held it as often as they may.
    pub fn stuck(&self) -> bool {
        !self.failures.is_empty() && self.same >= MAX_SAME
    }

    /// The round's steps are used and its last one ended with this red: one
    /// more works on it, so no fix is given up on a red no step started from.
    /// Once in a round, and never for the same failures twice.
    pub fn last_look(&mut self) -> bool {
        let first = !self.looked && !self.stuck();
        self.looked |= first;
        first
    }

    /// The failures of the red the fix is held on, for a step that didn't see
    /// that run ("" when none is known).
    fn red_brief(&self) -> String {
        // One that is run or compared again first is no answer yet.
        let settled = self.recheck.is_none() && self.waiting.is_none();
        let Some(red) = self.red_on.as_ref().filter(|_| settled) else {
            return String::new();
        };
        let (_, failures) = super::push_checks::red_said(&red.sandbox, "");
        let list: String = failures.iter().map(|f| format!("\n- `{f}`")).collect();
        format!(
            " Its checks ran on this code and are red. Call run_checks before you change \
             anything: it answers at once with what each failing check printed. Then change what \
             causes it.{list}"
        )
    }

    /// What a step that goes on from the fix is told first.
    pub fn brief(&self) -> String {
        if self.why.is_empty() {
            return String::new();
        }
        let anew = if self.recheck.is_some() {
            " That result may be out of date: run the checks first, and change nothing for a \
             failure that is gone."
        } else {
            ""
        };
        format!(
            "{HELD_START}The fix on this branch was made but not pushed: {}. Go on from it, never \
             start over: deal with what held it, then run the checks once on your last edit.{anew}{}",
            self.why.trim_end_matches('.'),
            self.red_brief()
        )
    }
}

/// `feedback` with the fixes already pushed, in place of an earlier list.
pub(crate) fn tried_first(feedback: &str, held: &HeldFix) -> String {
    run_round::with_section(feedback, TRIED_START, &held.tried_brief())
}

/// `feedback` with what holds the fix now, in place of an earlier such part.
pub(crate) fn held_first(feedback: &str, held: &HeldFix) -> String {
    run_round::with_section(feedback, HELD_START, &held.brief())
}

/// What a person reads of a round that ends with its fix held.
pub(crate) fn needed(why: &str, wip: &str) -> String {
    if why == GONE {
        return format!(
            "CoderHelm made a fix and did not push it, and {GONE} `{wip}`. Retry makes it again."
        );
    }
    format!(
        "CoderHelm made a fix and did not push it: {}. The fix is kept on the branch `{wip}`, and \
         CoderHelm's next round on this pull request goes on from it.",
        why.trim().trim_end_matches('.')
    )
}

async fn read(state: &WorkerState, team_id: &str, run_id: &str, field: &str) -> String {
    state
        .dynamo
        .get_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", AttributeValue::S(team_id.to_string()))
        .key("run_id", AttributeValue::S(run_id.to_string()))
        .projection_expression("#f")
        .expression_attribute_names("#f", field)
        .send()
        .await
        .ok()
        .and_then(|o| o.item)
        .and_then(|i| i.get(field).and_then(|v| v.as_s().ok()).cloned())
        .unwrap_or_default()
}

async fn write(state: &WorkerState, team_id: &str, run_id: &str, field: &str, value: String) {
    let res = state
        .dynamo
        .update_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", AttributeValue::S(team_id.to_string()))
        .key("run_id", AttributeValue::S(run_id.to_string()))
        .update_expression("SET #f = :v")
        .expression_attribute_names("#f", field)
        .expression_attribute_values(":v", AttributeValue::S(value))
        .send()
        .await;
    if let Err(e) = res {
        tracing::warn!(run_id, field, error = %e, "Could not keep the round's check results");
    }
}

pub(crate) async fn load(state: &WorkerState, team_id: &str, run_id: &str) -> HeldFix {
    from_record(&read(state, team_id, run_id, FIELD).await)
}

/// [`HeldFix`] as a run's record holds it.
pub(crate) fn from_record(text: &str) -> HeldFix {
    serde_json::from_str::<HeldFix>(text)
        .unwrap_or_default()
        .read_anew()
}

/// `held` for the run's record.
pub(crate) fn to_record(held: &HeldFix) -> String {
    serde_json::to_string(&HeldFix {
        reading: whose_failure::READING,
        ..held.clone()
    })
    .unwrap_or_default()
}

pub(crate) async fn save(state: &WorkerState, team_id: &str, run_id: &str, held: &HeldFix) {
    write(state, team_id, run_id, FIELD, to_record(held)).await;
}

/// The fix landed: nothing is held any more. What the rounds learned
/// stays, with this push in it (`account`: the round's own words).
pub(crate) async fn landed(state: &WorkerState, team_id: &str, run_id: &str, account: &str) {
    let was = load(state, team_id, run_id).await;
    let next = HeldFix {
        repo: was.repo.clone(),
        learned: was.learned.clone(),
        red: was.red.clone(),
        green: was.green.clone(),
        ..HeldFix::default()
    }
    .pushed(account);
    save(state, team_id, run_id, &next).await;
}

/// Every check passed on `head`: the fix pushed last gets that result.
pub(crate) async fn passed(state: &WorkerState, team_id: &str, run_id: &str, head: &str) {
    let was = load(state, team_id, run_id).await;
    let next = was.clone().went_green(head);
    if next != was {
        save(state, team_id, run_id, &next).await;
    }
}

/// The run's check steps and the trees they ran on.
pub(crate) async fn seen(state: &WorkerState, team_id: &str, run_id: &str) -> Seen {
    Seen::from_json(&read(state, team_id, run_id, whose_failure::FIELD).await)
}

/// `runs` on `tree`, kept with them.
pub(crate) async fn record_steps(
    state: &WorkerState,
    team_id: &str,
    run_id: &str,
    tree: &str,
    before: bool,
    runs: &[StepRun],
) -> Seen {
    let mut all = seen(state, team_id, run_id).await;
    all.record(tree, before, runs);
    write(state, team_id, run_id, whose_failure::FIELD, all.to_json()).await;
    all
}

#[cfg(test)]
mod tests {
    use super::*;

    fn fails() -> Vec<String> {
        vec!["src/cart.test.ts > totals a basket".to_string()]
    }

    #[test]
    fn the_same_failures_twice_end_the_round_and_new_ones_start_the_count() {
        let h = HeldFix::default().held("`pnpm run test` failed", &fails(), None);
        assert!(!h.stuck(), "one hold gets another try");
        let other = h.clone().held("x", &["another test".to_string()], None);
        assert!(!other.stuck());
        assert!(h.held("`pnpm run test` failed", &fails(), None).stuck());
        // Too little time to compare says nothing about the fix.
        let w = HeldFix::default().held("a", &fails(), None).held(
            "b",
            &fails(),
            Some(Waiting::default()),
        );
        assert!(!w.stuck());
        // Checks owed for time name no failure and are bounded by the round.
        let o = HeldFix::default().held("o", &[], None).held("o", &[], None);
        assert!(!o.stuck());
    }

    /// A fix owed its checks gets one step for them; a hold after it
    /// clears the owed checks, and the words of a round out of time stay
    /// across rounds like the held words.
    #[test]
    fn owed_checks_get_one_step_and_the_words_stay() {
        let w = Waiting {
            head: "abc".into(),
            ..Default::default()
        };
        let h = HeldFix::default();
        assert!(h.check_left("abc") && h.check_left(""));
        let owed = h.owe_checks("its checks hadn't run on its last edit", w.clone());
        assert!(owed.checks_owed && !owed.check_left("abc") && !owed.check_left(""));
        let held = owed.clone().held("the unit tests fail", &fails(), None);
        assert!(!held.checks_owed);
        let pushed = owed.owe_push(w);
        assert!(!pushed.checks_owed && pushed.waiting.is_some());
        let short = HeldFix {
            repo: "acme/shop".into(),
            ..HeldFix::default()
        }
        .ran_out()
        .begin("acme/shop", &[], "", &[], false);
        assert!(short.out_of_time);
    }

    /// What each pushed fix changed and what CI said after it is kept
    /// across rounds and told to the next, never more than the newest few.
    #[test]
    fn the_rounds_keep_what_each_push_did_and_what_ci_said() {
        let h = HeldFix::default()
            .pushed("Darkened the hero gradient to #1d2a3a.\nContrast 4.6 by its colors.")
            .ci_said("heading contrast 4.1 is below 4.5");
        assert_eq!(h.learned.len(), 1);
        assert!(h.learned[0].contains("Darkened the hero gradient"));
        assert!(h.learned[0].contains("contrast 4.1"));
        assert!(!h.learned[0].contains("not read yet"));
        // A new cycle with no work going on keeps them.
        let kept = h.clone().begin("acme/shop", &[], "", &[], false);
        assert_eq!(kept.learned.len(), 0, "another repository starts clean");
        let kept = HeldFix {
            repo: "acme/shop".into(),
            ..h
        }
        .begin("acme/shop", &[], "", &[], false);
        assert_eq!(kept.learned.len(), 1);
        let brief = tried_first("Fix CI.", &kept);
        assert!(brief.contains("Never push one of these again"), "{brief}");
        assert_eq!(tried_first(&brief, &kept).matches(TRIED_START).count(), 1);
        let mut many = HeldFix::default();
        for i in 0..12 {
            many = many.pushed(&format!("fix {i}"));
        }
        assert_eq!(many.learned.len(), MAX_LEARNED);
        assert!(many.learned.last().unwrap().contains("fix 11"));
    }

    #[test]
    fn the_next_round_goes_on_knowing_what_held_the_fix() {
        let h = HeldFix::default()
            .begin(
                "acme/shop",
                &[],
                " FAIL  src/cart.test.ts > totals a basket",
                &[],
                false,
            )
            .held("the type check failed", &[], None);
        assert!(h.asked_known && h.asked.len() == 1);
        let on = h.clone().begin("acme/shop", &[], "", &[], true);
        assert!(!on.asked_known);
        assert!(on.brief().contains("the type check failed"));
        let twice = held_first(&held_first("Fix CI.", &h), &on);
        assert_eq!(twice.matches("What held this fix").count(), 1);
        // Its work is gone (the head moved): the words stay, the count goes.
        let fresh = h.clone().begin("acme/shop", &[], "", &[], false);
        assert_eq!(
            (fresh.same, fresh.why.as_str()),
            (0, "the type check failed")
        );
        // Another repository's round starts with nothing.
        assert!(h.begin("acme/api", &[], "", &[], true).why.is_empty());
        let said = needed("the type check failed.", "coderhelm-wip/fix");
        assert!(
            said.contains("made a fix and did not push it: the type check failed. The fix is kept")
        );
    }
}
