//! What a run's record keeps for whoever follows the run: what its agent
//! works with ([`AgentNow`]) and when each task of the plan began and ended
//! ([`TaskMarks`]).
//!
//! Both are small texts on the run's own record, written along with what is
//! written at that moment anyway: a model call's count, a ticked task, a
//! task a machine reports. A record from before them simply has none.

use std::collections::{BTreeMap, HashMap};

use aws_sdk_dynamodb::types::AttributeValue;
use serde::{Deserialize, Serialize};

/// The record's field for [`AgentNow`].
pub const AGENT_FIELD: &str = "agent_now";
/// The record's field for [`TaskMarks`].
pub const TASKS_FIELD: &str = "task_marks";

type Item = HashMap<String, AttributeValue>;

fn read<T: serde::de::DeserializeOwned>(i: &Item, field: &str) -> Option<T> {
    let text = i.get(field)?.as_s().ok()?;
    serde_json::from_str(text).ok()
}

/// The last call of an agent with tools: what the run worked with then.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct AgentNow {
    pub model: String,
    /// Empty for a model that takes none.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub effort: String,
    /// The tokens the model was given.
    pub used: u64,
    /// When the call was made (ms since the epoch).
    pub at: i64,
}

impl AgentNow {
    pub fn of_item(i: &Item) -> Option<Self> {
        read(i, AGENT_FIELD)
    }

    pub fn to_json(&self) -> String {
        serde_json::to_string(self).unwrap_or_default()
    }
}

/// A task of a plan's saved list.
struct Task<'a> {
    ticked: bool,
    title: &'a str,
    /// The `## ` heading it stands under, empty for none.
    under: &'a str,
}

/// The tasks of a saved list, in order. They are numbered from 1, as a
/// machine's brief numbers them.
fn tasks(list: &str) -> Vec<Task<'_>> {
    let mut under = "";
    let mut out = Vec::new();
    for l in list.lines() {
        if let Some(h) = l.strip_prefix("## ") {
            under = h.trim();
        }
        let l = l.trim();
        let found = [("- [ ]", false), ("- [x]", true), ("- [X]", true)]
            .iter()
            .find_map(|(mark, on)| l.strip_prefix(mark).map(|t| (t.trim(), *on)));
        if let Some((title, ticked)) = found.filter(|(t, _)| !t.is_empty()) {
            out.push(Task {
                ticked,
                title,
                under,
            });
        }
    }
    out
}

/// A short name of a plan by its tasks' titles: the same tasks, ticked or
/// not and with a reason noted behind one, have the same.
pub fn plan_key<'a>(titles: impl IntoIterator<Item = &'a str>) -> String {
    use sha2::{Digest, Sha256};
    let mut h = Sha256::new();
    for t in titles {
        let t = crate::truncate_str(t.trim(), 400);
        let end = [" (deferred: ", " (no change needed: "]
            .iter()
            .filter_map(|noted| t.find(noted))
            .min()
            .unwrap_or(t.len());
        h.update(t[..end].trim_end().as_bytes());
        h.update(b"\n");
    }
    hex::encode(&h.finalize()[..4])
}

/// [`plan_key`] of a saved list.
pub fn list_key(list: &str) -> String {
    plan_key(tasks(list).iter().map(|t| t.title))
}

/// What a round on a machine says of a task.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Said {
    Started,
    Done,
    Stuck,
}

/// Where the plan's tasks stand, by their number in the plan's one list.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TaskMarks {
    /// Which plan's tasks they are ([`plan_key`]).
    #[serde(default)]
    pub plan: String,
    pub total: u32,
    /// How many are done; the one it is at isn't.
    pub done: u32,
    /// The machine's round that said it; 0 for the cloud's coder.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub round: u32,
    /// The cloud's coder works on the plan: from when it begins until its
    /// coding ends. What it does later on the run (a fix) isn't the plan's.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub coding: bool,
    /// The one it is at.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub now: Option<u32>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub stuck: Vec<u32>,
    /// When each began and ended (seconds since the epoch, 0: not known).
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub at: BTreeMap<u32, (i64, i64)>,
}

fn is_zero(n: &u32) -> bool {
    *n == 0
}

fn many(n: usize) -> u32 {
    u32::try_from(n).unwrap_or(u32::MAX)
}

impl TaskMarks {
    pub fn of_item(i: &Item) -> Option<Self> {
        read(i, TASKS_FIELD)
    }

    pub fn from_json(text: &str) -> Option<Self> {
        serde_json::from_str(text).ok()
    }

    pub fn to_json(&self) -> String {
        serde_json::to_string(self).unwrap_or_default()
    }

    /// The cloud's coder begins (or goes on) with `repo`'s part of `list`.
    /// Of the same plan the times of what is ticked stay, and so does the
    /// task of this part that a step cut short was at.
    pub fn coding(before: Option<Self>, list: &str, repo: &str) -> Self {
        let all = tasks(list);
        let plan = list_key(list);
        let mut m = before.filter(|m| m.plan == plan).unwrap_or_default();
        let ticked = |n: &u32| {
            let i = (*n as usize).checked_sub(1);
            i.and_then(|i| all.get(i)).filter(|t| t.ticked)
        };
        m.at.retain(|n, _| ticked(n).is_some());
        let parts = all.iter().any(|t| t.under.eq_ignore_ascii_case(repo));
        let here = |t: &Task| !parts || t.under.eq_ignore_ascii_case(repo);
        m.now = m
            .now
            .filter(|n| m.coding && m.round == 0 && ticked(n).is_some_and(here));
        m.plan = plan;
        m.total = many(all.len());
        (m.round, m.coding) = (0, true);
        m.stuck.clear();
        m.count(&all);
        m
    }

    /// The one it is at is ticked and not done.
    fn count(&mut self, all: &[Task]) {
        let ticked = many(all.iter().filter(|t| t.ticked).count());
        self.done = ticked.saturating_sub(u32::from(self.now.is_some()));
    }

    /// The task it was at ended.
    fn end_now(&mut self, at: i64) {
        if let Some(t) = self.now.take().and_then(|n| self.at.get_mut(&n)) {
            t.1 = at;
        }
    }

    /// The coder wrote the first file of the tasks that `after` has ticked
    /// and `before` hasn't: it is at the last of them, and what it was at is
    /// done. When it was at the others of them isn't known.
    pub fn began(&mut self, before: &str, after: &str, at: i64) {
        let (was, is) = (tasks(before), tasks(after));
        let last = (0..is.len())
            .rev()
            .find(|n| is[*n].ticked && was.get(*n).is_none_or(|t| !t.ticked));
        let Some(last) = last.map(|n| many(n + 1)) else {
            return;
        };
        self.end_now(at);
        self.at.insert(last, (at, 0));
        self.now = Some(last);
        self.count(&is);
    }

    /// The coding of `list` ended, at 0 when it isn't known when.
    pub fn ended(&mut self, list: &str, at: i64) {
        self.end_now(at);
        self.coding = false;
        self.count(&tasks(list));
    }

    /// A round on a machine said something of task `n` of its plan `plan`;
    /// `ticked` is what was done when the round began.
    pub fn told(
        before: Option<Self>,
        round: u32,
        (plan, ticked): (&str, &[bool]),
        n: u32,
        s: Said,
        at: i64,
    ) -> Self {
        let mut m = before.filter(|m| m.plan == plan).unwrap_or_default();
        let done = |n: u32| (n as usize).checked_sub(1).and_then(|i| ticked.get(i)) == Some(&true);
        if m.round != round {
            // Of an earlier round only what the plan says is done counts.
            m.at.retain(|n, _| done(*n));
            m.stuck.clear();
            m.now = None;
        }
        m.plan = plan.to_string();
        m.total = many(ticked.len());
        (m.round, m.coding) = (round, false);
        let began = m.at.get(&n).map_or(0, |t| t.0);
        m.stuck.retain(|x| *x != n);
        match s {
            Said::Started => {
                m.at.insert(n, (at, 0));
                m.now = Some(n);
            }
            Said::Done => {
                m.at.insert(n, (began, at));
            }
            Said::Stuck => m.stuck.push(n),
        }
        if s != Said::Started && m.now == Some(n) {
            m.now = None;
        }
        let over = |n: &u32| done(*n) || m.at.get(n).is_some_and(|t| t.1 > 0);
        m.done = many((1..=m.total).filter(over).count());
        m
    }
}

/// The [`TaskMarks`] a run's record has now, as its text. An error is a read
/// that failed: what is there isn't known, and mustn't be written over.
pub async fn read_marks(
    dynamo: &aws_sdk_dynamodb::Client,
    runs_table: &str,
    team: &str,
    run_id: &str,
) -> Result<Option<String>, String> {
    let r = dynamo
        .get_item()
        .table_name(runs_table)
        .key("team_id", AttributeValue::S(team.to_string()))
        .key("run_id", AttributeValue::S(run_id.to_string()))
        .projection_expression("#f")
        .expression_attribute_names("#f", TASKS_FIELD)
        .consistent_read(true)
        .send()
        .await
        .map_err(|e| aws_sdk_dynamodb::error::DisplayErrorContext(&e).to_string())?;
    let text = r.item().and_then(|i| i.get(TASKS_FIELD)?.as_s().ok());
    Ok(text.cloned())
}

#[cfg(test)]
mod tests {
    use super::*;

    const PLAN: &str =
        "## fernway/shop\n- [ ] src/a.ts: add\n- [ ]\n- [ ] src/b.ts: use\n\n## fernway/mail\n- [ ] src/c.ts: send\n";

    fn tick(list: &str, file: &str) -> String {
        list.replace(&format!("- [ ] {file}"), &format!("- [x] {file}"))
    }

    const SHOP: &str = "fernway/shop";
    const MAIL: &str = "fernway/mail";

    #[test]
    fn the_task_a_coder_is_at_is_the_last_one_it_began() {
        let mut m = TaskMarks::coding(None, PLAN, SHOP);
        assert_eq!((m.total, m.done, m.now), (3, 0, None));
        let one = tick(PLAN, "src/a.ts");
        m.began(PLAN, &one, 100);
        assert_eq!((m.done, m.now), (0, Some(1)));
        // Nothing new is ticked: nothing moves.
        m.began(&one, &one, 150);
        assert_eq!(m.at[&1], (100, 0));
        // Two by one write: when it was at the first of them isn't known.
        let all = tick(&tick(&one, "src/b.ts"), "src/c.ts");
        m.began(&one, &all, 200);
        assert_eq!((m.done, m.now), (2, Some(3)));
        assert_eq!((m.at[&1], m.at.get(&2)), ((100, 200), None));
        // The last one is done when the coding ends.
        m.ended(&all, 300);
        assert_eq!((m.done, m.now, m.coding), (3, None, false));
        assert_eq!(m.at[&3], (200, 300));
    }

    #[test]
    fn a_step_goes_on_at_the_task_the_one_before_was_cut_short_at() {
        let one = tick(PLAN, "src/a.ts");
        let mut m = TaskMarks::coding(None, PLAN, SHOP);
        m.began(PLAN, &one, 100);
        let next = TaskMarks::coding(Some(m.clone()), &one, SHOP);
        assert_eq!((next.done, next.now), (0, Some(1)));
        // The next repository's coder isn't at the first one's task.
        let mail = TaskMarks::coding(Some(m.clone()), &one, MAIL);
        assert_eq!((mail.done, mail.now, mail.at[&1]), (1, None, (100, 0)));
        // Once the coding ended, a later step is at none until it begins one.
        m.ended(&one, 150);
        let later = TaskMarks::coding(Some(m), &one, SHOP);
        assert_eq!((later.now, later.at[&1]), (None, (100, 150)));
    }

    #[test]
    fn marks_of_another_plan_or_of_a_branch_that_began_anew_dont_count() {
        let one = tick(PLAN, "src/a.ts");
        let mut m = TaskMarks::coding(None, PLAN, SHOP);
        m.began(PLAN, &one, 100);
        m.ended(&one, 120);
        // As many tasks, others.
        let other = one.replace("src/b.ts", "src/z.ts");
        let of = TaskMarks::coding(Some(m.clone()), &other, SHOP);
        assert_eq!((of.total, of.done, of.at.len()), (3, 1, 0));
        // Its tick is gone, and so are its times.
        let anew = TaskMarks::coding(Some(m.clone()), PLAN, SHOP);
        assert_eq!((anew.done, anew.at.len()), (0, 0));
        // A reason noted behind a task makes no other plan of it.
        let noted = one.replace("src/b.ts: use", "src/b.ts: use (deferred: no access)");
        assert_eq!(list_key(&noted), m.plan);
        let titles = ["src/a.ts: add", "src/b.ts: use", "src/c.ts: send"];
        assert_eq!(plan_key(titles), m.plan);
    }

    #[test]
    fn a_machine_says_which_task_it_is_at_and_which_is_stuck() {
        let ticked = [true, false, false, false];
        let of = |m, round, n, s, at| TaskMarks::told(m, round, ("k", &ticked), n, s, at);
        let told = |m, n, s, at| Some(of(m, 2, n, s, at));
        let m = told(None, 2, Said::Started, 10);
        assert_eq!(m.as_ref().map(|m| (m.done, m.now)), Some((1, Some(2))));
        let m = told(m, 2, Said::Done, 20);
        let m = told(m, 3, Said::Started, 21);
        let m = told(m, 3, Said::Stuck, 30).unwrap();
        assert_eq!((m.done, m.now, m.stuck.clone()), (2, None, vec![3]));
        assert_eq!((m.at[&2], m.at[&3]), ((10, 20), (21, 0)));
        // It goes on with it after all.
        let m = told(Some(m), 3, Said::Done, 40).unwrap();
        assert_eq!((m.done, m.stuck.len(), m.at[&3]), (3, 0, (21, 40)));
        // What an earlier round said of tasks that aren't ticked says nothing
        // of this one, and neither does which one it was at.
        let m = of(Some(m), 3, 4, Said::Done, 50);
        assert_eq!((m.done, m.at.len()), (2, 1));
        let m = of(told(None, 2, Said::Started, 10), 3, 4, Said::Done, 50);
        assert_eq!(m.now, None);
        // Nor what was said of another plan.
        let was = of(None, 2, 2, Said::Done, 20);
        let m = TaskMarks::told(Some(was), 2, ("j", &ticked), 3, Said::Started, 30);
        assert_eq!((m.done, m.at.len()), (1, 1));
    }

    #[test]
    fn a_plan_with_sixty_tasks_stays_small_on_the_record() {
        let list = "- [ ] src/a.ts: add\n".repeat(60);
        let mut m = TaskMarks::coding(None, &list, SHOP);
        let mut was = list;
        for n in 0..60 {
            let is = was.replacen("[ ]", "[x]", 1);
            m.began(&was, &is, 1_798_477_642 + n);
            was = is;
        }
        assert_eq!(m.at.len(), 60);
        let json = m.to_json();
        assert!(json.len() < 2_100, "{}", json.len());
        let i = HashMap::from([(TASKS_FIELD.to_string(), AttributeValue::S(json))]);
        assert_eq!(TaskMarks::of_item(&i), Some(m));
        // A record without it, or with something else there, has none.
        for odd in ["x", ""] {
            let i = HashMap::from([(TASKS_FIELD.to_string(), AttributeValue::S(odd.into()))]);
            assert!(TaskMarks::of_item(&i).is_none() && AgentNow::of_item(&i).is_none());
        }
    }
}
