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

/// The plan's tasks in a saved list, in order: whether each is ticked. They
/// are numbered from 1, as a machine's brief numbers them.
pub fn ticks(list: &str) -> Vec<bool> {
    let tick = |l: &str| {
        let l = l.trim();
        [("- [ ]", false), ("- [x]", true), ("- [X]", true)]
            .iter()
            .find_map(|(mark, on)| l.strip_prefix(mark).map(|t| (t, *on)))
            .filter(|(t, _)| !t.trim().is_empty())
            .map(|(_, on)| on)
    };
    list.lines().filter_map(tick).collect()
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
    pub total: u32,
    /// How many are done; the one it is at isn't.
    pub done: u32,
    /// The machine's round that said it; 0 for the cloud's coder.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub round: u32,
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

    pub fn to_json(&self) -> String {
        serde_json::to_string(self).unwrap_or_default()
    }

    /// A step begins with `total` tasks. The times from before stay when
    /// they are of the same number of tasks; another number is another plan.
    fn begin(before: Option<Self>, total: usize, round: u32) -> Self {
        let kept = before.filter(|m| m.total == many(total));
        TaskMarks {
            total: many(total),
            round,
            now: None,
            ..kept.unwrap_or_default()
        }
    }

    /// The cloud's coder begins (or goes on) with `list`.
    pub fn coding(before: Option<Self>, list: &str) -> Self {
        let ticks = ticks(list);
        let mut m = Self::begin(before, ticks.len(), 0);
        m.done = many(ticks.iter().filter(|t| **t).count());
        m.stuck.clear();
        m
    }

    /// The coder wrote the first file of the tasks that `after` has ticked
    /// and `before` hasn't: it is at the last of them, and what it was at is
    /// done.
    pub fn began(&mut self, before: &str, after: &str, at: i64) {
        let (was, is) = (ticks(before), ticks(after));
        let new: Vec<u32> = (0..is.len())
            .filter(|n| is[*n] && !was.get(*n).copied().unwrap_or(false))
            .map(|n| many(n + 1))
            .collect();
        let Some(last) = new.last().copied() else {
            return;
        };
        if let Some(t) = self.now.and_then(|n| self.at.get_mut(&n)) {
            t.1 = at;
        }
        for n in &new {
            self.at.insert(*n, (at, if *n == last { 0 } else { at }));
        }
        self.now = Some(last);
        self.done = many(is.iter().filter(|t| **t).count()).saturating_sub(1);
    }

    /// A round on a machine said something of task `n` of its plan; `ticked`
    /// is what was done when the round began.
    pub fn told(
        before: Option<Self>,
        round: u32,
        ticked: &[bool],
        n: u32,
        s: Said,
        at: i64,
    ) -> Self {
        let same = before.as_ref().is_some_and(|m| m.round == round);
        let now = before.as_ref().and_then(|m| m.now).filter(|_| same);
        let mut m = Self::begin(before, ticked.len(), round);
        m.now = now;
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
        let over = |i: usize| ticked[i] || m.at.get(&many(i + 1)).is_some_and(|t| t.1 > 0);
        m.done = many((0..ticked.len()).filter(|i| over(*i)).count());
        m
    }
}

/// The marks a run's record has now. An error is a read that failed: what is
/// there isn't known, and mustn't be written over.
pub async fn read_marks(
    dynamo: &aws_sdk_dynamodb::Client,
    runs_table: &str,
    team: &str,
    run_id: &str,
) -> Result<Option<TaskMarks>, String> {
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
    Ok(r.item().and_then(TaskMarks::of_item))
}

#[cfg(test)]
mod tests {
    use super::*;

    const PLAN: &str =
        "## fernway/shop\n- [ ] src/a.ts: add\n- [ ]\n- [ ] src/b.ts: use\n\n## fernway/mail\n- [ ] src/c.ts: send\n";

    fn tick(list: &str, file: &str) -> String {
        list.replace(&format!("- [ ] {file}"), &format!("- [x] {file}"))
    }

    #[test]
    fn the_task_a_coder_is_at_is_the_last_one_it_began() {
        let mut m = TaskMarks::coding(None, PLAN);
        assert_eq!((m.total, m.done, m.now), (3, 0, None));
        let one = tick(PLAN, "src/a.ts");
        m.began(PLAN, &one, 100);
        assert_eq!((m.done, m.now), (0, Some(1)));
        // Nothing new is ticked: nothing moves.
        m.began(&one, &one, 150);
        assert_eq!(m.at[&1], (100, 0));
        let all = tick(&tick(&one, "src/b.ts"), "src/c.ts");
        m.began(&one, &all, 200);
        assert_eq!((m.done, m.now), (2, Some(3)));
        assert_eq!(
            (m.at[&1], m.at[&2], m.at[&3]),
            ((100, 200), (200, 200), (200, 0))
        );
    }

    #[test]
    fn a_later_step_keeps_the_times_of_the_same_plan_only() {
        let one = tick(PLAN, "src/a.ts");
        let mut m = TaskMarks::coding(None, PLAN);
        m.began(PLAN, &one, 100);
        let next = TaskMarks::coding(Some(m.clone()), &one);
        assert_eq!((next.done, next.now, next.at[&1]), (1, None, (100, 0)));
        let other = TaskMarks::coding(Some(m), "- [ ] src/z.ts: other\n");
        assert_eq!((other.total, other.done, other.at.len()), (1, 0, 0));
    }

    #[test]
    fn a_machine_says_which_task_it_is_at_and_which_is_stuck() {
        let ticked = [true, false, false, false];
        let told = |m, n, s, at| Some(TaskMarks::told(m, 2, &ticked, n, s, at));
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
        // Which one an earlier round was at says nothing of this one.
        let at = told(None, 2, Said::Started, 10);
        let m = TaskMarks::told(at, 3, &ticked, 4, Said::Done, 50);
        assert_eq!(m.now, None);
    }

    #[test]
    fn a_plan_with_sixty_tasks_stays_small_on_the_record() {
        let list = "- [ ] src/a.ts: add\n".repeat(60);
        let mut m = TaskMarks::coding(None, &list);
        m.began(&list, &list.replace("[ ]", "[x]"), 1_798_477_642);
        assert_eq!(m.at.len(), 60);
        let json = m.to_json();
        assert!(json.len() < 2_100, "{}", json.len());
        let i = HashMap::from([(TASKS_FIELD.to_string(), AttributeValue::S(json))]);
        assert_eq!(TaskMarks::of_item(&i), Some(m));
        // A record without it, or with something else there, has none.
        let odd = HashMap::from([(TASKS_FIELD.to_string(), AttributeValue::S("x".into()))]);
        assert!(TaskMarks::of_item(&odd).is_none() && AgentNow::of_item(&odd).is_none());
    }
}
