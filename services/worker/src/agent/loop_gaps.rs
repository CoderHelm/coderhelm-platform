//! How long an agent loop's conversation is cached, from how long the
//! repository's own checks and commands take.
//!
//! A loop writes its conversation to the prompt cache every turn, for five
//! minutes: turns follow each other within seconds, and a five-minute write
//! costs 1.25x the input price where an hour's costs 2x. A check that runs
//! longer than five minutes lets that entry expire, and the next turn writes
//! the whole conversation again. For such a loop the hour is cheaper: it
//! adds 0.75x to each token written once, and saves about 1.2x of every
//! token that was in the conversation when the long check ran (a 1.25x write
//! again, against a read of 0.05x to 0.1x). A check comes after the reading
//! and the edits, so most of the conversation is written before it.
//!
//! The rule is Anthropic's: an hour when about one gap in twenty or more
//! falls between five minutes and an hour. The gaps are measured, never
//! assumed: each loop that can run checks keeps the gaps between its model
//! calls for its repository, and the next conversation there reads them. A
//! repository whose checks finish in time stays on five minutes.

use serde::{Deserialize, Serialize};
use serde_json::Value;

/// The life of a cache entry, and of a one-hour one, in seconds.
const FIVE_MINUTES: i64 = 300;
const ONE_HOUR: i64 = 3_600;
/// One long gap in this many pays for the hour.
const ONE_IN: u32 = 20;
/// Loops remembered for a repository, newest last.
const LOOPS_KEPT: usize = 10;

/// The gaps between one loop's model calls.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Loop {
    /// Gaps, each from the start of one model call to the start of the next.
    pub gaps: u32,
    /// Those a five-minute entry doesn't live through and an hour's does.
    pub long: u32,
}

/// A repository's last loops.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Gaps {
    #[serde(default)]
    pub loops: Vec<Loop>,
}

impl Gaps {
    /// Whether the next conversation is cached for an hour.
    pub(crate) fn want_an_hour(&self) -> bool {
        let gaps: u32 = self.loops.iter().map(|l| l.gaps).sum();
        let long: u32 = self.loops.iter().map(|l| l.long).sum();
        long > 0 && long.saturating_mul(ONE_IN) >= gaps
    }

    pub(crate) fn add(&mut self, l: Loop) {
        if l.gaps == 0 {
            return;
        }
        self.loops.push(l);
        let over = self.loops.len().saturating_sub(LOOPS_KEPT);
        self.loops.drain(..over);
    }
}

/// The gaps of the turns in `log` (a loop's conversation log): each from the
/// moment its model call was sent, which is when an entry's life starts, to
/// the end of its tool calls, when the next one is sent.
pub(crate) fn of_log(log: &[Value]) -> Loop {
    let at = |v: &Value, k: &str| {
        chrono::DateTime::parse_from_rfc3339(v[k].as_str()?)
            .ok()
            .map(|t| t.timestamp())
    };
    let mut out = Loop::default();
    let mut asked = None;
    for e in log {
        match e["role"].as_str() {
            Some("assistant") => asked = at(e, "started_at"),
            Some("tool_results") => {
                let (Some(from), Some(to)) = (asked.take(), at(e, "ended_at")) else {
                    continue;
                };
                out.gaps += 1;
                if (FIVE_MINUTES..ONE_HOUR).contains(&(to - from)) {
                    out.long += 1;
                }
            }
            _ => {}
        }
    }
    out
}

/// Whether a loop offered these tools can wait on a repository's checks.
pub(crate) fn can_wait(tools: &[super::llm::ToolDefinition]) -> bool {
    tools.iter().any(|t| t.name == "run_checks")
}

fn key(team: &str, repo: &str) -> String {
    format!("teams/{team}/repos/{repo}/loop-gaps.json")
}

async fn load(state: &crate::WorkerState, team: &str, repo: &str) -> Gaps {
    let got = state
        .s3
        .get_object()
        .bucket(&state.config.bucket_name)
        .key(key(team, repo))
        .send()
        .await;
    let Ok(out) = got else {
        return Gaps::default();
    };
    match out.body.collect().await {
        Ok(b) => serde_json::from_slice(&b.into_bytes()).unwrap_or_default(),
        Err(_) => Gaps::default(),
    }
}

/// Conversations whose choice this process remembers.
const CHOICES_KEPT: usize = 200;

type Choices = std::collections::HashMap<String, bool>;
static CHOICES: std::sync::Mutex<Option<Choices>> = std::sync::Mutex::new(None);

/// Whether this loop's conversation is cached for an hour. Chosen when the
/// conversation starts and kept for its later loops in this step: a
/// conversation that changed its duration would write itself again.
pub(crate) async fn an_hour(
    state: &crate::WorkerState,
    scope: &super::policy::PolicyScope,
    starts: bool,
) -> bool {
    let id = format!("{}/{}/{}", scope.team, scope.repo, scope.run_id);
    if !starts {
        let known = CHOICES.lock().ok();
        return known
            .and_then(|c| c.as_ref().and_then(|c| c.get(&id).copied()))
            .unwrap_or(false);
    }
    let yes = load(state, &scope.team, &scope.repo).await.want_an_hour();
    if let Ok(mut c) = CHOICES.lock() {
        let c = c.get_or_insert_with(Choices::new);
        if c.len() >= CHOICES_KEPT {
            c.clear();
        }
        c.insert(id, yes);
    }
    yes
}

/// Adds one loop to the repository's record. A record that can't be written
/// costs a cheaper cache choice next time, never the loop.
pub(crate) async fn save(state: &crate::WorkerState, team: &str, repo: &str, l: Loop) {
    if l.gaps == 0 {
        return;
    }
    let mut gaps = load(state, team, repo).await;
    gaps.add(l);
    let Ok(body) = serde_json::to_vec(&gaps) else {
        return;
    };
    if let Err(e) = state
        .s3
        .put_object()
        .bucket(&state.config.bucket_name)
        .key(key(team, repo))
        .body(aws_sdk_s3::primitives::ByteStream::from(body))
        .content_type("application/json")
        .send()
        .await
    {
        tracing::warn!(error = %e, "The loop's gaps were not kept");
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn turn(asked: &str, ended: &str) -> [Value; 2] {
        [
            json!({"role": "assistant", "started_at": asked}),
            json!({"role": "tool_results", "started_at": asked, "ended_at": ended}),
        ]
    }

    #[test]
    fn a_gap_runs_from_one_model_call_to_the_next() {
        let mut log = vec![json!({"role": "call_started"})];
        log.extend(turn("2026-01-05T10:00:00.000Z", "2026-01-05T10:00:09.000Z"));
        log.push(json!({"role": "system_note"}));
        log.extend(turn("2026-01-05T10:00:09.000Z", "2026-01-05T10:06:09.000Z"));
        // Four minutes and fifty nine seconds: a five-minute entry is read.
        log.extend(turn("2026-01-05T10:07:00.000Z", "2026-01-05T10:11:59.000Z"));
        // The answer calls no tool: no call follows it.
        log.push(json!({"role": "assistant", "started_at": "2026-01-05T10:12:00.000Z"}));
        assert_eq!(of_log(&log), Loop { gaps: 3, long: 1 });
    }

    #[test]
    fn an_hour_only_where_one_gap_in_twenty_is_long() {
        let of = |loops: &[(u32, u32)]| Gaps {
            loops: loops
                .iter()
                .map(|&(gaps, long)| Loop { gaps, long })
                .collect(),
        };
        assert!(!Gaps::default().want_an_hour(), "nothing measured yet");
        assert!(!of(&[(30, 0), (12, 0)]).want_an_hour());
        assert!(of(&[(20, 1)]).want_an_hour());
        assert!(!of(&[(21, 1)]).want_an_hour());
        assert!(of(&[(30, 0), (10, 2)]).want_an_hour());
    }

    #[test]
    fn checks_that_became_fast_go_back_to_five_minutes() {
        let mut g = Gaps::default();
        g.add(Loop { gaps: 15, long: 2 });
        assert!(g.want_an_hour());
        g.add(Loop::default());
        assert_eq!(g.loops.len(), 1, "a loop with no gap says nothing");
        for _ in 0..LOOPS_KEPT {
            g.add(Loop { gaps: 15, long: 0 });
        }
        assert_eq!(g.loops.len(), LOOPS_KEPT);
        assert!(!g.want_an_hour());
    }
}
