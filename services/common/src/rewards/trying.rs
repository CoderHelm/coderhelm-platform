//! What each agent is trying now, in the words the Learning page and the
//! MCP `learning_trying` tool both say.
//!
//! An agent's experiments are of two kinds: another way of working (a
//! prompt variant, run on the step's own model) and another model (the
//! standard way, run on a model the team's settings allow). They are shown
//! apart, each against the standard way, with two plain numbers: how much
//! of the work was kept (merged and stayed, a finding acted on) and how many
//! tokens a result used. How sure is said in words with the number beside
//! it. The allocator still ranks strategies on what their results were worth
//! for what they cost; that ratio is never shown.

use super::earned::{sure_words, MIN_TRIAL};
use super::earned_store::Plain;
use serde_json::{json, Value};

/// Weeks of results the pace of an experiment is read over.
pub const PACE_WEEKS: f64 = 4.0;

/// One experiment (or the standard way) as the view is built from it.
#[derive(Debug, Clone, Default)]
pub struct Arm {
    pub key: String,
    pub label: String,
    /// `model` for a model strategy; anything else is a way of working.
    pub dimension: String,
    pub proposed: bool,
    /// The model id a model strategy runs on.
    pub model: Option<String>,
    pub plain: Plain,
    /// Results so far, settled or provisional.
    pub results: f64,
    pub tries: u64,
    /// The allocator's word: better, worse, no_clear_difference, too_early, stopped.
    pub verdict: String,
    pub chance_better: Option<f64>,
    pub retired: bool,
    pub pinned: bool,
    /// Why it moved, already in plain words (empty when nothing to say).
    pub why: String,
    /// Results in the last [`PACE_WEEKS`] weeks.
    pub recent: f64,
    /// Where it differs from the standard way, when only on some work
    /// ("on large tickets, where the standard way runs on Opus 5.5").
    pub note: String,
    /// Paired second readings (see `second_reading`): better, worse, same.
    pub second: Option<(u64, u64, u64)>,
}

/// One agent as the view is built from it.
#[derive(Debug, Clone, Default)]
pub struct AgentIn {
    pub agent: String,
    pub standard: Arm,
    pub experiments: Vec<Arm>,
    /// What the standard way runs on: (kind of work, model name), one entry
    /// when it is the same for all work.
    pub route: Vec<(String, String)>,
    /// The models the team's settings allow for this step, by name.
    pub allowed: Vec<String>,
}

/// The agent's name on the page.
pub fn agent_name(agent: &str) -> String {
    match agent {
        "reviewer" => "Reviewer",
        "coder" => "Coding agent",
        "planner" => "Planner",
        "plan_chat" => "Plan chat",
        "feedback" => "Follow-up work",
        "alert_fix" => "Alert and log fixes",
        "security_fix" => "Security fixes",
        other => other,
    }
    .to_string()
}

fn work_words(work: &str) -> &'static str {
    match work {
        "small" => "small tickets",
        "medium" => "medium tickets",
        "complex" => "large tickets",
        _ => "its work",
    }
}

/// What the standard way runs on, in a phrase: "Sonnet 5.5", or "Sonnet 5.5
/// for small and medium tickets and Opus 5.5 for large ones".
pub fn route_words(route: &[(String, String)]) -> String {
    let mut groups: Vec<(String, Vec<&str>)> = vec![];
    for (work, model) in route {
        match groups.iter_mut().find(|(m, _)| m == model) {
            Some((_, w)) => w.push(work_words(work)),
            None => groups.push((model.clone(), vec![work_words(work)])),
        }
    }
    match groups.len() {
        0 => "the model your settings give it".into(),
        1 => groups[0].0.clone(),
        _ => groups
            .iter()
            .map(|(m, w)| {
                let ws: Vec<&str> = w.iter().map(|x| x.trim_end_matches(" tickets")).collect();
                format!("{m} for {} tickets", join_and(&ws))
            })
            .collect::<Vec<_>>()
            .join(" and "),
    }
}

fn join_and(items: &[&str]) -> String {
    match items.len() {
        0 => String::new(),
        1 => items[0].to_string(),
        n => format!("{} and {}", items[..n - 1].join(", "), items[n - 1]),
    }
}

fn plural(n: u64, one: &str, many: &str) -> String {
    format!("{n} {}", if n == 1 { one } else { many })
}

fn pct(r: f64) -> String {
    format!("{:.0}%", (r * 100.0).round())
}

/// The state of an experiment in one word, and its label.
pub fn state_of(a: &Arm) -> (&'static str, &'static str) {
    if a.retired {
        return ("stopped", "Stopped");
    }
    match a.verdict.as_str() {
        "better" => ("better", "Working better"),
        "worse" => ("worse", "Working worse"),
        "no_clear_difference" => ("same", "No clear difference"),
        _ => ("gathering", "Gathering results"),
    }
}

/// How sure, in words: from the chance it beats the other ways.
pub fn sure_line(chance: Option<f64>) -> String {
    let Some(p) = chance else {
        return "Not enough results to say yet.".into();
    };
    if p >= 0.95 {
        format!("Very likely better ({} sure).", sure_words(p))
    } else if p <= 0.05 {
        format!("Very likely worse ({} sure).", sure_words(1.0 - p))
    } else if p >= 0.8 {
        format!("Probably better, not sure yet ({} chance).", pct(p))
    } else if p <= 0.2 {
        format!(
            "Probably worse, not sure yet ({} chance it is better).",
            pct(p)
        )
    } else {
        format!("Too close to call ({} chance it is better).", pct(p))
    }
}

/// When a verdict is likely, at the pace of the last weeks; `None` once it
/// has enough results.
pub fn eta_line(results: f64, recent: f64, paused: bool) -> Option<String> {
    let need = (MIN_TRIAL - results).ceil();
    if need <= 0.0 {
        return None;
    }
    if paused {
        return Some("Paused while another way is pinned.".into());
    }
    let per_week = recent / PACE_WEEKS;
    if per_week <= 0.0 {
        return Some(
            "No results in the last 4 weeks, so no estimate yet: it needs more of this work."
                .into(),
        );
    }
    let weeks = need / per_week;
    Some(if weeks <= 1.0 {
        "A verdict is likely within a week at the current pace.".into()
    } else if weeks > 12.0 {
        "A verdict is more than 3 months away at the current pace.".into()
    } else {
        format!(
            "A verdict is likely in about {} at the current pace.",
            plural(weeks.round() as u64, "week", "weeks")
        )
    })
}

/// The two plain numbers against the standard way, in a sentence.
pub fn compare_line(a: &Arm, standard: &Arm) -> String {
    let mut parts = vec![];
    match (a.plain.kept_rate(), standard.plain.kept_rate()) {
        (Some(r), Some(s)) => parts.push(format!(
            "Kept {} of {}, against {} of {} for the standard way.",
            pct(r),
            plural(a.plain.settled, "settled result", "settled results"),
            pct(s),
            a_or_n(standard.plain.settled)
        )),
        (Some(r), None) => parts.push(format!(
            "Kept {} of {}.",
            pct(r),
            plural(a.plain.settled, "settled result", "settled results")
        )),
        _ => {}
    }
    if let (Some(t), Some(s)) = (
        a.plain.tokens_per_result(),
        standard.plain.tokens_per_result(),
    ) {
        if s > 0.0 {
            let d = (t - s) / s;
            parts.push(if d.abs() < 0.05 {
                "About the same tokens per result.".into()
            } else if d < 0.0 {
                format!("{} fewer tokens per result.", pct(-d))
            } else {
                format!("{} more tokens per result.", pct(d))
            });
        }
    }
    parts.join(" ")
}

fn a_or_n(n: u64) -> String {
    n.to_string()
}

fn experiment(a: &Arm, standard: &Arm, pinned_elsewhere: bool, can_manage: bool) -> Value {
    let (state, label) = state_of(a);
    let results = a.results.round().max(0.0) as u64;
    let gathering = state == "gathering";
    let eta = if gathering {
        eta_line(a.results, a.recent, pinned_elsewhere)
    } else {
        None
    };
    let headline = if state == "stopped" {
        if a.why.is_empty() {
            "Stopped: clearly worse than another way.".to_string()
        } else {
            a.why.clone()
        }
    } else {
        compare_line(a, standard)
    };
    let second = a.second.map(|(better, worse, same)| {
        let n = better + worse + same;
        json!({
            "pull_requests": n,
            "better": better,
            "worse": worse,
            "same": same,
            "line": format!(
                "Second readings: better on {} of {}, worse on {}.",
                better,
                plural(n, "pull request", "pull requests"),
                worse
            ),
        })
    });
    json!({
        "key": a.key,
        "label": a.label,
        "kind": if a.dimension == "model" { "model" } else { "way" },
        "model": a.model,
        "model_name": a.model.as_deref().map(super::models::model_name),
        "proposed": a.proposed,
        "state": state,
        "state_label": label,
        "headline": headline,
        "sure": if gathering || state == "stopped" { String::new() } else { sure_line(a.chance_better) },
        "progress": {"have": results.min(MIN_TRIAL as u64), "need": MIN_TRIAL as u64},
        "eta": eta,
        "note": a.note,
        "pinned": a.pinned,
        "retired": a.retired,
        "second": second,
        "numbers": {
            "results": results,
            "settled": a.plain.settled,
            "kept": a.plain.kept,
            "kept_rate": a.plain.kept_rate(),
            "tokens_per_result": a.plain.tokens_per_result().map(f64::round),
            "tries": a.tries,
            "chance_better": a.chance_better.map(|p| (p * 1000.0).round() / 1000.0),
            "recent_results": a.recent.round(),
        },
        "actions": {
            "pin": can_manage && !a.retired && !a.pinned,
            "unpin": can_manage && a.pinned,
            "stop": can_manage && !a.retired && !a.pinned,
            "restore": can_manage && a.retired,
        },
    })
}

/// The one line that says what runs now.
pub fn now_line(i: &AgentIn) -> (String, bool) {
    let pinned = std::iter::once(&i.standard)
        .chain(i.experiments.iter())
        .find(|a| a.pinned);
    let winner = pinned.or_else(|| {
        i.experiments
            .iter()
            .filter(|a| !a.retired && a.verdict == "better")
            .max_by(|a, b| {
                a.chance_better
                    .unwrap_or(0.0)
                    .partial_cmp(&b.chance_better.unwrap_or(0.0))
                    .unwrap_or(std::cmp::Ordering::Equal)
            })
    });
    let route = route_words(&i.route);
    let line = match winner {
        Some(a) if a.dimension == "model" => format!(
            "The standard way on {}",
            a.model
                .as_deref()
                .map(super::models::model_name)
                .unwrap_or(route)
        ),
        Some(a) if a.key != i.standard.key => format!("{} on {}", a.label, route),
        _ => format!("The standard way on {route}"),
    };
    (line, pinned.is_some())
}

/// One agent's view.
pub fn agent_view(i: &AgentIn, can_manage: bool) -> Value {
    let (now, pinned) = now_line(i);
    let pinned_key = std::iter::once(&i.standard)
        .chain(i.experiments.iter())
        .find(|a| a.pinned)
        .map(|a| a.key.clone());
    let elsewhere = |a: &Arm| pinned_key.as_deref().is_some_and(|k| k != a.key);
    let list = |model: bool| -> Vec<Value> {
        let mut v: Vec<&Arm> = i
            .experiments
            .iter()
            .filter(|a| (a.dimension == "model") == model)
            .collect();
        // Decided first, then the ones gathering by how close they are.
        v.sort_by(|a, b| {
            let rank = |x: &Arm| match state_of(x).0 {
                "better" => 0,
                "worse" => 1,
                "same" => 2,
                "gathering" => 3,
                _ => 4,
            };
            rank(a)
                .cmp(&rank(b))
                .then(
                    b.results
                        .partial_cmp(&a.results)
                        .unwrap_or(std::cmp::Ordering::Equal),
                )
                .then(a.key.cmp(&b.key))
        });
        v.into_iter()
            .map(|a| experiment(a, &i.standard, elsewhere(a), can_manage))
            .collect()
    };
    let gathering = i
        .experiments
        .iter()
        .filter(|a| state_of(a).0 == "gathering")
        .count();
    let std_results = i.standard.results.round().max(0.0) as u64;
    json!({
        "agent": i.agent,
        "name": agent_name(&i.agent),
        "now": now,
        "pinned": pinned,
        "standard": {
            "key": i.standard.key,
            "pinned": i.standard.pinned,
            "runs_on": route_words(&i.route),
            "kept_rate": i.standard.plain.kept_rate(),
            "settled": i.standard.plain.settled,
            "results": std_results,
            "tokens_per_result": i.standard.plain.tokens_per_result().map(f64::round),
            "line": standard_line(&i.standard, &i.route, now_is_standard_route(i)),
            "actions": {
                "pin": can_manage && !i.standard.pinned,
                "unpin": can_manage && i.standard.pinned,
            },
        },
        "ways": list(false),
        "models": list(true),
        "allowed_models": i.allowed,
        "gathering": gathering,
    })
}

/// Whether the "now" line already says the standard way and its models.
fn now_is_standard_route(i: &AgentIn) -> bool {
    now_line(i).0 == format!("The standard way on {}", route_words(&i.route))
}

/// The standard way's own record, the reference every experiment is read
/// against. Its models are named here unless the "now" line said them.
fn standard_line(s: &Arm, route: &[(String, String)], said: bool) -> String {
    let who = if said {
        "The standard way".to_string()
    } else {
        format!("The standard way, on {},", route_words(route))
    };
    match s.plain.kept_rate() {
        Some(r) => format!(
            "{who} kept {} of {}.",
            pct(r),
            plural(s.plain.settled, "settled result", "settled results")
        ),
        None => format!("{who} has no settled results yet."),
    }
}

/// The whole section: every agent with an experiment, then a summary line.
pub fn view(agents: &[AgentIn], can_manage: bool) -> Value {
    let shown: Vec<&AgentIn> = agents
        .iter()
        .filter(|a| !a.experiments.is_empty())
        .collect();
    let views: Vec<Value> = shown.iter().map(|a| agent_view(a, can_manage)).collect();
    let all: Vec<&Arm> = shown.iter().flat_map(|a| a.experiments.iter()).collect();
    let count = |s: &str| all.iter().filter(|a| state_of(a).0 == s).count();
    let summary = if all.is_empty() {
        "Nothing is being tried yet.".to_string()
    } else {
        let mut bits = vec![];
        for (s, one, many) in [
            ("better", "working better", "working better"),
            ("worse", "working worse", "working worse"),
            (
                "same",
                "with no clear difference",
                "with no clear difference",
            ),
            (
                "gathering",
                "still gathering results",
                "still gathering results",
            ),
            ("stopped", "stopped", "stopped"),
        ] {
            let n = count(s);
            if n > 0 {
                bits.push(format!("{n} {}", if n == 1 { one } else { many }));
            }
        }
        format!(
            "{} {}: {}.",
            all.len(),
            if all.len() == 1 {
                "experiment"
            } else {
                "experiments"
            },
            bits.join(", ")
        )
    };
    json!({
        "summary": summary,
        "verdict_needs": MIN_TRIAL as u64,
        "agents": views,
    })
}

/// A change log reason as people may read it: the allocator's own evidence
/// from before it was written in plain words (a ratio, a key in backticks)
/// is replaced by `fallback`.
pub fn plain_reason(raw: &str, fallback: &str) -> String {
    let r = raw.trim();
    if r.is_empty() {
        return String::new();
    }
    if r.contains("per dollar") || r.contains('`') || r.contains("value per") {
        return fallback.to_string();
    }
    r.to_string()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn plain(settled: u64, kept: u64, tokens_each: u64) -> Plain {
        Plain {
            settled,
            kept,
            tokens: tokens_each * settled,
            tokens_n: settled,
        }
    }

    fn arm(key: &str, dim: &str, p: Plain, verdict: &str, chance: Option<f64>) -> Arm {
        Arm {
            key: key.into(),
            label: key.replace('_', " "),
            dimension: dim.into(),
            plain: p,
            results: p.settled as f64,
            verdict: verdict.into(),
            chance_better: chance,
            ..Default::default()
        }
    }

    fn coder() -> AgentIn {
        let mut light = arm(
            "model_lighter",
            "model",
            plain(3, 2, 200_000),
            "too_early",
            None,
        );
        light.model = Some("claude-sonnet-5-5".into());
        light.recent = 4.0;
        let mut strong = arm(
            "model_stronger",
            "model",
            plain(30, 27, 900_000),
            "better",
            Some(0.97),
        );
        strong.model = Some("claude-opus-5-5".into());
        AgentIn {
            agent: "coder".into(),
            standard: arm("standard", "prompt", plain(120, 94, 500_000), "", None),
            experiments: vec![
                arm(
                    "read_first",
                    "prompt",
                    plain(50, 41, 300_000),
                    "no_clear_difference",
                    Some(0.6),
                ),
                light,
                strong,
            ],
            route: vec![
                ("small".into(), "Sonnet 5.5".into()),
                ("medium".into(), "Sonnet 5.5".into()),
                ("complex".into(), "Opus 5.5".into()),
            ],
            allowed: vec!["Sonnet 5.5".into(), "Opus 5.5".into()],
        }
    }

    #[test]
    fn ways_and_models_are_shown_apart_and_the_model_is_named() {
        let v = agent_view(&coder(), true);
        assert_eq!(v["name"], "Coding agent");
        assert_eq!(v["ways"].as_array().unwrap().len(), 1);
        assert_eq!(v["models"].as_array().unwrap().len(), 2);
        // Decided first.
        assert_eq!(v["models"][0]["key"], "model_stronger");
        assert_eq!(v["models"][0]["model_name"], "Opus 5.5");
        assert_eq!(v["models"][1]["model_name"], "Sonnet 5.5");
        assert_eq!(
            v["standard"]["runs_on"],
            "Sonnet 5.5 for small and medium tickets and Opus 5.5 for large tickets"
        );
        // What runs now: the model that is working better.
        assert_eq!(v["now"], "The standard way on Opus 5.5");
        // The models of the standard way are said once: here, since "now"
        // names another model.
        assert_eq!(
            v["standard"]["line"],
            "The standard way, on Sonnet 5.5 for small and medium tickets and Opus 5.5 for large tickets, kept 78% of 120 settled results."
        );
        let mut plain_now = coder();
        plain_now.experiments.retain(|a| a.verdict != "better");
        assert_eq!(
            agent_view(&plain_now, true)["standard"]["line"],
            "The standard way kept 78% of 120 settled results."
        );
    }

    #[test]
    fn quality_and_cost_are_two_plain_numbers_and_never_a_ratio() {
        let v = agent_view(&coder(), true);
        let way = &v["ways"][0];
        assert_eq!(
            way["headline"],
            "Kept 82% of 50 settled results, against 78% of 120 for the standard way. 40% fewer tokens per result."
        );
        assert_eq!(way["sure"], "Too close to call (60% chance it is better).");
        let text = v.to_string();
        for leak in ["dollar", "$", "per_dollar", "value per", "`"] {
            assert!(!text.contains(leak), "{leak} in {text}");
        }
        assert_eq!(v["models"][0]["sure"], "Very likely better (97% sure).");
    }

    #[test]
    fn too_early_says_progress_and_when_not_a_badge() {
        let v = agent_view(&coder(), true);
        let light = &v["models"][1];
        assert_eq!(light["state"], "gathering");
        assert_eq!(light["progress"]["have"], 3);
        assert_eq!(light["progress"]["need"], 8);
        // 4 results in 4 weeks: one a week, 5 to go.
        assert_eq!(
            light["eta"],
            "A verdict is likely in about 5 weeks at the current pace."
        );
        assert_eq!(light["sure"], "");
        assert_eq!(v["gathering"], 1);
        assert_eq!(
            eta_line(3.0, 0.0, false).unwrap(),
            "No results in the last 4 weeks, so no estimate yet: it needs more of this work."
        );
        assert_eq!(
            eta_line(7.0, 8.0, false).unwrap(),
            "A verdict is likely within a week at the current pace."
        );
        assert!(eta_line(8.0, 1.0, false).is_none());
        assert!(eta_line(1.0, 0.5, false)
            .unwrap()
            .contains("more than 3 months"));
        assert_eq!(
            eta_line(1.0, 9.0, true).unwrap(),
            "Paused while another way is pinned."
        );
    }

    #[test]
    fn a_pin_wins_the_now_line_and_pauses_the_others() {
        let mut c = coder();
        c.experiments[0].pinned = true;
        let v = agent_view(&c, true);
        assert_eq!(v["pinned"], true);
        assert_eq!(
            v["now"],
            "read first on Sonnet 5.5 for small and medium tickets and Opus 5.5 for large tickets"
        );
        assert_eq!(v["models"][1]["eta"], "Paused while another way is pinned.");
        assert_eq!(v["ways"][0]["actions"]["unpin"], true);
        assert_eq!(v["ways"][0]["actions"]["stop"], false);
        // People without the learning permission get no actions.
        let ro = agent_view(&c, false);
        assert_eq!(ro["ways"][0]["actions"]["unpin"], false);
        assert_eq!(ro["standard"]["actions"]["pin"], false);
    }

    #[test]
    fn the_summary_counts_by_state_and_skips_agents_with_nothing_tried() {
        let quiet = AgentIn {
            agent: "planner".into(),
            ..Default::default()
        };
        let v = view(&[coder(), quiet], true);
        assert_eq!(v["agents"].as_array().unwrap().len(), 1);
        assert_eq!(
            v["summary"],
            "3 experiments: 1 working better, 1 with no clear difference, 1 still gathering results."
        );
        assert_eq!(view(&[], false)["summary"], "Nothing is being tried yet.");
    }

    #[test]
    fn old_reasons_with_internal_numbers_are_replaced() {
        let raw = "-18.79 value per dollar over 12 results, against 3.94 over 12 for `smallest_change`; 100% sure it is worse";
        assert_eq!(
            plain_reason(raw, "Stopped: clearly worse."),
            "Stopped: clearly worse."
        );
        assert_eq!(
            plain_reason("retired from the strategy board", "x"),
            "retired from the strategy board"
        );
        assert_eq!(plain_reason("  ", "x"), "");
    }
}
