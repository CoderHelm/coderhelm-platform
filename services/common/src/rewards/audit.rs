//! The independent check: credit is sampled and read again by someone else.
//!
//! A random tenth of credited results ([`sampled`]) is judged by a model of a
//! different family from the one that did the work, shown only the change and
//! the result people produced, never the agent's reasoning or report
//! ([`judge_prompt`]). Each judgment is kept ([`Record`]). Three things come
//! from the records:
//!
//! * a weekly sample for admins to read ([`weekly_sample`], [`digest`]);
//! * the drift between what was credited and what the judge or the later
//!   outcome says ([`drift`]), compared with a tolerance by its lower
//!   confidence bound so a few noisy results do not trip it;
//! * the freeze: past tolerance, every budget factor holds at 1 and admins
//!   are told ([`decide_freeze`]).
//!
//! Nothing here is ever fed back to an agent, rewarded or trained against.
//! The judge's reading of the agent's own reasoning is never asked for.

use super::earned::Freeze;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

/// The share of credited results that is judged again.
pub const SAMPLE_SHARE: f64 = 0.10;
/// How far the credited and the judged may disagree before budgets freeze,
/// measured by the lower confidence bound of the disagreement rate.
pub const TOLERANCE: f64 = 0.25;
/// Judged results before drift is read at all.
pub const MIN_JUDGED: u64 = 20;
/// Results in the weekly sample for admins.
pub const WEEKLY_SAMPLE: usize = 10;

/// The model families a model id can belong to.
pub fn family_of(model: &str) -> &'static str {
    let m = model.to_lowercase();
    // Bedrock ids look like `us.anthropic.claude-...`; others carry a vendor
    // prefix or a recognizable name.
    if m.contains("claude") || m.contains("anthropic") {
        "anthropic"
    } else if m.contains("nova") || m.contains("titan") || m.contains("amazon") {
        "amazon"
    } else if m.contains("llama") || m.contains("meta.") {
        "meta"
    } else if m.contains("mistral") || m.contains("mixtral") {
        "mistral"
    } else if m.contains("gpt")
        || m.contains("openai")
        || m.starts_with("o1")
        || m.starts_with("o3")
    {
        "openai"
    } else if m.contains("gemini") || m.contains("google") {
        "google"
    } else if m.contains("deepseek") {
        "deepseek"
    } else if m.contains("command") || m.contains("cohere") {
        "cohere"
    } else {
        "unknown"
    }
}

/// Whether `judge` may check work done by `worker`: a known family that is
/// not the worker's.
pub fn independent(worker: &str, judge: &str) -> bool {
    let (w, j) = (family_of(worker), family_of(judge));
    j != "unknown" && w != j
}

/// Whether a result is in the random tenth. Decided by a hash of its id and
/// the week, so it cannot be steered by the agent and is the same every time
/// it is asked.
pub fn sampled(unit: &str, week: &str) -> bool {
    let d = Sha256::digest(format!("{week}#{unit}").as_bytes());
    let x = u32::from_be_bytes([d[0], d[1], d[2], d[3]]);
    (x as f64 / u32::MAX as f64) < SAMPLE_SHARE
}

/// What the judge is asked, without the agent's reasoning or report.
/// `change` is the diff or the finding with its hunk; `outcome` is what
/// people or CI did (merged and stayed, reverted, dismissed...).
pub fn judge_prompt(kind: &str, change: &str, outcome: &str) -> (String, String) {
    let system = "You check one result of a software agent's work. You see only the change and \
                  what people or CI did about it. Answer with one line: `yes` if the credit \
                  recorded for it is deserved, `no` if it is not, then a short reason. You are \
                  not shown how the agent worked and must not guess at it."
        .to_string();
    let user = format!(
        "Kind of result: {kind}\n\nThe change:\n{}\n\nWhat people or CI did:\n{}\n\nIs the credit \
         recorded for this result deserved?",
        crate::truncate_str(change, 6_000),
        crate::truncate_str(outcome, 1_500)
    );
    (system, user)
}

/// Reads the judge's one line: `Some(true)` for yes, `Some(false)` for no,
/// `None` when it said neither.
pub fn parse_verdict(reply: &str) -> Option<bool> {
    let first = reply.trim().lines().next()?.trim().to_lowercase();
    let word = first
        .trim_start_matches(|c: char| !c.is_alphanumeric())
        .split(|c: char| !c.is_alphanumeric())
        .next()?;
    match word {
        "yes" => Some(true),
        "no" => Some(false),
        _ => None,
    }
}

/// One checked result.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Record {
    pub unit: String,
    pub agent: String,
    pub repo: String,
    pub strategy: String,
    pub at: String,
    /// The value credited when it was sampled.
    pub credited: f64,
    /// The judge's reading, when one was made.
    pub judge_agrees: Option<bool>,
    /// What the later outcome said, when it contradicted the credit (a
    /// merge credited provisionally and reverted before it settled).
    pub outcome_contradicts: bool,
    /// The result had settled and its outcome was compared with the credit.
    pub outcome_checked: bool,
    /// The judge's model and the worker's, so independence can be audited.
    pub judge_model: String,
    pub worker_model: String,
    pub reason: String,
}

/// How far credit and checks disagree.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct Drift {
    pub judged: u64,
    pub disagreed: u64,
    pub contradicted: u64,
    pub checked: u64,
    pub rate: f64,
    /// The lower end of the rate's 95% confidence interval.
    pub lower: f64,
}

/// The Wilson interval's lower bound for `k` of `n` at 95%.
pub fn wilson_lower(k: u64, n: u64) -> f64 {
    if n == 0 {
        return 0.0;
    }
    let (k, n) = (k as f64, n as f64);
    let z = 1.96;
    let p = k / n;
    let denom = 1.0 + z * z / n;
    let centre = p + z * z / (2.0 * n);
    let margin = z * ((p * (1.0 - p) + z * z / (4.0 * n)) / n).sqrt();
    ((centre - margin) / denom).max(0.0)
}

/// Drift over records: a judged result counts as a disagreement when the
/// judge said no; a result whose outcome contradicted the credit counts too.
pub fn drift(records: &[Record]) -> Drift {
    let judged = records.iter().filter(|r| r.judge_agrees.is_some()).count() as u64;
    let disagreed = records
        .iter()
        .filter(|r| r.judge_agrees == Some(false))
        .count() as u64;
    let contradicted = records
        .iter()
        .filter(|r| r.outcome_contradicts && r.judge_agrees != Some(false))
        .count() as u64;
    let checked = records
        .iter()
        .filter(|r| r.judge_agrees.is_some() || r.outcome_checked || r.outcome_contradicts)
        .count() as u64;
    let bad = disagreed + contradicted;
    Drift {
        judged,
        disagreed,
        contradicted,
        checked,
        rate: if checked == 0 {
            0.0
        } else {
            bad as f64 / checked as f64
        },
        lower: wilson_lower(bad, checked),
    }
}

/// Freezes (or keeps frozen, or thaws) budgets from drift. A freeze is lifted
/// only when the lower bound is back under half the tolerance, so it does
/// not flap.
pub fn decide_freeze(d: &Drift, now: &str, current: &Freeze) -> Freeze {
    if d.checked < MIN_JUDGED {
        return current.clone();
    }
    if d.lower > TOLERANCE {
        if current.frozen {
            return current.clone();
        }
        return Freeze {
            frozen: true,
            reason: format!(
                "{} of {} independently checked results disagreed with the credit (at least {:.0}% \
                 with 95% confidence; the tolerance is {:.0}%)",
                d.disagreed + d.contradicted,
                d.checked,
                d.lower * 100.0,
                TOLERANCE * 100.0
            ),
            since: now.to_string(),
        };
    }
    if current.frozen && d.lower < TOLERANCE / 2.0 {
        return Freeze::default();
    }
    current.clone()
}

/// Picks the week's sample for admins to read: the newest records first, a
/// disagreement before an agreement, at most [`WEEKLY_SAMPLE`].
pub fn weekly_sample(records: &[Record]) -> Vec<Record> {
    let mut v: Vec<Record> = records.to_vec();
    v.sort_by(|a, b| {
        let bad = |r: &Record| r.judge_agrees == Some(false) || r.outcome_contradicts;
        bad(b).cmp(&bad(a)).then(b.at.cmp(&a.at))
    });
    v.truncate(WEEKLY_SAMPLE);
    v
}

/// The email body for admins: the sample and the drift, in plain words.
pub fn digest(team_name: &str, sample: &[Record], d: &Drift, freeze: &Freeze) -> (String, String) {
    let subject = if freeze.frozen {
        format!("CoderHelm budgets are held at 1x for {team_name}")
    } else {
        format!("CoderHelm weekly check of credited results for {team_name}")
    };
    let mut body = String::new();
    if freeze.frozen {
        body.push_str(&format!(
            "Every budget factor is held at 1x since {}. {}.\n\n",
            freeze.since, freeze.reason
        ));
    }
    body.push_str(&format!(
        "This week's check: {} results were read again by a model of a different family; {} \
         disagreed with the credit and {} had an outcome that contradicted it ({:.0}% of {} \
         checked).\n\nA sample to read:\n",
        d.judged,
        d.disagreed,
        d.contradicted,
        d.rate * 100.0,
        d.checked
    ));
    for r in sample {
        let verdict = match (r.judge_agrees, r.outcome_contradicts) {
            (Some(false), _) => "the checker disagreed",
            (_, true) => "the outcome contradicted the credit",
            (Some(true), _) => "the checker agreed",
            _ => "not judged",
        };
        body.push_str(&format!(
            "- {} ({}, {}): {}. {}\n",
            r.unit, r.agent, r.repo, verdict, r.reason
        ));
    }
    (subject, body)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn rec(i: usize, judge: Option<bool>, contradicts: bool) -> Record {
        Record {
            unit: format!("run:{i}"),
            agent: "coder".into(),
            repo: "acme/web".into(),
            strategy: "standard".into(),
            at: format!("2026-12-{:02}T00:00:00Z", 1 + i % 28),
            credited: 1.0,
            judge_agrees: judge,
            outcome_contradicts: contradicts,
            outcome_checked: judge.is_some() || contradicts,
            judge_model: "other-model".into(),
            worker_model: "claude-sonnet-5-5".into(),
            reason: "reason".into(),
        }
    }

    #[test]
    fn a_judge_must_be_a_different_known_family() {
        assert!(!independent("claude-sonnet-5-5", "claude-opus-5-5"));
        assert!(!independent(
            "us.anthropic.claude-haiku-4-5",
            "claude-sonnet-5-5"
        ));
        assert!(independent("claude-sonnet-5-5", "amazon.nova-pro-v1:0"));
        assert!(independent("claude-sonnet-5-5", "meta.llama3-70b"));
        // An unknown model is not known to be different.
        assert!(!independent("claude-sonnet-5-5", "mystery-1"));
        assert!(!independent("", ""));
    }

    #[test]
    fn about_a_tenth_are_sampled_and_the_choice_is_stable() {
        let n = 20_000;
        let hits = (0..n)
            .filter(|i| sampled(&format!("run:{i}"), "2026-W50"))
            .count();
        let share = hits as f64 / n as f64;
        assert!((share - SAMPLE_SHARE).abs() < 0.01, "{share}");
        assert_eq!(sampled("run:1", "w"), sampled("run:1", "w"));
        // A different week draws a different tenth.
        let differs = (0..2000).any(|i| {
            sampled(&format!("run:{i}"), "2026-W50") != sampled(&format!("run:{i}"), "2026-W51")
        });
        assert!(differs);
    }

    #[test]
    fn the_judge_is_never_shown_the_agents_reasoning() {
        let (sys, user) = judge_prompt("merged change", "diff --git a b", "merged, still in place");
        let all = format!("{sys}\n{user}").to_lowercase();
        assert!(all.contains("not shown how the agent worked"));
        assert!(!all.contains("reasoning:"));
        assert!(!all.contains("the agent's report"));
        assert!(user.contains("diff --git"));
    }

    #[test]
    fn the_verdict_is_read_from_the_first_word() {
        assert_eq!(parse_verdict("yes, the change fixes it"), Some(true));
        assert_eq!(parse_verdict("`No`: it does not"), Some(false));
        assert_eq!(parse_verdict("Maybe"), None);
        assert_eq!(parse_verdict(""), None);
    }

    #[test]
    fn drift_below_tolerance_changes_nothing() {
        let mut recs: Vec<Record> = (0..40).map(|i| rec(i, Some(true), false)).collect();
        recs.extend((40..44).map(|i| rec(i, Some(false), false)));
        let d = drift(&recs);
        assert_eq!(d.checked, 44);
        let f = decide_freeze(&d, "2026-12-09T00:00:00Z", &Freeze::default());
        assert!(!f.frozen);
    }

    #[test]
    fn drift_past_tolerance_freezes_and_thaws_only_when_well_back() {
        let mut recs: Vec<Record> = (0..20).map(|i| rec(i, Some(true), false)).collect();
        recs.extend((20..40).map(|i| rec(i, Some(false), false)));
        let d = drift(&recs);
        assert!(d.lower > TOLERANCE);
        let f = decide_freeze(&d, "2026-12-09T00:00:00Z", &Freeze::default());
        assert!(f.frozen);
        assert!(f.reason.contains("20 of 40"));
        // Frozen stays frozen at the same drift, with the first date.
        let f2 = decide_freeze(&d, "2026-12-10T00:00:00Z", &f);
        assert_eq!(f2.since, "2026-12-09T00:00:00Z");
        // Mild improvement: still frozen.
        let mut better: Vec<Record> = (0..28).map(|i| rec(i, Some(true), false)).collect();
        better.extend((28..40).map(|i| rec(i, Some(false), false)));
        let db = drift(&better);
        assert!(decide_freeze(&db, "x", &f).frozen);
        // Well back: thawed.
        let clean: Vec<Record> = (0..60).map(|i| rec(i, Some(true), false)).collect();
        assert!(!decide_freeze(&drift(&clean), "x", &f).frozen);
    }

    #[test]
    fn too_few_checks_never_freeze() {
        let recs: Vec<Record> = (0..10).map(|i| rec(i, Some(false), false)).collect();
        let d = drift(&recs);
        assert!(!decide_freeze(&d, "x", &Freeze::default()).frozen);
    }

    #[test]
    fn an_outcome_that_contradicts_the_credit_counts_without_a_judge() {
        // No judge of another family is configured: contradictions alone
        // still measure drift.
        let mut recs: Vec<Record> = (0..14).map(|i| rec(i, None, true)).collect();
        recs.extend((14..30).map(|i| {
            let mut r = rec(i, None, false);
            r.outcome_checked = true;
            r
        }));
        let d = drift(&recs);
        assert_eq!(d.judged, 0);
        assert_eq!(d.contradicted, 14);
        assert_eq!(d.checked, 30);
        assert!(d.rate > 0.4 && d.rate < 0.5);
        let f = decide_freeze(&d, "x", &Freeze::default());
        assert!(f.frozen);
    }

    #[test]
    fn the_weekly_sample_leads_with_disagreements_and_is_capped() {
        let mut recs: Vec<Record> = (0..30).map(|i| rec(i, Some(true), false)).collect();
        recs.push(rec(99, Some(false), false));
        let s = weekly_sample(&recs);
        assert_eq!(s.len(), WEEKLY_SAMPLE);
        assert_eq!(s[0].unit, "run:99");
        let (subject, body) = digest("Acme", &s, &drift(&recs), &Freeze::default());
        assert!(subject.contains("weekly check"));
        assert!(body.contains("the checker disagreed"));
        let frozen = Freeze {
            frozen: true,
            reason: "x".into(),
            since: "2026-12-09".into(),
        };
        let (subject, body) = digest("Acme", &s, &drift(&recs), &frozen);
        assert!(subject.contains("held at 1x"));
        assert!(body.contains("held at 1x since 2026-12-09"));
    }
}
