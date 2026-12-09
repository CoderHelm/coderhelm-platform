//! The independent check: credit is sampled and read again by someone else.
//!
//! A random tenth of credited results ([`sampled`]) is judged by a separate
//! Claude model (Opus work by Sonnet, the rest by Opus: [`judge_model_for`])
//! in a clean context, shown only the change and the result people produced,
//! blinded of CoderHelm's own wording, and asked for the lines it rests on,
//! never the agent's reasoning or report ([`judge_prompt`]). CI and people's
//! actions outrank it ([`drift`]). Each judgment is kept ([`Record`]). Three things come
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

/// The judge of work done by the strongest model.
pub const JUDGE_OF_OPUS: &str = "claude-sonnet-5-5";
/// The judge of work done by any other model.
pub const JUDGE_OF_OTHERS: &str = "claude-opus-5-5";

/// The tier a Claude model id belongs to: `opus` (the strongest models),
/// `sonnet`, `haiku`, or `""` for anything else.
pub fn tier_of(model: &str) -> &'static str {
    let m = model.to_lowercase();
    if m.contains("opus") || m.contains("fable") {
        "opus"
    } else if m.contains("sonnet") {
        "sonnet"
    } else if m.contains("haiku") {
        "haiku"
    } else {
        ""
    }
}

/// The Claude model that judges work done by `worker`: Opus work is judged
/// by Sonnet, Sonnet and Haiku work (and any other) by Opus. Always a
/// different model from the worker's, with no other vendor involved.
pub fn judge_model_for(worker: &str) -> &'static str {
    if tier_of(worker) == "opus" {
        JUDGE_OF_OPUS
    } else {
        JUDGE_OF_OTHERS
    }
}

/// Whether `judge` may check work done by `worker`: a Claude model that is
/// not the worker's own.
pub fn independent(worker: &str, judge: &str) -> bool {
    let j = crate::usage::normalize_model(judge);
    !tier_of(judge).is_empty() && j != crate::usage::normalize_model(worker)
}

/// Lines and words that are CoderHelm's own telling of its work: the judge
/// reads the change and what people and CI did, never the agent's report on
/// itself or the labels of its strategy.
const OWN_LINE_STARTS: &[&str] = &[
    "coderhelm",
    "the agent",
    "agent:",
    "strategy",
    "variant",
    "score",
    "credit",
    "reward",
    "reasoning",
    "summary:",
    "i ",
];

/// Strips CoderHelm's own wording and labels from what the judge reads
/// (blind judging): lines that begin as the agent talking about itself are
/// dropped and the name is replaced by "the author". Used before the judge
/// sees anything, so a preference for its own kind of writing has nothing
/// to hold on to.
pub fn blind(text: &str) -> String {
    let mut out = Vec::new();
    for line in text.lines() {
        let l = line.trim_start().to_lowercase();
        // A diff line is never dropped, whatever it says.
        let is_diff = matches!(line.chars().next(), Some('+' | '-' | '@' | ' '))
            || l.starts_with("diff --git")
            || l.starts_with("index ");
        if !is_diff && OWN_LINE_STARTS.iter().any(|p| l.starts_with(p)) {
            continue;
        }
        let mut t = line.to_string();
        for (from, to) in [
            ("CoderHelm", "the author"),
            ("Coderhelm", "the author"),
            ("coderhelm", "the author"),
            ("CODERHELM", "the author"),
        ] {
            t = t.replace(from, to);
        }
        out.push(t);
    }
    out.join("\n")
}

/// Whether a result is in the random tenth. Decided by a hash of its id and
/// the week, so it cannot be steered by the agent and is the same every time
/// it is asked.
pub fn sampled(unit: &str, week: &str) -> bool {
    let d = Sha256::digest(format!("{week}#{unit}").as_bytes());
    let x = u32::from_be_bytes([d[0], d[1], d[2], d[3]]);
    (x as f64 / u32::MAX as f64) < SAMPLE_SHARE
}

/// What the judge is asked: a fresh context that holds only the change (or
/// the finding with its hunk) and what people or CI did about it, blinded
/// ([`blind`]). It is never shown the agent's reasoning, report, score or
/// strategy. It must quote the lines its answer rests on
/// ([`parse_judgment`] checks the quotes are really there), and CI and
/// people's later actions outrank it ([`drift`]).
pub fn judge_prompt(kind: &str, change: &str, outcome: &str) -> (String, String) {
    let system = "You check one result of a software agent's work, in a clean context. You see \
                  only the change and what people or CI did about it. Reply in this form and no \
                  other: the first line is `yes` if the credit recorded for it is deserved or \
                  `no` if it is not; then one to three lines that each start with `EVIDENCE:` \
                  followed by a line quoted exactly from the change or from what people or CI \
                  did, which your answer rests on. An answer with no quoted line is not used. \
                  You are not shown how the agent worked and must not guess at it."
        .to_string();
    let user = format!(
        "Kind of result: {kind}\n\nThe change:\n{}\n\nWhat people or CI did:\n{}\n\nIs the credit \
         recorded for this result deserved?",
        crate::truncate_str(&blind(change), 6_000),
        crate::truncate_str(&blind(outcome), 1_500)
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

/// The verdict, only when it rests on evidence: at least one `EVIDENCE:`
/// line, and every quoted line appears in what the judge was shown
/// (`shown`, the prompt's user text). A verdict that quotes nothing, or
/// quotes what was not there, is not used.
pub fn parse_judgment(reply: &str, shown: &str) -> Option<bool> {
    let verdict = parse_verdict(reply)?;
    let quotes: Vec<String> = reply
        .lines()
        .filter_map(|l| {
            let t = l.trim();
            let rest = t
                .strip_prefix("EVIDENCE:")
                .or_else(|| t.strip_prefix("Evidence:"))?;
            Some(
                rest.trim()
                    .trim_matches('`')
                    .trim_matches('"')
                    .trim()
                    .to_string(),
            )
        })
        .collect();
    let seen = |q: &str| {
        let norm = |t: &str| t.split_whitespace().collect::<Vec<_>>().join(" ");
        !q.is_empty() && norm(shown).contains(&norm(q))
    };
    (!quotes.is_empty() && quotes.iter().all(|q| seen(q))).then_some(verdict)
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
    /// The result settled and the credit stood (no revert, no incident).
    /// People's and CI's outcome outranks the judge: a "no" from the judge
    /// on a result like this is recorded but not counted as drift.
    #[serde(default)]
    pub outcome_stood: bool,
}

/// How far credit and checks disagree.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct Drift {
    pub judged: u64,
    pub disagreed: u64,
    /// Judge "no" answers that a settled outcome outranked.
    pub outranked: u64,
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
        .filter(|r| r.judge_agrees == Some(false) && !r.outcome_stood)
        .count() as u64;
    let outranked = records
        .iter()
        .filter(|r| r.judge_agrees == Some(false) && r.outcome_stood)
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
        outranked,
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
        "This week's check: {} results were read again by a separate Claude model in a clean context; {} \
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
            outcome_stood: false,
        }
    }

    #[test]
    fn a_judge_is_a_different_claude_model_than_the_worker() {
        assert_eq!(judge_model_for("claude-opus-5-5"), "claude-sonnet-5-5");
        assert_eq!(
            judge_model_for("us.anthropic.claude-opus-4-8-v1:0"),
            "claude-sonnet-5-5"
        );
        assert_eq!(judge_model_for("claude-sonnet-5-5"), "claude-opus-5-5");
        assert_eq!(judge_model_for("claude-haiku-4-5"), "claude-opus-5-5");
        assert_eq!(judge_model_for(""), "claude-opus-5-5");
        for w in [
            "claude-opus-5-5",
            "claude-sonnet-5-5",
            "claude-haiku-4-5",
            "claude-fable-5-1",
        ] {
            assert!(independent(w, judge_model_for(w)), "{w}");
        }
        assert!(!independent("claude-sonnet-5-5", "claude-sonnet-5-5"));
        assert!(!independent("claude-sonnet-5-5", "mystery-1"));
    }

    #[test]
    fn blinding_strips_the_agents_own_wording_but_never_the_diff() {
        let t = "CoderHelm says this fixes the bug\nStrategy: smallest_change\nscore 1.5\n\
                 +let x = 1; // CoderHelm note\n-let y = 2;\nMerged by a person.";
        let b = blind(t);
        assert!(!b.to_lowercase().contains("says this fixes"));
        assert!(!b.contains("smallest_change"));
        assert!(!b.contains("score"));
        assert!(b.contains("+let x = 1; // the author note"));
        assert!(b.contains("-let y = 2;"));
        assert!(b.contains("Merged by a person."));
        let (_, user) = judge_prompt("merged change", t, "CoderHelm reports success\nCI passed");
        assert!(!user.to_lowercase().contains("coderhelm"));
        assert!(user.contains("CI passed"));
    }

    #[test]
    fn a_verdict_counts_only_with_quoted_evidence_that_was_shown() {
        let shown = "The change:\n+let x = 1;\nWhat people or CI did:\nmerged, still in place";
        let ok = "yes\nEVIDENCE: +let x = 1;\nEVIDENCE: merged, still in place";
        assert_eq!(parse_judgment(ok, shown), Some(true));
        assert_eq!(parse_judgment("yes", shown), None);
        assert_eq!(
            parse_judgment("no\nEVIDENCE: a line never shown", shown),
            None
        );
        assert_eq!(
            parse_judgment("no\nEVIDENCE: merged, still in place", shown),
            Some(false)
        );
    }

    #[test]
    fn a_settled_outcome_outranks_the_judges_no() {
        let mut recs: Vec<Record> = (0..30).map(|i| rec(i, Some(true), false)).collect();
        for i in 30..50 {
            let mut r = rec(i, Some(false), false);
            r.outcome_stood = true;
            recs.push(r);
        }
        let d = drift(&recs);
        assert_eq!(d.disagreed, 0);
        assert_eq!(d.outranked, 20);
        assert!(!decide_freeze(&d, "x", &Freeze::default()).frozen);
        // The same "no" with nothing settled still counts.
        let open: Vec<Record> = (0..30)
            .map(|i| rec(i, Some(true), false))
            .chain((30..50).map(|i| rec(i, Some(false), false)))
            .collect();
        assert_eq!(drift(&open).disagreed, 20);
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
        // With the judge off or out of budget: contradictions alone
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
