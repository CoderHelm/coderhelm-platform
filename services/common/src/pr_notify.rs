//! The weekly digest and the per-pull-request nudges, both off until a team
//! turns them on (`pr_settings`).
//!
//! - The digest goes Monday morning to the team's chosen channel: the
//!   overview's summary as written, the three largest changes since last
//!   week, the pull requests past p95 by repository, obligations breached,
//!   and CoderHelm's line. Every number in it is the overview's.
//! - A nudge goes privately (email) to the person whose turn it is, when a
//!   pull request crosses its stage's p85, again two and four working days
//!   later, then never again for that stage. A pull request with a person's
//!   activity in the last working day is skipped.
//!
//! Pure here; the worker reads, claims and sends (`worker::passes::pr_notify`).

use chrono::{Datelike, TimeZone, Utc, Weekday};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::notify::{Block, Button, Message, Size, Spacing, Text, Tone};
use crate::pr_overview::dur_words;

pub const NUDGE_PREFIX: &str = "PRNUDGE#";
/// How long a nudge state is kept after its last write.
pub const NUDGE_KEEP_SECS: i64 = 60 * 86_400;
/// Nudges per stage: at p85, two working days later, four working days later.
pub const NUDGES_PER_STAGE: u8 = 3;

pub fn nudge_sk(repo: &str, number: u64) -> String {
    crate::pr_findings::pr_sk(NUDGE_PREFIX, repo, number)
}

/// One summary part as words: a number in its unit, or the words themselves.
pub fn part_text(p: &Value) -> String {
    if let Some(t) = p.get("t").and_then(Value::as_str) {
        return t.to_string();
    }
    let n = p.get("n").and_then(Value::as_f64).unwrap_or(0.0);
    match p.get("unit").and_then(Value::as_str) {
        Some("secs") => dur_words(n as i64),
        Some("share") => format!("{}%", (n * 100.0).round() as i64),
        _ => {
            if n.fract() == 0.0 {
                format!("{}", n as i64)
            } else {
                format!("{n:.2}")
            }
        }
    }
}

/// A line of parts as one sentence.
pub fn line(parts: &Value) -> String {
    parts
        .as_array()
        .map(|a| a.iter().map(part_text).collect::<String>())
        .unwrap_or_default()
        .trim()
        .to_string()
}

/// What the digest says, from the overview's answer.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Digest {
    pub subject: String,
    pub verdict: String,
    pub tiles: Vec<(String, String)>,
    pub attention: Vec<String>,
    pub changes: Vec<String>,
    pub past_p95: Vec<(String, Vec<String>)>,
    pub obligations: Vec<String>,
    pub coderhelm: String,
    pub stability: String,
}

/// Pure: the digest from an overview answer (`pr_overview::build`).
pub fn digest(o: &Value, scope: &str) -> Digest {
    let s = &o["summary"];
    let word = s["verdict"]["word"].as_str().unwrap_or("");
    let verdict = line(&s["verdict"]["parts"]);
    let tiles = s["tiles"]
        .as_array()
        .into_iter()
        .flatten()
        .map(|t| {
            let label = t["label"].as_str().unwrap_or("").to_string();
            let value = if t["value"].is_null() {
                "not yet".to_string()
            } else {
                part_text(&serde_json::json!({"n": t["value"], "unit": t["unit"]}))
            };
            (label, value)
        })
        .collect();
    let attention = s["attention"]
        .as_array()
        .into_iter()
        .flatten()
        .map(|a| line(&a["parts"]))
        .collect();
    // The three largest moves since last week, among the facts that have one.
    let mut moves: Vec<(f64, String)> = o["facts"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|f| {
            let v = f["value"].as_f64()?;
            let p = f["prev"].as_f64()?;
            crate::pr_overview::passes_floor(v, p).then(|| {
                let id = f["id"].as_str().unwrap_or("").replace('_', " ");
                (
                    (v - p).abs(),
                    format!("{id}: {} (was {})", fmt_n(v), fmt_n(p)),
                )
            })
        })
        .collect();
    moves.sort_by(|a, b| b.0.total_cmp(&a.0));
    let changes = moves.into_iter().take(3).map(|m| m.1).collect();
    let mut by_repo: std::collections::BTreeMap<String, Vec<String>> = Default::default();
    for d in o["aging"]["dots"].as_array().into_iter().flatten() {
        if d["band"] == "p95" {
            by_repo
                .entry(d["repo"].as_str().unwrap_or("").to_string())
                .or_default()
                .push(format!(
                    "#{} {} ({})",
                    d["number"].as_u64().unwrap_or(0),
                    d["title"].as_str().unwrap_or(""),
                    dur_words(d["age_secs"].as_i64().unwrap_or(0))
                ));
        }
    }
    let mut obligations = Vec::new();
    for x in o["security"]["past_sla"].as_array().into_iter().flatten() {
        obligations.push(format!(
            "{} security fix {} is past its SLA",
            x["severity"].as_str().unwrap_or(""),
            x["key"].as_str().unwrap_or("")
        ));
    }
    let bypass = o["security"]["bypasses"]["count"].as_u64().unwrap_or(0)
        - o["security"]["bypasses"]["reviewed_after"]
            .as_u64()
            .unwrap_or(0);
    if bypass > 0 {
        obligations.push(format!("{bypass} bypass merge(s) with no review after"));
    }
    Digest {
        subject: format!("{word}: pull requests in {scope} this week"),
        verdict: format!("{word}. {verdict}"),
        tiles,
        attention,
        changes,
        past_p95: by_repo.into_iter().collect(),
        obligations,
        coderhelm: line(&s["coderhelm"]["parts"]),
        stability: line(&s["stability"]["parts"]),
    }
}

fn fmt_n(v: f64) -> String {
    if v.fract() == 0.0 {
        format!("{}", v as i64)
    } else {
        format!("{v:.2}")
    }
}

impl Digest {
    /// Plain text, for email.
    pub fn text(&self, link: &str) -> String {
        let mut out = vec![self.verdict.clone(), String::new()];
        for (l, v) in &self.tiles {
            out.push(format!("{l}: {v}"));
        }
        let mut section = |title: &str, lines: &[String]| {
            if !lines.is_empty() {
                out.push(String::new());
                out.push(title.to_string());
                out.extend(lines.iter().map(|l| format!("- {l}")));
            }
        };
        section("Needs attention", &self.attention);
        section("Obligations", &self.obligations);
        section("Largest changes since last week", &self.changes);
        let p95: Vec<String> = self
            .past_p95
            .iter()
            .map(|(repo, prs)| format!("{repo}: {}", prs.join("; ")))
            .collect();
        section("Open past p95", &p95);
        out.push(String::new());
        out.push(format!("CoderHelm: {}", self.coderhelm));
        out.push(format!("Stability: {}", self.stability));
        out.push(String::new());
        out.push(format!("The overview: {link}"));
        out.join("\n")
    }

    /// A Slack or Teams card.
    pub fn message(&self, link: &str) -> Message {
        let mut blocks = vec![
            Block::Banner {
                text: self.subject.clone(),
                tone: Tone::Accent,
                size: Size::Large,
            },
            Block::Text(Text::new(&self.verdict)),
            Block::Facts {
                facts: self.tiles.clone(),
                spacing: Spacing::Medium,
            },
        ];
        let mut list = |title: &str, lines: &[String]| {
            if !lines.is_empty() {
                blocks.push(Block::Text(Text::new(title).bold()));
                for l in lines.iter().take(8) {
                    blocks.push(Block::Text(
                        Text::new(format!("• {l}")).spacing(Spacing::None),
                    ));
                }
            }
        };
        list("Needs attention", &self.attention);
        list("Obligations", &self.obligations);
        list("Largest changes since last week", &self.changes);
        let p95: Vec<String> = self
            .past_p95
            .iter()
            .map(|(repo, prs)| format!("{repo}: {} past p95", prs.len()))
            .collect();
        list("Open past p95", &p95);
        blocks.push(Block::Facts {
            facts: vec![
                ("CoderHelm".into(), self.coderhelm.clone()),
                ("Stability".into(), self.stability.clone()),
            ],
            spacing: Spacing::Medium,
        });
        Message {
            summary: format!("{} {}", self.subject, self.verdict),
            blocks,
            buttons: vec![Button::new("Open the overview", link)],
            full_width: true,
        }
    }
}

/// Monday from 13:00 UTC, the hour the weekly summary goes.
pub fn digest_due(now: i64) -> bool {
    Utc.timestamp_opt(now, 0)
        .single()
        .is_some_and(|d| d.weekday() == Weekday::Mon && d.hour_utc() >= 13)
}

trait HourUtc {
    fn hour_utc(&self) -> u32;
}
impl HourUtc for chrono::DateTime<Utc> {
    fn hour_utc(&self) -> u32 {
        use chrono::Timelike;
        self.hour()
    }
}

/// `t` plus `n` working days (Saturdays and Sundays don't count).
pub fn add_working_days(t: i64, n: u32) -> i64 {
    let mut d = t;
    let mut left = n;
    while left > 0 {
        d += 86_400;
        let wd = Utc.timestamp_opt(d, 0).single().map(|x| x.weekday());
        if !matches!(wd, Some(Weekday::Sat) | Some(Weekday::Sun)) {
            left -= 1;
        }
    }
    d
}

/// Where a pull request stands with its nudges, per stage.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct NudgeState {
    pub stage: String,
    /// When the turn-holder's wait in this stage began.
    pub since: i64,
    pub sent: u8,
    pub last_at: i64,
}

/// Pure: whether a nudge is due now, and which (0, 1 or 2). `p85` is the
/// stage's p85 time; `last_person` the last time a person acted on it.
pub fn nudge_due(
    state: &NudgeState,
    stage: &str,
    since: i64,
    p85: i64,
    last_person: i64,
    now: i64,
) -> Option<u8> {
    let sent = if state.stage == stage && state.since == since {
        state.sent
    } else {
        0
    };
    if sent >= NUDGES_PER_STAGE || p85 <= 0 || since <= 0 {
        return None;
    }
    // Moving already: a person acted in the last working day.
    if last_person > 0 && add_working_days(last_person, 1) > now {
        return None;
    }
    let first = since + p85;
    let due = match sent {
        0 => first,
        1 => add_working_days(first, 2),
        _ => add_working_days(first, 4),
    };
    (now >= due).then_some(sent)
}

/// The private note one nudge says: the pull request, how long it has waited
/// on them, and what it needs. Written to the person whose turn it is.
pub fn nudge_text(
    repo: &str,
    number: u64,
    title: &str,
    needs: &str,
    waited: i64,
    url: &str,
    n: u8,
) -> (String, String) {
    let subject = format!("{repo}#{number} is waiting on you");
    let again = match n {
        0 => "",
        1 => " (a second note; there will be one more)",
        _ => " (the last note about this)",
    };
    let body = format!(
        "{title}\n\n{needs}\n\nIt has waited {} in this stage, longer than 85% of this repository's pull requests take there{again}.\n\n{url}\n\nYour team turned these notes on in CoderHelm's pull request settings.",
        dur_words(waited)
    );
    (subject, body)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    // Monday 2026-01-05 00:00 UTC.
    const MON: i64 = 1_767_571_200;

    #[test]
    fn three_nudges_per_stage_then_never_and_none_while_moving() {
        let p85 = 86_400;
        let since = MON;
        let mut st = NudgeState::default();
        assert_eq!(
            nudge_due(&st, "first_review", since, p85, 0, MON + 3_600),
            None,
            "not past p85 yet"
        );
        assert_eq!(
            nudge_due(&st, "first_review", since, p85, 0, MON + p85 + 1),
            Some(0)
        );
        st = NudgeState {
            stage: "first_review".into(),
            since,
            sent: 1,
            last_at: MON + p85,
        };
        // Two working days after the first: Tuesday + 2 = Thursday.
        assert_eq!(
            nudge_due(&st, "first_review", since, p85, 0, MON + p85 + 86_400),
            None
        );
        assert_eq!(
            nudge_due(
                &st,
                "first_review",
                since,
                p85,
                0,
                add_working_days(MON + p85, 2)
            ),
            Some(1)
        );
        st.sent = 3;
        assert_eq!(
            nudge_due(&st, "first_review", since, p85, 0, MON + 30 * 86_400),
            None,
            "then never again"
        );
        // A new stage starts over; a person's action in the last working day skips it.
        assert_eq!(
            nudge_due(&st, "in_review", since + 10, p85, 0, MON + 30 * 86_400),
            Some(0)
        );
        assert_eq!(
            nudge_due(
                &NudgeState::default(),
                "in_review",
                since,
                p85,
                MON + 30 * 86_400 - 60,
                MON + 30 * 86_400
            ),
            None
        );
    }

    #[test]
    fn working_days_skip_the_weekend() {
        let fri = MON + 4 * 86_400;
        assert_eq!(
            add_working_days(fri, 1),
            fri + 3 * 86_400,
            "Friday plus one is Monday"
        );
        assert!(
            digest_due(MON + 13 * 3_600)
                && !digest_due(MON + 12 * 3_600)
                && !digest_due(MON + 86_400 + 14 * 3_600)
        );
    }

    #[test]
    fn the_digest_repeats_the_summary_with_its_numbers() {
        let o = json!({
            "summary": {
                "verdict": {"word": "At risk", "parts": [{"n": 11, "unit": "count", "fact": "past_p85"}, {"t": " open PRs are past usual."}]},
                "tiles": [{"label": "Stale: idle past the stage p85", "value": 3, "unit": "count"}, {"label": "Failures: main red this week", "value": 11400, "unit": "secs"}],
                "attention": [{"parts": [{"t": "checkout#77: needs review, nobody acting on it"}]}],
                "coderhelm": {"parts": [{"t": "Opened "}, {"n": 4, "unit": "count"}, {"t": "."}]},
                "stability": {"parts": [{"n": 1, "unit": "count"}, {"t": " revert this window."}]}
            },
            "facts": [{"id": "merges", "value": 14.0, "prev": 33.0}, {"id": "open", "value": 41.0, "prev": 40.0}],
            "aging": {"dots": [{"repo": "acme/checkout", "number": 77, "title": "Round cart totals", "age_secs": 700000, "band": "p95"}]},
            "security": {"past_sla": [], "bypasses": {"count": 0, "reviewed_after": 0}}
        });
        let d = digest(&o, "acme");
        assert_eq!(d.verdict, "At risk. 11 open PRs are past usual.");
        assert_eq!(d.tiles[1].1, dur_words(11400));
        assert_eq!(
            d.changes,
            vec!["merges: 14 (was 33)".to_string()],
            "a one-PR move is under the floor"
        );
        assert_eq!(d.past_p95[0].0, "acme/checkout");
        let text = d.text("https://app.example.com/prs/overview");
        assert!(text.contains("Needs attention") && text.contains("CoderHelm: Opened 4."));
        assert!(!d
            .message("https://app.example.com/prs/overview")
            .blocks
            .is_empty());
    }
}
