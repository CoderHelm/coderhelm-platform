//! The weekly digest and the per-pull-request nudges, both off until a team
//! turns them on (`pr_settings`).
//!
//! - The digest goes Monday morning to the team's chosen channel: the
//!   overview's headline, where the open pull requests are, anything that
//!   needs attention now, and whether things are getting better. Every
//!   sentence in it is the overview's.
//! - A nudge goes privately (email) to the person whose turn it is, when a
//!   pull request has waited where it is longer than most do here, again two
//!   and four working days later, then never again for that wait. A pull
//!   request with a person's activity in the last working day is skipped.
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
/// Nudges per wait: once past usual, two working days later, four working days later.
pub const NUDGES_PER_STAGE: u8 = 3;

pub fn nudge_sk(repo: &str, number: u64) -> String {
    crate::pr_findings::pr_sk(NUDGE_PREFIX, repo, number)
}

/// What the digest says, from the overview's answer: the same sentences
/// the page leads with.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Digest {
    pub subject: String,
    pub headline: String,
    /// Each group: its label and count, and why.
    pub groups: Vec<(String, String)>,
    pub alerts: Vec<String>,
    /// Is it getting better: a sentence each.
    pub better: Vec<String>,
}

/// Pure: the digest from an overview answer (`pr_overview::build`).
pub fn digest(o: &Value, scope: &str) -> Digest {
    let s = |v: &Value| v.as_str().unwrap_or("").to_string();
    let headline = [s(&o["headline"]["text"]), s(&o["headline"]["detail"])]
        .into_iter()
        .filter(|x| !x.is_empty())
        .collect::<Vec<_>>()
        .join(" ");
    let mut groups: Vec<(String, String)> = o["groups"]
        .as_array()
        .into_iter()
        .flatten()
        .map(|g| {
            (
                format!("{}: {}", s(&g["label"]), g["count"].as_u64().unwrap_or(0)),
                s(&g["why"]),
            )
        })
        .collect();
    if let Some(t) = o["forgotten"]["text"].as_str() {
        groups.push(("Forgotten".into(), t.to_string()));
    }
    let alerts = o["alerts"]
        .as_array()
        .into_iter()
        .flatten()
        .map(|a| s(&a["text"]))
        .collect();
    let rate = &o["better"]["rate"];
    let better = [
        format!("{} {}", s(&rate["text"]), s(&rate["rest"])),
        s(&rate["weekly"]),
        s(&o["better"]["speed"]["text"]),
        s(&o["better"]["open"]["text"]),
    ]
    .into_iter()
    .map(|x| x.trim().to_string())
    .filter(|x| !x.is_empty())
    .collect();
    Digest {
        subject: format!("Pull requests in {scope} this week"),
        headline,
        groups,
        alerts,
        better,
    }
}

impl Digest {
    /// Plain text, for email.
    pub fn text(&self, link: &str) -> String {
        let mut out = vec![self.headline.clone()];
        let mut section = |title: &str, lines: &[String]| {
            if !lines.is_empty() {
                out.push(String::new());
                out.push(title.to_string());
                out.extend(lines.iter().map(|l| format!("- {l}")));
            }
        };
        section("Needs attention now", &self.alerts);
        let groups: Vec<String> = self
            .groups
            .iter()
            .map(|(l, why)| format!("{l}. {why}"))
            .collect();
        section("Where they are", &groups);
        section("Is it getting better", &self.better);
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
            Block::Text(Text::new(&self.headline)),
        ];
        if !self.alerts.is_empty() {
            blocks.push(Block::Text(Text::new("Needs attention now").bold()));
            for l in self.alerts.iter().take(5) {
                blocks.push(Block::Text(
                    Text::new(format!("• {l}")).spacing(Spacing::None),
                ));
            }
        }
        blocks.push(Block::Facts {
            facts: self.groups.iter().take(8).cloned().collect(),
            spacing: Spacing::Medium,
        });
        if !self.better.is_empty() {
            blocks.push(Block::Text(Text::new("Is it getting better").bold()));
            for l in &self.better {
                blocks.push(Block::Text(
                    Text::new(format!("• {l}")).spacing(Spacing::None),
                ));
            }
        }
        Message {
            summary: format!("{} {}", self.subject, self.headline),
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

/// Where a pull request stands with its nudges, per wait (`stage` holds
/// its plain status; the name is kept for the rows already written).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct NudgeState {
    pub stage: String,
    /// When the turn-holder's wait began.
    pub since: i64,
    pub sent: u8,
    pub last_at: i64,
}

/// Pure: whether a nudge is due now, and which (0, 1 or 2). `p85` is how
/// long most pull requests here wait in this status; `last_person` the last
/// time a person acted on it.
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
        "{title}\n\n{needs}\n\nIt has waited {} for this, longer than most pull requests here wait{again}.\n\n{url}\n\nYour team turned these notes on in CoderHelm's pull request settings.",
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
    fn the_digest_says_what_the_page_leads_with() {
        let o = json!({
            "headline": {"text": "3 pull requests can be merged right now. 2 are stuck.", "detail": "Of the 9 open, 4 wait for a review."},
            "groups": [{"label": "Ready to merge", "count": 3, "why": "Nothing required is missing."}, {"label": "Has conflicts", "count": 2, "why": "The changes clash."}],
            "forgotten": {"count": 1, "text": "1 hasn't been touched for a month or more."},
            "alerts": [{"text": "main has been failing in acme/web for 3 hours."}],
            "better": {"rate": {"text": "90% of finished work was merged.", "rest": "2 were dropped.", "weekly": "8 merge a week."}, "speed": {"text": "Half of pull requests merge within 5 hours."}, "open": null}
        });
        let d = digest(&o, "acme");
        assert_eq!(d.subject, "Pull requests in acme this week");
        assert!(d.headline.starts_with("3 pull requests can be merged"));
        assert_eq!(d.groups[0].0, "Ready to merge: 3");
        assert_eq!(d.groups.len(), 3);
        assert_eq!(
            d.better[0],
            "90% of finished work was merged. 2 were dropped."
        );
        assert_eq!(d.better.len(), 3);
        let text = d.text("https://app.example.com/prs/overview");
        assert!(text.contains("Needs attention now") && text.contains("Is it getting better"));
        for w in ["p85", "p95", "cycle time", "stage"] {
            assert!(!text.contains(w), "{w}");
        }
        assert!(!d
            .message("https://app.example.com/prs/overview")
            .blocks
            .is_empty());
    }
}
