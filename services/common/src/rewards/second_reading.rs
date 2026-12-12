//! Second readings: a paired comparison for the reviewer's experiments.
//!
//! Split traffic needs weeks before an experiment has enough results: each
//! pull request is reviewed one way only, and pull requests differ more than
//! ways of reviewing do. A second reading takes a pull request that has
//! closed, whose review's outcomes are known (findings people acted on,
//! findings they dismissed, problems proven later), and reads the diff that
//! review read twice: once the standard way and once the way or model being
//! tried, in the same setting, never posted. Both readings are scored
//! against what people did, file by file ([`score`]), so each pull request
//! gives one paired result: better, worse or the same ([`compare`]).
//!
//! It spends the team's own model tokens, so it is off unless an admin
//! turns it on ([`Settings`]), has its own daily token cap, counts under its
//! own feature (`usage::feature::SECOND_READING`) in the team's daily limit,
//! and only reads pull requests that already closed: it never changes a
//! review anyone sees. Its results are shown beside the live results, never
//! mixed into them.

use super::event::{RewardEvent, RewardKind};
use aws_sdk_dynamodb::types::AttributeValue as Av;
use std::collections::{BTreeMap, BTreeSet, HashMap};

type Item = HashMap<String, Av>;

/// The settings item's sort key (settings table, pk = team).
pub const SETTINGS_SK: &str = "SETTINGS#SECOND_READING";
/// Tokens a day second readings may use unless the team says otherwise.
pub const DEFAULT_DAILY_TOKENS: u64 = 200_000;
/// The most a team may set.
pub const MAX_DAILY_TOKENS: u64 = 2_000_000;
/// What one reading is assumed to use before any has run: a pair is only
/// started when both fit under the cap.
pub const FIRST_READING_TOKENS: u64 = 60_000;
/// Pull requests read per sweep at most.
pub const PER_SWEEP: usize = 2;
/// Sort-key prefix of the records.
pub const PREFIX: &str = "REWARDSECOND#";
/// Days a record is kept.
pub const KEEP_DAYS: i64 = 120;

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Settings {
    pub enabled: bool,
    pub daily_tokens: u64,
}

impl Default for Settings {
    fn default() -> Self {
        Self {
            enabled: false,
            daily_tokens: DEFAULT_DAILY_TOKENS,
        }
    }
}

impl Settings {
    pub fn from_item(item: Option<&Item>) -> Self {
        let mut s = Self::default();
        let Some(i) = item else { return s };
        if let Some(Ok(b)) = i.get("enabled").map(|v| v.as_bool()) {
            s.enabled = *b;
        }
        if let Some(n) = i
            .get("daily_tokens")
            .and_then(|v| v.as_n().ok())
            .and_then(|n| n.parse::<u64>().ok())
        {
            s.daily_tokens = n.min(MAX_DAILY_TOKENS);
        }
        s
    }

    /// Whether a pair of readings estimated at `pair` tokens may start after
    /// `spent_today`: on, and both fit under the cap.
    pub fn may_spend(&self, spent_today: u64, pair: u64) -> bool {
        self.enabled && spent_today.saturating_add(pair) <= self.daily_tokens
    }

    /// What the page says about it.
    pub fn line(&self, spent_today: u64) -> String {
        if !self.enabled {
            return "Off. Experiments are judged on live results only.".into();
        }
        format!(
            "On: up to {} tokens a day; {} used today.",
            group(self.daily_tokens),
            group(spent_today)
        )
    }
}

/// A number with thousands separators.
pub fn group(n: u64) -> String {
    let s = n.to_string();
    let mut out = String::new();
    for (i, c) in s.chars().enumerate() {
        if i > 0 && (s.len() - i).is_multiple_of(3) {
            out.push(',');
        }
        out.push(c);
    }
    out
}

/// The setting a PUT body asks for, on top of the saved one.
pub fn parse_body(body: &serde_json::Value, current: Settings) -> Result<Settings, String> {
    let mut next = current;
    if let Some(v) = body.get("enabled") {
        next.enabled = v.as_bool().ok_or("`enabled` must be true or false")?;
    }
    if let Some(v) = body.get("daily_tokens") {
        let n = v.as_u64().ok_or("`daily_tokens` must be a whole number")?;
        if n > MAX_DAILY_TOKENS {
            return Err(format!("`daily_tokens` must be at most {MAX_DAILY_TOKENS}"));
        }
        next.daily_tokens = n;
    }
    Ok(next)
}

pub async fn load(db: &aws_sdk_dynamodb::Client, settings_table: &str, team: &str) -> Settings {
    let item = db
        .get_item()
        .table_name(settings_table)
        .key("pk", Av::S(team.to_string()))
        .key("sk", Av::S(SETTINGS_SK.to_string()))
        .send()
        .await
        .ok()
        .and_then(|o| o.item);
    Settings::from_item(item.as_ref())
}

pub async fn save(
    db: &aws_sdk_dynamodb::Client,
    settings_table: &str,
    team: &str,
    s: &Settings,
) -> Result<(), String> {
    db.put_item()
        .table_name(settings_table)
        .item("pk", Av::S(team.to_string()))
        .item("sk", Av::S(SETTINGS_SK.to_string()))
        .item("enabled", Av::Bool(s.enabled))
        .item(
            "daily_tokens",
            Av::N(s.daily_tokens.min(MAX_DAILY_TOKENS).to_string()),
        )
        .send()
        .await
        .map(|_| ())
        .map_err(|e| aws_sdk_dynamodb::error::DisplayErrorContext(&e).to_string())
}

// ── Scoring ─────────────────────────────────────────────────────────────

/// What people did on a closed pull request's review, by file.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Outcomes {
    /// Files where a finding was acted on or proven by a later fix.
    pub acted: BTreeSet<String>,
    /// Files where a finding was dismissed and nothing there was acted on.
    pub dismissed: BTreeSet<String>,
    /// Files where a problem the review missed was found later.
    pub missed: BTreeSet<String>,
}

impl Outcomes {
    /// Whether there is anything to score against.
    pub fn any(&self) -> bool {
        !(self.acted.is_empty() && self.dismissed.is_empty() && self.missed.is_empty())
    }
}

fn file_of(e: &RewardEvent) -> Option<String> {
    e.files
        .first()
        .cloned()
        .or_else(|| {
            let (path, _) = super::ledger::detail_parts(&e.detail);
            (!path.is_empty()).then_some(path)
        })
        .filter(|p| !p.is_empty())
}

/// The outcomes of the reviewer's work on `repo`#`pr`, from its events.
pub fn outcomes_of(events: &[RewardEvent], repo: &str, pr: u64) -> Outcomes {
    let mut o = Outcomes::default();
    for e in events.iter().filter(|e| {
        e.agent == super::event::AGENT_REVIEWER && e.repo == repo && e.pr == pr && e.counts()
    }) {
        let Some(f) = file_of(e) else { continue };
        match e.kind {
            Some(RewardKind::FindingAccepted | RewardKind::FindingProven) => {
                o.acted.insert(f);
            }
            Some(RewardKind::FindingDismissed) => {
                o.dismissed.insert(f);
            }
            Some(RewardKind::FindingMissed) => {
                o.missed.insert(f);
            }
            _ => {}
        }
    }
    let acted = o.acted.clone();
    o.dismissed.retain(|f| !acted.contains(f));
    o
}

/// A reading's score against the outcomes: one for each file people acted
/// on or a missed problem was found in that it raised something about,
/// minus one for each file it raised something about where people only
/// dismissed findings. Files nobody did anything about count for nothing.
pub fn score(files: &BTreeSet<String>, o: &Outcomes) -> i64 {
    let hit = |set: &BTreeSet<String>| set.intersection(files).count() as i64;
    hit(&o.acted) + hit(&o.missed) - hit(&o.dismissed)
}

/// The paired result of one pull request: the experiment's reading against
/// the standard way's, read in the same setting.
pub fn compare(alt: &BTreeSet<String>, standard: &BTreeSet<String>, o: &Outcomes) -> &'static str {
    match score(alt, o).cmp(&score(standard, o)) {
        std::cmp::Ordering::Greater => "better",
        std::cmp::Ordering::Less => "worse",
        std::cmp::Ordering::Equal => "same",
    }
}

// ── Records ─────────────────────────────────────────────────────────────

/// One pull request read twice.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Record {
    pub agent: String,
    pub strategy: String,
    pub repo: String,
    pub pr: u64,
    pub head: String,
    pub at: String,
    pub standard_files: BTreeSet<String>,
    pub alt_files: BTreeSet<String>,
    /// `better`, `worse` or `same`.
    pub result: String,
    pub tokens: u64,
}

pub fn sk(agent: &str, strategy: &str, repo: &str, pr: u64) -> String {
    format!("{PREFIX}{agent}#{strategy}#{repo}#{pr:0>6}")
}

impl Record {
    pub fn to_item(&self, team: &str) -> Item {
        let ttl = chrono::DateTime::parse_from_rfc3339(&self.at)
            .map(|d| d.timestamp())
            .unwrap_or_else(|_| chrono::Utc::now().timestamp())
            + KEEP_DAYS * 86_400;
        let list =
            |s: &BTreeSet<String>| Av::L(s.iter().map(|f| Av::S(f.clone())).collect::<Vec<_>>());
        Item::from([
            ("pk".into(), Av::S(team.to_string())),
            (
                "sk".into(),
                Av::S(sk(&self.agent, &self.strategy, &self.repo, self.pr)),
            ),
            ("record_type".into(), Av::S("second_reading".into())),
            ("agent".into(), Av::S(self.agent.clone())),
            ("strategy".into(), Av::S(self.strategy.clone())),
            ("repo".into(), Av::S(self.repo.clone())),
            ("pr".into(), Av::N(self.pr.to_string())),
            ("head".into(), Av::S(self.head.clone())),
            ("at".into(), Av::S(self.at.clone())),
            ("standard_files".into(), list(&self.standard_files)),
            ("alt_files".into(), list(&self.alt_files)),
            ("result".into(), Av::S(self.result.clone())),
            ("tokens".into(), Av::N(self.tokens.to_string())),
            ("ttl".into(), Av::N(ttl.to_string())),
        ])
    }

    pub fn from_item(i: &Item) -> Self {
        let s = |k: &str| {
            i.get(k)
                .and_then(|v| v.as_s().ok())
                .cloned()
                .unwrap_or_default()
        };
        let n = |k: &str| {
            i.get(k)
                .and_then(|v| v.as_n().ok())
                .and_then(|v| v.parse::<u64>().ok())
                .unwrap_or(0)
        };
        let set = |k: &str| -> BTreeSet<String> {
            i.get(k)
                .and_then(|v| v.as_l().ok())
                .map(|l| l.iter().filter_map(|x| x.as_s().ok().cloned()).collect())
                .unwrap_or_default()
        };
        Self {
            agent: s("agent"),
            strategy: s("strategy"),
            repo: s("repo"),
            pr: n("pr"),
            head: s("head"),
            at: s("at"),
            standard_files: set("standard_files"),
            alt_files: set("alt_files"),
            result: s("result"),
            tokens: n("tokens"),
        }
    }
}

/// Paired results per strategy: (better, worse, same).
pub fn tally(records: &[Record], agent: &str) -> BTreeMap<String, (u64, u64, u64)> {
    let mut m: BTreeMap<String, (u64, u64, u64)> = BTreeMap::new();
    for r in records.iter().filter(|r| r.agent == agent) {
        let slot = m.entry(r.strategy.clone()).or_default();
        match r.result.as_str() {
            "better" => slot.0 += 1,
            "worse" => slot.1 += 1,
            "same" => slot.2 += 1,
            _ => {}
        }
    }
    m
}

/// Tokens second readings used on `day` (`YYYY-MM-DD`).
pub fn spent_on(records: &[Record], day: &str) -> u64 {
    records
        .iter()
        .filter(|r| r.at.starts_with(day))
        .map(|r| r.tokens)
        .sum()
}

/// What a pair of readings is expected to use: twice the mean of the last
/// readings, or [`FIRST_READING_TOKENS`] twice before any ran.
pub fn pair_estimate(records: &[Record]) -> u64 {
    let recent: Vec<u64> = records
        .iter()
        .rev()
        .take(10)
        .map(|r| r.tokens)
        .filter(|t| *t > 0)
        .collect();
    if recent.is_empty() {
        return 2 * FIRST_READING_TOKENS;
    }
    // Each record holds a pair already.
    recent.iter().sum::<u64>() / recent.len() as u64
}

/// The experiment to read a pull request with next: among the reviewer's
/// experiments still running (`(key, live results)`), the one with the
/// fewest paired results, then the fewest live results; never one this
/// pull request was already read with.
pub fn next_strategy(
    running: &[(String, f64)],
    paired: &BTreeMap<String, (u64, u64, u64)>,
    done_here: &BTreeSet<String>,
) -> Option<String> {
    running
        .iter()
        .filter(|(k, _)| !done_here.contains(k))
        .min_by(|a, b| {
            let pa = paired.get(&a.0).map(|t| t.0 + t.1 + t.2).unwrap_or(0);
            let pb = paired.get(&b.0).map(|t| t.0 + t.1 + t.2).unwrap_or(0);
            pa.cmp(&pb)
                .then(a.1.partial_cmp(&b.1).unwrap_or(std::cmp::Ordering::Equal))
                .then(a.0.cmp(&b.0))
        })
        .map(|(k, _)| k.clone())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn set(v: &[&str]) -> BTreeSet<String> {
        v.iter().map(|s| s.to_string()).collect()
    }

    fn ev(kind: RewardKind, pr: u64, path: &str) -> RewardEvent {
        let mut e = RewardEvent::new(
            "T",
            kind,
            super::super::event::AGENT_REVIEWER,
            "2026-11-02T10:00:00Z",
            &format!("{}#{pr}#{path}", kind.key()),
        )
        .with_repo("acme/web", pr)
        .with_detail(&format!("Something about it ({path})"));
        e.variant = "standard".into();
        e
    }

    #[test]
    fn it_is_off_by_default_and_the_cap_is_kept() {
        let s = Settings::from_item(None);
        assert!(!s.enabled);
        assert_eq!(s.daily_tokens, DEFAULT_DAILY_TOKENS);
        assert!(!s.may_spend(0, 1));
        assert_eq!(
            s.line(0),
            "Off. Experiments are judged on live results only."
        );
        let on = Settings {
            enabled: true,
            daily_tokens: 200_000,
        };
        assert!(on.may_spend(0, 120_000));
        assert!(on.may_spend(80_000, 120_000));
        // A pair that would pass the cap does not start.
        assert!(!on.may_spend(80_001, 120_000));
        assert!(!on.may_spend(u64::MAX, 1));
        assert_eq!(
            on.line(45_500),
            "On: up to 200,000 tokens a day; 45,500 used today."
        );
        // A saved cap above the most allowed is read as the most.
        let i: Item = [
            ("enabled".to_string(), Av::Bool(true)),
            ("daily_tokens".to_string(), Av::N("99000000".into())),
        ]
        .into();
        assert_eq!(Settings::from_item(Some(&i)).daily_tokens, MAX_DAILY_TOKENS);
    }

    #[test]
    fn the_body_is_checked() {
        let cur = Settings::default();
        let s = parse_body(
            &serde_json::json!({"enabled": true, "daily_tokens": 500000}),
            cur,
        )
        .unwrap();
        assert!(s.enabled);
        assert_eq!(s.daily_tokens, 500_000);
        assert!(parse_body(&serde_json::json!({"enabled": "yes"}), cur).is_err());
        assert!(parse_body(&serde_json::json!({"daily_tokens": 3_000_000}), cur).is_err());
        assert!(parse_body(&serde_json::json!({"daily_tokens": -1}), cur).is_err());
        assert_eq!(parse_body(&serde_json::json!({}), cur).unwrap(), cur);
    }

    #[test]
    fn outcomes_are_read_by_file_and_a_paired_reading_scores_against_them() {
        let events = vec![
            ev(RewardKind::FindingAccepted, 7, "src/pay.ts"),
            ev(RewardKind::FindingDismissed, 7, "src/style.css"),
            ev(RewardKind::FindingDismissed, 7, "src/pay.ts"),
            ev(RewardKind::FindingMissed, 7, "src/auth.ts"),
            ev(RewardKind::FindingAccepted, 8, "src/other.ts"),
        ];
        let o = outcomes_of(&events, "acme/web", 7);
        assert_eq!(o.acted, set(&["src/pay.ts"]));
        // A file people acted on is not noise, even with a dismissal there.
        assert_eq!(o.dismissed, set(&["src/style.css"]));
        assert_eq!(o.missed, set(&["src/auth.ts"]));
        let standard = set(&["src/pay.ts", "src/style.css"]);
        let caught_more = set(&["src/pay.ts", "src/auth.ts"]);
        let quieter_but_missed = set(&["src/readme.md"]);
        assert_eq!(score(&standard, &o), 0);
        assert_eq!(score(&caught_more, &o), 2);
        assert_eq!(compare(&caught_more, &standard, &o), "better");
        assert_eq!(compare(&quieter_but_missed, &standard, &o), "same");
        assert_eq!(compare(&set(&["src/style.css"]), &standard, &o), "worse");
        assert!(!outcomes_of(&events, "acme/web", 99).any());
    }

    #[test]
    fn records_round_trip_and_tally() {
        let r = Record {
            agent: "reviewer".into(),
            strategy: "model_stronger".into(),
            repo: "acme/web".into(),
            pr: 7,
            head: "abc".into(),
            at: "2026-12-01T10:00:00Z".into(),
            standard_files: set(&["a.ts"]),
            alt_files: set(&["a.ts", "b.ts"]),
            result: "better".into(),
            tokens: 90_000,
        };
        let back = Record::from_item(&r.to_item("T"));
        assert_eq!(back, r);
        let mut w = r.clone();
        w.result = "worse".into();
        w.at = "2026-12-02T10:00:00Z".into();
        let t = tally(&[r.clone(), w.clone(), r.clone()], "reviewer");
        assert_eq!(t["model_stronger"], (2, 1, 0));
        assert_eq!(spent_on(&[r.clone(), w.clone()], "2026-12-02"), 90_000);
        assert_eq!(pair_estimate(&[]), 2 * FIRST_READING_TOKENS);
        assert_eq!(pair_estimate(&[r, w]), 90_000);
    }

    #[test]
    fn the_next_experiment_is_the_one_with_the_fewest_paired_results() {
        let running = vec![
            ("evidence_first".to_string(), 5.0),
            ("model_stronger".to_string(), 2.0),
        ];
        let mut paired = BTreeMap::new();
        paired.insert("model_stronger".to_string(), (3, 0, 1));
        let none = BTreeSet::new();
        assert_eq!(
            next_strategy(&running, &paired, &none).as_deref(),
            Some("evidence_first")
        );
        let done = set(&["evidence_first"]);
        assert_eq!(
            next_strategy(&running, &paired, &done).as_deref(),
            Some("model_stronger")
        );
        assert_eq!(next_strategy(&[], &paired, &none), None);
        assert_eq!(group(1_234_567), "1,234,567");
        assert_eq!(group(12), "12");
    }
}
