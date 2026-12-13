//! What became of each of CoderHelm's review findings on a pull request:
//! raised, acknowledged by a person, followed by a change to the flagged
//! lines, verified fixed on a later head, or dismissed. Resolving a thread
//! alone never counts as fixed: only the reviewer finding the concern gone
//! at a later head does.
//!
//! One settings-table item per pull request (`pk` = team id, `sk` =
//! [`findings_sk`]), written by the reviewer each time it stores a review,
//! kept [`KEEP_SECS`] like the pull request's history.

use std::collections::BTreeMap;

use aws_sdk_dynamodb::types::AttributeValue;
use aws_sdk_dynamodb::Client as DynamoClient;
use serde::{Deserialize, Serialize};

pub const PREFIX: &str = "PRFINDINGS#";
pub const KEEP_SECS: i64 = 400 * 86_400;
/// Most findings kept per pull request.
pub const MAX_FINDINGS: usize = 300;

/// The sort key of a per-pull-request item: `<prefix>owner/repo#000318`.
pub fn pr_sk(prefix: &str, repo: &str, number: u64) -> String {
    format!("{prefix}{repo}#{number:06}")
}

pub fn findings_sk(repo: &str, number: u64) -> String {
    pr_sk(PREFIX, repo, number)
}

/// `p0` (blocking), `p1` (high) or `p2` (everything else).
pub fn tier(severity: &str) -> &'static str {
    match severity.to_ascii_lowercase().as_str() {
        "blocking" | "critical" => "p0",
        "high" => "p1",
        _ => "p2",
    }
}

/// Words of a title or a comment's first line, lower case, no punctuation.
pub fn words(text: &str) -> String {
    let first = text
        .lines()
        .map(str::trim)
        .find(|l| !l.is_empty() && !l.starts_with("<!--"))
        .unwrap_or("");
    first
        .split(|c: char| !c.is_alphanumeric())
        .filter(|w| !w.is_empty())
        .map(str::to_lowercase)
        .collect::<Vec<_>>()
        .join(" ")
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct FindingState {
    pub path: String,
    pub title: String,
    pub tier: String,
    pub raised_at: i64,
    pub head: String,
    pub acknowledged_at: i64,
    pub changed_at: i64,
    pub verified_at: i64,
    pub dismissed_at: i64,
    pub dismissed_why: String,
}

/// A pull request's findings, by key (`path:title words`).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct PrFindings {
    pub repo: String,
    pub number: u64,
    pub findings: BTreeMap<String, FindingState>,
    pub updated_at: i64,
}

/// A finding the reviewer raised on this head.
pub struct Raised<'a> {
    pub path: &'a str,
    pub title: &'a str,
    pub severity: &'a str,
}

/// The reviewer's judgment, at a new head, of one of its earlier threads.
pub struct Prior<'a> {
    pub path: &'a str,
    /// The thread's first comment.
    pub body: &'a str,
    /// `fixed`, `answered`, `accepted`, `gone` or `open`.
    pub status: &'a str,
    /// GitHub marks the thread outdated: its lines changed.
    pub outdated: bool,
    /// A person replied under it.
    pub replied: bool,
}

impl PrFindings {
    pub fn new(repo: &str, number: u64) -> PrFindings {
        PrFindings {
            repo: repo.to_string(),
            number,
            ..Default::default()
        }
    }

    /// The finding a thread is about: its title's words appear in the
    /// thread's first line as whole words; the longest such title wins, so
    /// "missing index" never takes "missing index on orders"'s thread.
    fn matching(&mut self, p: &Prior) -> Option<&mut FindingState> {
        let body = format!(" {} ", words(p.body));
        self.findings
            .values_mut()
            .filter(|f| f.path == p.path.trim())
            .filter(|f| !f.title.is_empty() && body.contains(&format!(" {} ", f.title)))
            .max_by_key(|f| f.title.len())
    }

    /// One stored review: earlier findings move on, new ones are raised.
    /// True when anything changed.
    pub fn apply_review(
        &mut self,
        head: &str,
        at: i64,
        raised: &[Raised],
        priors: &[Prior],
    ) -> bool {
        let mut changed = false;
        for p in priors {
            let Some(f) = self.matching(p) else { continue };
            let status = p.status.to_ascii_lowercase();
            if (p.replied || matches!(status.as_str(), "answered" | "accepted" | "fixed"))
                && f.acknowledged_at == 0
            {
                f.acknowledged_at = at;
                changed = true;
            }
            if (p.outdated || matches!(status.as_str(), "fixed" | "gone")) && f.changed_at == 0 {
                f.changed_at = at;
                changed = true;
            }
            if status == "fixed" && f.verified_at == 0 {
                f.verified_at = at;
                changed = true;
            }
            if status == "answered" && f.verified_at == 0 && f.dismissed_at == 0 {
                f.dismissed_at = at;
                f.dismissed_why = "answered by a person without a change".into();
                changed = true;
            }
        }
        for r in raised {
            let title = words(r.title);
            let key = format!("{}:{}", r.path.trim(), title);
            if self.findings.contains_key(&key) || self.findings.len() >= MAX_FINDINGS {
                continue;
            }
            self.findings.insert(
                key,
                FindingState {
                    path: r.path.trim().to_string(),
                    title,
                    tier: tier(r.severity).into(),
                    raised_at: at,
                    head: head.to_string(),
                    ..Default::default()
                },
            );
            changed = true;
        }
        if changed {
            self.updated_at = at;
        }
        changed
    }
}

/// Raised, acknowledged, changed, verified and dismissed counts, and the
/// raised count per tier, over findings raised in `[a, b]`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub struct Funnel {
    pub raised: usize,
    pub acknowledged: usize,
    pub changed: usize,
    pub verified: usize,
    pub dismissed: usize,
    pub p0: usize,
    pub p1: usize,
    pub p2: usize,
}

pub fn funnel<'a>(all: impl IntoIterator<Item = &'a PrFindings>, a: i64, b: i64) -> Funnel {
    let mut f = Funnel::default();
    for pr in all {
        for x in pr
            .findings
            .values()
            .filter(|x| x.raised_at > a && x.raised_at <= b)
        {
            f.raised += 1;
            f.acknowledged += (x.acknowledged_at > 0) as usize;
            f.changed += (x.changed_at > 0) as usize;
            f.verified += (x.verified_at > 0) as usize;
            f.dismissed += (x.dismissed_at > 0) as usize;
            match x.tier.as_str() {
                "p0" => f.p0 += 1,
                "p1" => f.p1 += 1,
                _ => f.p2 += 1,
            }
        }
    }
    f
}

// ─── Storage ────────────────────────────────────────────────────────────────

type Err = Box<dyn std::error::Error + Send + Sync>;

/// Read, change and write one pull request's findings under a version check.
pub async fn update(
    dynamo: &DynamoClient,
    table: &str,
    team_id: &str,
    repo: &str,
    number: u64,
    now: i64,
    f: impl Fn(&mut PrFindings) -> bool,
) -> Result<bool, Err> {
    for attempt in 0..crate::pr_ci::WRITE_TRIES {
        if attempt > 0 {
            tokio::time::sleep(crate::pr_ci::contention_wait(attempt - 1)).await;
        }
        let got = dynamo
            .get_item()
            .table_name(table)
            .key("pk", AttributeValue::S(team_id.into()))
            .key("sk", AttributeValue::S(findings_sk(repo, number)))
            .consistent_read(true)
            .send()
            .await?;
        let item = got.item();
        let version: i64 = item
            .and_then(|i| i.get("version"))
            .and_then(|v| v.as_n().ok())
            .and_then(|n| n.parse().ok())
            .unwrap_or(0);
        let mut doc: PrFindings = item
            .and_then(|i| i.get("doc"))
            .and_then(|v| v.as_s().ok())
            .and_then(|d| serde_json::from_str(d).ok())
            .unwrap_or_else(|| PrFindings::new(repo, number));
        if !f(&mut doc) {
            return Ok(false);
        }
        let mut put = dynamo
            .put_item()
            .table_name(table)
            .item("pk", AttributeValue::S(team_id.into()))
            .item("sk", AttributeValue::S(findings_sk(repo, number)))
            .item("doc", AttributeValue::S(serde_json::to_string(&doc)?))
            .item("version", AttributeValue::N((version + 1).to_string()))
            .item("ttl", AttributeValue::N((now + KEEP_SECS).to_string()));
        put = if version == 0 {
            put.condition_expression("attribute_not_exists(sk)")
        } else {
            put.condition_expression("version = :v")
                .expression_attribute_values(":v", AttributeValue::N(version.to_string()))
        };
        match put.send().await {
            Ok(_) => return Ok(true),
            Err(e) => {
                if !e
                    .as_service_error()
                    .is_some_and(|s| s.is_conditional_check_failed_exception())
                {
                    return Err(e.into());
                }
            }
        }
    }
    Err("findings record: too many concurrent writes".into())
}

/// Every findings record of a team among the items read.
pub fn from_items(team_id: &str, items: &[crate::pr_record::Item]) -> Vec<PrFindings> {
    items
        .iter()
        .filter(|i| i.get("pk").and_then(|v| v.as_s().ok()).map(String::as_str) == Some(team_id))
        .filter_map(|i| i.get("doc").and_then(|v| v.as_s().ok()))
        .filter_map(|d| serde_json::from_str(d).ok())
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_finding_moves_from_raised_to_verified_only_when_the_reviewer_finds_it_gone() {
        let mut f = PrFindings::new("acme/web", 318);
        assert!(f.apply_review(
            "a1",
            100,
            &[Raised {
                path: "cart/rounding.ts",
                title: "Totals round before tax",
                severity: "high"
            }],
            &[]
        ));
        let body = "**Totals round before tax.** The cart rounds each line.";
        // A person resolved the thread: acknowledged, not fixed.
        f.apply_review(
            "b2",
            200,
            &[],
            &[Prior {
                path: "cart/rounding.ts",
                body,
                status: "open",
                outdated: false,
                replied: true,
            }],
        );
        let s = f.findings.values().next().unwrap();
        assert!(s.acknowledged_at > 0 && s.verified_at == 0);
        // The lines changed and the reviewer found it fixed at the new head.
        f.apply_review(
            "c3",
            300,
            &[],
            &[Prior {
                path: "cart/rounding.ts",
                body,
                status: "fixed",
                outdated: true,
                replied: false,
            }],
        );
        let fun = funnel([&f], 0, 400);
        assert_eq!(
            (
                fun.raised,
                fun.acknowledged,
                fun.changed,
                fun.verified,
                fun.p1
            ),
            (1, 1, 1, 1, 1)
        );
    }

    #[test]
    fn a_thread_moves_the_finding_its_whole_title_names_the_longest_first() {
        let mut f = PrFindings::new("acme/web", 9);
        let r = [
            Raised {
                path: "db/schema.sql",
                title: "Missing index",
                severity: "high",
            },
            Raised {
                path: "db/schema.sql",
                title: "Missing index on orders",
                severity: "blocking",
            },
            Raised {
                path: "db/schema.sql",
                title: "Ink",
                severity: "low",
            },
        ];
        f.apply_review("a1", 100, &r, &[]);
        f.apply_review(
            "b2",
            200,
            &[],
            &[Prior {
                path: "db/schema.sql",
                body: "**Missing index on orders.** Reads scan the table; think about it.",
                status: "fixed",
                outdated: true,
                replied: false,
            }],
        );
        let by_title = |t: &str| {
            f.findings
                .values()
                .find(|x| x.title == t)
                .unwrap()
                .verified_at
        };
        assert_eq!(by_title("missing index on orders"), 200);
        assert_eq!(
            by_title("missing index"),
            0,
            "the shorter title is a different finding"
        );
        assert_eq!(
            by_title("ink"),
            0,
            "a title inside a longer word never matches"
        );
    }

    #[test]
    fn an_answer_without_a_change_is_a_dismissal_and_the_same_finding_isnt_raised_twice() {
        let mut f = PrFindings::new("acme/web", 7);
        let r = [Raised {
            path: "api/orders.rs",
            title: "Missing index on orders.created_at",
            severity: "blocking",
        }];
        f.apply_review("a1", 100, &r, &[]);
        assert!(
            !f.apply_review("a1", 110, &r, &[]),
            "raised again on the same key is the same finding"
        );
        f.apply_review(
            "b2",
            200,
            &[],
            &[Prior {
                path: "api/orders.rs",
                body: "Missing index on orders.created_at: ...",
                status: "answered",
                outdated: false,
                replied: true,
            }],
        );
        let fun = funnel([&f], 0, 400);
        assert_eq!((fun.dismissed, fun.verified, fun.p0), (1, 0, 1));
    }
}
