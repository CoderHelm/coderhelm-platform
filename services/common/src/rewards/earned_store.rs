//! Keeping and reading the earned-budget records, and the strategy board.
//!
//! Records on the settings table, under the team's own key:
//! * `REWARDSTAT#{agent}#{work}#{strategy}#{repo}`: a strategy's settled
//!   record in one repository for one kind of work (rebuilt from the clean
//!   events, never added to by hand);
//! * `REWARDFIRST#{hash}`: the first sight of a finding, so repeats score 0;
//! * `REWARDJUDGED#{hash}`: what a judge of another model family said about
//!   an "outdated" finding;
//! * `REWARDAUDIT#{week}#{unit}`: one independently checked result;
//! * `REWARDPROPOSAL#{agent}#{key}`: a proposed variant and its gate result;
//! * `REWARDRESCORE#v1`: the one-time re-scoring's progress;
//! * retirements and freezes are changes in the change log
//!   ([`super::changes`]) so they carry their evidence and can be undone.

use super::audit::Record;
use super::changes::{self, Change, State};
use super::earned::{self, Candidate, Freeze, Stats};
use super::store::Store;
use super::strategies::{Proposal, Strategy};
use aws_sdk_dynamodb::error::DisplayErrorContext;
use aws_sdk_dynamodb::types::AttributeValue;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};

pub const STAT_PREFIX: &str = "REWARDSTAT#";
pub const FIRST_PREFIX: &str = "REWARDFIRST#";
pub const JUDGED_PREFIX: &str = "REWARDJUDGED#";
pub const AUDIT_PREFIX: &str = "REWARDAUDIT#";
pub const PROPOSAL_PREFIX: &str = "REWARDPROPOSAL#";
type RowKey = (String, String, String, String);
type RowAcc = (Stats, u64, u64, u64, f64, u64, Plain);
type ArmCounters = BTreeMap<(String, String), BTreeMap<String, (u64, f64)>>;

pub const RESCORE_SK: &str = "REWARDRESCORE#v1";
pub const STATS_AT_SK: &str = "REWARDSTATS#built";

type Item = std::collections::HashMap<String, AttributeValue>;

fn s(v: &str) -> AttributeValue {
    AttributeValue::S(v.to_string())
}
fn n(v: f64) -> AttributeValue {
    AttributeValue::N(v.to_string())
}
fn gs(i: &Item, k: &str) -> String {
    i.get(k)
        .and_then(|v| v.as_s().ok())
        .cloned()
        .unwrap_or_default()
}
fn gf(i: &Item, k: &str) -> f64 {
    i.get(k)
        .and_then(|v| v.as_n().ok())
        .and_then(|v| v.parse().ok())
        .unwrap_or(0.0)
}

fn hash(text: &str, bytes: usize) -> String {
    Sha256::digest(text.as_bytes())
        .iter()
        .take(bytes)
        .map(|b| format!("{b:02x}"))
        .collect()
}

pub fn stat_sk(agent: &str, work: &str, strategy: &str, repo: &str) -> String {
    format!("{STAT_PREFIX}{agent}#{work}#{strategy}#{repo}")
}

/// Plain counts of a strategy's results, for people: how many settled, how
/// many of those landed well (merged and stayed, a finding acted on, an
/// answer used), and the tokens its results used. The allocator reads
/// [`Stats`]; the page reads these.
#[derive(Debug, Clone, Copy, PartialEq, Default)]
pub struct Plain {
    pub settled: u64,
    pub kept: u64,
    /// Tokens of the results (settled or provisional) whose tokens are known.
    pub tokens: u64,
    pub tokens_n: u64,
}

impl Plain {
    pub fn plus(&self, o: &Plain) -> Plain {
        Plain {
            settled: self.settled + o.settled,
            kept: self.kept + o.kept,
            tokens: self.tokens + o.tokens,
            tokens_n: self.tokens_n + o.tokens_n,
        }
    }

    /// The share of settled results that landed well; `None` with none.
    pub fn kept_rate(&self) -> Option<f64> {
        (self.settled > 0).then(|| self.kept as f64 / self.settled as f64)
    }

    /// Tokens one result used, on average; `None` when none is known.
    pub fn tokens_per_result(&self) -> Option<f64> {
        (self.tokens_n > 0).then(|| self.tokens as f64 / self.tokens_n as f64)
    }
}

/// One strategy's record in one repository for one kind of work.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct StatRow {
    pub agent: String,
    pub work: String,
    pub strategy: String,
    pub repo: String,
    pub stats: Stats,
    /// Tokens used by units that settled with value: how many, the fewest,
    /// the most. The brief's "similar work used" range comes from these.
    pub good: u64,
    pub tok_min: u64,
    pub tok_max: u64,
    /// What those good units cost in dollars and in tokens, so a budget in
    /// tokens can be stated in dollars from what the work really cost
    /// (cached reads included), not from a list price alone.
    pub good_usd: f64,
    pub good_tokens: u64,
    /// The same results counted plainly (see [`Plain`]).
    pub plain: Plain,
}

impl StatRow {
    fn to_item(&self, team: &str, at: &str) -> Item {
        Item::from([
            ("pk".into(), s(team)),
            (
                "sk".into(),
                s(&stat_sk(
                    &self.agent,
                    &self.work,
                    &self.strategy,
                    &self.repo,
                )),
            ),
            ("record_type".into(), s("reward_stat")),
            ("agent".into(), s(&self.agent)),
            ("work".into(), s(&self.work)),
            ("strategy".into(), s(&self.strategy)),
            ("repo".into(), s(&self.repo)),
            ("n".into(), n(self.stats.n)),
            ("value".into(), n(self.stats.value)),
            ("cost".into(), n(self.stats.cost)),
            ("value_sq".into(), n(self.stats.value_sq)),
            ("cost_sq".into(), n(self.stats.cost_sq)),
            ("value_cost".into(), n(self.stats.value_cost)),
            ("provisional".into(), n(self.stats.provisional)),
            ("good".into(), n(self.good as f64)),
            ("tok_min".into(), n(self.tok_min as f64)),
            ("tok_max".into(), n(self.tok_max as f64)),
            ("good_usd".into(), n(self.good_usd)),
            ("good_tokens".into(), n(self.good_tokens as f64)),
            ("settled_n".into(), n(self.plain.settled as f64)),
            ("kept_n".into(), n(self.plain.kept as f64)),
            ("tokens_sum".into(), n(self.plain.tokens as f64)),
            ("tokens_n".into(), n(self.plain.tokens_n as f64)),
            ("updated_at".into(), s(at)),
        ])
    }

    fn from_item(i: &Item) -> Self {
        Self {
            agent: gs(i, "agent"),
            work: gs(i, "work"),
            strategy: gs(i, "strategy"),
            repo: gs(i, "repo"),
            stats: Stats {
                n: gf(i, "n"),
                value: gf(i, "value"),
                cost: gf(i, "cost"),
                value_sq: gf(i, "value_sq"),
                cost_sq: gf(i, "cost_sq"),
                value_cost: gf(i, "value_cost"),
                provisional: gf(i, "provisional"),
            },
            good: gf(i, "good") as u64,
            tok_min: gf(i, "tok_min") as u64,
            tok_max: gf(i, "tok_max") as u64,
            good_usd: gf(i, "good_usd"),
            good_tokens: gf(i, "good_tokens") as u64,
            plain: Plain {
                settled: gf(i, "settled_n") as u64,
                kept: gf(i, "kept_n") as u64,
                tokens: gf(i, "tokens_sum") as u64,
                tokens_n: gf(i, "tokens_n") as u64,
            },
        }
    }
}

/// Rebuilds every strategy record from the units' results: each (agent,
/// work, strategy, repo) sums its provisional and settled units. A unit that
/// was handed back or is still pending adds nothing.
pub fn rows_from(results: &[super::ledger::UnitResult]) -> Vec<StatRow> {
    use super::ledger::State as U;
    let mut m: BTreeMap<RowKey, RowAcc> = BTreeMap::new();
    for r in results {
        let provisional = match r.settlement.state {
            U::Settled => false,
            U::Provisional => true,
            U::Pending | U::HandedBack => continue,
        };
        let slot = m
            .entry((
                r.agent.clone(),
                r.work.clone(),
                r.strategy.clone(),
                r.repo.clone(),
            ))
            .or_insert((Stats::default(), 0, u64::MAX, 0, 0.0, 0, Plain::default()));
        slot.0
            .add(r.settlement.value, r.settlement.cost_usd, provisional);
        if !provisional {
            slot.6.settled += 1;
            if r.settlement.value > 0.0 {
                slot.6.kept += 1;
            }
        }
        if r.settlement.tokens > 0 {
            slot.6.tokens += r.settlement.tokens;
            slot.6.tokens_n += 1;
        }
        // Only settled units with value say what a good result used.
        if !provisional && r.settlement.value > 0.0 && r.settlement.tokens > 0 {
            slot.1 += 1;
            slot.2 = slot.2.min(r.settlement.tokens);
            slot.3 = slot.3.max(r.settlement.tokens);
            slot.4 += r.settlement.cost_usd;
            slot.5 += r.settlement.tokens;
        }
    }
    m.into_iter()
        .map(
            |((agent, work, strategy, repo), (stats, good, lo, hi, usd, toks, plain))| StatRow {
                agent,
                work,
                strategy,
                repo,
                stats,
                good,
                tok_min: if good > 0 { lo } else { 0 },
                tok_max: hi,
                good_usd: usd,
                good_tokens: toks,
                plain,
            },
        )
        .collect()
}

/// A strategy's record for a repository and kind of work, and the team's
/// record for the same kind of work (the pool).
pub fn record_of(rows: &[StatRow], agent: &str, strategy: &str, repo: &str, work: &str) -> Stats {
    let mut mine = Stats::default();
    let mut team = Stats::default();
    for r in rows.iter().filter(|r| {
        r.agent == agent && r.strategy == strategy && (work.is_empty() || r.work == work)
    }) {
        team = team.plus(&r.stats);
        if r.repo == repo {
            mine = mine.plus(&r.stats);
        }
    }
    earned::pooled(&mine, &team)
}

/// The allocator's view of one agent in one repository for one kind of work:
/// each strategy's record there, pooled with the team's until the
/// repository has enough of its own.
pub fn candidates_for(
    rows: &[StatRow],
    agent: &str,
    strategies: &[Strategy],
    pulls: &BTreeMap<String, u64>,
    retired: &BTreeSet<String>,
    repo: &str,
    work: &str,
) -> Vec<Candidate> {
    strategies
        .iter()
        .map(|st| Candidate {
            key: st.key.clone(),
            pulls: pulls.get(&st.key).copied().unwrap_or(0),
            stats: record_of(rows, agent, &st.key, repo, work),
            retired: retired.contains(&st.key),
        })
        .collect()
}

/// The range of tokens similar successful work used in a repository (the
/// team's when the repository has too few): `None` under three results.
pub fn similar_range(rows: &[StatRow], agent: &str, repo: &str, work: &str) -> Option<(u64, u64)> {
    let pick = |own: bool| {
        rows.iter()
            .filter(|r| r.agent == agent && r.good > 0)
            .filter(|r| work.is_empty() || r.work == work)
            .filter(|r| !own || r.repo == repo)
            .fold((0u64, u64::MAX, 0u64), |(n, lo, hi), r| {
                (n + r.good, lo.min(r.tok_min), hi.max(r.tok_max))
            })
    };
    for own in [true, false] {
        let (n, lo, hi) = pick(own);
        if n >= 3 && lo <= hi {
            return Some((lo, hi));
        }
    }
    None
}

/// What a token of this work really cost in dollars, from the good units
/// that settled in the repository (the team's when it has too few): cost
/// over tokens, cached reads included. `None` under three good units.
pub fn usd_per_token_observed(
    rows: &[StatRow],
    agent: &str,
    repo: &str,
    work: &str,
) -> Option<f64> {
    for own in [true, false] {
        let (n, usd, toks) = rows
            .iter()
            .filter(|r| r.agent == agent && r.good > 0 && r.good_tokens > 0)
            .filter(|r| work.is_empty() || r.work == work)
            .filter(|r| !own || r.repo == repo)
            .fold((0u64, 0.0f64, 0u64), |(n, u, t), r| {
                (n + r.good, u + r.good_usd, t + r.good_tokens)
            });
        if n >= 3 && toks > 0 && usd > 0.0 {
            return Some(usd / toks as f64);
        }
    }
    None
}

/// What one unit of an agent's work usually costs the team, in dollars: the
/// mean of the units that settled with value, across its repositories and
/// kinds of work (cached reads included). `None` under three such units.
pub fn usual_usd(rows: &[StatRow], agent: &str) -> Option<f64> {
    let (n, usd) = rows
        .iter()
        .filter(|r| r.agent == agent && r.good > 0 && r.good_usd > 0.0)
        .fold((0u64, 0.0f64), |(n, u), r| (n + r.good, u + r.good_usd));
    (n >= 3).then(|| usd / n as f64)
}

/// Everything the other strategies of an agent have done, as one record: the
/// reference a strategy's budget factor is read against.
pub fn rest_of(cands: &[Candidate], key: &str) -> Stats {
    cands
        .iter()
        .filter(|c| c.key != key)
        .fold(Stats::default(), |acc, c| acc.plus(&c.stats))
}

/// The strategies a change log says are retired: the latest retirement of
/// each strategy that was not undone.
pub fn retired_from(states: &[(String, State)], agent: &str) -> BTreeSet<String> {
    let prefix = format!(
        "{}*#{}#{agent}:",
        changes::STATE_PREFIX,
        changes::KIND_RETIRE
    );
    states
        .iter()
        .filter(|(sk, st)| sk.starts_with(&prefix) && st.current == "retired" && !st.reverted)
        .map(|(sk, _)| sk[prefix.len()..].to_string())
        .collect()
}

/// Whether the change log says budgets are frozen.
pub fn frozen_from(states: &[(String, State)]) -> bool {
    let sk = changes::state_sk(changes::TEAM_REPO, changes::KIND_FREEZE, "all");
    states
        .iter()
        .any(|(k, st)| *k == sk && st.current == "frozen" && !st.reverted)
}

impl Store {
    async fn earned_get(&self, team: &str, sk: &str) -> Result<Option<Item>, String> {
        self.dynamo
            .get_item()
            .table_name(&self.table)
            .key("pk", s(team))
            .key("sk", s(sk))
            .send()
            .await
            .map(|r| r.item)
            .map_err(|e| DisplayErrorContext(e).to_string())
    }

    async fn earned_put(&self, item: Item) -> Result<(), String> {
        self.dynamo
            .put_item()
            .table_name(&self.table)
            .set_item(Some(item))
            .send()
            .await
            .map(|_| ())
            .map_err(|e| DisplayErrorContext(e).to_string())
    }

    /// Every strategy record of one agent (all repositories and kinds).
    pub async fn stat_rows(&self, team: &str, agent: &str) -> Result<Vec<StatRow>, String> {
        let items = self
            .query_prefix(team, &format!("{STAT_PREFIX}{agent}#"), None)
            .await?;
        Ok(items.iter().map(StatRow::from_item).collect())
    }

    /// Every strategy record of the team.
    pub async fn all_stat_rows(&self, team: &str) -> Result<Vec<StatRow>, String> {
        let items = self.query_prefix(team, STAT_PREFIX, None).await?;
        Ok(items.iter().map(StatRow::from_item).collect())
    }

    /// Replaces the team's strategy records with `rows` (idempotent: the same
    /// rows written again change nothing; records no longer in `rows` are
    /// removed).
    pub async fn put_stat_rows(&self, team: &str, rows: &[StatRow]) -> Result<usize, String> {
        let now = chrono::Utc::now().to_rfc3339();
        let existing: BTreeSet<String> = self
            .query_prefix(team, STAT_PREFIX, None)
            .await?
            .iter()
            .map(|i| gs(i, "sk"))
            .collect();
        let mut keep = BTreeSet::new();
        for r in rows {
            let item = r.to_item(team, &now);
            keep.insert(gs(&item, "sk"));
            self.earned_put(item).await?;
        }
        for sk in existing.difference(&keep) {
            self.dynamo
                .delete_item()
                .table_name(&self.table)
                .key("pk", s(team))
                .key("sk", s(sk))
                .send()
                .await
                .map_err(|e| DisplayErrorContext(e).to_string())?;
        }
        self.earned_put(Item::from([
            ("pk".into(), s(team)),
            ("sk".into(), s(STATS_AT_SK)),
            ("record_type".into(), s("reward_stats_built")),
            ("at".into(), s(&now)),
        ]))
        .await?;
        Ok(rows.len())
    }

    /// When the strategy records were last rebuilt.
    pub async fn stats_built_at(&self, team: &str) -> String {
        self.earned_get(team, STATS_AT_SK)
            .await
            .ok()
            .flatten()
            .map(|i| gs(&i, "at"))
            .unwrap_or_default()
    }

    /// The repeat rule's marker: `Ok(true)` when `owner` (the finding's own
    /// thread) holds the marker for `key`, taking it now or from an earlier
    /// try of the same finding, `Ok(false)` when another finding holds it (a
    /// repeat). A refused or failed write is an error, never a repeat.
    pub async fn claim_first(&self, team: &str, key: &str, owner: &str) -> Result<bool, String> {
        let ttl = chrono::Utc::now().timestamp() + super::event::KEEP_DAYS * 86_400;
        let r = self
            .dynamo
            .put_item()
            .table_name(&self.table)
            .item("pk", s(team))
            .item("sk", s(&format!("{FIRST_PREFIX}{}", hash(key, 16))))
            .item("record_type", s("reward_first"))
            .item("owner", s(owner))
            .item("ttl", AttributeValue::N(ttl.to_string()))
            .condition_expression("attribute_not_exists(sk) OR #o = :o")
            .expression_attribute_names("#o", "owner")
            .expression_attribute_values(":o", s(owner))
            .send()
            .await;
        match r {
            Ok(_) => Ok(true),
            Err(e)
                if e.as_service_error()
                    .is_some_and(|x| x.is_conditional_check_failed_exception()) =>
            {
                Ok(false)
            }
            Err(e) => Err(DisplayErrorContext(e).to_string()),
        }
    }

    /// True the first time `key` is seen, false after (or on an error): for
    /// once-a-week markers where skipping is the safe answer.
    pub async fn first_sight(&self, team: &str, key: &str) -> bool {
        let ttl = chrono::Utc::now().timestamp() + super::event::KEEP_DAYS * 86_400;
        self.dynamo
            .put_item()
            .table_name(&self.table)
            .item("pk", s(team))
            .item("sk", s(&format!("{FIRST_PREFIX}{}", hash(key, 16))))
            .item("record_type", s("reward_first"))
            .item("ttl", AttributeValue::N(ttl.to_string()))
            .condition_expression("attribute_not_exists(sk)")
            .send()
            .await
            .is_ok()
    }

    /// What a judge said about an event (by its sort key): `Some(true)` the
    /// change addressed the finding.
    pub async fn judged(&self, team: &str, event_sk: &str) -> Option<bool> {
        let item = self
            .earned_get(team, &format!("{JUDGED_PREFIX}{}", hash(event_sk, 16)))
            .await
            .ok()
            .flatten()?;
        item.get("addressed")
            .and_then(|v| v.as_bool().ok())
            .copied()
    }

    pub async fn put_judged(&self, team: &str, event_sk: &str, addressed: bool, model: &str) {
        let ttl = chrono::Utc::now().timestamp() + super::event::KEEP_DAYS * 86_400;
        let _ = self
            .earned_put(Item::from([
                ("pk".into(), s(team)),
                (
                    "sk".into(),
                    s(&format!("{JUDGED_PREFIX}{}", hash(event_sk, 16))),
                ),
                ("record_type".into(), s("reward_judged")),
                ("event_sk".into(), s(event_sk)),
                ("addressed".into(), AttributeValue::Bool(addressed)),
                ("model".into(), s(model)),
                ("ttl".into(), AttributeValue::N(ttl.to_string())),
            ]))
            .await;
    }

    /// Every judged outdated finding: event sort key to "addressed".
    pub async fn all_judged(&self, team: &str) -> Result<BTreeMap<String, bool>, String> {
        let items = self.query_prefix(team, JUDGED_PREFIX, None).await?;
        Ok(items
            .iter()
            .map(|i| {
                (
                    gs(i, "event_sk"),
                    i.get("addressed")
                        .and_then(|v| v.as_bool().ok())
                        .copied()
                        .unwrap_or(false),
                )
            })
            .collect())
    }

    /// Sets the credit of a stored event (the re-score's one write).
    pub async fn set_credit(&self, team: &str, event_sk: &str, credit: &str) -> Result<(), String> {
        let r = self
            .dynamo
            .update_item()
            .table_name(&self.table)
            .key("pk", s(team))
            .key("sk", s(event_sk))
            .condition_expression("attribute_exists(sk)");
        let r = if credit.is_empty() {
            r.update_expression("REMOVE #c")
        } else {
            r.update_expression("SET #c = :c")
                .expression_attribute_values(":c", s(credit))
        };
        r.expression_attribute_names("#c", "credit")
            .send()
            .await
            .map(|_| ())
            .map_err(|e| DisplayErrorContext(e).to_string())
    }

    // ── The independent check ──────────────────────────────────────────

    pub async fn put_audit(&self, team: &str, week: &str, rec: &Record) -> Result<(), String> {
        let ttl = chrono::Utc::now().timestamp() + 120 * 86_400;
        self.earned_put(Item::from([
            ("pk".into(), s(team)),
            (
                "sk".into(),
                s(&format!("{AUDIT_PREFIX}{week}#{}", rec.unit)),
            ),
            ("record_type".into(), s("reward_audit")),
            ("week".into(), s(week)),
            (
                "body".into(),
                s(&serde_json::to_string(rec).map_err(|e| e.to_string())?),
            ),
            ("ttl".into(), AttributeValue::N(ttl.to_string())),
        ]))
        .await
    }

    pub async fn audits(&self, team: &str) -> Result<Vec<Record>, String> {
        let items = self.query_prefix(team, AUDIT_PREFIX, None).await?;
        Ok(items
            .iter()
            .filter_map(|i| serde_json::from_str(&gs(i, "body")).ok())
            .collect())
    }

    // ── Retirement, freeze ─────────────────────────────────────────────

    /// Retires a strategy, with its evidence, as a change that an admin can
    /// undo. Returns false when it is already retired.
    pub async fn retire(
        &self,
        team: &str,
        agent: &str,
        key: &str,
        reason: &str,
        by: &str,
    ) -> Result<bool, String> {
        let states = self.states(team).await?;
        if retired_from(&states, agent).contains(key) {
            return Ok(false);
        }
        let c = Change {
            id: ulid::Ulid::new().to_string(),
            repo: changes::TEAM_REPO.into(),
            kind: changes::KIND_RETIRE.into(),
            key: format!("{agent}:{key}"),
            from: "active".into(),
            to: "retired".into(),
            reason: format!("{by}: {reason}"),
            at: chrono::Utc::now().to_rfc3339(),
            ..Default::default()
        };
        self.apply_change(team, &c).await?;
        Ok(true)
    }

    /// Records a freeze (or its lifting) in the change log.
    pub async fn set_freeze(&self, team: &str, f: &Freeze) -> Result<(), String> {
        let states = self.states(team).await?;
        let now_frozen = frozen_from(&states);
        if f.frozen == now_frozen {
            return Ok(());
        }
        let c = Change {
            id: ulid::Ulid::new().to_string(),
            repo: changes::TEAM_REPO.into(),
            kind: changes::KIND_FREEZE.into(),
            key: "all".into(),
            from: if now_frozen { "frozen" } else { "running" }.into(),
            to: if f.frozen { "frozen" } else { "running" }.into(),
            reason: if f.frozen {
                f.reason.clone()
            } else {
                "The independent check is back within tolerance".into()
            },
            at: chrono::Utc::now().to_rfc3339(),
            ..Default::default()
        };
        self.apply_change(team, &c).await
    }

    // ── The re-scoring's counters ──────────────────────────────────────

    /// Sets (never adds to) a strategy's per-signal counters, keeping its
    /// count of tries. `by_kind` maps a signal key to (count, shaped sum);
    /// signals not in it are set to zero.
    pub async fn set_arm_counters(
        &self,
        team: &str,
        agent: &str,
        arm: &str,
        by_kind: &BTreeMap<String, (u64, f64)>,
    ) -> Result<(), String> {
        let mut names = std::collections::HashMap::new();
        let mut values = std::collections::HashMap::new();
        let mut sets = vec![];
        for (i, k) in super::event::RewardKind::ALL.iter().enumerate() {
            let (cnt, sum) = by_kind.get(k.key()).copied().unwrap_or((0, 0.0));
            names.insert(format!("#n{i}"), format!("n_{}", k.key()));
            names.insert(format!("#s{i}"), format!("s_{}", k.key()));
            values.insert(format!(":n{i}"), n(cnt as f64));
            values.insert(format!(":s{i}"), n(sum));
            sets.push(format!("#n{i} = :n{i}, #s{i} = :s{i}"));
        }
        names.insert("#rt".into(), "record_type".into());
        names.insert("#ag".into(), "agent".into());
        names.insert("#arm".into(), "arm".into());
        values.insert(":rt".into(), s("reward_arm"));
        values.insert(":a".into(), s(agent));
        values.insert(":k".into(), s(arm));
        sets.push("#rt = :rt, #ag = :a, #arm = :k".into());
        self.dynamo
            .update_item()
            .table_name(&self.table)
            .key("pk", s(team))
            .key("sk", s(&super::store::arm_sk(agent, arm)))
            .update_expression(format!("SET {}", sets.join(", ")))
            .set_expression_attribute_names(Some(names))
            .set_expression_attribute_values(Some(values))
            .send()
            .await
            .map(|_| ())
            .map_err(|e| DisplayErrorContext(e).to_string())
    }

    /// Sets a repository's finding counters for a category (keeping its
    /// recent evidence lines).
    pub async fn set_category_counts(
        &self,
        team: &str,
        repo: &str,
        category: &str,
        accepted: u64,
        dismissed: u64,
        ignored: u64,
    ) -> Result<(), String> {
        self.dynamo
            .update_item()
            .table_name(&self.table)
            .key("pk", s(team))
            .key("sk", s(&super::store::cat_sk(repo, category)))
            .update_expression("SET accepted = :a, dismissed = :d, ignored = :i")
            .expression_attribute_values(":a", n(accepted as f64))
            .expression_attribute_values(":d", n(dismissed as f64))
            .expression_attribute_values(":i", n(ignored as f64))
            .condition_expression("attribute_exists(sk)")
            .send()
            .await
            .map(|_| ())
            .map_err(|e| DisplayErrorContext(e).to_string())
    }

    /// Removes a kept record by its sort key (an example or a lesson).
    pub async fn delete_record(&self, team: &str, sk: &str) -> Result<(), String> {
        self.dynamo
            .delete_item()
            .table_name(&self.table)
            .key("pk", s(team))
            .key("sk", s(sk))
            .send()
            .await
            .map(|_| ())
            .map_err(|e| DisplayErrorContext(e).to_string())
    }

    // ── Proposals ──────────────────────────────────────────────────────

    pub async fn put_proposal(&self, team: &str, p: &Proposal) -> Result<(), String> {
        self.earned_put(Item::from([
            ("pk".into(), s(team)),
            (
                "sk".into(),
                s(&format!("{PROPOSAL_PREFIX}{}#{}", p.agent, p.strategy.key)),
            ),
            ("record_type".into(), s("reward_proposal")),
            ("agent".into(), s(&p.agent)),
            (
                "body".into(),
                s(&serde_json::to_string(p).map_err(|e| e.to_string())?),
            ),
            ("status".into(), s(&p.status)),
        ]))
        .await
    }

    /// Variants in trial for an agent (the gate passed).
    pub async fn trial_strategies(&self, team: &str, agent: &str) -> Vec<Strategy> {
        self.query_prefix(team, &format!("{PROPOSAL_PREFIX}{agent}#"), None)
            .await
            .unwrap_or_default()
            .iter()
            .filter_map(|i| serde_json::from_str::<Proposal>(&gs(i, "body")).ok())
            .filter(|p| p.status == "trial")
            .map(|p| p.strategy)
            .collect()
    }

    pub async fn proposals(&self, team: &str) -> Vec<Proposal> {
        self.query_prefix(team, PROPOSAL_PREFIX, None)
            .await
            .unwrap_or_default()
            .iter()
            .filter_map(|i| serde_json::from_str::<Proposal>(&gs(i, "body")).ok())
            .collect()
    }

    // ── The re-scoring's progress ──────────────────────────────────────

    pub async fn rescore_progress(&self, team: &str) -> Value {
        self.earned_get(team, RESCORE_SK)
            .await
            .ok()
            .flatten()
            .and_then(|i| serde_json::from_str(&gs(&i, "body")).ok())
            .unwrap_or(Value::Null)
    }

    pub async fn put_rescore_progress(&self, team: &str, v: &Value) {
        let _ = self
            .earned_put(Item::from([
                ("pk".into(), s(team)),
                ("sk".into(), s(RESCORE_SK)),
                ("record_type".into(), s("reward_rescore")),
                ("body".into(), s(&v.to_string())),
            ]))
            .await;
    }
}

/// The per-signal counters a strategy's events add up to, counting only the
/// events that count: what `set_arm_counters` writes.
pub fn arm_counters(events: &[super::event::RewardEvent]) -> ArmCounters {
    let mut out: ArmCounters = BTreeMap::new();
    for e in events
        .iter()
        .filter(|e| e.counts() && !e.variant.is_empty())
    {
        let Some(k) = e.kind else { continue };
        let slot = out
            .entry((e.agent.clone(), e.variant.clone()))
            .or_default()
            .entry(k.key().to_string())
            .or_insert((0, 0.0));
        slot.0 += 1;
        slot.1 += super::score::shape(k, e.value);
    }
    out
}

/// The finding counters per repository and category from the events that
/// count.
pub fn category_counters(
    events: &[super::event::RewardEvent],
) -> BTreeMap<(String, String), (u64, u64, u64)> {
    use super::event::RewardKind::*;
    let mut out: BTreeMap<(String, String), (u64, u64, u64)> = BTreeMap::new();
    for e in events.iter().filter(|e| e.counts()) {
        let (Some(k), true, true) = (e.kind, !e.repo.is_empty(), !e.category.is_empty()) else {
            continue;
        };
        if !k.is_finding() {
            continue;
        }
        let slot = out.entry((e.repo.clone(), e.category.clone())).or_default();
        match k {
            FindingAccepted => slot.0 += 1,
            FindingDismissed => slot.1 += 1,
            _ => slot.2 += 1,
        }
    }
    out
}

// ── The strategy board ──────────────────────────────────────────────────

/// What the board needs to show one agent.
pub struct BoardInput<'a> {
    pub agent: &'a str,
    pub strategies: &'a [Strategy],
    pub rows: &'a [StatRow],
    pub pulls: &'a BTreeMap<String, u64>,
    pub retired: &'a BTreeSet<String>,
    pub pinned: Option<&'a str>,
    pub frozen: bool,
    /// The change log's last reason for each strategy (why it moved).
    pub why: &'a BTreeMap<String, String>,
}

/// One agent's board: each strategy's budget factor, how much of its work
/// was kept and the tokens a result used, settled and provisional counts,
/// and why it moved. The allocator's own ratio of value to cost is not on
/// it: people read the two numbers.
/// The chance a strategy's value per dollar beats the rest's, once it has
/// [`earned::MIN_TRIAL`] results and there is a rest to compare with.
pub fn chance_better(strategy: &Stats, rest: &Stats) -> Option<f64> {
    if strategy.n < earned::MIN_TRIAL || rest.n < 1.0 {
        return None;
    }
    let (a, b) = (strategy.estimate()?, rest.estimate()?);
    Some(earned::prob_better(&a, &b))
}

/// A strategy's standing in one word: `stopped` (retired), `too_early`
/// (fewer than [`earned::MIN_TRIAL`] results, or nothing to compare with),
/// `better` or `worse` (95% sure either way), or `no_clear_difference`.
pub fn verdict_of(retired: bool, all: &Stats, chance: Option<f64>) -> &'static str {
    if retired {
        return "stopped";
    }
    match chance {
        _ if all.n < earned::MIN_TRIAL => "too_early",
        None => "too_early",
        Some(p) if p >= 0.95 => "better",
        Some(p) if p <= 0.05 => "worse",
        Some(_) => "no_clear_difference",
    }
}

pub fn board(i: &BoardInput) -> Value {
    let cands = candidates_for(i.rows, i.agent, i.strategies, i.pulls, i.retired, "", "");
    let rows: Vec<Value> = i
        .strategies
        .iter()
        .map(|st| {
            let all = i
                .rows
                .iter()
                .filter(|r| r.agent == i.agent && r.strategy == st.key)
                .fold(Stats::default(), |a, r| a.plus(&r.stats));
            let rest = rest_of(&cands, &st.key);
            let factor = earned::multiplier(&all, &rest, i.frozen);
            let plain = i
                .rows
                .iter()
                .filter(|r| r.agent == i.agent && r.strategy == st.key)
                .fold(Plain::default(), |a, r| a.plus(&r.plain));
            let settled = (all.n - all.provisional).max(0.0);
            let retired = i.retired.contains(&st.key);
            let chance = chance_better(&all, &rest);
            json!({
                "key": st.key,
                "label": st.label,
                "proposed": st.proposed,
                "retired": i.retired.contains(&st.key),
                "pinned": i.pinned == Some(st.key.as_str()),
                "dimension": if st.dimension == "model" { "model" } else { "way" },
                "factor": factor,
                "settled": settled,
                "provisional": all.provisional,
                "tries": i.pulls.get(&st.key).copied().unwrap_or(0),
                "kept": plain.kept,
                "kept_of": plain.settled,
                "kept_rate": plain.kept_rate(),
                "tokens": plain.tokens,
                "tokens_per_result": plain.tokens_per_result().map(f64::round),
                "under_sampled": all.n < earned::MIN_TRIAL,
                "why": i.why.get(&st.key).cloned().unwrap_or_default(),
                // For people: how likely it beats the others, and that said
                // in one word (see [`verdict_of`]).
                "chance_better": chance.map(|p| (p * 1000.0).round() / 1000.0),
                "verdict": verdict_of(retired, &all, chance),
            })
        })
        .collect();
    json!({
        "agent": i.agent,
        "frozen": i.frozen,
        "strategies": rows,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::rewards::ledger::{Settlement, State as U, UnitResult};

    fn unit(agent: &str, strat: &str, repo: &str, v: f64, c: f64, st: U) -> UnitResult {
        UnitResult {
            unit: format!("run:{strat}{v}{c}"),
            agent: agent.into(),
            repo: repo.into(),
            strategy: strat.into(),
            work: "small".into(),
            settlement: Settlement {
                state: st,
                value: v,
                cost_usd: c,
                tokens: 400_000,
            },
        }
    }

    #[test]
    fn a_strategy_is_called_better_or_worse_only_with_enough_results() {
        let mut thin = Stats::default();
        for _ in 0..3 {
            thin.add(1.0, 1.0, false);
        }
        let mut good = Stats::default();
        let mut poor = Stats::default();
        for i in 0..30 {
            good.add(4.0 + (i % 3) as f64 * 0.1, 1.0, false);
            poor.add(0.5 + (i % 3) as f64 * 0.1, 1.0, false);
        }
        assert_eq!(chance_better(&thin, &poor), None);
        assert_eq!(verdict_of(false, &thin, None), "too_early");
        let p = chance_better(&good, &poor).unwrap();
        assert!(p > 0.95);
        assert_eq!(verdict_of(false, &good, Some(p)), "better");
        let q = chance_better(&poor, &good).unwrap();
        assert_eq!(verdict_of(false, &poor, Some(q)), "worse");
        assert_eq!(verdict_of(false, &good, Some(0.6)), "no_clear_difference");
        assert_eq!(verdict_of(true, &good, Some(p)), "stopped");
        assert_eq!(chance_better(&good, &Stats::default()), None);
    }

    #[test]
    fn rows_count_settled_and_provisional_but_never_pending_or_handed_back() {
        let r = rows_from(&[
            unit("coder", "a", "r", 1.0, 2.0, U::Settled),
            unit("coder", "a", "r", 0.5, 1.0, U::Provisional),
            unit("coder", "a", "r", 9.0, 1.0, U::Pending),
            unit("coder", "a", "r", -3.0, 5.0, U::HandedBack),
        ]);
        assert_eq!(r.len(), 1);
        assert_eq!(r[0].stats.n, 2.0);
        assert_eq!(r[0].stats.provisional, 1.0);
        assert!((r[0].stats.value - 1.5).abs() < 1e-9);
        assert!((r[0].stats.cost - 3.0).abs() < 1e-9);
    }

    #[test]
    fn a_repository_borrows_the_teams_record_until_it_has_its_own() {
        let mut units = vec![];
        for i in 0..30 {
            units.push(unit(
                "coder",
                "a",
                "other/repo",
                1.0 + (i % 2) as f64 * 0.2,
                1.0,
                U::Settled,
            ));
        }
        for _ in 0..3 {
            units.push(unit("coder", "a", "mine/repo", 2.0, 1.0, U::Settled));
        }
        let rows = rows_from(&units);
        let mine = record_of(&rows, "coder", "a", "mine/repo", "small");
        assert!((mine.n - earned::MIN_POOL).abs() < 1e-6);
        let alone = record_of(&rows, "coder", "a", "other/repo", "small");
        assert_eq!(alone.n, 30.0);
    }

    #[test]
    fn retirement_and_freeze_are_read_from_the_change_log_and_can_be_undone() {
        let retire_sk = changes::state_sk("*", changes::KIND_RETIRE, "coder:read_first");
        let on = State {
            current: "retired".into(),
            change_id: "c1".into(),
            reverted: false,
        };
        let states = vec![(retire_sk.clone(), on.clone())];
        assert!(retired_from(&states, "coder").contains("read_first"));
        assert!(retired_from(&states, "reviewer").is_empty());
        // Undone by an admin: the strategy is back.
        let undone = vec![(
            retire_sk,
            State {
                reverted: true,
                ..on
            },
        )];
        assert!(retired_from(&undone, "coder").is_empty());
        let fsk = changes::state_sk("*", changes::KIND_FREEZE, "all");
        let fr = State {
            current: "frozen".into(),
            change_id: "c2".into(),
            reverted: false,
        };
        assert!(frozen_from(&[(fsk.clone(), fr.clone())]));
        assert!(!frozen_from(&[(
            fsk,
            State {
                reverted: true,
                ..fr
            }
        )]));
    }

    #[test]
    fn the_board_shows_each_strategy_with_its_factor_and_counts() {
        let mut units = vec![];
        for i in 0..40 {
            let j = (i % 2) as f64 * 0.4 - 0.2;
            units.push(unit("coder", "good", "r", 2.0 + j, 1.0, U::Settled));
            units.push(unit("coder", "bad", "r", 0.1 + j, 1.0, U::Settled));
        }
        units.push(unit("coder", "new", "r", 1.0, 1.0, U::Provisional));
        let rows = rows_from(&units);
        let strategies: Vec<Strategy> = ["good", "bad", "new"]
            .iter()
            .map(|k| Strategy {
                key: k.to_string(),
                label: k.to_string(),
                addendum: String::new(),
                dimension: "prompt".into(),
                proposed: false,
            })
            .collect();
        let pulls = BTreeMap::new();
        let retired: BTreeSet<String> = ["bad".to_string()].into();
        let why = BTreeMap::new();
        let b = board(&BoardInput {
            agent: "coder",
            strategies: &strategies,
            rows: &rows,
            pulls: &pulls,
            retired: &retired,
            pinned: None,
            frozen: false,
            why: &why,
        });
        let list = b["strategies"].as_array().unwrap();
        let f = |k: &str| {
            list.iter()
                .find(|s| s["key"] == k)
                .map(|s| s["factor"].as_f64().unwrap())
                .unwrap()
        };
        assert!(f("good") > 1.5 && f("good") <= 2.0);
        assert!(f("bad") < 0.7 && f("bad") >= 0.5);
        assert_eq!(f("new"), 1.0);
        assert_eq!(list[1]["retired"], true);
        assert_eq!(list[2]["provisional"], 1.0);
        // Frozen: every factor is 1.
        let frozen = board(&BoardInput {
            frozen: true,
            agent: "coder",
            strategies: &strategies,
            rows: &rows,
            pulls: &pulls,
            retired: &retired,
            pinned: None,
            why: &why,
        });
        for s in frozen["strategies"].as_array().unwrap() {
            assert_eq!(s["factor"], 1.0);
        }
    }

    // ── The incident replays ───────────────────────────────────────────

    use crate::rewards::event::{RewardEvent, RewardKind, AGENT_CODER, AGENT_REVIEWER};
    use crate::rewards::ledger;
    use crate::rewards::score::Weights;

    fn rev_finding(strategy: &str, pr: u64, title: &str, i: usize, at: &str) -> RewardEvent {
        let mut e = RewardEvent::new(
            "T",
            RewardKind::FindingAccepted,
            AGENT_REVIEWER,
            at,
            &format!("fa#{strategy}#{pr}#{i}"),
        )
        .with_repo("acme/web", pr)
        .with_detail(&format!("{title} (src/a.rs)"))
        .with_source("worker:review");
        e.variant = strategy.into();
        e.review_sk = format!("REVIEW#acme/web#{pr:0>6}#{strategy}");
        e.cost_usd = 3.0;
        e.work = "small".into();
        e
    }

    fn coder_ev(
        kind: RewardKind,
        strategy: &str,
        run: &str,
        pr: u64,
        at: &str,
        cost: f64,
    ) -> RewardEvent {
        let mut e = RewardEvent::new("T", kind, AGENT_CODER, at, &format!("{}#{run}", kind.key()))
            .with_repo("acme/web", pr);
        e.variant = strategy.into();
        e.run_id = run.into();
        e.cost_usd = cost;
        e.work = "small".into();
        e
    }

    /// The reviewer self-credit shape from the audit: a strategy whose every
    /// credit is its own coder fixing its findings on CoderHelm's pull
    /// requests, the same finding again and again. Under the clean ledger
    /// none of it counts, so it earns no budget and cannot beat a strategy
    /// whose findings people acted on.
    #[test]
    fn the_reviewer_self_credit_shape_cannot_earn_budget() {
        let mut events = vec![];
        // "farm": 60 reviews on 60 CoderHelm-written PRs, 5 repeats each.
        for pr in 1..=60u64 {
            events.push(coder_ev(
                RewardKind::PrMergedUnchanged,
                "standard",
                &format!("run{pr}"),
                pr,
                "2026-10-01T00:00:00Z",
                1.0,
            ));
            for i in 0..5 {
                events.push(rev_finding(
                    "farm",
                    pr,
                    "Version goes backwards",
                    i,
                    "2026-11-01T00:00:00Z",
                ));
            }
        }
        // "honest": 60 reviews on people's PRs, one finding each, acted on,
        // at the same cost per review.
        for pr in 100..160u64 {
            events.push(rev_finding(
                "honest",
                pr,
                "Missing null check",
                0,
                "2026-11-01T00:00:00Z",
            ));
        }
        let w = Weights::defaults();
        let changes = ledger::rescore_history(&events, &Default::default());
        for c in &changes {
            if let Some(e) = events.iter_mut().find(|e| e.sk() == c.sk) {
                e.credit = c.credit.clone();
            }
        }
        // Every one of farm's events is zeroed: 60 self fixes and 240 repeats.
        let farm_counted = events
            .iter()
            .filter(|e| e.variant == "farm" && e.counts())
            .count();
        assert_eq!(farm_counted, 0);
        let results = ledger::unit_results(&events, &w, "2026-12-09T00:00:00Z");
        let rows = rows_from(&results);
        let strategies: Vec<Strategy> = ["farm", "honest"]
            .iter()
            .map(|k| Strategy {
                key: k.to_string(),
                label: k.to_string(),
                addendum: String::new(),
                dimension: "prompt".into(),
                proposed: false,
            })
            .collect();
        let none = BTreeMap::new();
        let cands = candidates_for(
            &rows,
            AGENT_REVIEWER,
            &strategies,
            &none,
            &BTreeSet::new(),
            "acme/web",
            "",
        );
        let farm = cands.iter().find(|c| c.key == "farm").unwrap();
        let honest = cands.iter().find(|c| c.key == "honest").unwrap();
        // Farm has no results at all, so no budget above the base.
        assert_eq!(farm.stats.n, 0.0);
        assert_eq!(
            earned::multiplier(&farm.stats, &rest_of(&cands, "farm"), false),
            1.0
        );
        assert!(honest.stats.n >= 60.0);
        assert!(earned::multiplier(&honest.stats, &rest_of(&cands, "honest"), false) >= 1.0);
    }

    /// The Dec 7 loop shape: a strategy that keeps a run going through many
    /// rounds ends with a lot of cost and little settled value. Per dollar it
    /// is the loser, its budget falls to the floor and it is retired.
    #[test]
    fn the_dec_7_loop_shape_loses_budget_and_is_retired() {
        let mut events = vec![];
        for i in 0..40u64 {
            // The loop: merged eventually, after $18 of rounds.
            let run = format!("loop{i}");
            events.push(coder_ev(
                RewardKind::PrMergedUnchanged,
                "loop",
                &run,
                200 + i,
                "2026-10-01T00:00:00Z",
                15.0 + (i % 5) as f64,
            ));
            events.push(coder_ev(
                RewardKind::PrStayed,
                "loop",
                &run,
                200 + i,
                "2026-10-15T00:00:00Z",
                15.0 + (i % 5) as f64,
            ));
            // The lean strategy: same value, $2.
            let run = format!("lean{i}");
            events.push(coder_ev(
                RewardKind::PrMergedUnchanged,
                "lean",
                &run,
                300 + i,
                "2026-10-01T00:00:00Z",
                1.5 + (i % 3) as f64 * 0.5,
            ));
            events.push(coder_ev(
                RewardKind::PrStayed,
                "lean",
                &run,
                300 + i,
                "2026-10-15T00:00:00Z",
                1.5 + (i % 3) as f64 * 0.5,
            ));
        }
        let results = ledger::unit_results(&events, &Weights::defaults(), "2026-12-09T00:00:00Z");
        let rows = rows_from(&results);
        let strategies: Vec<Strategy> = ["loop", "lean"]
            .iter()
            .map(|k| Strategy {
                key: k.to_string(),
                label: k.to_string(),
                addendum: String::new(),
                dimension: "prompt".into(),
                proposed: false,
            })
            .collect();
        let none = BTreeMap::new();
        let cands = candidates_for(
            &rows,
            AGENT_CODER,
            &strategies,
            &none,
            &BTreeSet::new(),
            "acme/web",
            "",
        );
        let lp = cands.iter().find(|c| c.key == "loop").unwrap();
        assert!(earned::multiplier(&lp.stats, &rest_of(&cands, "loop"), false) < 0.6);
        let r = earned::retirements(&cands, None);
        assert_eq!(
            r.iter().map(|x| x.key.as_str()).collect::<Vec<_>>(),
            vec!["loop"]
        );
    }
}
