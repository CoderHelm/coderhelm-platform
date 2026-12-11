//! Navigator's suggestions: what to do next, why, and the one action that does it.
//!
//! Every suggestion is derived from facts and carries its evidence. Kinds:
//!
//! | Kind | Offered when | Primary action |
//! | --- | --- | --- |
//! | `stuck` | an item is stuck (`navigator_stuck`) and there is a fix | the stuck item's action (retry, answer, plan, split) |
//! | `unblock` | a pull request waits for review and someone with history on its files can be asked | `ask_review` |
//! | `move_out` | the forecast says an item will not make the sprint | `move_out` |
//! | `order` | the files say one item must follow another, or two items change the same file | `add_rule` |
//! | `parallel` | startable items share no file, import hop or table | `start` |
//! | `plan_more` | the ticket lacks what a plan needs, a plan has open questions, or items have no plan yet so their order is unknown | `plan` |
//! | `give_to_coderhelm` | the For you fit checklist says good fit, and the files named are ones CoderHelm changed cleanly before | `give` |
//!
//! **Stable.** An id is a hash of the kind, the keys and a fingerprint of
//! the facts the suggestion rests on ([`fingerprint`]): the same facts give
//! the same id, and a changed fact gives a new one. Times that only grow
//! (how long it has been stuck) are not part of the fingerprint. "Not now"
//! stores the pair (id, fingerprint) in the engine's `dismissed`; the
//! suggestion stays hidden while that pair holds and comes back when the
//! facts change.
//!
//! **Identity.** A suggestion is never offered as the viewer's action on a
//! ticket that is another person's: Jira-touching actions (`give`, `plan`,
//! `start`, `split`, `move_out`, `retry`, `answer`) are offered only when the
//! viewer is the ticket's person by a proven link, or the ticket has no
//! person and the viewer has a proven link. For someone else's ticket the
//! only action is `nudge`, a note to that person. [`authorize`] checks the
//! same rule again when a suggestion is accepted.
//!
//! **Order.** Stuck work first (longest first), then unblocking, orders and
//! parallel starts, then planning and giving. Within a kind, more items
//! helped and more days stuck rank higher. Ties break by id, so the list
//! never reshuffles between reads.

use std::collections::{BTreeMap, BTreeSet};

use serde_json::json;
use sha2::{Digest, Sha256};

use crate::course_facts::{AssigneeKind, Board, Extras, ItemFacts, PrFacts, Stage};
use crate::course_infer::{analyze, Inference};
use crate::course_model::{
    Condition, CourseBrain, CourseFacts, Evidence, ProposedRule, RuleKind, Stuck, SuggestedAction,
    Suggestion,
};
use crate::course_stuck::{detect, human, may_act, StuckDetail};
use crate::foryou::{self, Band};

/// Most suggestions returned.
pub const MAX_SUGGESTIONS: usize = 12;
/// A reviewer counts as having history on a file for this long.
pub const REVIEW_RECENT_DAYS: i64 = 90;
const DAY: i64 = 86_400;

fn sorted(v: &[String]) -> Vec<String> {
    let mut v = v.to_vec();
    v.sort();
    v.dedup();
    v
}

/// A hash of the facts a suggestion rests on.
pub fn fingerprint(parts: &[&str]) -> String {
    let mut h = Sha256::new();
    for p in parts {
        h.update(p.as_bytes());
        h.update([0x1f]);
    }
    hex::encode(&h.finalize()[..8])
}

/// The id: stable for the same kind, keys and facts.
pub fn id_of(kind: &str, keys: &[String], fingerprint: &str) -> String {
    let mut h = Sha256::new();
    h.update(kind.as_bytes());
    for k in sorted(keys) {
        h.update([0x1f]);
        h.update(k.as_bytes());
    }
    h.update([0x1e]);
    h.update(fingerprint.as_bytes());
    format!("sg_{}", hex::encode(&h.finalize()[..6]))
}

/// What the viewer may do about a ticket that is someone else's, and what
/// they may not, in one place.
fn actionable(facts: &Board, i: &ItemFacts) -> bool {
    may_act(i, facts.viewer.as_ref())
}

// ── Who to ask to review ───────────────────────────────────────────────────

/// The person chosen to review, with the lines that justify it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReviewerChoice {
    pub login: String,
    pub evidence: Vec<Evidence>,
    /// One sentence for the reason.
    pub line: String,
}

/// Who to ask to review a pull request: among people who reviewed its files
/// in the last [`REVIEW_RECENT_DAYS`] days, not its author and not already
/// asked, the one with the fewest reviews waiting; a tie goes to who
/// reviewed those files most recently. `None` when no one has that history:
/// nobody is picked by guess.
pub fn choose_reviewer(facts: &Board, pr: &PrFacts, now: i64) -> Option<ReviewerChoice> {
    let files: BTreeSet<&str> = pr.files.iter().map(String::as_str).collect();
    if files.is_empty() {
        return None;
    }
    let asked: BTreeSet<String> = pr
        .requested
        .iter()
        .map(|r| r.to_ascii_lowercase())
        .collect();
    let bot = |l: &str| l.contains("[bot]") || l.contains("coderhelm");
    struct Cand<'a> {
        login: &'a str,
        waiting: u32,
        last: i64,
        file: &'a str,
        number: u64,
        repo: &'a str,
    }
    let mut cands: Vec<Cand> = Vec::new();
    for c in &facts.reviewers {
        let l = c.login.to_ascii_lowercase();
        if l.is_empty() || bot(&l) || l == pr.author.to_ascii_lowercase() || asked.contains(&l) {
            continue;
        }
        let best = c
            .reviewed
            .iter()
            .filter(|r| {
                r.repo.eq_ignore_ascii_case(&pr.repo)
                    && files.contains(r.path.as_str())
                    && now - r.at <= REVIEW_RECENT_DAYS * DAY
            })
            .max_by_key(|r| r.at);
        if let Some(r) = best {
            cands.push(Cand {
                login: &c.login,
                waiting: c.waiting,
                last: r.at,
                file: &r.path,
                number: r.pr,
                repo: &r.repo,
            });
        }
    }
    cands.sort_by(|a, b| {
        a.waiting
            .cmp(&b.waiting)
            .then(b.last.cmp(&a.last))
            .then(a.login.cmp(b.login))
    });
    let top = cands.first()?;
    let mut evidence = vec![Evidence {
        text: format!(
            "{} reviewed {} in {}#{} {} ago",
            top.login,
            top.file,
            top.repo,
            top.number,
            human(now - top.last)
        ),
        repo: Some(top.repo.to_string()),
        path: Some(top.file.to_string()),
        line: None,
    }];
    let others: Vec<String> = cands
        .iter()
        .skip(1)
        .take(3)
        .map(|c| format!("{} has {}", c.login, c.waiting))
        .collect();
    evidence.push(Evidence {
        text: if others.is_empty() {
            format!(
                "{} has {} review{} waiting; no one else has recent history on these files",
                top.login,
                top.waiting,
                if top.waiting == 1 { "" } else { "s" }
            )
        } else {
            format!(
                "{} has {} review{} waiting ({})",
                top.login,
                top.waiting,
                if top.waiting == 1 { "" } else { "s" },
                others.join(", ")
            )
        },
        ..Default::default()
    });
    let line = format!(
        "{} reviewed {} last ({} ago) and has {} review{} waiting.",
        top.login,
        top.file,
        human(now - top.last),
        top.waiting,
        if top.waiting == 1 { "" } else { "s" }
    );
    Some(ReviewerChoice {
        login: top.login.to_string(),
        evidence,
        line,
    })
}

// ── Building suggestions ───────────────────────────────────────────────────

struct Draft {
    kind: &'static str,
    text: String,
    why: String,
    evidence: Vec<Evidence>,
    keys: Vec<String>,
    action: SuggestedAction,
    fingerprint: String,
    score: i64,
}

impl Draft {
    fn finish(self) -> (i64, Suggestion) {
        let id = id_of(self.kind, &self.keys, &self.fingerprint);
        (
            self.score,
            Suggestion {
                id,
                kind: self.kind.into(),
                text: self.text,
                why: self.why,
                evidence: self.evidence,
                keys: self.keys,
                action: self.action,
                fingerprint: self.fingerprint,
            },
        )
    }
}

/// The most files a conflict names; its reason has the whole count.
const CONFLICT_FILES: usize = 20;

fn why_of(ev: &[Evidence]) -> String {
    ev.iter()
        .take(2)
        .map(|e| e.text.trim_end_matches('.').to_string())
        .collect::<Vec<_>>()
        .join(". ")
        + "."
}

fn rule_words(r: &ProposedRule) -> String {
    let obj = r.object.clone().unwrap_or_default();
    match (r.kind, r.condition) {
        (RuleKind::StartAfter, _) => format!("Start {} after {obj} merges", r.subject),
        (RuleKind::DeployAfter, Some(Condition::OnStaging)) => {
            format!("Deploy {} after {obj} is on staging", r.subject)
        }
        (RuleKind::DeployAfter, _) => {
            format!("Deploy {} after {obj} is in production", r.subject)
        }
        (RuleKind::AfterSprintOut, _) => {
            format!("Do {} after the rest of the sprint is out", r.subject)
        }
        (RuleKind::ParallelWith, _) => format!("Run {} and {obj} in parallel", r.subject),
    }
}

fn rule_payload(facts: &Board, r: &ProposedRule) -> serde_json::Value {
    let subject = facts.items.iter().find(|i| i.key == r.subject);
    json!({
        "subject": r.subject,
        "kind": r.kind,
        "object": r.object,
        "condition": r.condition,
        // The Jira "blocks" link is written only when the viewer may act on
        // the ticket; otherwise the rule is kept here and says so.
        "jira_link": subject.is_some_and(|s| actionable(facts, s)),
    })
}

fn item<'a>(facts: &'a Board, key: &str) -> Option<&'a ItemFacts> {
    facts.items.iter().find(|i| i.key == key)
}

fn startable(facts: &Board, i: &ItemFacts) -> bool {
    i.stage == Stage::Ready
        && i.run.is_none()
        && i.prs.is_empty()
        && !facts.rules.iter().any(|r| {
            r.binding
                && r.subject == i.key
                && matches!(r.kind, RuleKind::StartAfter | RuleKind::DeployAfter)
                && !r.met
        })
}

fn stuck_draft(facts: &Board, s: &StuckDetail, now: i64) -> Option<Draft> {
    let a = s.action.clone()?;
    if s.kind == "blocked_on_stuck" {
        // Shown as the chain on the item; the root already has its own.
        return None;
    }
    let kind = match a.kind.as_str() {
        "ask_review" => "unblock",
        "move_out" => "move_out",
        _ => "stuck",
    };
    let days = ((now - s.since).max(0) / DAY).min(20);
    let helped = facts
        .rules
        .iter()
        .filter(|r| r.binding && r.object.as_deref() == Some(s.key.as_str()))
        .count() as i64;
    let base = match kind {
        "unblock" => 85,
        "move_out" => 60,
        _ => 90,
    };
    let text = match kind {
        "unblock" => format!("{} on {}", a.label, s.key),
        "move_out" => format!("Move {} out of the sprint", s.key),
        _ => format!("{} for {}", a.label, s.key),
    };
    // What the facts say, not how long it has been: the clock is left out.
    let fp = fingerprint(&[
        &s.kind,
        &s.key,
        &a.kind,
        &a.payload.to_string(),
        &s.evidence.len().to_string(),
    ]);
    Some(Draft {
        kind,
        text,
        why: s.reason.clone(),
        evidence: s.evidence.clone(),
        keys: vec![s.key.clone()],
        action: a,
        fingerprint: fp,
        score: base * 100 + days * 10 + helped * 25,
    })
}

fn order_drafts(facts: &Board, inf: &Inference, out: &mut Vec<Draft>) {
    for r in inf
        .rules
        .iter()
        .filter(|r| r.kind != RuleKind::ParallelWith)
    {
        let mut keys = vec![r.subject.clone()];
        keys.extend(r.object.clone());
        let ev = r.evidence.clone();
        let fp = fingerprint(&[
            &format!("{:?}", r.kind),
            &r.subject,
            r.object.as_deref().unwrap_or(""),
            &ev.iter()
                .map(|e| e.text.as_str())
                .collect::<Vec<_>>()
                .join("|"),
        ]);
        let waiting = facts
            .rules
            .iter()
            .filter(|x| x.binding && x.object.as_deref() == Some(r.subject.as_str()))
            .count() as i64;
        out.push(Draft {
            kind: "order",
            text: rule_words(r),
            why: why_of(&ev),
            evidence: ev,
            keys,
            action: SuggestedAction {
                kind: "add_rule".into(),
                label: "Add this rule".into(),
                payload: rule_payload(facts, r),
            },
            fingerprint: fp,
            score: 7_000 + waiting * 25,
        });
    }
    for c in &inf.conflicts {
        let second = if c.first == c.a { &c.b } else { &c.a };
        let rule = ProposedRule {
            subject: second.clone(),
            kind: RuleKind::StartAfter,
            object: Some(c.first.clone()),
            condition: Some(Condition::Merged),
            evidence: c.evidence.clone(),
        };
        let files: Vec<&str> = c.files.iter().map(|f| f.path.as_str()).collect();
        let fp = fingerprint(&["conflict", &c.a, &c.b, &files.join("|"), &c.first]);
        out.push(Draft {
            kind: "order",
            // The tickets and which goes first; the files are the evidence.
            text: format!("Do {} before {second}", c.first),
            why: match files.as_slice() {
                [one] => format!("Both change {one}."),
                _ => format!("Both change the same {} files.", files.len()),
            },
            evidence: c
                .files
                .iter()
                .take(CONFLICT_FILES)
                .map(|f| Evidence {
                    text: f.path.clone(),
                    repo: Some(f.repo.clone()).filter(|r| !r.is_empty()),
                    path: Some(f.path.clone()),
                    line: None,
                })
                .collect(),
            keys: vec![c.a.clone(), c.b.clone()],
            action: SuggestedAction {
                kind: "add_rule".into(),
                label: format!("Do {} first", c.first),
                payload: rule_payload(facts, &rule),
            },
            fingerprint: fp,
            score: 7_500,
        });
    }
}

/// Two items on one journey of the app map, with the order to work them in.
fn sequence_drafts(facts: &Board, inf: &Inference, out: &mut Vec<Draft>) {
    for q in &inf.sequences {
        let second = if q.first == q.a { &q.b } else { &q.a };
        if facts.rules.iter().any(|r| {
            (r.subject == q.a && r.object.as_deref() == Some(q.b.as_str()))
                || (r.subject == q.b && r.object.as_deref() == Some(q.a.as_str()))
        }) {
            continue;
        }
        let rule = ProposedRule {
            subject: second.clone(),
            kind: RuleKind::StartAfter,
            object: Some(q.first.clone()),
            condition: Some(Condition::Merged),
            evidence: q.evidence.clone(),
        };
        let fp = fingerprint(&[
            "sequence",
            &q.a,
            &q.b,
            &q.journey,
            &q.first,
            &q.evidence
                .iter()
                .map(|e| e.text.as_str())
                .collect::<Vec<_>>()
                .join("|"),
        ]);
        out.push(Draft {
            kind: "order",
            text: format!(
                "{} and {} both touch the {} journey: work in sequence, {} first",
                q.a, q.b, q.journey, q.first
            ),
            why: why_of(&q.evidence),
            evidence: q.evidence.clone(),
            keys: vec![q.a.clone(), q.b.clone()],
            action: SuggestedAction {
                kind: "add_rule".into(),
                label: format!("Do {} first", q.first),
                payload: rule_payload(facts, &rule),
            },
            fingerprint: fp,
            score: 7_200,
        });
    }
}

fn parallel_drafts(facts: &Board, inf: &Inference, out: &mut Vec<Draft>) {
    // Pairs shown independent, among items that can start now and are the
    // viewer's to start.
    let ok: BTreeSet<&str> = facts
        .items
        .iter()
        .filter(|i| startable(facts, i) && actionable(facts, i))
        .map(|i| i.key.as_str())
        .collect();
    let mut edges: BTreeMap<&str, BTreeSet<&str>> = BTreeMap::new();
    let mut proof: BTreeMap<(&str, &str), &ProposedRule> = BTreeMap::new();
    for r in inf
        .rules
        .iter()
        .filter(|r| r.kind == RuleKind::ParallelWith)
    {
        let (Some(o), s) = (r.object.as_deref(), r.subject.as_str()) else {
            continue;
        };
        if ok.contains(s) && ok.contains(o) {
            edges.entry(s).or_default().insert(o);
            edges.entry(o).or_default().insert(s);
            proof.insert((s, o), r);
        }
    }
    let mut used: BTreeSet<&str> = BTreeSet::new();
    for &start in edges.keys() {
        if used.contains(start) {
            continue;
        }
        let mut group = vec![start];
        for &cand in edges[start].iter() {
            if !used.contains(cand) && group.iter().all(|g| edges[g].contains(cand)) {
                group.push(cand);
            }
        }
        if group.len() < 2 {
            continue;
        }
        group.sort();
        used.extend(group.iter().copied());
        let mut ev = Vec::new();
        for w in group.windows(2) {
            let r = proof
                .get(&(w[0], w[1]))
                .or_else(|| proof.get(&(w[1], w[0])));
            if let Some(r) = r {
                ev.extend(r.evidence.iter().take(2).cloned());
            }
        }
        ev.truncate(6);
        let keys: Vec<String> = group.iter().map(|k| k.to_string()).collect();
        let fp = fingerprint(&[
            &keys.join("|"),
            &ev.iter()
                .map(|e| e.text.as_str())
                .collect::<Vec<_>>()
                .join("|"),
        ]);
        let names = match keys.as_slice() {
            [a, b] => format!("{a} and {b}"),
            [rest @ .., last] => format!("{} and {last}", rest.join(", ")),
            [] => String::new(),
        };
        out.push(Draft {
            kind: "parallel",
            text: format!("Run {names} in parallel"),
            why: "They share no file, no import one step away and no table.".into(),
            evidence: ev,
            keys: keys.clone(),
            action: SuggestedAction {
                kind: "start".into(),
                label: format!("Start {}", if keys.len() == 2 { "both" } else { "all" }),
                payload: json!({"tickets": keys}),
            },
            fingerprint: fp,
            score: 5_000 + keys.len() as i64 * 20,
        });
    }
}

fn clean_files_of(facts: &Board, i: &ItemFacts) -> Vec<String> {
    let named = foryou::named_files(&i.description);
    named
        .iter()
        .filter(|n| {
            i.repos
                .iter()
                .any(|r| facts.history.clean_files.contains(&format!("{r}:{n}")))
                || facts.history.clean_files.iter().any(|c| {
                    c.split_once(':').is_some_and(|(r, p)| {
                        i.repos.iter().any(|x| x == r) && p.ends_with(n.as_str())
                    })
                })
        })
        .cloned()
        .collect()
}

fn ticket_drafts(
    facts: &Board,
    inf: &Inference,
    stuck_keys: &BTreeSet<String>,
    out: &mut Vec<Draft>,
) {
    for i in &facts.items {
        if stuck_keys.contains(&i.key)
            || !matches!(i.stage, Stage::ToPlan | Stage::Ready)
            || !i.prs.is_empty()
            || i.run
                .as_ref()
                .is_some_and(|r| !matches!(r.state.as_str(), "failed" | "closed" | "cancelled"))
            || !actionable(facts, i)
        {
            continue;
        }
        let fit = foryou::fit(&i.ticket_facts());
        if fit.excluded.is_some() {
            continue;
        }
        let missing: Vec<&String> = fit.missing.iter().collect();
        let open_q = &i.plan.open_questions;
        if fit.band == Band::Good
            && i.assignee.kind != AssigneeKind::Coderhelm
            && i.jira_category == "new"
        {
            let clean = clean_files_of(facts, i);
            if clean.is_empty() {
                continue;
            }
            let mut ev: Vec<Evidence> = fit
                .why
                .iter()
                .map(|w| Evidence {
                    text: w.clone(),
                    ..Default::default()
                })
                .collect();
            for f in &clean {
                ev.push(Evidence {
                    text: format!(
                        "CoderHelm has changed {f} before, and a person merged it with no changes requested"
                    ),
                    repo: i.repos.first().cloned(),
                    path: Some(f.clone()),
                    line: None,
                });
            }
            let fp = fingerprint(&["give", &i.key, fit.band.label(), &clean.join("|")]);
            out.push(Draft {
                kind: "give_to_coderhelm",
                text: format!("Give {} to CoderHelm", i.key),
                why: why_of(&ev),
                evidence: ev,
                keys: vec![i.key.clone()],
                action: SuggestedAction {
                    kind: "give".into(),
                    label: "Give to CoderHelm".into(),
                    payload: json!({"ticket": i.key}),
                },
                fingerprint: fp,
                score: 4_000 + clean.len() as i64 * 30,
            });
        } else if (fit.band == Band::Maybe && !missing.is_empty()) || !open_q.is_empty() {
            let mut ev: Vec<Evidence> = missing
                .iter()
                .map(|m| Evidence {
                    text: (*m).clone(),
                    ..Default::default()
                })
                .collect();
            for q in open_q {
                ev.push(Evidence {
                    text: format!("The plan still asks: {q}"),
                    ..Default::default()
                });
            }
            let fp = fingerprint(&[
                "plan_more",
                &i.key,
                &missing
                    .iter()
                    .map(|m| m.as_str())
                    .collect::<Vec<_>>()
                    .join("|"),
                &open_q.join("|"),
            ]);
            out.push(Draft {
                kind: "plan_more",
                text: if open_q.is_empty() {
                    format!("Plan {} more before it starts", i.key)
                } else {
                    format!("Settle the open questions in {}'s plan", i.key)
                },
                why: why_of(&ev),
                evidence: ev,
                keys: vec![i.key.clone()],
                action: SuggestedAction {
                    kind: "plan".into(),
                    label: "Draft a plan".into(),
                    payload: json!({"ticket": i.key}),
                },
                fingerprint: fp,
                score: 3_500,
            });
        }
    }
    // Items with nothing read: their order is not known.
    let unknown: Vec<&String> = inf
        .unplanned
        .iter()
        .filter(|k| {
            item(facts, k).is_some_and(|i| {
                actionable(facts, i)
                    && matches!(i.stage, Stage::ToPlan | Stage::Ready)
                    && !stuck_keys.contains(&i.key)
            })
        })
        .collect();
    if unknown.len() >= 2 {
        let keys: Vec<String> = unknown.iter().map(|k| k.to_string()).collect();
        let fp = fingerprint(&["unplanned", &keys.join("|")]);
        out.push(Draft {
            kind: "plan_more",
            text: format!("Plan {} to learn their order", keys.join(", ")),
            why: "None of them has a plan or a pull request yet, so what they add and use is not known and no order is claimed for them.".into(),
            evidence: keys
                .iter()
                .map(|k| Evidence {
                    text: format!("{k} has no plan or pull request read"),
                    ..Default::default()
                })
                .collect(),
            keys: keys.clone(),
            action: SuggestedAction {
                kind: "plan".into(),
                label: "Draft plans".into(),
                payload: json!({"tickets": keys}),
            },
            fingerprint: fp,
            score: 3_000 + keys.len() as i64 * 10,
        });
    }
}

/// The suggestions for the facts, ranked, with what people hid left out.
pub fn suggest(facts: &Board, now: i64) -> Vec<Suggestion> {
    let stuck = detect(facts, now);
    let inf = analyze(facts);
    let mut drafts: Vec<Draft> = Vec::new();
    let mut stuck_keys: BTreeSet<String> = BTreeSet::new();
    for s in &stuck {
        if let Some(d) = stuck_draft(facts, s, now) {
            stuck_keys.insert(s.key.clone());
            drafts.push(d);
        }
    }
    order_drafts(facts, &inf, &mut drafts);
    sequence_drafts(facts, &inf, &mut drafts);
    parallel_drafts(facts, &inf, &mut drafts);
    ticket_drafts(facts, &inf, &stuck_keys, &mut drafts);

    let mut all: Vec<(i64, Suggestion)> = drafts.into_iter().map(Draft::finish).collect();
    all.sort_by(|a, b| b.0.cmp(&a.0).then_with(|| a.1.id.cmp(&b.1.id)));
    all.dedup_by(|a, b| a.1.id == b.1.id);
    let hidden: BTreeSet<(String, String)> = facts.dismissed.iter().cloned().collect();
    all.into_iter()
        .map(|(_, s)| s)
        .filter(|s| {
            // The id holds the fingerprint, so a dismissal matches only while
            // the facts are the ones it was made on.
            !hidden.contains(&(s.id.clone(), s.fingerprint.clone()))
        })
        .take(MAX_SUGGESTIONS)
        .collect()
}

// ── Doing it ───────────────────────────────────────────────────────────────

/// What accepting a suggestion does, typed, so the gateway calls the one
/// function for each (the same ones the routes, the MCP tools and Chat use).
#[derive(Debug, Clone, PartialEq)]
pub enum Accept {
    Give {
        ticket: String,
    },
    DraftPlan {
        tickets: Vec<String>,
    },
    AskReview {
        repo: String,
        number: u64,
        reviewer: String,
        ticket: String,
    },
    AddRule {
        rule: ProposedRule,
        jira_link: bool,
    },
    Start {
        tickets: Vec<String>,
    },
    Retry {
        run_id: String,
        ticket: String,
    },
    Fix {
        repo: String,
        number: u64,
        ticket: String,
    },
    Answer {
        run_id: String,
        ticket: String,
    },
    Split {
        ticket: String,
    },
    MoveOut {
        ticket: String,
    },
    Nudge {
        to: String,
        ticket: String,
        text: String,
    },
}

fn s_of(v: &serde_json::Value, k: &str) -> Result<String, String> {
    v[k].as_str()
        .filter(|s| !s.trim().is_empty())
        .map(str::to_string)
        .ok_or_else(|| format!("the action is missing {k}"))
}

fn tickets_of(v: &serde_json::Value) -> Result<Vec<String>, String> {
    if let Some(a) = v["tickets"].as_array() {
        let t: Vec<String> = a
            .iter()
            .filter_map(|x| x.as_str().map(str::to_string))
            .collect();
        if !t.is_empty() {
            return Ok(t);
        }
    }
    s_of(v, "ticket").map(|t| vec![t])
}

/// Reads an action's payload into a command. A payload that does not hold
/// what its kind needs is refused, never half done.
pub fn parse_action(a: &SuggestedAction) -> Result<Accept, String> {
    let p = &a.payload;
    Ok(match a.kind.as_str() {
        "give" => Accept::Give {
            ticket: s_of(p, "ticket")?,
        },
        "plan" => Accept::DraftPlan {
            tickets: tickets_of(p)?,
        },
        "start" => Accept::Start {
            tickets: tickets_of(p)?,
        },
        "ask_review" => Accept::AskReview {
            repo: s_of(p, "repo")?,
            number: p["number"].as_u64().ok_or("the action is missing number")?,
            reviewer: s_of(p, "reviewer")?,
            ticket: s_of(p, "ticket")?,
        },
        "add_rule" => {
            let kind: RuleKind = serde_json::from_value(p["kind"].clone())
                .map_err(|_| "the action's rule has no kind".to_string())?;
            let condition: Option<Condition> = serde_json::from_value(p["condition"].clone())
                .ok()
                .flatten();
            Accept::AddRule {
                rule: ProposedRule {
                    subject: s_of(p, "subject")?,
                    kind,
                    object: p["object"].as_str().map(str::to_string),
                    condition,
                    evidence: Vec::new(),
                },
                jira_link: p["jira_link"].as_bool().unwrap_or(false),
            }
        }
        "retry" if p["op"] == "fix" => Accept::Fix {
            repo: s_of(p, "repo")?,
            number: p["number"].as_u64().ok_or("the action is missing number")?,
            ticket: s_of(p, "ticket")?,
        },
        "retry" => Accept::Retry {
            run_id: s_of(p, "run_id")?,
            ticket: s_of(p, "ticket")?,
        },
        "answer" => Accept::Answer {
            run_id: s_of(p, "run_id")?,
            ticket: s_of(p, "ticket")?,
        },
        "split" => Accept::Split {
            ticket: s_of(p, "ticket")?,
        },
        "move_out" => Accept::MoveOut {
            ticket: s_of(p, "ticket")?,
        },
        "nudge" => Accept::Nudge {
            to: s_of(p, "to")?,
            ticket: s_of(p, "ticket")?,
            text: s_of(p, "text")?,
        },
        other => return Err(format!("unknown action {other}")),
    })
}

/// Whether the viewer may do it now, read again from the facts when a
/// suggestion is accepted (never trusted from the request): an action on a
/// ticket needs the ticket to be the viewer's by a proven link, or to have
/// no person and the viewer a proven link.
pub fn authorize(facts: &Board, a: &Accept) -> Result<(), String> {
    let check = |ticket: &str| -> Result<(), String> {
        let Some(i) = item(facts, ticket) else {
            return Err(format!("{ticket} is not on this board."));
        };
        if actionable(facts, i) {
            Ok(())
        } else if i.assignee.kind == AssigneeKind::Person {
            Err(format!(
                "{ticket} is {}'s ticket. Only {} can do this; you can tell them.",
                i.assignee.name, i.assignee.name
            ))
        } else {
            Err("Connect your Jira account to act on tickets.".into())
        }
    };
    match a {
        Accept::Give { ticket }
        | Accept::Retry { ticket, .. }
        | Accept::Fix { ticket, .. }
        | Accept::Answer { ticket, .. }
        | Accept::Split { ticket }
        | Accept::MoveOut { ticket } => check(ticket),
        Accept::DraftPlan { tickets } | Accept::Start { tickets } => {
            tickets.iter().try_for_each(|t| check(t))
        }
        // Asking someone to review is a GitHub request, a nudge a note, and a
        // rule is the team's: none writes a ticket as the viewer.
        Accept::AskReview { .. } | Accept::AddRule { .. } | Accept::Nudge { .. } => Ok(()),
    }
}

/// The brain Navigator asks. It carries the inputs beyond the engine's
/// `CourseFacts`: identities, ticket details, what each plan and pull request
/// adds and uses, and the team's history.
#[derive(Debug, Clone, Default)]
pub struct Brain {
    pub extras: Extras,
}

impl Brain {
    pub fn new(extras: Extras) -> Brain {
        Brain { extras }
    }

    /// Stuck items with who they concern and where to look (For you's slice
    /// is built from these, `foryou_signals::course_items`).
    pub fn stuck_detail(&self, facts: &CourseFacts, now: i64) -> Vec<StuckDetail> {
        detect(&Board::build(facts, &self.extras), now)
    }

    /// The order the brain read, with conflicts, refusals and the items
    /// whose order is unknown.
    pub fn analysis(&self, facts: &CourseFacts) -> Inference {
        analyze(&Board::build(facts, &self.extras))
    }

    /// The forecast, from the team's own cycle times.
    pub fn forecast(&self, facts: &CourseFacts, now: i64) -> crate::course_stuck::Forecast {
        crate::course_stuck::forecast(&Board::build(facts, &self.extras), now)
    }

    /// Whether the viewer may do what a suggestion's action does, read again
    /// from the facts when it is accepted.
    pub fn authorize(&self, facts: &CourseFacts, a: &Accept) -> Result<(), String> {
        authorize(&Board::build(facts, &self.extras), a)
    }
}

impl CourseBrain for Brain {
    fn infer(&self, facts: &CourseFacts) -> Vec<ProposedRule> {
        self.analysis(facts).rules
    }

    fn stuck(&self, facts: &CourseFacts, now: i64) -> Vec<Stuck> {
        self.stuck_detail(facts, now)
            .into_iter()
            .map(Stuck::from)
            .collect()
    }

    fn suggest(&self, facts: &CourseFacts, now: i64) -> Vec<Suggestion> {
        suggest(&Board::build(facts, &self.extras), now)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::course_facts::{
        Assignee, ChangeFacts, Fact, FactKind, FileRef, PlanFacts, ReviewedFile, ReviewerCandidate,
        Source, Viewer, SCHEMA,
    };

    // A Thursday, 12:00 UTC.
    const NOW: i64 = 1_796_904_000;

    fn viewer() -> Viewer {
        Viewer {
            login: "nam".into(),
            jira_account: Some("acct-nam".into()),
        }
    }

    fn item(key: &str, stage: Stage) -> ItemFacts {
        ItemFacts {
            key: key.into(),
            title: key.into(),
            stage,
            jira_category: "new".into(),
            jira_status: "To Do".into(),
            assignee: Assignee::default(),
            plan: PlanFacts::default(),
            ..Default::default()
        }
    }

    fn change(adds: Vec<Fact>, uses: Vec<Fact>, files: &[(&str, &str)]) -> ChangeFacts {
        ChangeFacts {
            source: Source::Plan,
            head: "h".into(),
            schema: SCHEMA,
            adds,
            uses,
            files: files
                .iter()
                .map(|(r, p)| FileRef {
                    repo: (*r).into(),
                    path: (*p).into(),
                })
                .collect(),
            graph_read: true,
            ..Default::default()
        }
    }

    fn fact(kind: FactKind, key: &str, repo: &str, path: &str) -> Fact {
        Fact {
            kind,
            key: key.into(),
            repo: repo.into(),
            path: path.into(),
            line: None,
            quote: key.into(),
        }
    }

    fn facts() -> Board {
        let mut f = Board {
            team: "t".into(),
            viewer: Some(viewer()),
            items: vec![
                item("ACME-246", Stage::Ready),
                item("ACME-247", Stage::Ready),
            ],
            ..Default::default()
        };
        f.changes.insert(
            "ACME-246".into(),
            change(
                vec![fact(
                    FactKind::Endpoint,
                    "GET /orders/{}/eta",
                    "acme/api",
                    "api/orders/eta.ts",
                )],
                vec![],
                &[("acme/api", "api/orders/eta.ts")],
            ),
        );
        f.changes.insert(
            "ACME-247".into(),
            change(
                vec![],
                vec![fact(
                    FactKind::Endpoint,
                    "GET /orders/{}/eta",
                    "acme/web",
                    "web/Eta.tsx",
                )],
                &[("acme/web", "web/Eta.tsx")],
            ),
        );
        f
    }

    #[test]
    fn an_inferred_order_is_an_add_rule_suggestion_with_evidence() {
        let s = suggest(&facts(), NOW);
        let o = s.iter().find(|s| s.kind == "order").expect("an order");
        assert_eq!(o.text, "Start ACME-247 after ACME-246 merges");
        assert_eq!(o.action.kind, "add_rule");
        assert_eq!(o.action.payload["subject"], "ACME-247");
        assert_eq!(o.action.payload["jira_link"], true);
        assert!(o.evidence[0].text.contains("ACME-246 adds endpoint"));
        assert!(o.why.contains("ACME-246 adds"));
        match parse_action(&o.action).unwrap() {
            Accept::AddRule { rule, jira_link } => {
                assert_eq!(rule.kind, RuleKind::StartAfter);
                assert_eq!(rule.object.as_deref(), Some("ACME-246"));
                assert!(jira_link);
            }
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn the_same_facts_give_the_same_ids_in_the_same_order() {
        let a = suggest(&facts(), NOW);
        let b = suggest(&facts(), NOW + 3 * 3600);
        let ids = |v: &[Suggestion]| v.iter().map(|s| s.id.clone()).collect::<Vec<_>>();
        assert_eq!(ids(&a), ids(&b), "time passing alone changes nothing");
        assert!(a.iter().all(|s| s.id.starts_with("sg_")));
        let mut changed = facts();
        changed.changes.get_mut("ACME-247").unwrap().uses[0].path = "web/Other.tsx".into();
        assert_ne!(
            ids(&a),
            ids(&suggest(&changed, NOW)),
            "a changed fact is a new id"
        );
    }

    #[test]
    fn a_dismissed_suggestion_stays_hidden_until_its_facts_change() {
        let f = facts();
        let first = suggest(&f, NOW);
        let o = first.iter().find(|s| s.kind == "order").unwrap().clone();
        let mut hidden = f.clone();
        hidden.dismissed.push((o.id.clone(), o.fingerprint.clone()));
        assert!(
            suggest(&hidden, NOW).iter().all(|s| s.kind != "order"),
            "hidden after Not now"
        );
        // The evidence changes (the endpoint moved to another file): it returns.
        let mut moved = hidden.clone();
        moved.changes.get_mut("ACME-246").unwrap().adds[0].path = "api/orders/v2/eta.ts".into();
        let back = suggest(&moved, NOW);
        let o2 = back.iter().find(|s| s.kind == "order").expect("back");
        assert_ne!(o2.id, o.id);
    }

    #[test]
    fn items_with_no_shared_ground_are_suggested_in_parallel() {
        let mut f = facts();
        f.items = vec![
            item("ACME-1", Stage::Ready),
            item("ACME-2", Stage::Ready),
            item("ACME-3", Stage::Ready),
        ];
        f.changes.clear();
        f.changes.insert(
            "ACME-1".into(),
            change(vec![], vec![], &[("acme/api", "a.ts")]),
        );
        f.changes.insert(
            "ACME-2".into(),
            change(vec![], vec![], &[("acme/web", "b.tsx")]),
        );
        f.changes.insert(
            "ACME-3".into(),
            change(vec![], vec![], &[("acme/docs", "c.md")]),
        );
        let s = suggest(&f, NOW);
        let p = s.iter().find(|s| s.kind == "parallel").expect("parallel");
        assert_eq!(p.keys, vec!["ACME-1", "ACME-2", "ACME-3"]);
        assert_eq!(p.action.kind, "start");
        assert_eq!(p.text, "Run ACME-1, ACME-2 and ACME-3 in parallel");
    }

    #[test]
    fn two_items_changing_one_file_get_a_conflict_order_not_a_parallel() {
        let mut f = facts();
        f.changes.clear();
        f.changes.insert(
            "ACME-246".into(),
            change(vec![], vec![], &[("acme/api", "api/x.ts")]),
        );
        f.changes.insert(
            "ACME-247".into(),
            change(vec![], vec![], &[("acme/api", "api/x.ts")]),
        );
        let s = suggest(&f, NOW);
        assert!(s.iter().all(|s| s.kind != "parallel"));
        let o = s.iter().find(|s| s.kind == "order").unwrap();
        assert_eq!(o.text, "Do ACME-246 before ACME-247");
        assert_eq!(o.why, "Both change api/x.ts.");
        assert_eq!(o.keys, vec!["ACME-246", "ACME-247"]);
    }

    #[test]
    fn a_conflict_over_many_files_names_them_in_its_evidence_and_each_once() {
        let mut f = facts();
        f.changes.clear();
        let paths = ["a.ts", "b.ts", "c.ts", "d.ts", "e.ts"];
        let files = |repo: &'static str| paths.map(|p| (repo, p));
        // One source wrote the repository's name in another case.
        let twice: Vec<(&str, &str)> = files("acme/web")
            .into_iter()
            .chain(files("Acme/Web"))
            .collect();
        f.changes
            .insert("ACME-246".into(), change(vec![], vec![], &twice));
        f.changes.insert(
            "ACME-247".into(),
            change(vec![], vec![], &files("Acme/Web")),
        );
        let s = suggest(&f, NOW);
        let o = s.iter().find(|s| s.kind == "order").unwrap();
        assert_eq!(o.text, "Do ACME-246 before ACME-247");
        assert_eq!(o.why, "Both change the same 5 files.");
        let named: Vec<&str> = o.evidence.iter().map(|e| e.text.as_str()).collect();
        assert_eq!(named, paths);
    }

    #[test]
    fn tickets_with_no_plan_are_told_to_plan_and_no_order_is_invented() {
        let mut f = facts();
        f.changes.clear();
        for i in &mut f.items {
            i.repos = vec!["acme/api".into()];
        }
        // Security work is for a person, so it is not among them.
        let mut person = item("ACME-248", Stage::Ready);
        person.title = "Rotate the signing key".into();
        person.repos = vec!["acme/api".into()];
        f.items.push(person);
        let s = suggest(&f, NOW);
        assert!(s.iter().all(|s| s.kind != "order" && s.kind != "parallel"));
        let p = s
            .iter()
            .find(|s| s.text.contains("to learn their order"))
            .expect("plan these");
        assert_eq!(p.kind, "plan_more");
        assert_eq!(p.action.payload["tickets"], json!(["ACME-246", "ACME-247"]));
    }

    fn well_formed() -> ItemFacts {
        let mut i = item("ACME-300", Stage::ToPlan);
        i.title = "Show the delivery window on the cart".into();
        i.description =
            "Show the window.\n\nAcceptance criteria:\n- [ ] It shows\nChange `web/src/Cart.tsx`."
                .into();
        i.repos = vec!["acme/web".into()];
        i.repo_source = "label".into();
        i.points = Some(2.0);
        i.tests = Some(true);
        i
    }

    #[test]
    fn a_small_clear_ticket_on_files_coderhelm_changed_cleanly_is_given() {
        let mut f = facts();
        f.changes.clear();
        f.items = vec![well_formed()];
        // No history of clean changes there: no claim.
        assert!(suggest(&f, NOW)
            .iter()
            .all(|s| s.kind != "give_to_coderhelm"));
        f.history
            .clean_files
            .insert("acme/web:web/src/Cart.tsx".into());
        let s = suggest(&f, NOW);
        let g = s
            .iter()
            .find(|s| s.kind == "give_to_coderhelm")
            .expect("give");
        assert_eq!(g.action.kind, "give");
        assert!(g.evidence.iter().any(
            |e| e.text.contains("web/src/Cart.tsx") && e.text.contains("no changes requested")
        ));
    }

    #[test]
    fn a_vague_ticket_is_planned_more_and_an_excluded_one_is_left_alone() {
        let mut f = facts();
        f.changes.clear();
        let mut vague = item("ACME-301", Stage::ToPlan);
        vague.title = "Improve the cart".into();
        vague.repos = vec!["acme/web".into()];
        let mut risky = item("ACME-302", Stage::ToPlan);
        risky.title = "Rotate the signing key".into();
        f.items = vec![vague, risky];
        let s = suggest(&f, NOW);
        let p = s
            .iter()
            .find(|s| s.keys == vec!["ACME-301"])
            .expect("plan more");
        assert_eq!(p.kind, "plan_more");
        assert!(p
            .evidence
            .iter()
            .any(|e| e.text.contains("No acceptance criteria")));
        assert!(s.iter().all(|s| !s.keys.contains(&"ACME-302".to_string())));
    }

    #[test]
    fn a_suggestion_never_offers_an_action_on_someone_elses_ticket() {
        let mut f = facts();
        f.changes.clear();
        let mut mine = well_formed();
        mine.assignee = Assignee {
            kind: AssigneeKind::Person,
            name: "Sam".into(),
            account_id: "acct-sam".into(),
            login: "sam".into(),
        };
        f.items = vec![mine];
        f.history
            .clean_files
            .insert("acme/web:web/src/Cart.tsx".into());
        // Sam's ticket, Nam looking: no give, no plan.
        assert!(suggest(&f, NOW)
            .iter()
            .all(|s| !matches!(s.action.kind.as_str(), "give" | "plan" | "start")));
        let err = authorize(
            &f,
            &Accept::Give {
                ticket: "ACME-300".into(),
            },
        )
        .unwrap_err();
        assert!(err.contains("Sam's ticket"), "{err}");
        // Sam, with a proven link, may.
        f.viewer = Some(Viewer {
            login: "sam".into(),
            jira_account: Some("acct-sam".into()),
        });
        assert!(suggest(&f, NOW).iter().any(|s| s.action.kind == "give"));
        assert!(authorize(
            &f,
            &Accept::Give {
                ticket: "ACME-300".into()
            }
        )
        .is_ok());
        // No proven link: nothing on a ticket, even an unassigned one.
        f.items[0].assignee = Assignee::default();
        f.viewer = Some(Viewer {
            login: "nam".into(),
            jira_account: None,
        });
        assert!(suggest(&f, NOW).iter().all(|s| s.action.kind != "give"));
        assert!(authorize(
            &f,
            &Accept::Give {
                ticket: "ACME-300".into()
            }
        )
        .is_err());
    }

    #[test]
    fn a_rule_is_not_a_jira_write_on_a_ticket_that_is_not_the_viewers() {
        let mut f = facts();
        f.items[1].assignee = Assignee {
            kind: AssigneeKind::Person,
            name: "Sam".into(),
            account_id: "acct-sam".into(),
            login: "sam".into(),
        };
        let s = suggest(&f, NOW);
        let o = s.iter().find(|s| s.kind == "order").unwrap();
        assert_eq!(o.action.payload["jira_link"], false);
    }

    #[test]
    fn the_reviewer_is_who_reviewed_those_files_with_the_fewest_waiting() {
        let mut f = facts();
        let reviewed = |at| {
            vec![ReviewedFile {
                repo: "acme/api".into(),
                path: "api/orders/list.ts".into(),
                pr: 388,
                at,
            }]
        };
        f.reviewers = vec![
            ReviewerCandidate {
                login: "dana".into(),
                waiting: 3,
                reviewed: reviewed(NOW - DAY),
            },
            ReviewerCandidate {
                login: "lee".into(),
                waiting: 1,
                reviewed: reviewed(NOW - 20 * DAY),
            },
            ReviewerCandidate {
                login: "old".into(),
                waiting: 0,
                reviewed: reviewed(NOW - 200 * DAY),
            },
            ReviewerCandidate {
                login: "sam".into(),
                waiting: 0,
                reviewed: reviewed(NOW - DAY),
            },
            ReviewerCandidate {
                login: "kim".into(),
                waiting: 0,
                reviewed: vec![],
            },
        ];
        let pr = PrFacts {
            repo: "acme/api".into(),
            number: 412,
            author: "sam".into(),
            files: vec!["api/orders/list.ts".into()],
            ..Default::default()
        };
        let c = choose_reviewer(&f, &pr, NOW).expect("a reviewer");
        // Not the author (sam), not stale (old), not without history (kim).
        assert_eq!(c.login, "lee");
        assert!(c.evidence[0]
            .text
            .contains("lee reviewed api/orders/list.ts in acme/api#388"));
        assert!(c.evidence[1]
            .text
            .contains("lee has 1 review waiting (dana has 3)"));
        // Already asked: the next one.
        let asked = PrFacts {
            requested: vec!["Lee".into()],
            ..pr.clone()
        };
        assert_eq!(choose_reviewer(&f, &asked, NOW).unwrap().login, "dana");
        // No history at all on the files: nobody is guessed.
        let other = PrFacts {
            files: vec!["web/never.tsx".into()],
            ..pr
        };
        assert!(choose_reviewer(&f, &other, NOW).is_none());
    }

    #[test]
    fn payloads_are_checked_before_anything_runs() {
        let bad = SuggestedAction {
            kind: "ask_review".into(),
            label: "x".into(),
            payload: json!({"repo": "acme/api"}),
        };
        assert!(parse_action(&bad).is_err());
        let fix = SuggestedAction {
            kind: "retry".into(),
            label: "x".into(),
            payload: json!({"op": "fix", "repo": "acme/api", "number": 4, "ticket": "ACME-1"}),
        };
        assert_eq!(
            parse_action(&fix).unwrap(),
            Accept::Fix {
                repo: "acme/api".into(),
                number: 4,
                ticket: "ACME-1".into()
            }
        );
        let unknown = SuggestedAction {
            kind: "delete_everything".into(),
            label: "x".into(),
            payload: json!({}),
        };
        assert!(parse_action(&unknown).is_err());
    }

    #[test]
    fn stuck_work_comes_first() {
        let mut f = facts();
        let mut stuck_item = item("ACME-9", Stage::Building);
        stuck_item.jira_category = "indeterminate".into();
        stuck_item.assignee = Assignee {
            kind: AssigneeKind::Coderhelm,
            name: "CoderHelm".into(),
            ..Default::default()
        };
        stuck_item.run = Some(crate::course_facts::RunFacts {
            id: "r9".into(),
            state: "running".into(),
            started_at: NOW - 5 * 3600,
            last_event_at: NOW - 2 * 3600,
            ..Default::default()
        });
        f.items.push(stuck_item);
        let s = suggest(&f, NOW);
        assert_eq!(s[0].kind, "stuck");
        assert_eq!(s[0].action.kind, "retry");
        assert_eq!(s[0].keys, vec!["ACME-9"]);
    }

    #[test]
    fn the_brain_answers_through_the_contract() {
        use crate::course_model::{CourseFacts as Engine, ItemFact};
        let mut e = Engine {
            items: ["ACME-246", "ACME-247"]
                .iter()
                .map(|k| ItemFact {
                    key: (*k).into(),
                    title: (*k).into(),
                    url: String::new(),
                    jira_status: "To Do".into(),
                    jira_category: "new".into(),
                    stage: crate::course_model::Stage::Ready,
                    assignee: crate::course_model::AssigneeFact {
                        kind: crate::course_model::AssigneeKind::Nobody,
                        name: String::new(),
                    },
                    description_len: 0,
                    status_since: 0,
                    runs: vec![],
                    prs: vec![],
                    deploys: vec![],
                    plan: None,
                })
                .collect(),
            ..Default::default()
        };
        let b = Brain::new(Extras {
            viewer: Some(viewer()),
            changes: facts().changes,
            ..Default::default()
        });
        assert_eq!(b.infer(&e).len(), 1);
        assert!(b.stuck(&e, NOW).is_empty());
        assert!(!b.suggest(&e, NOW).is_empty());
        // A dismissed suggestion is hidden by (id, fingerprint) and returns
        // when the facts change.
        let first = b.suggest(&e, NOW);
        e.dismissed = first
            .iter()
            .map(|s| (s.id.clone(), s.fingerprint.clone()))
            .collect();
        assert!(b.suggest(&e, NOW).is_empty());
    }
}
