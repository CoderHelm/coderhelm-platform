//! Navigator's order rules, derived from facts with fixed rules.
//!
//! A model reads plans and diffs once and writes down what each item adds,
//! uses and removes (`course_facts`). Everything here is code over those
//! facts, so the same facts always give the same rules, and every rule
//! carries the lines that prove it.
//!
//! | Facts | Rule |
//! | --- | --- |
//! | B uses an endpoint, symbol, flag, setting, event, variable or component A adds | B `start_after` A, once merged |
//! | B uses a table or column A's migration adds | B `deploy_after` A, in the environment the repository deploys to |
//! | A removes something B uses | A `start_after` B (B moves off it first); when most of the sprint uses it, A `after_sprint_out` |
//! | Two items share no file, no import hop, no table | `parallel_with` |
//! | Two items change the same file | a conflict, with the item to go first |
//! | An item has no plan or pull request read | nothing, and it is listed in `unplanned`, or in `for_people` when a person should do it |
//!
//! Nothing is guessed: with no facts there is no edge, and no claim of
//! independence either. A pair that would close a cycle with a binding rule,
//! or two items that each use what the other adds, gets no rule and is
//! reported in `refused`.

use std::collections::{BTreeMap, BTreeSet};

use crate::course_facts::{
    matches, AssigneeKind, Board, ChangeFacts, Fact, FactKind, FileRef, ItemFacts, Stage,
};
use crate::course_model::{Condition, Evidence, ProposedRule, RuleKind};

/// Most parallel rules proposed at once: a big sprint would otherwise get a
/// rule for every pair.
pub const MAX_PARALLEL: usize = 30;
/// Most evidence lines on one rule.
const MAX_EVIDENCE: usize = 6;

/// Two items changing the same files.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Conflict {
    pub a: String,
    pub b: String,
    pub files: Vec<FileRef>,
    /// The one to go first: the one further along, else the lower key.
    pub first: String,
    pub evidence: Vec<Evidence>,
}

/// A pair that was looked at and given no rule, with why.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Refused {
    pub subject: String,
    pub object: String,
    pub why: String,
    pub evidence: Vec<Evidence>,
}

/// Two items on the same journey of the app map: work them in sequence.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Sequence {
    pub a: String,
    pub b: String,
    pub journey: String,
    /// The one to go first: the one further along, else the lower key.
    pub first: String,
    pub evidence: Vec<Evidence>,
}

/// Everything the inference found.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Inference {
    pub rules: Vec<ProposedRule>,
    pub conflicts: Vec<Conflict>,
    pub refused: Vec<Refused>,
    /// Active items with no plan or pull request read: their order is not
    /// known, and nothing is claimed for them.
    pub unplanned: Vec<String>,
    /// The ones with no plan that a person should do, each with why
    /// (`foryou::for_a_person`). They are not in `unplanned`: CoderHelm
    /// doesn't offer to plan them.
    pub for_people: BTreeMap<String, String>,
    /// Pairs on one journey of the app map that nothing else orders.
    pub sequences: Vec<Sequence>,
    /// What each ticket touches on the app map, for its card.
    pub touches: BTreeMap<String, Vec<String>>,
    /// Said once when the app map could not be used (none, stale, or a
    /// repository it does not cover).
    pub map_note: Option<String>,
}

fn key_order(a: &str, b: &str) -> std::cmp::Ordering {
    let split = |k: &str| {
        let (p, n) = k.rsplit_once('-').unwrap_or((k, ""));
        (p.to_string(), n.parse::<u64>().unwrap_or(0))
    };
    split(a).cmp(&split(b))
}

/// How far along an item is: further along goes first when files overlap.
fn progress(s: Stage) -> u8 {
    match s {
        Stage::ToPlan => 0,
        Stage::Ready => 1,
        Stage::Building => 2,
        Stage::InReview => 3,
        Stage::Merged | Stage::Deployed | Stage::DoneInJira => 4,
    }
}

fn needs_deploy(s: Stage) -> bool {
    !matches!(s, Stage::Deployed | Stage::DoneInJira)
}

/// What `a` adds that `b` uses (matched pairs), and what `a` removes that
/// `b` uses.
fn adds_used<'a>(a: &'a ChangeFacts, b: &'a ChangeFacts) -> Vec<(&'a Fact, &'a Fact)> {
    let mut out = Vec::new();
    for add in &a.adds {
        for used in &b.uses {
            if matches(add, used) {
                out.push((add, used));
            }
        }
    }
    out
}

fn removes_used<'a>(a: &'a ChangeFacts, b: &'a ChangeFacts) -> Vec<(&'a Fact, &'a Fact)> {
    let mut out = Vec::new();
    for gone in &a.removes {
        for used in &b.uses {
            if matches(gone, used) {
                out.push((gone, used));
            }
        }
    }
    out
}

/// The environment a deploy order waits for, from where the repository is
/// known to deploy; and a line saying so when it is not known at all.
fn deploy_condition(facts: &Board, repo: &str) -> (Condition, Option<Evidence>) {
    match facts.history.deploys.get(repo) {
        Some(envs) if envs.iter().any(|e| e == "production") => (Condition::InProduction, None),
        Some(envs) if envs.iter().any(|e| e == "staging") => (Condition::OnStaging, None),
        _ => (
            Condition::InProduction,
            Some(Evidence {
                text: format!(
                    "Deploy state unknown for {repo}: no deploy has been seen there. Connect deployments for this rule to be enforced."
                ),
                repo: Some(repo.to_string()),
                path: None,
                line: None,
            }),
        ),
    }
}

/// Tables a change touches (tables and the tables of columns).
fn tables(c: &ChangeFacts) -> BTreeSet<String> {
    c.adds
        .iter()
        .chain(&c.uses)
        .chain(&c.removes)
        .filter_map(|f| match f.kind {
            FactKind::Table => Some(f.key.clone()),
            FactKind::Column => f.key.split('.').next().map(str::to_string),
            _ => None,
        })
        .collect()
}

/// The files of a change, each once: GitHub takes a repository's name in any
/// case, and the facts hold it as each source wrote it.
fn files_of(c: &ChangeFacts) -> BTreeMap<(String, &str), &FileRef> {
    c.files
        .iter()
        .map(|f| ((f.repo.to_ascii_lowercase(), f.path.as_str()), f))
        .collect()
}

/// A pair has an order (a rule in the store, or one decided here).
fn ordered(existing: &BTreeSet<(String, String)>, a: &str, b: &str) -> bool {
    existing.contains(&(a.to_string(), b.to_string()))
        || existing.contains(&(b.to_string(), a.to_string()))
}

/// Whether following `waits` (subject to the objects it waits on) from
/// `from` reaches `to`.
fn reaches(waits: &BTreeMap<String, BTreeSet<String>>, from: &str, to: &str) -> bool {
    let mut seen = BTreeSet::new();
    let mut stack = vec![from.to_string()];
    while let Some(n) = stack.pop() {
        if n == to {
            return true;
        }
        if !seen.insert(n.clone()) {
            continue;
        }
        if let Some(next) = waits.get(&n) {
            stack.extend(next.iter().cloned());
        }
    }
    false
}

fn lines(lead_a: &str, a: &[(&Fact, &Fact)], lead_b: &str) -> Vec<Evidence> {
    let mut out = Vec::new();
    for (add, used) in a {
        out.push(add.evidence(lead_a));
        out.push(used.evidence(lead_b));
        if out.len() >= MAX_EVIDENCE {
            break;
        }
    }
    out.truncate(MAX_EVIDENCE);
    out
}

/// One item that uses what another removes, with the matched facts.
type RemovalUse = (String, Vec<(Fact, Fact)>);

/// Reads the facts and finds the order: rules, conflicts, what was refused
/// and what could not be read.
pub fn analyze(facts: &Board) -> Inference {
    let mut out = Inference::default();
    let mut active: Vec<&ItemFacts> = facts
        .items
        .iter()
        .filter(|i| !i.stage.is_out() || i.stage == Stage::Merged)
        .collect();
    active.sort_by(|a, b| key_order(&a.key, &b.key));
    let known = |i: &ItemFacts| facts.changes.get(&i.key).filter(|c| !c.is_empty());
    for i in &active {
        if !i.stage.is_out() && known(i).is_none() {
            // Given to CoderHelm already: someone decided.
            let given = i.run.is_some() || i.assignee.kind == AssigneeKind::Coderhelm;
            match crate::foryou::for_a_person(&i.ticket_facts()).filter(|_| !given) {
                Some(why) => {
                    out.for_people.insert(i.key.clone(), why);
                }
                None => out.unplanned.push(i.key.clone()),
            }
        }
    }

    // Pairs the store already orders, and what binding rules say.
    let mut ordered_pairs: BTreeSet<(String, String)> = BTreeSet::new();
    let mut waits: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
    let mut same_kind: std::collections::HashSet<(String, String, RuleKind)> = Default::default();
    for r in &facts.rules {
        let Some(obj) = &r.object else { continue };
        ordered_pairs.insert((r.subject.clone(), obj.clone()));
        same_kind.insert((r.subject.clone(), obj.clone(), r.kind));
        if r.binding && matches!(r.kind, RuleKind::StartAfter | RuleKind::DeployAfter) {
            waits
                .entry(r.subject.clone())
                .or_default()
                .insert(obj.clone());
        }
    }

    // Who uses what a removal takes away, by remover.
    let mut removal_users: BTreeMap<String, Vec<RemovalUse>> = BTreeMap::new();
    // Dependencies found, by (subject, object, schema).
    let mut deps: BTreeMap<(String, String, bool), Vec<(Fact, Fact)>> = BTreeMap::new();
    for a in &active {
        let Some(ca) = known(a) else { continue };
        for b in &active {
            if a.key == b.key {
                continue;
            }
            let Some(cb) = known(b) else { continue };
            // B uses what A adds.
            for (add, used) in adds_used(ca, cb) {
                let schema = add.kind.is_schema();
                let live = if schema {
                    needs_deploy(a.stage) && needs_deploy(b.stage)
                } else {
                    !a.stage.is_out() && !b.stage.is_out()
                };
                if live {
                    deps.entry((b.key.clone(), a.key.clone(), schema))
                        .or_default()
                        .push((add.clone(), used.clone()));
                }
            }
            // A removes what B uses: B moves off it first.
            if !a.stage.is_out() && !b.stage.is_out() {
                let gone = removes_used(ca, cb);
                if !gone.is_empty() {
                    removal_users.entry(a.key.clone()).or_default().push((
                        b.key.clone(),
                        gone.into_iter()
                            .map(|(g, u)| (g.clone(), u.clone()))
                            .collect(),
                    ));
                }
            }
        }
    }

    // After the sprint is out: removing what most of the sprint uses.
    let with_facts = active
        .iter()
        .filter(|i| !i.stage.is_out() && known(i).is_some())
        .count();
    let mut taken: BTreeSet<String> = BTreeSet::new();
    for (remover, users) in &removal_users {
        let others = with_facts.saturating_sub(1).max(1);
        if users.len() >= 2 && users.len() * 2 >= others {
            let mut ev = Vec::new();
            for (user, pairs) in users {
                if let Some((g, u)) = pairs.first() {
                    ev.push(g.evidence(&format!("{remover} removes")));
                    ev.push(u.evidence(&format!("{user} uses")));
                }
                if ev.len() >= MAX_EVIDENCE {
                    break;
                }
            }
            ev.truncate(MAX_EVIDENCE);
            if !same_kind.contains(&(remover.clone(), String::new(), RuleKind::AfterSprintOut))
                && !facts
                    .rules
                    .iter()
                    .any(|r| r.subject == *remover && r.kind == RuleKind::AfterSprintOut)
            {
                out.rules.push(ProposedRule {
                    subject: remover.clone(),
                    kind: RuleKind::AfterSprintOut,
                    object: None,
                    condition: None,
                    evidence: ev,
                });
            }
            taken.insert(remover.clone());
        }
    }
    for (remover, users) in &removal_users {
        if taken.contains(remover) {
            continue;
        }
        for (user, pairs) in users {
            let pairs: Vec<(&Fact, &Fact)> = pairs.iter().map(|(g, u)| (g, u)).collect();
            deps.entry((remover.clone(), user.clone(), false))
                .or_default()
                .extend(pairs.iter().map(|(g, u)| ((*g).clone(), (*u).clone())));
            // The evidence of a removal reads differently: marked below.
        }
    }
    let removal_pairs: BTreeSet<(String, String)> = removal_users
        .iter()
        .filter(|(r, _)| !taken.contains(*r))
        .flat_map(|(r, us)| us.iter().map(move |(u, _)| (r.clone(), u.clone())))
        .collect();

    // Two items that each need what the other makes cannot be ordered.
    let mut both_ways: BTreeSet<(String, String)> = BTreeSet::new();
    for (s, o, schema) in deps.keys() {
        if deps.contains_key(&(o.clone(), s.clone(), *schema)) && key_order(s, o).is_lt() {
            both_ways.insert((s.clone(), o.clone()));
        }
    }
    for (s, o) in &both_ways {
        out.refused.push(Refused {
            subject: s.clone(),
            object: o.clone(),
            why: format!("{s} and {o} each use something the other adds, so neither can go first."),
            evidence: Vec::new(),
        });
    }

    let mut rules: Vec<ProposedRule> = Vec::new();
    for ((subject, object, schema), pairs) in &deps {
        if both_ways.contains(&(subject.clone(), object.clone()))
            || both_ways.contains(&(object.clone(), subject.clone()))
        {
            continue;
        }
        let removal = removal_pairs.contains(&(subject.clone(), object.clone()));
        let kind = if *schema && !removal {
            RuleKind::DeployAfter
        } else {
            RuleKind::StartAfter
        };
        if same_kind.contains(&(subject.clone(), object.clone(), kind)) {
            continue;
        }
        // The person decided the other way round: say so, add nothing.
        if ordered_pairs.contains(&(object.clone(), subject.clone())) {
            out.refused.push(Refused {
                subject: subject.clone(),
                object: object.clone(),
                why: format!(
                    "The files say {subject} comes after {object}, but a rule already puts {object} after {subject}."
                ),
                evidence: Vec::new(),
            });
            continue;
        }
        if reaches(&waits, object, subject) {
            out.refused.push(Refused {
                subject: subject.clone(),
                object: object.clone(),
                why: format!(
                    "{subject} after {object} would close a loop with the rules already set."
                ),
                evidence: Vec::new(),
            });
            continue;
        }
        let refs: Vec<(&Fact, &Fact)> = pairs.iter().map(|(a, u)| (a, u)).collect();
        let (condition, mut ev) = if removal {
            (
                Condition::Merged,
                refs.iter()
                    .flat_map(|(g, u)| {
                        [
                            g.evidence(&format!("{subject} removes")),
                            u.evidence(&format!("{object} uses")),
                        ]
                    })
                    .take(MAX_EVIDENCE)
                    .collect::<Vec<_>>(),
            )
        } else if *schema {
            let repo = refs
                .first()
                .map(|(a, _)| a.repo.clone())
                .unwrap_or_default();
            let (c, unknown) = deploy_condition(facts, &repo);
            let mut ev = lines(&format!("{object} adds"), &refs, &format!("{subject} uses"));
            if let Some(u) = unknown {
                ev.push(u);
            }
            (c, ev)
        } else {
            (
                Condition::Merged,
                lines(&format!("{object} adds"), &refs, &format!("{subject} uses")),
            )
        };
        ev.truncate(MAX_EVIDENCE + 1);
        waits
            .entry(subject.clone())
            .or_default()
            .insert(object.clone());
        ordered_pairs.insert((subject.clone(), object.clone()));
        rules.push(ProposedRule {
            subject: subject.clone(),
            kind,
            object: Some(object.clone()),
            condition: Some(condition),
            evidence: ev,
        });
    }
    out.rules.extend(rules);

    // What the app map shows: an endpoint before the screens and clients that
    // call it, shared code before the screens that use it, a cloud resource
    // before the service it starts. Each is a suggestion with its lines.
    if let Some(map) = &facts.map {
        out.map_note = map.note.clone();
        for i in &active {
            let t = map.touches(&i.key);
            if !t.is_empty() {
                out.touches.insert(i.key.clone(), t);
            }
        }
        let mut found: Vec<crate::course_map::MapEdge> = Vec::new();
        for a in active.iter().filter(|i| !i.stage.is_out()) {
            for b in active.iter().filter(|i| !i.stage.is_out()) {
                if a.key != b.key {
                    found.extend(map.edges_between(&a.key, &b.key));
                }
            }
        }
        let both: BTreeSet<(String, String)> = found
            .iter()
            .filter(|e| {
                found
                    .iter()
                    .any(|o| o.first == e.second && o.second == e.first)
            })
            .map(|e| (e.first.clone(), e.second.clone()))
            .collect();
        let mut said: BTreeSet<(String, String)> = BTreeSet::new();
        for e in &found {
            let (subject, object) = (e.second.clone(), e.first.clone());
            if both.contains(&(e.first.clone(), e.second.clone())) {
                if key_order(&e.first, &e.second).is_lt() {
                    out.refused.push(Refused {
                        subject: e.first.clone(),
                        object: e.second.clone(),
                        why: format!(
                            "{} and {} each touch what the other changes on the app map, so neither can go first.",
                            e.first, e.second
                        ),
                        evidence: Vec::new(),
                    });
                }
                continue;
            }
            let kind = if e.kind == crate::course_map::EdgeKind::Infra
                && active
                    .iter()
                    .all(|i| (i.key != subject && i.key != object) || needs_deploy(i.stage))
            {
                RuleKind::DeployAfter
            } else {
                RuleKind::StartAfter
            };
            if ordered_pairs.contains(&(subject.clone(), object.clone()))
                || ordered_pairs.contains(&(object.clone(), subject.clone()))
                || reaches(&waits, &object, &subject)
                || !said.insert((subject.clone(), object.clone()))
            {
                continue;
            }
            let mut evidence = e.evidence.clone();
            let condition = if kind == RuleKind::DeployAfter {
                let (c, unknown) = deploy_condition(facts, &e.repo);
                evidence.extend(unknown);
                c
            } else {
                Condition::Merged
            };
            waits
                .entry(subject.clone())
                .or_default()
                .insert(object.clone());
            ordered_pairs.insert((subject.clone(), object.clone()));
            out.rules.push(ProposedRule {
                subject,
                kind,
                object: Some(object),
                condition: Some(condition),
                evidence,
            });
        }
    }

    // Files in common: a conflict, with an order to suggest.
    let mut parallel: Vec<ProposedRule> = Vec::new();
    for (i, a) in active.iter().enumerate() {
        let Some(ca) = known(a) else { continue };
        if a.stage.is_out() {
            continue;
        }
        for b in active.iter().skip(i + 1) {
            let Some(cb) = known(b) else { continue };
            if b.stage.is_out() || ordered(&ordered_pairs, &a.key, &b.key) {
                continue;
            }
            let (fa, fb) = (files_of(ca), files_of(cb));
            let shared: Vec<FileRef> = fa
                .iter()
                .filter(|(k, _)| fb.contains_key(*k))
                .map(|(_, f)| (*f).clone())
                .collect();
            if !shared.is_empty() {
                let first = match progress(a.stage).cmp(&progress(b.stage)) {
                    std::cmp::Ordering::Greater => a.key.clone(),
                    std::cmp::Ordering::Less => b.key.clone(),
                    std::cmp::Ordering::Equal => a.key.clone(),
                };
                let evidence = shared
                    .iter()
                    .take(MAX_EVIDENCE)
                    .map(|f| Evidence {
                        text: format!("{} and {} both change {}", a.key, b.key, f.path),
                        repo: Some(f.repo.clone()).filter(|r| !r.is_empty()),
                        path: Some(f.path.clone()),
                        line: None,
                    })
                    .collect();
                out.conflicts.push(Conflict {
                    a: a.key.clone(),
                    b: b.key.clone(),
                    files: shared,
                    first,
                    evidence,
                });
                continue;
            }
            // Two items on one journey of the app map go in sequence, never
            // in parallel.
            if let Some(map) = &facts.map {
                if let Some(j) = map.shared_journeys(&a.key, &b.key).into_iter().next() {
                    let first = match progress(a.stage).cmp(&progress(b.stage)) {
                        std::cmp::Ordering::Less => b.key.clone(),
                        _ => a.key.clone(),
                    };
                    out.sequences.push(Sequence {
                        a: a.key.clone(),
                        b: b.key.clone(),
                        journey: j.title,
                        first,
                        evidence: j.evidence,
                    });
                    continue;
                }
            }
            // Independent only when it can be shown: files, tables and one
            // import hop are all read and none is shared.
            if !(ca.graph_read && cb.graph_read) || ca.files.is_empty() || cb.files.is_empty() {
                continue;
            }
            let touches = |x: &ChangeFacts, y: &ChangeFacts| {
                let ny: BTreeSet<&FileRef> = y.neighbors.iter().collect();
                x.files.iter().any(|f| ny.contains(f))
            };
            if touches(ca, cb) || touches(cb, ca) {
                continue;
            }
            if !tables(ca).is_disjoint(&tables(cb)) {
                continue;
            }
            if parallel.len() >= MAX_PARALLEL {
                continue;
            }
            let show = |k: &str, c: &ChangeFacts| Evidence {
                text: format!(
                    "{k} changes {}",
                    c.files
                        .iter()
                        .take(3)
                        .map(|f| f.path.as_str())
                        .collect::<Vec<_>>()
                        .join(", ")
                ),
                repo: c
                    .files
                    .first()
                    .map(|f| f.repo.clone())
                    .filter(|r| !r.is_empty()),
                path: c.files.first().map(|f| f.path.clone()),
                line: None,
            };
            parallel.push(ProposedRule {
                subject: a.key.clone(),
                kind: RuleKind::ParallelWith,
                object: Some(b.key.clone()),
                condition: None,
                evidence: vec![
                    show(&a.key, ca),
                    show(&b.key, cb),
                    Evidence {
                        text:
                            "No file, no import one step away and no table is shared between them."
                                .into(),
                        ..Default::default()
                    },
                ],
            });
        }
    }
    parallel.retain(|r| {
        !same_kind.contains(&(
            r.subject.clone(),
            r.object.clone().unwrap_or_default(),
            RuleKind::ParallelWith,
        ))
    });
    out.rules.extend(parallel);

    let rank = |k: RuleKind| match k {
        RuleKind::StartAfter => 0,
        RuleKind::DeployAfter => 1,
        RuleKind::AfterSprintOut => 2,
        RuleKind::ParallelWith => 3,
    };
    out.rules.sort_by(|a, b| {
        rank(a.kind)
            .cmp(&rank(b.kind))
            .then_with(|| key_order(&a.subject, &b.subject))
            .then_with(|| {
                key_order(
                    a.object.as_deref().unwrap_or(""),
                    b.object.as_deref().unwrap_or(""),
                )
            })
    });
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::course_facts::{ChangeFacts, ExistingRule, Source, SCHEMA};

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

    fn item(key: &str, stage: Stage) -> ItemFacts {
        ItemFacts {
            key: key.into(),
            stage,
            ..Default::default()
        }
    }

    fn change(
        key: &str,
        adds: Vec<Fact>,
        uses: Vec<Fact>,
        files: &[(&str, &str)],
    ) -> (String, ChangeFacts) {
        (
            key.into(),
            ChangeFacts {
                item: key.into(),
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
            },
        )
    }

    fn world(items: Vec<ItemFacts>, changes: Vec<(String, ChangeFacts)>) -> Board {
        Board {
            team: "t".into(),
            items,
            changes: changes.into_iter().collect(),
            ..Default::default()
        }
    }

    #[test]
    fn an_endpoint_one_adds_and_another_calls_is_a_start_after_with_both_lines() {
        let f = world(
            vec![
                item("ACME-246", Stage::Building),
                item("ACME-247", Stage::Ready),
            ],
            vec![
                change(
                    "ACME-246",
                    vec![fact(
                        FactKind::Endpoint,
                        "GET /orders/{}/eta",
                        "acme/api",
                        "api/orders/eta.ts",
                    )],
                    vec![],
                    &[("acme/api", "api/orders/eta.ts")],
                ),
                change(
                    "ACME-247",
                    vec![],
                    vec![fact(
                        FactKind::Endpoint,
                        "GET /orders/{}/eta",
                        "acme/web",
                        "web/src/orders/Eta.tsx",
                    )],
                    &[("acme/web", "web/src/orders/Eta.tsx")],
                ),
            ],
        );
        let inf = analyze(&f);
        let r = inf
            .rules
            .iter()
            .find(|r| r.kind == RuleKind::StartAfter)
            .expect("a start_after");
        assert_eq!(r.subject, "ACME-247");
        assert_eq!(r.object.as_deref(), Some("ACME-246"));
        assert_eq!(r.condition, Some(Condition::Merged));
        let text: Vec<&str> = r.evidence.iter().map(|e| e.text.as_str()).collect();
        assert!(
            text[0].starts_with("ACME-246 adds endpoint GET /orders/{}/eta"),
            "{text:?}"
        );
        assert!(text[1].starts_with("ACME-247 uses endpoint"), "{text:?}");
        assert_eq!(r.evidence[0].path.as_deref(), Some("api/orders/eta.ts"));
        assert_eq!(r.evidence[1].repo.as_deref(), Some("acme/web"));
    }

    #[test]
    fn a_column_a_migration_adds_and_another_reads_is_a_deploy_after() {
        let mut f = world(
            vec![
                item("ACME-239", Stage::InReview),
                item("ACME-247", Stage::Building),
            ],
            vec![
                change(
                    "ACME-239",
                    vec![fact(
                        FactKind::Column,
                        "orders.delivery_window",
                        "acme/api",
                        "db/migrations/0042.sql",
                    )],
                    vec![],
                    &[("acme/api", "db/migrations/0042.sql")],
                ),
                change(
                    "ACME-247",
                    vec![],
                    vec![fact(
                        FactKind::Column,
                        "orders.delivery_window",
                        "acme/api",
                        "api/orders/list.ts",
                    )],
                    &[("acme/api", "api/orders/list.ts")],
                ),
            ],
        );
        f.history
            .deploys
            .insert("acme/api".into(), ["production".to_string()].into());
        let inf = analyze(&f);
        let r = inf
            .rules
            .iter()
            .find(|r| r.kind == RuleKind::DeployAfter)
            .expect("a deploy_after");
        assert_eq!(
            (r.subject.as_str(), r.object.as_deref()),
            ("ACME-247", Some("ACME-239"))
        );
        assert_eq!(r.condition, Some(Condition::InProduction));
        assert!(r.evidence[0].text.contains("orders.delivery_window"));
        assert!(r.evidence[0].text.contains("db/migrations/0042.sql"));
        assert!(
            !r.evidence
                .iter()
                .any(|e| e.text.contains("Deploy state unknown")),
            "the repository is known to deploy to production"
        );
    }

    #[test]
    fn a_repository_with_no_deploy_signal_says_so() {
        let f = world(
            vec![
                item("ACME-239", Stage::InReview),
                item("ACME-247", Stage::Building),
            ],
            vec![
                change(
                    "ACME-239",
                    vec![fact(FactKind::Column, "orders.x", "acme/api", "m.sql")],
                    vec![],
                    &[("acme/api", "m.sql")],
                ),
                change(
                    "ACME-247",
                    vec![],
                    vec![fact(FactKind::Column, "orders.x", "acme/api", "a.ts")],
                    &[("acme/api", "a.ts")],
                ),
            ],
        );
        let r = &analyze(&f).rules[0];
        assert_eq!(r.kind, RuleKind::DeployAfter);
        assert!(r
            .evidence
            .iter()
            .any(|e| e.text.starts_with("Deploy state unknown for acme/api")));
    }

    #[test]
    fn items_with_nothing_in_common_run_in_parallel() {
        let f = world(
            vec![item("ACME-1", Stage::Ready), item("ACME-2", Stage::Ready)],
            vec![
                change("ACME-1", vec![], vec![], &[("acme/api", "api/a.ts")]),
                change("ACME-2", vec![], vec![], &[("acme/web", "web/b.tsx")]),
            ],
        );
        let inf = analyze(&f);
        assert_eq!(inf.rules.len(), 1);
        assert_eq!(inf.rules[0].kind, RuleKind::ParallelWith);
        assert!(inf.conflicts.is_empty());
        assert!(inf.rules[0].evidence.len() >= 3);
    }

    #[test]
    fn an_import_one_step_away_is_not_parallel() {
        let (k1, c1) = change("ACME-1", vec![], vec![], &[("acme/api", "api/a.ts")]);
        let (k2, mut c2) = change("ACME-2", vec![], vec![], &[("acme/api", "api/b.ts")]);
        c2.neighbors.push(FileRef {
            repo: "acme/api".into(),
            path: "api/a.ts".into(),
        });
        let f = world(
            vec![item("ACME-1", Stage::Ready), item("ACME-2", Stage::Ready)],
            vec![(k1, c1), (k2, c2)],
        );
        assert!(analyze(&f).rules.is_empty());
    }

    #[test]
    fn a_shared_table_is_not_parallel() {
        let f = world(
            vec![item("ACME-1", Stage::Ready), item("ACME-2", Stage::Ready)],
            vec![
                change(
                    "ACME-1",
                    vec![],
                    vec![fact(FactKind::Table, "orders", "acme/api", "a.ts")],
                    &[("acme/api", "a.ts")],
                ),
                change(
                    "ACME-2",
                    vec![],
                    vec![fact(FactKind::Table, "orders", "acme/api", "b.ts")],
                    &[("acme/api", "b.ts")],
                ),
            ],
        );
        assert!(analyze(&f).rules.is_empty());
    }

    #[test]
    fn the_same_file_is_a_conflict_and_never_parallel() {
        let f = world(
            vec![
                item("ACME-1", Stage::Ready),
                item("ACME-2", Stage::InReview),
            ],
            vec![
                change(
                    "ACME-1",
                    vec![],
                    vec![],
                    &[("acme/api", "api/orders/list.ts")],
                ),
                change(
                    "ACME-2",
                    vec![],
                    vec![],
                    &[("acme/api", "api/orders/list.ts"), ("acme/api", "api/x.ts")],
                ),
            ],
        );
        let inf = analyze(&f);
        assert!(inf.rules.is_empty(), "{:?}", inf.rules);
        assert_eq!(inf.conflicts.len(), 1);
        let c = &inf.conflicts[0];
        assert_eq!(c.files.len(), 1);
        assert_eq!(c.first, "ACME-2", "the one in review goes first");
        assert!(c.evidence[0].text.contains("api/orders/list.ts"));
    }

    #[test]
    fn a_ticket_for_a_person_is_not_one_to_plan_by_for_yous_own_rule() {
        let ready = |key: &str, title: &str| {
            let mut i = item(key, Stage::ToPlan);
            i.title = title.into();
            i.description = "Acceptance criteria: it says so.".into();
            i.repos = vec!["acme/web".into()];
            i
        };
        let plain = ready("ACME-1", "Show the empty state");
        let secret = ready("ACME-2", "Encrypt the order notes");
        let mut large = ready("ACME-3", "Show the order history");
        large.points = Some(8.0);
        // The same kind of work, but already given to CoderHelm.
        let mut given = ready("ACME-4", "Encrypt the cart notes");
        given.assignee.kind = AssigneeKind::Coderhelm;
        let f = world(vec![plain, secret, large, given], vec![]);
        let inf = analyze(&f);
        assert_eq!(inf.unplanned, vec!["ACME-1", "ACME-4"]);
        assert_eq!(
            inf.for_people["ACME-2"],
            "Security work is a judgment call."
        );
        assert_eq!(inf.for_people["ACME-3"], "8 pt is large. Split it first.");
        for i in &f.items {
            let not = crate::foryou::fit(&i.ticket_facts()).band == crate::foryou::Band::Not;
            assert_eq!(
                not && i.key != "ACME-4",
                inf.for_people.contains_key(&i.key),
                "{}",
                i.key
            );
        }
    }

    #[test]
    fn no_plan_means_no_edge_and_no_claim() {
        let mut unread = item("ACME-1", Stage::ToPlan);
        unread.repos = vec!["acme/web".into()];
        let f = world(
            vec![unread, item("ACME-2", Stage::Ready)],
            vec![change(
                "ACME-2",
                vec![],
                vec![fact(FactKind::Endpoint, "GET /a/{}", "acme/web", "w.ts")],
                &[("acme/web", "w.ts")],
            )],
        );
        let inf = analyze(&f);
        assert!(inf.rules.is_empty());
        assert_eq!(inf.unplanned, vec!["ACME-1"]);
    }

    #[test]
    fn an_item_already_merged_is_not_waited_on_for_code() {
        let f = world(
            vec![item("ACME-1", Stage::Merged), item("ACME-2", Stage::Ready)],
            vec![
                change(
                    "ACME-1",
                    vec![fact(FactKind::Symbol, "pkg#Money", "acme/lib", "m.ts")],
                    vec![],
                    &[("acme/lib", "m.ts")],
                ),
                change(
                    "ACME-2",
                    vec![],
                    vec![fact(FactKind::Symbol, "pkg#Money", "acme/web", "w.ts")],
                    &[("acme/web", "w.ts")],
                ),
            ],
        );
        assert!(analyze(&f).rules.is_empty());
    }

    #[test]
    fn an_existing_rule_is_not_proposed_again_and_a_person_rule_the_other_way_is_kept() {
        let mk = |kind, subject: &str, object: &str, binding| ExistingRule {
            id: "r".into(),
            subject: subject.into(),
            kind,
            object: Some(object.into()),
            condition: Some(Condition::Merged),
            binding,
            met: false,
        };
        let base = || {
            world(
                vec![
                    item("ACME-246", Stage::Building),
                    item("ACME-247", Stage::Ready),
                ],
                vec![
                    change(
                        "ACME-246",
                        vec![fact(FactKind::Endpoint, "GET /o/{}", "acme/api", "a.ts")],
                        vec![],
                        &[("acme/api", "a.ts")],
                    ),
                    change(
                        "ACME-247",
                        vec![],
                        vec![fact(FactKind::Endpoint, "GET /o/{}", "acme/web", "w.ts")],
                        &[("acme/web", "w.ts")],
                    ),
                ],
            )
        };
        let mut f = base();
        f.rules
            .push(mk(RuleKind::StartAfter, "ACME-247", "ACME-246", true));
        assert!(analyze(&f).rules.is_empty(), "already there");
        let mut f = base();
        f.rules
            .push(mk(RuleKind::StartAfter, "ACME-246", "ACME-247", true));
        let inf = analyze(&f);
        assert!(inf.rules.is_empty());
        assert_eq!(inf.refused.len(), 1);
        assert!(inf.refused[0].why.contains("already puts"));
    }

    #[test]
    fn two_items_that_need_each_other_get_no_rule() {
        let f = world(
            vec![item("ACME-1", Stage::Ready), item("ACME-2", Stage::Ready)],
            vec![
                change(
                    "ACME-1",
                    vec![fact(FactKind::Flag, "a", "r", "a.ts")],
                    vec![fact(FactKind::Flag, "b", "r", "a.ts")],
                    &[("r", "a.ts")],
                ),
                change(
                    "ACME-2",
                    vec![fact(FactKind::Flag, "b", "r", "b.ts")],
                    vec![fact(FactKind::Flag, "a", "r", "b.ts")],
                    &[("r", "b.ts")],
                ),
            ],
        );
        let inf = analyze(&f);
        assert!(inf.rules.iter().all(|r| r.kind != RuleKind::StartAfter));
        assert_eq!(inf.refused.len(), 1);
    }

    #[test]
    fn a_rule_that_would_close_a_loop_with_a_binding_rule_is_refused() {
        // 3 waits on 1 (binding); 1 waits on 2 (binding); the facts say 2 uses what 3 adds.
        let mut f = world(
            vec![
                item("ACME-1", Stage::Ready),
                item("ACME-2", Stage::Ready),
                item("ACME-3", Stage::Ready),
            ],
            vec![
                change("ACME-1", vec![], vec![], &[("r", "1.ts")]),
                change(
                    "ACME-3",
                    vec![fact(FactKind::Flag, "f", "r", "3.ts")],
                    vec![],
                    &[("r", "3.ts")],
                ),
                change(
                    "ACME-2",
                    vec![],
                    vec![fact(FactKind::Flag, "f", "r", "2.ts")],
                    &[("r", "2.ts")],
                ),
            ],
        );
        let rule = |s: &str, o: &str| ExistingRule {
            id: "x".into(),
            subject: s.into(),
            kind: RuleKind::StartAfter,
            object: Some(o.into()),
            condition: Some(Condition::Merged),
            binding: true,
            met: false,
        };
        f.rules.push(rule("ACME-3", "ACME-1"));
        f.rules.push(rule("ACME-1", "ACME-2"));
        let inf = analyze(&f);
        assert!(inf.rules.iter().all(|r| r.kind != RuleKind::StartAfter));
        assert!(inf.refused.iter().any(|r| r.why.contains("close a loop")));
    }

    #[test]
    fn removing_what_one_item_uses_makes_the_remover_wait() {
        let mut gone = fact(FactKind::Endpoint, "GET /old/{}", "acme/api", "api/old.ts");
        gone.quote = "removed".into();
        let f = world(
            vec![item("ACME-9", Stage::Ready), item("ACME-8", Stage::Ready)],
            vec![
                {
                    let (k, mut c) =
                        change("ACME-9", vec![], vec![], &[("acme/api", "api/old.ts")]);
                    c.removes.push(gone.clone());
                    (k, c)
                },
                change(
                    "ACME-8",
                    vec![],
                    vec![fact(FactKind::Endpoint, "GET /old/{}", "acme/web", "w.ts")],
                    &[("acme/web", "w.ts")],
                ),
            ],
        );
        let inf = analyze(&f);
        let r = &inf.rules[0];
        assert_eq!(
            (r.kind, r.subject.as_str(), r.object.as_deref()),
            (RuleKind::StartAfter, "ACME-9", Some("ACME-8"))
        );
        assert!(r.evidence[0].text.contains("ACME-9 removes"));
    }

    #[test]
    fn removing_what_most_of_the_sprint_uses_goes_last() {
        let gone = fact(FactKind::Flag, "old-checkout", "acme/web", "flags.ts");
        let used = |p: &str| fact(FactKind::Flag, "old-checkout", "acme/web", p);
        let f = world(
            vec![
                item("ACME-9", Stage::Ready),
                item("ACME-1", Stage::Ready),
                item("ACME-2", Stage::Ready),
            ],
            vec![
                {
                    let (k, mut c) = change("ACME-9", vec![], vec![], &[("acme/web", "flags.ts")]);
                    c.removes.push(gone);
                    (k, c)
                },
                change(
                    "ACME-1",
                    vec![],
                    vec![used("a.tsx")],
                    &[("acme/web", "a.tsx")],
                ),
                change(
                    "ACME-2",
                    vec![],
                    vec![used("b.tsx")],
                    &[("acme/web", "b.tsx")],
                ),
            ],
        );
        let inf = analyze(&f);
        let r = inf
            .rules
            .iter()
            .find(|r| r.kind == RuleKind::AfterSprintOut)
            .expect("after the sprint");
        assert_eq!(r.subject, "ACME-9");
        assert!(r.object.is_none());
        assert!(inf.rules.iter().all(|r| r.kind != RuleKind::StartAfter));
    }

    #[test]
    fn the_same_facts_give_the_same_rules() {
        let f = world(
            vec![
                item("ACME-246", Stage::Building),
                item("ACME-247", Stage::Ready),
                item("ACME-248", Stage::Ready),
            ],
            vec![
                change(
                    "ACME-246",
                    vec![fact(FactKind::Endpoint, "GET /o/{}", "acme/api", "a.ts")],
                    vec![],
                    &[("acme/api", "a.ts")],
                ),
                change(
                    "ACME-247",
                    vec![],
                    vec![fact(FactKind::Endpoint, "GET /o/{}", "acme/web", "w.ts")],
                    &[("acme/web", "w.ts")],
                ),
                change("ACME-248", vec![], vec![], &[("acme/docs", "d.md")]),
            ],
        );
        assert_eq!(analyze(&f), analyze(&f));
    }

    // ── The app map ────────────────────────────────────────────────────────

    use crate::course_map::{fixture::acme, read as read_map, AppMapState};

    /// A board of tickets whose files are (repo, path), with the app map read.
    fn mapped(tickets: &[(&str, &str, Stage, &str, &str)], map: AppMapState) -> Board {
        let items: Vec<ItemFacts> = tickets.iter().map(|t| item(t.0, t.2)).collect();
        let changes: Vec<(String, ChangeFacts)> = tickets
            .iter()
            .map(|t| change(t.0, vec![], vec![], &[(t.3, t.4)]))
            .collect();
        let mut f = world(items, changes);
        let open: Vec<(String, String)> = tickets
            .iter()
            .map(|t| (t.0.to_string(), t.0.to_string()))
            .collect();
        f.map = Some(std::sync::Arc::new(read_map(
            &map,
            &open,
            &f.changes,
            &Default::default(),
        )));
        f
    }

    fn fresh() -> AppMapState {
        AppMapState::Fresh(std::sync::Arc::new(acme()))
    }

    #[test]
    fn the_map_puts_an_endpoint_change_before_the_screen_that_calls_it() {
        let f = mapped(
            &[
                ("SHOP-1", "", Stage::Ready, "acme/api", "routes/orders.rs"),
                ("SHOP-2", "", Stage::Ready, "acme/web", "src/checkout.tsx"),
            ],
            fresh(),
        );
        let inf = analyze(&f);
        let r = inf
            .rules
            .iter()
            .find(|r| r.kind == RuleKind::StartAfter)
            .expect("a start_after from the map");
        assert_eq!(
            (r.subject.as_str(), r.object.as_deref()),
            ("SHOP-2", Some("SHOP-1"))
        );
        assert_eq!(r.condition, Some(Condition::Merged));
        assert_eq!(
            r.evidence[0].text,
            "SHOP-2's screen calls the endpoint SHOP-1 changes (api/routes/orders.rs:42 called from web/src/checkout.tsx:88)"
        );
        // Both touch the checkout journey, but they are already ordered: no
        // second suggestion for the pair.
        assert!(inf.sequences.is_empty());
        assert_eq!(inf.touches["SHOP-2"][0], "Checkout journey");
    }

    #[test]
    fn the_map_puts_shared_code_before_the_screen_that_uses_it() {
        let f = mapped(
            &[
                (
                    "SHOP-3",
                    "",
                    Stage::Building,
                    "acme/web",
                    "src/ui/Button.tsx",
                ),
                ("SHOP-2", "", Stage::Ready, "acme/web", "src/checkout.tsx"),
            ],
            fresh(),
        );
        let r = &analyze(&f).rules[0];
        assert_eq!(
            (r.subject.as_str(), r.object.as_deref()),
            ("SHOP-2", Some("SHOP-3"))
        );
        assert!(r.evidence[0].text.contains("shared code SHOP-3 changes"));
    }

    #[test]
    fn two_tickets_on_one_journey_go_in_sequence_and_are_never_called_parallel() {
        let f = mapped(
            &[
                ("SHOP-5", "", Stage::Ready, "acme/web", "src/cart.tsx"),
                (
                    "SHOP-2",
                    "",
                    Stage::Building,
                    "acme/web",
                    "src/checkout.tsx",
                ),
            ],
            fresh(),
        );
        let inf = analyze(&f);
        assert_eq!(inf.sequences.len(), 1);
        // The one further along goes first.
        assert_eq!(inf.sequences[0].first, "SHOP-2");
        assert_eq!(inf.sequences[0].journey, "Checkout");
        assert!(inf.rules.iter().all(|r| r.kind != RuleKind::ParallelWith));
    }

    #[test]
    fn a_person_who_ordered_the_pair_the_other_way_is_not_overruled() {
        let mut f = mapped(
            &[
                ("SHOP-1", "", Stage::Ready, "acme/api", "routes/orders.rs"),
                ("SHOP-2", "", Stage::Ready, "acme/web", "src/checkout.tsx"),
            ],
            fresh(),
        );
        f.rules.push(ExistingRule {
            id: "r".into(),
            subject: "SHOP-1".into(),
            kind: RuleKind::StartAfter,
            object: Some("SHOP-2".into()),
            condition: Some(Condition::Merged),
            binding: true,
            met: false,
        });
        let inf = analyze(&f);
        assert!(inf.rules.is_empty(), "{:?}", inf.rules);
        assert!(inf.sequences.is_empty());
    }

    #[test]
    fn with_no_map_the_old_reading_stands_and_one_note_says_why() {
        let f = mapped(
            &[
                ("SHOP-1", "", Stage::Ready, "acme/api", "routes/orders.rs"),
                ("SHOP-2", "", Stage::Ready, "acme/web", "src/checkout.tsx"),
            ],
            AppMapState::Missing,
        );
        let inf = analyze(&f);
        assert!(inf.rules.iter().all(|r| r.kind == RuleKind::ParallelWith));
        assert!(inf.sequences.is_empty() && inf.touches.is_empty());
        assert!(inf.map_note.unwrap().contains("No app map"));
        // A board that never asked the map has no note at all.
        let mut g = f.clone();
        g.map = None;
        assert!(analyze(&g).map_note.is_none());
    }
}
