//! The breakdown's edits as pure changes to a loaded voyage: each edit
//! either applies whole or is refused with why, in plain words. Every edit
//! that touches order is checked for a loop inside the voyage, and against
//! the team's other order rules, before it stands.
//! Owner: the model builder.

use std::collections::{BTreeMap, BTreeSet};

use common::course_model::Condition;
use common::order_rules::{self, Rule};
use common::voyage::{
    Check, DecisionKind, Dep, Item, ItemState, Milestone, Readiness, RunWhere, Size, Voyage,
    VoyageState,
};

use crate::routes::voyages::EditOp;

/// Who edits, and when.
pub struct Ctx<'a> {
    /// Words that name the caller (their name, login, email, user id), to
    /// tell whether an item's assignee is them.
    pub me: Vec<String>,
    /// The caller's name, for "by hand" lines.
    pub my_name: String,
    /// Today, as people say it ("14 Dec").
    pub today: String,
    /// Now (RFC 3339), for new items.
    pub now: String,
    /// The team's order rules from other sources and other voyages.
    pub team_rules: &'a [Rule],
    /// New ids (tests make them predictable).
    pub new_id: &'a (dyn Fn() -> String + Sync),
    /// The caller's user id (`USER#...`).
    pub me_id: String,
    /// The team's members, for giving items to people.
    pub members: &'a [common::voyage_assign::Member],
}

/// The member a word names: their user id, or their name.
fn member<'m>(ctx: &'m Ctx, who: &str) -> Option<&'m common::voyage_assign::Member> {
    let who = who.trim();
    ctx.members.iter().find(|m| m.id == who).or_else(|| {
        ctx.members
            .iter()
            .find(|m| m.name.eq_ignore_ascii_case(who))
    })
}

/// Gives an item to `who` by name (the older ops), through the same rules
/// as `assign` when `who` is a member; a name nobody on the team has is
/// kept as words (a tracker's outside person).
fn give_by_name(i: &mut Item, who: &str, ctx: &Ctx) {
    let who = who.trim();
    let by = common::voyage_assign::Actor {
        id: ctx.me_id.clone(),
        name: ctx.my_name.clone(),
    };
    match member(ctx, who) {
        Some(m) if !who.is_empty() => {
            let _ = common::voyage_assign::assign(i, Some(m), None, &by, &ctx.now);
        }
        _ => {
            if i.assignee != who {
                i.assigned_by = ctx.my_name.clone();
                i.assigned_by_id = ctx.me_id.clone();
                i.assignee_id.clear();
                i.accept = Default::default();
            }
            i.assignee = who.to_string();
        }
    }
}

/// What one edit did.
#[derive(Debug, Default, Clone, PartialEq)]
pub struct Applied {
    /// Logged as decisions: kind, text, item ids.
    pub decisions: Vec<(DecisionKind, String, Vec<String>)>,
    /// What CoderHelm changed by itself.
    pub notes: Vec<String>,
    /// "+1 split on 14 Dec": a change to the voyage's size after it started.
    pub scope: Vec<String>,
}

/// The items whose tickets should name a new assignee after an edit: those
/// given to someone or to no one (an assignment decision, or a changed
/// assignee by any op), and only those that have a ticket. Items with no
/// ticket yet get theirs named when it is made.
pub fn reassigned<'a>(
    before: &Voyage,
    after: &'a Voyage,
    decisions: &[(DecisionKind, String, Vec<String>)],
) -> Vec<&'a Item> {
    after
        .items
        .iter()
        .filter(|i| i.ticket.is_some())
        .filter(|i| {
            let decided = decisions
                .iter()
                .any(|(k, _, a)| *k == DecisionKind::Assignment && a.contains(&i.id));
            let changed = before
                .items
                .iter()
                .find(|b| b.id == i.id)
                .is_some_and(|b| b.assignee != i.assignee || b.assignee_id != i.assignee_id);
            decided || changed
        })
        .collect()
}

/// A "starts after" rule to write to Jira as a "Blocks" link (`add`) or to
/// take away there.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RuleLink {
    pub add: bool,
    /// The item that waits (its Jira key) and the one it waits on.
    pub blocked: String,
    pub blocker: String,
}

/// The Jira links an edit's `add_rule` and `remove_rule` ops call for: a
/// rule that now stands (or no longer does) between two items that both
/// have Jira tickets. Refused ops changed nothing, so they call for none.
pub fn rule_links(before: &Voyage, after: &Voyage, ops: &[EditOp]) -> Vec<RuleLink> {
    let jira_key = |v: &Voyage, id: &str| {
        v.items
            .iter()
            .find(|i| i.id == id)
            .and_then(|i| i.ticket.as_ref())
            .filter(|t| t.tracker != "github" && !t.key.is_empty())
            .map(|t| t.key.clone())
    };
    let waits = |v: &Voyage, me: &str, on: &str| {
        v.items
            .iter()
            .find(|i| i.id == me)
            .is_some_and(|i| i.depends_on.iter().any(|d| d.item == on))
    };
    let mut out: Vec<RuleLink> = Vec::new();
    for op in ops {
        let (item, after_ref, add) = match op {
            EditOp::AddRule { item, after, .. } => (item, after, true),
            EditOp::RemoveRule { item, after } => (item, after, false),
            _ => continue,
        };
        let (Some(k), Some(j)) = (find(after, item), find(after, after_ref)) else {
            continue;
        };
        let (me, on) = (after.items[k].id.clone(), after.items[j].id.clone());
        let (was, now) = (waits(before, &me, &on), waits(after, &me, &on));
        if was == now || now != add {
            continue;
        }
        let (Some(blocked), Some(blocker)) = (jira_key(after, &me), jira_key(after, &on)) else {
            continue;
        };
        let l = RuleLink {
            add,
            blocked,
            blocker,
        };
        if !out.contains(&l) {
            out.push(l);
        }
    }
    out
}

/// Whether the voyage is still being planned (nothing made outside).
pub fn planning(st: VoyageState) -> bool {
    matches!(
        st,
        VoyageState::Describing | VoyageState::Reading | VoyageState::Breakdown
    )
}

fn label(i: &Item) -> String {
    if !i.n.is_empty() {
        i.n.clone()
    } else if !i.key.is_empty() {
        i.key.clone()
    } else {
        i.title.clone()
    }
}

/// The index of the item a reference names: its id, its position (`2.1`) or
/// its key (or an older key).
pub fn find(v: &Voyage, r: &str) -> Option<usize> {
    let r = r.trim();
    v.items
        .iter()
        .position(|i| i.id == r)
        .or_else(|| v.items.iter().position(|i| i.n == r))
        .or_else(|| {
            v.items.iter().position(|i| {
                (!i.key.is_empty() && i.key.eq_ignore_ascii_case(r))
                    || i.aliases.iter().any(|a| a.eq_ignore_ascii_case(r))
            })
        })
}

fn find_ms(v: &Voyage, r: &str) -> Option<usize> {
    let r = r.trim();
    v.milestones
        .iter()
        .position(|m| m.id == r)
        .or_else(|| v.milestones.iter().position(|m| m.n.to_string() == r))
}

fn item_ref(v: &Voyage, r: &str) -> Result<usize, String> {
    find(v, r).ok_or_else(|| format!("There is no item \"{}\" in this voyage.", r.trim()))
}

fn started(i: &Item) -> bool {
    matches!(
        i.state,
        ItemState::Running | ItemState::InReview | ItemState::Merged | ItemState::Reverted
    )
}

fn state_words(s: ItemState) -> &'static str {
    match s {
        ItemState::Running => "is running",
        ItemState::InReview => "is in review",
        ItemState::Merged => "has merged",
        ItemState::Reverted => "was merged and reverted",
        ItemState::Dropped => "was dropped",
        _ => "has started",
    }
}

/// Positions again: milestones 1, 2, ...; items 1, 2, ... inside each, and
/// `n` = "<milestone>.<position>".
pub fn renumber(v: &mut Voyage) {
    v.milestones.sort_by_key(|m| m.n);
    for (k, m) in v.milestones.iter_mut().enumerate() {
        m.n = k as u32 + 1;
    }
    let pos: BTreeMap<String, u32> = v.milestones.iter().map(|m| (m.id.clone(), m.n)).collect();
    v.items.sort_by(|a, b| {
        let ka = (
            pos.get(&a.milestone_id).copied().unwrap_or(u32::MAX),
            a.order,
        );
        let kb = (
            pos.get(&b.milestone_id).copied().unwrap_or(u32::MAX),
            b.order,
        );
        ka.cmp(&kb)
    });
    let mut next: BTreeMap<String, u32> = BTreeMap::new();
    for i in v.items.iter_mut() {
        let k = next.entry(i.milestone_id.clone()).or_insert(0);
        *k += 1;
        i.order = *k;
        let m = pos.get(&i.milestone_id).copied().unwrap_or(0);
        i.n = format!("{m}.{k}");
    }
}

/// A loop in the voyage's own order, as the positions on it with the first
/// again at the end ("2.1, 2.3, 2.1"); `None` when there is none.
pub fn loop_in(items: &[Item]) -> Option<Vec<String>> {
    let idx: BTreeMap<&str, usize> = items
        .iter()
        .enumerate()
        .map(|(k, i)| (i.id.as_str(), k))
        .collect();
    let next = |k: usize| -> Vec<usize> {
        items[k]
            .depends_on
            .iter()
            .filter_map(|d| idx.get(d.item.as_str()).copied())
            .collect()
    };
    // 0 unseen, 1 on the path, 2 done.
    let mut mark = vec![0u8; items.len()];
    fn walk(
        k: usize,
        next: &dyn Fn(usize) -> Vec<usize>,
        mark: &mut [u8],
        path: &mut Vec<usize>,
    ) -> Option<Vec<usize>> {
        mark[k] = 1;
        path.push(k);
        for m in next(k) {
            if mark[m] == 1 {
                let at = path.iter().position(|p| *p == m).unwrap_or(0);
                let mut cyc = path[at..].to_vec();
                cyc.push(m);
                return Some(cyc);
            }
            if mark[m] == 0 {
                if let Some(c) = walk(m, next, mark, path) {
                    return Some(c);
                }
            }
        }
        path.pop();
        mark[k] = 2;
        None
    }
    for k in 0..items.len() {
        if mark[k] == 0 {
            let mut path = Vec::new();
            if let Some(c) = walk(k, &next, &mut mark, &mut path) {
                return Some(c.into_iter().map(|k| label(&items[k])).collect());
            }
        }
    }
    None
}

/// Refuses an order that can never be met: a loop inside the voyage, or one
/// that closes with the team's other rules.
pub fn check_order(v: &Voyage, team_rules: &[Rule]) -> Result<(), String> {
    if let Some(path) = loop_in(&v.items) {
        return Err(format!("That closes a loop: {}.", path.join(", ")));
    }
    let mine = format!("plan-{}-", v.id);
    let mut all: Vec<Rule> = team_rules
        .iter()
        .filter(|r| !r.id.starts_with(&mine))
        .cloned()
        .collect();
    all.extend(order_rules::voyage_rules(
        &v.id,
        &v.title,
        &v.items,
        &|_| None,
        0,
    ));
    match order_rules::find_cycle(&all, &[]) {
        Some(path) => Err(order_rules::RuleError::Cycle(path).message()),
        None => Ok(()),
    }
}

fn cond_words(c: Condition) -> &'static str {
    match c {
        Condition::Merged => "merges",
        Condition::OnStaging => "is on staging",
        Condition::InProduction => "is in production",
    }
}

/// The voyage's size now, items not dropped.
pub fn size(v: &Voyage) -> u32 {
    v.items
        .iter()
        .filter(|i| i.state != ItemState::Dropped)
        .count() as u32
}

fn new_item(v: &Voyage, ctx: &Ctx, milestone: &str, title: &str, origin: &str) -> Item {
    Item {
        id: (ctx.new_id)(),
        n: String::new(),
        key: String::new(),
        aliases: Vec::new(),
        milestone_id: milestone.to_string(),
        title: title.trim().to_string(),
        brief: String::new(),
        repo: v.repos.first().cloned().unwrap_or_default(),
        done_when: Vec::new(),
        touches: Vec::new(),
        areas: Vec::new(),
        touches_note: String::new(),
        not_in_item: String::new(),
        size: Default::default(),
        size_note: String::new(),
        readiness: Readiness::Ready,
        depends_on: Vec::new(),
        run_where: None,
        run_where_by: String::new(),
        assigned_by: String::new(),
        assignee_id: String::new(),
        assigned_by_id: String::new(),
        assigned_at: String::new(),
        accept: Default::default(),
        accept_print: String::new(),
        run_on: String::new(),
        run_on_label: String::new(),
        answered_at: String::new(),
        decline_reason: String::new(),
        told_at: String::new(),
        tracker: None,
        assignee: String::new(),
        state: if planning(v.state) {
            ItemState::Draft
        } else {
            ItemState::Waiting
        },
        ticket: None,
        runner: None,
        covers: Vec::new(),
        open_questions: Vec::new(),
        run_id: String::new(),
        pr_url: String::new(),
        pr_number: 0,
        status_line: String::new(),
        tracker_in_progress: String::new(),
        started_at: String::new(),
        tokens: 0,
        failed_checks: 0,
        failed_runs: 0,
        origin: origin.to_string(),
        added_at: ctx.now.clone(),
        order: u32::MAX,
    }
}

fn grows(v: &Voyage, by: u32) -> Result<(), String> {
    let cap = v.settings.growth_cap;
    if cap > 0 && !planning(v.state) && size(v) + by > cap {
        return Err(format!(
            "The voyage would grow past {cap} items. Raise the limit in the voyage settings first."
        ));
    }
    Ok(())
}

/// Applies one edit. On a refusal the voyage is left as it was.
pub fn apply(v: &mut Voyage, op: &EditOp, ctx: &Ctx) -> Result<Applied, String> {
    let before = v.clone();
    let out = apply_inner(v, op, ctx);
    match out {
        Ok(a) => {
            renumber(v);
            if let Err(why) = check_order(v, ctx.team_rules) {
                *v = before;
                return Err(why);
            }
            Ok(a)
        }
        Err(why) => {
            *v = before;
            Err(why)
        }
    }
}

fn apply_inner(v: &mut Voyage, op: &EditOp, ctx: &Ctx) -> Result<Applied, String> {
    let mut a = Applied::default();
    let planning_now = planning(v.state);
    match op {
        EditOp::Split { item, titles } => {
            let k = item_ref(v, item)?;
            let orig = v.items[k].clone();
            if started(&orig) || orig.state == ItemState::Dropped {
                return Err(format!(
                    "{} {}; it can't be split.",
                    label(&orig),
                    state_words(orig.state)
                ));
            }
            let titles: Vec<String> = titles
                .iter()
                .map(|t| t.trim().to_string())
                .filter(|t| !t.is_empty())
                .collect();
            let titles = if titles.len() >= 2 {
                titles
            } else if titles.len() == 1 {
                return Err("A split needs at least two titles.".into());
            } else {
                vec![
                    format!("{} (1 of 2)", orig.title),
                    format!("{} (2 of 2)", orig.title),
                ]
            };
            grows(v, titles.len() as u32 - 1)?;
            // The checks are shared out in order; the first part keeps the
            // item's id, key and ticket.
            let per = orig.done_when.len().div_ceil(titles.len()).max(1);
            let mut chunks = orig.done_when.chunks(per).map(|c| c.to_vec());
            let mut ids = vec![orig.id.clone()];
            v.items[k].title = titles[0].clone();
            v.items[k].done_when = chunks.next().unwrap_or_default();
            v.items[k].size_note.clear();
            let mut at = orig.order;
            for t in &titles[1..] {
                let mut part = new_item(v, ctx, &orig.milestone_id, t, "split");
                part.repo = orig.repo.clone();
                part.brief = orig.brief.clone();
                part.done_when = chunks.next().unwrap_or_default();
                part.depends_on = orig.depends_on.clone();
                part.run_where = orig.run_where;
                part.tracker = orig.tracker.clone();
                part.assignee = orig.assignee.clone();
                part.covers = orig.covers.clone();
                part.open_questions = orig.open_questions.clone();
                part.readiness = orig.readiness;
                part.state = if orig.state == ItemState::Draft {
                    ItemState::Draft
                } else {
                    ItemState::Waiting
                };
                at += 1;
                part.order = at;
                ids.push(part.id.clone());
                // Make room after the original.
                for i in v.items.iter_mut() {
                    if i.milestone_id == orig.milestone_id && i.order >= at {
                        i.order += 1;
                    }
                }
                v.items.push(part);
            }
            // What waited on the item waits on every part.
            for i in v.items.iter_mut() {
                if ids.contains(&i.id) {
                    continue;
                }
                if let Some(d) = i.depends_on.iter().find(|d| d.item == orig.id).cloned() {
                    for id in &ids[1..] {
                        if !i.depends_on.iter().any(|x| &x.item == id) {
                            i.depends_on.push(Dep {
                                item: id.clone(),
                                ..d.clone()
                            });
                        }
                    }
                }
            }
            let n = titles.len();
            a.decisions.push((
                DecisionKind::Split,
                format!("Split {} into {n}: {}.", label(&orig), titles.join("; ")),
                ids,
            ));
            if !planning_now {
                a.scope.push(format!("+{} split on {}", n - 1, ctx.today));
            }
        }
        EditOp::Merge { items } => {
            let mut ks: Vec<usize> = Vec::new();
            for r in items {
                let k = item_ref(v, r)?;
                if !ks.contains(&k) {
                    ks.push(k);
                }
            }
            if ks.len() < 2 {
                return Err("Pick at least two items to merge.".into());
            }
            for &k in &ks {
                let i = &v.items[k];
                if started(i) || i.state == ItemState::Dropped {
                    return Err(format!(
                        "{} {}; it can't be merged.",
                        label(i),
                        state_words(i.state)
                    ));
                }
            }
            let first = ks[0];
            let gone: Vec<Item> = ks[1..].iter().map(|&k| v.items[k].clone()).collect();
            let gone_ids: BTreeSet<String> = gone.iter().map(|i| i.id.clone()).collect();
            let keep_id = v.items[first].id.clone();
            let labels: Vec<String> = ks.iter().map(|&k| label(&v.items[k])).collect();
            {
                let f = &mut v.items[first];
                for g in &gone {
                    if !g.brief.trim().is_empty() {
                        if !f.brief.is_empty() {
                            f.brief.push_str("\n\n");
                        }
                        f.brief.push_str(g.brief.trim());
                    }
                    f.done_when.extend(g.done_when.iter().cloned());
                    for t in &g.touches {
                        if !f.touches.contains(t) {
                            f.touches.push(t.clone());
                        }
                    }
                    for t in &g.areas {
                        if !f.areas.contains(t) {
                            f.areas.push(t.clone());
                        }
                    }
                    for c in &g.covers {
                        if !f.covers.contains(c) {
                            f.covers.push(c.clone());
                        }
                    }
                    for q in &g.open_questions {
                        if !f.open_questions.contains(q) {
                            f.open_questions.push(q.clone());
                        }
                    }
                    for d in &g.depends_on {
                        if d.item != keep_id && !f.depends_on.iter().any(|x| x.item == d.item) {
                            f.depends_on.push(d.clone());
                        }
                    }
                    let rank = |s: Size| match s {
                        Size::Small => 0,
                        Size::Medium => 1,
                        Size::Large => 2,
                    };
                    if rank(g.size) > rank(f.size) {
                        f.size = g.size;
                    }
                }
                f.depends_on.retain(|d| !gone_ids.contains(&d.item));
            }
            // Drafts go; made items are kept as dropped, for the record.
            if planning_now {
                v.items.retain(|i| !gone_ids.contains(&i.id));
            } else {
                for i in v.items.iter_mut().filter(|i| gone_ids.contains(&i.id)) {
                    i.state = ItemState::Dropped;
                    i.depends_on.clear();
                }
            }
            // What waited on a merged item waits on the one that holds it.
            for i in v.items.iter_mut().filter(|i| i.id != keep_id) {
                let mut moved: Option<Dep> = None;
                i.depends_on.retain(|d| {
                    if gone_ids.contains(&d.item) {
                        moved.get_or_insert(d.clone());
                        false
                    } else {
                        true
                    }
                });
                if let Some(d) = moved {
                    if !i.depends_on.iter().any(|x| x.item == keep_id) {
                        i.depends_on.push(Dep {
                            item: keep_id.clone(),
                            ..d
                        });
                    }
                }
            }
            let mut affects = vec![keep_id];
            affects.extend(gone_ids.iter().cloned());
            a.decisions.push((
                DecisionKind::Merge,
                format!("Merged {} into {}.", labels[1..].join(", "), labels[0]),
                affects,
            ));
            if !planning_now {
                a.scope.push(format!(
                    "-{} merged into {} on {}",
                    gone.len(),
                    labels[0],
                    ctx.today
                ));
            }
        }
        EditOp::Move {
            items,
            milestone,
            position,
        } => {
            let m = find_ms(v, milestone)
                .ok_or_else(|| format!("There is no milestone \"{}\".", milestone.trim()))?;
            let mid = v.milestones[m].id.clone();
            let mut ids: Vec<String> = Vec::new();
            for r in items {
                let k = item_ref(v, r)?;
                let id = v.items[k].id.clone();
                if !ids.contains(&id) {
                    ids.push(id);
                }
            }
            if ids.is_empty() {
                return Err("Pick the items to move.".into());
            }
            // The target milestone's other items in order, with the moved
            // ones put in at the position.
            let mut rest: Vec<&Item> = v
                .items
                .iter()
                .filter(|i| i.milestone_id == mid && !ids.contains(&i.id))
                .collect();
            rest.sort_by_key(|i| i.order);
            let mut order: Vec<String> = rest.iter().map(|i| i.id.clone()).collect();
            let at = position
                .map(|p| (p.max(1) as usize - 1).min(order.len()))
                .unwrap_or(order.len());
            for (n, id) in ids.iter().enumerate() {
                order.insert(at + n, id.clone());
            }
            for i in v.items.iter_mut() {
                if let Some(p) = order.iter().position(|x| *x == i.id) {
                    i.milestone_id = mid.clone();
                    i.order = p as u32 + 1;
                }
            }
        }
        EditOp::RunOn {
            items,
            run_where,
            assignee,
        } => {
            if *run_where == RunWhere::Ask {
                return Err("\"Ask each time\" is for the voyage, not one item.".into());
            }
            let mut ks = Vec::new();
            for r in items {
                ks.push(item_ref(v, r)?);
            }
            for &k in &ks {
                let i = &v.items[k];
                if i.state.is_finished() {
                    return Err(format!(
                        "{} {}; where it runs can't change.",
                        label(i),
                        state_words(i.state)
                    ));
                }
                let who = assignee.as_deref().unwrap_or(&i.assignee).trim();
                if *run_where == RunWhere::Machine {
                    let mine =
                        !who.is_empty() && ctx.me.iter().any(|m| m.eq_ignore_ascii_case(who));
                    if !mine {
                        return Err(if who.is_empty() {
                            format!(
                                "{} has no assignee. Only the assignee can send an item to their own machine.",
                                label(i)
                            )
                        } else {
                            format!("Only {who} can send {} to their own machine.", label(i))
                        });
                    }
                }
            }
            for &k in &ks {
                let i = &mut v.items[k];
                i.run_where = Some(*run_where);
                if let Some(who) = assignee {
                    give_by_name(i, who, ctx);
                }
            }
        }
        EditOp::Assign { items, to, how, .. } => {
            let to = match to.as_deref().map(str::trim).filter(|t| !t.is_empty()) {
                None => None,
                Some(t) => Some(member(ctx, t).ok_or_else(|| {
                    "That person isn't on this team. Only members can be given items.".to_string()
                })?),
            };
            let mut ks = Vec::new();
            for r in items {
                ks.push(item_ref(v, r)?);
            }
            let by = common::voyage_assign::Actor {
                id: ctx.me_id.clone(),
                name: ctx.my_name.clone(),
            };
            // All or nothing: check every item first.
            for &k in &ks {
                let mut probe = v.items[k].clone();
                common::voyage_assign::assign(&mut probe, to, *how, &by, &ctx.now)?;
            }
            for &k in &ks {
                let i = &mut v.items[k];
                let done = common::voyage_assign::assign(i, to, *how, &by, &ctx.now)?;
                let mut text = done.text;
                if let Some(from) = done.moved_from {
                    text.push_str(&format!(" (was {from})"));
                }
                a.decisions
                    .push((DecisionKind::Assignment, text, vec![i.id.clone()]));
            }
        }
        EditOp::Update { item, patch } => {
            let k = item_ref(v, item)?;
            if v.items[k].state.is_finished() {
                return Err(format!(
                    "{} {}; it can't be changed.",
                    label(&v.items[k]),
                    state_words(v.items[k].state)
                ));
            }
            let mut scope_words: Vec<&str> = Vec::new();
            let i = &mut v.items[k];
            if let Some(t) = &patch.title {
                if t.trim().is_empty() {
                    return Err("An item needs a title.".into());
                }
                i.title = t.trim().to_string();
            }
            if let Some(b) = &patch.brief {
                i.brief = b.trim().to_string();
            }
            if let Some(r) = &patch.repo {
                let r = r.trim().trim_matches('/');
                if common::voyage::github_key(r, 1).is_none() {
                    return Err(format!("\"{r}\" isn't a repository like acme/web."));
                }
                i.repo = r.to_string();
            }
            if let Some(checks) = &patch.done_when {
                let next: Vec<Check> = checks
                    .iter()
                    .map(|t| t.trim())
                    .filter(|t| !t.is_empty())
                    .map(|t| {
                        i.done_when
                            .iter()
                            .find(|c| c.text == t)
                            .cloned()
                            .unwrap_or(Check {
                                text: t.to_string(),
                                source: String::new(),
                                met: false,
                            })
                    })
                    .collect();
                if next != i.done_when {
                    i.done_when = next;
                    scope_words.push("what done means");
                }
            }
            if let Some(n) = &patch.not_in_item {
                if n.trim() != i.not_in_item {
                    i.not_in_item = n.trim().to_string();
                    scope_words.push("what it leaves out");
                }
            }
            if let Some(s) = patch.size {
                i.size = s;
            }
            if let Some(who) = &patch.assignee {
                let was = (i.assignee.clone(), i.assignee_id.clone());
                give_by_name(i, who, ctx);
                if i.run_where == Some(RunWhere::Machine)
                    && !ctx.me.iter().any(|m| m.eq_ignore_ascii_case(who.trim()))
                {
                    // Another person's machine is theirs to pick.
                    i.run_where = Some(RunWhere::Assignee);
                }
                if (i.assignee.as_str(), i.assignee_id.as_str()) != (was.0.as_str(), was.1.as_str())
                {
                    let text = if i.assignee.is_empty() {
                        format!("{} has no assignee now.", label(i))
                    } else {
                        format!("Gave {} to {}.", label(i), i.assignee)
                    };
                    a.decisions
                        .push((DecisionKind::Assignment, text, vec![i.id.clone()]));
                }
            }
            if let Some(t) = &patch.tracker {
                if i.ticket.is_some() {
                    return Err(format!(
                        "{} already has a ticket. Switch where tickets live from the voyage instead.",
                        label(i)
                    ));
                }
                i.tracker = Some(t.clone());
            }
            if !scope_words.is_empty() {
                a.decisions.push((
                    DecisionKind::Scope,
                    format!("Changed {} of {}.", scope_words.join(" and "), label(i)),
                    vec![i.id.clone()],
                ));
            }
        }
        EditOp::AddItem {
            milestone,
            title,
            repo,
        } => {
            if title.trim().is_empty() {
                return Err("An item needs a title.".into());
            }
            if v.items.len() >= common::voyage::MAX_ITEMS {
                return Err(format!(
                    "A voyage holds at most {} items. Start a second voyage for the rest.",
                    common::voyage::MAX_ITEMS
                ));
            }
            grows(v, 1)?;
            let m = find_ms(v, milestone)
                .ok_or_else(|| format!("There is no milestone \"{}\".", milestone.trim()))?;
            let mid = v.milestones[m].id.clone();
            let mut it = new_item(v, ctx, &mid, title, "by_hand");
            if let Some(r) = repo.as_deref().map(str::trim).filter(|r| !r.is_empty()) {
                if common::voyage::github_key(r, 1).is_none() {
                    return Err(format!("\"{r}\" isn't a repository like acme/web."));
                }
                it.repo = r.trim_matches('/').to_string();
            }
            let id = it.id.clone();
            v.items.push(it);
            a.decisions.push((
                DecisionKind::Scope,
                format!(
                    "Added \"{}\" to milestone {}, by hand.",
                    title.trim(),
                    v.milestones[m].n
                ),
                vec![id],
            ));
            if !planning_now {
                a.scope
                    .push(format!("+1 added by {} on {}", ctx.my_name, ctx.today));
            }
        }
        EditOp::Remove { item } => {
            let k = item_ref(v, item)?;
            let it = v.items[k].clone();
            if started(&it) {
                return Err(format!(
                    "{} {}; it can't be removed. Drop it from its replan page instead.",
                    label(&it),
                    state_words(it.state)
                ));
            }
            if it.state == ItemState::Dropped {
                return Err(format!("{} was already dropped.", label(&it)));
            }
            if it.state == ItemState::Draft {
                v.items.remove(k);
            } else {
                v.items[k].state = ItemState::Dropped;
                v.items[k].depends_on.clear();
            }
            // Nothing waits on an item that will never merge.
            let mut freed = Vec::new();
            for i in v.items.iter_mut() {
                let had = i.depends_on.len();
                i.depends_on.retain(|d| d.item != it.id);
                if i.depends_on.len() != had {
                    freed.push(label(i));
                }
            }
            if !freed.is_empty() {
                a.notes.push(format!(
                    "{} no longer wait on {}.",
                    freed.join(", "),
                    label(&it)
                ));
            }
            a.decisions.push((
                if it.state == ItemState::Draft {
                    DecisionKind::Scope
                } else {
                    DecisionKind::Drop
                },
                format!("Removed {} \"{}\".", label(&it), it.title),
                vec![it.id.clone()],
            ));
            if !planning_now {
                a.scope.push(format!("-1 dropped on {}", ctx.today));
            }
        }
        EditOp::AddMilestone { title } => {
            if title.trim().is_empty() {
                return Err("A milestone needs a title.".into());
            }
            let n = v.milestones.iter().map(|m| m.n).max().unwrap_or(0) + 1;
            v.milestones.push(Milestone {
                id: (ctx.new_id)(),
                n,
                title: title.trim().to_string(),
                end_check: Default::default(),
                state: Default::default(),
                approved_by: String::new(),
                done_at: String::new(),
            });
        }
        EditOp::RenameMilestone { milestone, title } => {
            let m = find_ms(v, milestone)
                .ok_or_else(|| format!("There is no milestone \"{}\".", milestone.trim()))?;
            if title.trim().is_empty() {
                return Err("A milestone needs a title.".into());
            }
            v.milestones[m].title = title.trim().to_string();
        }
        EditOp::SetEndCheck {
            milestone,
            end_check,
        } => {
            let m = find_ms(v, milestone)
                .ok_or_else(|| format!("There is no milestone \"{}\".", milestone.trim()))?;
            let mut c = end_check.clone();
            // How it ends is chosen here; whether it passed is not.
            c.status = v.milestones[m].end_check.status.clone();
            c.at = v.milestones[m].end_check.at.clone();
            if c.status.is_empty() {
                c.status = "not_run".into();
            }
            v.milestones[m].end_check = c;
        }
        EditOp::AddRule {
            item,
            after,
            condition,
        } => {
            let k = item_ref(v, item)?;
            let j = item_ref(v, after)?;
            let (i, o) = (&v.items[k], &v.items[j]);
            if k == j {
                return Err(format!("{} can't wait on itself.", label(i)));
            }
            if started(i) {
                return Err(format!(
                    "{} {}; it can't wait on anything now.",
                    label(i),
                    state_words(i.state)
                ));
            }
            if o.state == ItemState::Dropped {
                return Err(format!("{} was dropped; nothing can wait on it.", label(o)));
            }
            if i.depends_on.len() >= common::voyage::MAX_DEPS {
                return Err(format!(
                    "{} already waits on {} items, the most one item can.",
                    label(i),
                    common::voyage::MAX_DEPS
                ));
            }
            let cond = condition.unwrap_or(Condition::Merged);
            let (il, ol, oid, iid) = (label(i), label(o), o.id.clone(), i.id.clone());
            let deps = &mut v.items[k].depends_on;
            match deps.iter_mut().find(|d| d.item == oid) {
                Some(d) if d.condition == cond => {
                    return Err(format!(
                        "{il} already starts after {ol} {}.",
                        cond_words(cond)
                    ))
                }
                Some(d) => d.condition = cond,
                None => deps.push(Dep {
                    item: oid.clone(),
                    condition: cond,
                    why: String::new(),
                }),
            }
            a.decisions.push((
                DecisionKind::OrderRule,
                format!("{il} starts after {ol} {}.", cond_words(cond)),
                vec![iid, oid],
            ));
        }
        EditOp::RemoveRule { item, after } => {
            let k = item_ref(v, item)?;
            let j = item_ref(v, after)?;
            let oid = v.items[j].id.clone();
            let (il, ol) = (label(&v.items[k]), label(&v.items[j]));
            let had = v.items[k].depends_on.len();
            v.items[k].depends_on.retain(|d| d.item != oid);
            if v.items[k].depends_on.len() == had {
                return Err(format!("{il} doesn't wait on {ol}."));
            }
            a.decisions.push((
                DecisionKind::OrderRule,
                format!("{il} no longer waits on {ol}."),
                vec![v.items[k].id.clone(), oid],
            ));
        }
        EditOp::Ask { .. } => {
            return Err(
                "CoderHelm couldn't turn that request into changes. Try other words, or edit the items directly."
                    .into(),
            );
        }
    }
    Ok(a)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::routes::voyages::ItemPatch;
    use std::sync::atomic::{AtomicU32, Ordering};

    pub(crate) fn sample() -> Voyage {
        serde_json::from_value(serde_json::json!({
            "id": "V1", "title": "Saved addresses", "state": "breakdown",
            "owner": "USER#dana", "owner_name": "Dana Ortiz",
            "repos": ["acme/web"], "settings": {}, "created_at": "2026-12-07T14:02:11Z",
            "milestones": [
                {"id": "M1", "n": 1, "title": "Store addresses"},
                {"id": "M2", "n": 2, "title": "Pick one at checkout"}
            ],
            "items": [
                {"id": "A", "n": "1.1", "key": "HELM-1", "milestone_id": "M1", "title": "Table", "repo": "acme/api", "order": 1,
                 "done_when": [{"text": "a"}, {"text": "b"}, {"text": "c"}, {"text": "d"}]},
                {"id": "B", "n": "1.2", "key": "HELM-2", "milestone_id": "M1", "title": "API", "repo": "acme/api", "order": 2,
                 "depends_on": [{"item": "A"}]},
                {"id": "C", "n": "2.1", "key": "HELM-3", "milestone_id": "M2", "title": "Picker", "repo": "acme/web", "order": 1,
                 "depends_on": [{"item": "B"}], "assignee": "Sam Lee"}
            ]
        }))
        .unwrap()
    }

    fn ctx<'a>(rules: &'a [Rule], ids: &'a (dyn Fn() -> String + Sync)) -> Ctx<'a> {
        Ctx {
            me: vec!["Dana Ortiz".into(), "USER#dana".into()],
            my_name: "Dana Ortiz".into(),
            today: "14 Dec".into(),
            now: "2026-12-14T09:00:00Z".into(),
            team_rules: rules,
            new_id: ids,
            me_id: "USER#dana".into(),
            members: team(),
        }
    }

    fn team() -> &'static [common::voyage_assign::Member] {
        use common::voyage_assign::Member;
        Box::leak(Box::new(vec![
            Member {
                id: "USER#dana".into(),
                name: "Dana Ortiz".into(),
                role_level: 1,
                github_linked: true,
            },
            Member {
                id: "USER#sam".into(),
                name: "Sam Lee".into(),
                role_level: 1,
                github_linked: true,
            },
            Member {
                id: "USER#vi".into(),
                name: "Vi Reader".into(),
                role_level: 0,
                github_linked: false,
            },
        ]))
    }

    #[test]
    fn assigning_someone_else_is_a_request_logged_as_a_decision() {
        use common::voyage::Accept;
        let mut v = sample();
        let ids = counter();
        let c = ctx(&[], &ids);
        let op = EditOp::Assign {
            items: vec!["1.1".into(), "1.2".into()],
            to: Some("USER#sam".into()),
            how: Some(RunWhere::Machine),
            move_now: false,
        };
        let a = apply(&mut v, &op, &c).unwrap();
        assert_eq!(v.items[0].accept, Accept::Pending);
        assert_eq!(v.items[0].assignee_id, "USER#sam");
        assert_eq!(v.items[0].run_where_by, "USER#dana");
        assert_eq!(a.decisions.len(), 2);
        assert_eq!(a.decisions[0].0, DecisionKind::Assignment);
        assert_eq!(
            a.decisions[0].1,
            "1.1 to Sam Lee, CoderHelm on Sam's machine (waits for their yes)"
        );

        // Herself: no request.
        let op = EditOp::Assign {
            items: vec!["2.1".into()],
            to: Some("Dana Ortiz".into()),
            how: Some(RunWhere::Cloud),
            move_now: false,
        };
        let a = apply(&mut v, &op, &c).unwrap();
        assert_eq!(v.items[2].accept, Accept::None);
        assert!(a.decisions[0].1.ends_with("(was Sam Lee)"));

        // Not on the team, or a viewer: refused, nothing changed.
        let before = v.clone();
        let op = EditOp::Assign {
            items: vec!["1.1".into(), "1.2".into()],
            to: Some("USER#outsider".into()),
            how: None,
            move_now: false,
        };
        assert!(apply(&mut v, &op, &c)
            .unwrap_err()
            .contains("isn't on this team"));
        let op = EditOp::Assign {
            items: vec!["1.1".into()],
            to: Some("USER#vi".into()),
            how: None,
            move_now: false,
        };
        assert!(apply(&mut v, &op, &c)
            .unwrap_err()
            .contains("can only read"));
        assert_eq!(v, before);
    }

    fn counter() -> impl Fn() -> String + Sync {
        let n = AtomicU32::new(0);
        move || format!("N{}", n.fetch_add(1, Ordering::SeqCst) + 1)
    }

    #[test]
    fn a_loop_is_refused_with_its_positions() {
        let mut v = sample();
        let ids = counter();
        let c = ctx(&[], &ids);
        let op = EditOp::AddRule {
            item: "1.1".into(),
            after: "2.1".into(),
            condition: None,
        };
        let why = apply(&mut v, &op, &c).unwrap_err();
        assert_eq!(why, "That closes a loop: 1.1, 2.1, 1.2, 1.1.");
        // Nothing changed.
        assert_eq!(v, sample());
    }

    #[test]
    fn a_loop_with_the_teams_rules_is_refused_too() {
        let mut v = sample();
        // A person's rule elsewhere: HELM-1 starts after HELM-3 merges.
        let r = order_rules::draft_to_rule(
            &order_rules::Draft {
                subject_key: "HELM-1".into(),
                kind: Some(order_rules::RuleKind::StartAfter),
                object_key: Some("HELM-3".into()),
                ..Default::default()
            },
            order_rules::Source::Person,
            true,
            "USER#sam",
            1,
        )
        .unwrap();
        let rules = [r];
        let ids = counter();
        let c = ctx(&rules, &ids);
        // Fine inside the voyage, but closes a loop with Sam's rule.
        assert!(check_order(&v, &rules).is_err());
        v.items[2].depends_on.clear();
        assert!(check_order(&v, &rules).is_ok());
        let op = EditOp::AddRule {
            item: "C".into(),
            after: "B".into(),
            condition: Some(Condition::OnStaging),
        };
        let why = apply(&mut v, &op, &c).unwrap_err();
        assert!(why.starts_with("That order can never be met"), "{why}");
    }

    #[test]
    fn rules_add_change_and_go() {
        let mut v = sample();
        let ids = counter();
        let c = ctx(&[], &ids);
        let a = apply(
            &mut v,
            &EditOp::AddRule {
                item: "C".into(),
                after: "A".into(),
                condition: Some(Condition::OnStaging),
            },
            &c,
        )
        .unwrap();
        assert_eq!(a.decisions[0].1, "2.1 starts after 1.1 is on staging.");
        assert_eq!(v.items[2].depends_on.len(), 2);
        let again = apply(
            &mut v,
            &EditOp::AddRule {
                item: "C".into(),
                after: "A".into(),
                condition: Some(Condition::OnStaging),
            },
            &c,
        )
        .unwrap_err();
        assert_eq!(again, "2.1 already starts after 1.1 is on staging.");
        assert_eq!(
            apply(
                &mut v,
                &EditOp::AddRule {
                    item: "C".into(),
                    after: "C".into(),
                    condition: None
                },
                &c
            )
            .unwrap_err(),
            "2.1 can't wait on itself."
        );
        apply(
            &mut v,
            &EditOp::RemoveRule {
                item: "2.1".into(),
                after: "HELM-1".into(),
            },
            &c,
        )
        .unwrap();
        assert_eq!(
            apply(
                &mut v,
                &EditOp::RemoveRule {
                    item: "2.1".into(),
                    after: "1.1".into()
                },
                &c
            )
            .unwrap_err(),
            "2.1 doesn't wait on 1.1."
        );
    }

    #[test]
    fn split_shares_checks_and_dependents_wait_on_every_part() {
        let mut v = sample();
        v.state = VoyageState::Running;
        for i in v.items.iter_mut() {
            i.state = ItemState::Waiting;
        }
        let ids = counter();
        let c = ctx(&[], &ids);
        let a = apply(
            &mut v,
            &EditOp::Split {
                item: "1.1".into(),
                titles: vec![],
            },
            &c,
        )
        .unwrap();
        assert_eq!(v.items.len(), 4);
        let part = v.items.iter().find(|i| i.id == "N1").unwrap();
        assert_eq!(part.n, "1.2");
        assert_eq!(part.origin, "split");
        assert_eq!(part.done_when.len(), 2);
        assert_eq!(part.state, ItemState::Waiting);
        let b = v.items.iter().find(|i| i.id == "B").unwrap();
        assert_eq!(b.n, "1.3");
        assert!(b.depends_on.iter().any(|d| d.item == "N1"));
        assert_eq!(a.scope, vec!["+1 split on 14 Dec".to_string()]);
        assert_eq!(a.decisions[0].0, DecisionKind::Split);
    }

    #[test]
    fn merge_moves_waits_to_the_item_that_holds_them() {
        let mut v = sample();
        let ids = counter();
        let c = ctx(&[], &ids);
        let a = apply(
            &mut v,
            &EditOp::Merge {
                items: vec!["1.1".into(), "1.2".into()],
            },
            &c,
        )
        .unwrap();
        assert_eq!(v.items.len(), 2);
        let pick = v.items.iter().find(|i| i.id == "C").unwrap();
        assert_eq!(pick.depends_on[0].item, "A");
        assert_eq!(a.decisions[0].1, "Merged 1.2 into 1.1.");
        // Planning: nothing counted as growth.
        assert!(a.scope.is_empty());
    }

    #[test]
    fn started_items_are_refused_in_plain_words() {
        let mut v = sample();
        v.items[0].state = ItemState::Running;
        let ids = counter();
        let c = ctx(&[], &ids);
        let why = apply(
            &mut v,
            &EditOp::Split {
                item: "A".into(),
                titles: vec![],
            },
            &c,
        )
        .unwrap_err();
        assert_eq!(why, "1.1 is running; it can't be split.");
        let why = apply(&mut v, &EditOp::Remove { item: "A".into() }, &c).unwrap_err();
        assert!(why.starts_with("1.1 is running; it can't be removed."));
        let why = apply(&mut v, &EditOp::Remove { item: "ZZ".into() }, &c).unwrap_err();
        assert_eq!(why, "There is no item \"ZZ\" in this voyage.");
    }

    #[test]
    fn only_the_assignee_picks_their_own_machine() {
        let mut v = sample();
        let ids = counter();
        let c = ctx(&[], &ids);
        let why = apply(
            &mut v,
            &EditOp::RunOn {
                items: vec!["C".into()],
                run_where: RunWhere::Machine,
                assignee: None,
            },
            &c,
        )
        .unwrap_err();
        assert_eq!(why, "Only Sam Lee can send 2.1 to their own machine.");
        apply(
            &mut v,
            &EditOp::RunOn {
                items: vec!["C".into()],
                run_where: RunWhere::Machine,
                assignee: Some("Dana Ortiz".into()),
            },
            &c,
        )
        .unwrap();
        assert_eq!(v.items[2].run_where, Some(RunWhere::Machine));
        assert_eq!(v.items[2].assignee, "Dana Ortiz");
        apply(
            &mut v,
            &EditOp::RunOn {
                items: vec!["A".into(), "B".into()],
                run_where: RunWhere::Cloud,
                assignee: None,
            },
            &c,
        )
        .unwrap();
        assert_eq!(v.items[0].run_where, Some(RunWhere::Cloud));
    }

    #[test]
    fn move_add_remove_and_milestones() {
        let mut v = sample();
        v.state = VoyageState::Running;
        v.items[0].state = ItemState::Merged;
        v.items[1].state = ItemState::Waiting;
        v.items[2].state = ItemState::Waiting;
        let ids = counter();
        let c = ctx(&[], &ids);
        apply(
            &mut v,
            &EditOp::AddMilestone {
                title: "Docs".into(),
            },
            &c,
        )
        .unwrap();
        assert_eq!(v.milestones[2].n, 3);
        let a = apply(
            &mut v,
            &EditOp::AddItem {
                milestone: "3".into(),
                title: "Help page".into(),
                repo: None,
            },
            &c,
        )
        .unwrap();
        assert_eq!(
            a.scope,
            vec!["+1 added by Dana Ortiz on 14 Dec".to_string()]
        );
        let added = v.items.iter().find(|i| i.title == "Help page").unwrap();
        assert_eq!(added.n, "3.1");
        assert_eq!(added.state, ItemState::Waiting);
        apply(
            &mut v,
            &EditOp::Move {
                items: vec!["2.1".into()],
                milestone: "M1".into(),
                position: Some(1),
            },
            &c,
        )
        .unwrap();
        let moved = v.items.iter().find(|i| i.id == "C").unwrap();
        assert_eq!(moved.n, "1.1");
        let a = apply(&mut v, &EditOp::Remove { item: "B".into() }, &c).unwrap();
        let b = v.items.iter().find(|i| i.id == "B").unwrap();
        assert_eq!(b.state, ItemState::Dropped);
        let cc = v.items.iter().find(|i| i.id == "C").unwrap();
        assert!(cc.depends_on.is_empty());
        assert_eq!(a.decisions[0].0, DecisionKind::Drop);
        apply(
            &mut v,
            &EditOp::RenameMilestone {
                milestone: "M2".into(),
                title: "Checkout".into(),
            },
            &c,
        )
        .unwrap();
        assert_eq!(v.milestones[1].title, "Checkout");
        // A growth cap asks first.
        v.settings.growth_cap = 3;
        let why = apply(
            &mut v,
            &EditOp::AddItem {
                milestone: "M2".into(),
                title: "More".into(),
                repo: None,
            },
            &c,
        )
        .unwrap_err();
        assert!(why.starts_with("The voyage would grow past 3 items."));
    }

    #[test]
    fn update_logs_scope_changes() {
        let mut v = sample();
        let ids = counter();
        let c = ctx(&[], &ids);
        let a = apply(
            &mut v,
            &EditOp::Update {
                item: "B".into(),
                patch: ItemPatch {
                    title: Some("Addresses API".into()),
                    done_when: Some(vec!["Lists a shopper's addresses".into()]),
                    ..Default::default()
                },
            },
            &c,
        )
        .unwrap();
        assert_eq!(v.items[1].title, "Addresses API");
        assert_eq!(a.decisions[0].0, DecisionKind::Scope);
        assert_eq!(a.decisions[0].1, "Changed what done means of 1.2.");
        let why = apply(
            &mut v,
            &EditOp::Update {
                item: "B".into(),
                patch: ItemPatch {
                    repo: Some("web".into()),
                    ..Default::default()
                },
            },
            &c,
        )
        .unwrap_err();
        assert_eq!(why, "\"web\" isn't a repository like acme/web.");
    }

    fn ticketed() -> Voyage {
        let mut v = sample();
        for (id, key) in [("A", "ACME-3"), ("B", "ACME-5")] {
            let i = v.items.iter_mut().find(|i| i.id == id).unwrap();
            i.ticket = Some(common::voyage::TicketLink {
                tracker: "jira".into(),
                key: key.into(),
                url: format!("https://acme.atlassian.net/browse/{key}"),
                linked: true,
            });
        }
        v
    }

    #[test]
    fn a_reassign_while_planning_reaches_items_with_tickets_only() {
        let before = ticketed();
        assert!(planning(before.state));
        let mut v = before.clone();
        let ids = counter();
        let c = ctx(&[], &ids);
        let a = apply(
            &mut v,
            &EditOp::Update {
                item: "B".into(),
                patch: ItemPatch {
                    assignee: Some("Sam Lee".into()),
                    ..Default::default()
                },
            },
            &c,
        )
        .unwrap();
        assert_eq!(
            a.decisions,
            vec![(
                DecisionKind::Assignment,
                "Gave 1.2 to Sam Lee.".to_string(),
                vec!["B".to_string()]
            )]
        );
        // C has no ticket: given too, but nothing to write to yet.
        let a2 = apply(
            &mut v,
            &EditOp::Update {
                item: "C".into(),
                patch: ItemPatch {
                    assignee: Some("Dana Ortiz".into()),
                    ..Default::default()
                },
            },
            &c,
        )
        .unwrap();
        let mut d = a.decisions.clone();
        d.extend(a2.decisions);
        let given: Vec<&str> = reassigned(&before, &v, &d)
            .iter()
            .map(|i| i.id.as_str())
            .collect();
        assert_eq!(given, vec!["B"]);
        // Unassigned: the same ticket is written (to no one).
        let before = v.clone();
        let a = apply(
            &mut v,
            &EditOp::Update {
                item: "B".into(),
                patch: ItemPatch {
                    assignee: Some(String::new()),
                    ..Default::default()
                },
            },
            &c,
        )
        .unwrap();
        assert_eq!(v.items[1].assignee, "");
        assert_eq!(a.decisions[0].1, "1.2 has no assignee now.");
        let given: Vec<&str> = reassigned(&before, &v, &a.decisions)
            .iter()
            .map(|i| i.id.as_str())
            .collect();
        assert_eq!(given, vec!["B"]);
        // The same person again: nothing logged, nothing written.
        let before = v.clone();
        let a = apply(
            &mut v,
            &EditOp::Update {
                item: "B".into(),
                patch: ItemPatch {
                    assignee: Some(String::new()),
                    ..Default::default()
                },
            },
            &c,
        )
        .unwrap();
        assert!(a.decisions.is_empty());
        assert!(reassigned(&before, &v, &a.decisions).is_empty());
    }

    #[test]
    fn rules_between_jira_tickets_call_for_links_and_others_do_not() {
        let before = ticketed();
        let mut v = before.clone();
        let ids = counter();
        let c = ctx(&[], &ids);
        let ops = vec![
            // B already waits on A: a remove, then the add back.
            EditOp::RemoveRule {
                item: "B".into(),
                after: "A".into(),
            },
        ];
        for op in &ops {
            apply(&mut v, op, &c).unwrap();
        }
        assert_eq!(
            rule_links(&before, &v, &ops),
            vec![RuleLink {
                add: false,
                blocked: "ACME-5".into(),
                blocker: "ACME-3".into()
            }]
        );
        let before = v.clone();
        let ops = vec![
            EditOp::AddRule {
                item: "1.2".into(),
                after: "1.1".into(),
                condition: None,
            },
            // C has no ticket: the rule stands here only.
            EditOp::AddRule {
                item: "C".into(),
                after: "A".into(),
                condition: None,
            },
        ];
        for op in &ops {
            apply(&mut v, op, &c).unwrap();
        }
        assert_eq!(
            rule_links(&before, &v, &ops),
            vec![RuleLink {
                add: true,
                blocked: "ACME-5".into(),
                blocker: "ACME-3".into()
            }]
        );
        // A refused op changed nothing, so it calls for nothing.
        let before = v.clone();
        let op = EditOp::AddRule {
            item: "B".into(),
            after: "A".into(),
            condition: None,
        };
        assert!(apply(&mut v, &op, &c).is_err());
        assert!(rule_links(&before, &v, &[op]).is_empty());
    }
}
