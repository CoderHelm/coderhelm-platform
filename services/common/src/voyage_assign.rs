//! Giving voyage items to people, and their answer.
//!
//! An item has one accountable person, its assignee, and one way it gets
//! done ([`RunWhere`]): CoderHelm in the cloud, CoderHelm on the assignee's
//! machine, or the assignee by hand.
//!
//! Assigning yourself is your own give. Assigning someone else is a request
//! they accept or decline (with a reason). Nothing someone else assigned runs
//! on a person's machine until they said yes ([`machine_allowed`]), or they
//! chose to accept what others give them (their `accept_voyage_items`
//! setting). Their yes is to the item as it stood: the fingerprint of its
//! brief, checks, files and repository ([`fingerprint`]). An edit after that
//! asks again ([`answer_now`]).
//!
//! Every change here is pure. The gateway checks roles and membership, saves
//! the item, and writes the decision and audit lines.

use std::collections::BTreeMap;

use sha2::{Digest, Sha256};

use crate::voyage::{Accept, Item, ItemState, RunWhere, Voyage, VoyageState};

/// The person doing something: a member's user id and name.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Actor {
    pub id: String,
    pub name: String,
}

/// A member someone may give an item to.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Member {
    pub id: String,
    pub name: String,
    /// Role level (0 viewer, 1 member and up).
    pub role_level: u8,
    pub github_linked: bool,
}

/// The fingerprint of what a person says yes to.
pub fn fingerprint(it: &Item) -> String {
    let mut h = Sha256::new();
    let mut put = |s: &str| {
        h.update(s.trim().as_bytes());
        h.update([0u8]);
    };
    put(&it.repo);
    put(&it.title);
    put(&it.brief);
    put(&it.not_in_item);
    for c in &it.done_when {
        put(&c.text);
    }
    put("--");
    for f in &it.touches {
        put(f);
    }
    hex::encode(&h.finalize()[..8])
}

/// The assignee's answer as it stands now: a yes to an item that changed
/// since is a request again.
pub fn answer_now(it: &Item) -> Accept {
    match it.accept {
        Accept::Accepted if it.accept_print != fingerprint(it) => Accept::Pending,
        a => a,
    }
}

/// The item changed after its assignee said yes.
pub fn changed_since_yes(it: &Item) -> bool {
    it.accept == Accept::Accepted && it.accept_print != fingerprint(it)
}

/// Whether the assignee gave the item to CoderHelm themselves, or said yes
/// to someone else's assignment of it (as it stands now).
pub fn assignee_said_yes(it: &Item, assignee_id: &str, always_accepts: bool) -> bool {
    if assignee_id.is_empty() {
        return false;
    }
    let self_given = !it.assigned_by_id.is_empty() && it.assigned_by_id == assignee_id;
    self_given
        || answer_now(it) == Accept::Accepted
        || (always_accepts && it.accept != Accept::Declined)
}

/// The consent check for a person's machine: the item may reach the
/// assignee's laptop only when they own the voyage, gave it themselves, picked
/// their own machine for it, or said yes to it as it stands (or accept what
/// others give them). The team's policy and their machine settings are
/// checked after this, by the router.
pub fn machine_allowed(v: &Voyage, it: &Item, assignee_id: &str, always_accepts: bool) -> bool {
    if assignee_id.is_empty() {
        return false;
    }
    v.owner == assignee_id
        || (it.runs_where(&v.settings) == RunWhere::Machine && it.run_where_by == assignee_id)
        || assignee_said_yes(it, assignee_id, always_accepts)
}

fn finished(it: &Item) -> Option<&'static str> {
    match it.state {
        ItemState::Merged => Some("has merged"),
        ItemState::Dropped => Some("was dropped"),
        ItemState::Reverted => Some("was merged and reverted"),
        _ => None,
    }
}

fn label(it: &Item) -> String {
    if it.n.is_empty() {
        it.key.clone()
    } else {
        it.n.clone()
    }
}

/// What an assignment did, for the decision log, the audit log and who to tell.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Assigned {
    /// The item now waits for its assignee's yes.
    pub asks: bool,
    /// The person it was taken from, when it moved.
    pub moved_from: Option<String>,
    /// A plain sentence: "2.1 to Dana Ortiz, CoderHelm on her machine".
    pub text: String,
}

/// The words for how an item gets done.
pub fn how_words(w: RunWhere, name: &str) -> String {
    let first = name.split_whitespace().next().unwrap_or(name);
    match w {
        RunWhere::Cloud => "CoderHelm in the cloud".into(),
        RunWhere::Machine if !first.is_empty() => format!("CoderHelm on {first}'s machine"),
        RunWhere::Machine => "CoderHelm on the assignee's machine".into(),
        RunWhere::Person if !first.is_empty() => format!("{first} by hand"),
        RunWhere::Person => "by hand".into(),
        RunWhere::Assignee | RunWhere::Ask => "where the assignee runs their work".into(),
    }
}

/// Gives `it` to `to` (or to nobody), done by `how` (unchanged when `None`).
/// `by` is who does it. Someone else's assignment becomes a request; a
/// running round is never stopped here: later rounds follow the new person.
pub fn assign(
    it: &mut Item,
    to: Option<&Member>,
    how: Option<RunWhere>,
    by: &Actor,
    now: &str,
) -> Result<Assigned, String> {
    if let Some(w) = finished(it) {
        return Err(format!("{} {w}; it can't change hands.", label(it)));
    }
    if how == Some(RunWhere::Ask) {
        return Err("\"Ask each time\" is for the voyage, not one item.".into());
    }
    if let Some(m) = to {
        if m.role_level < 1 {
            return Err(format!(
                "{} can only read on this team, so they can't be given work.",
                m.name
            ));
        }
        if how == Some(RunWhere::Machine) && !m.github_linked {
            return Err(format!(
                "{} hasn't linked GitHub, so CoderHelm can't run on their machine. Give it in the cloud or by hand.",
                m.name
            ));
        }
    }
    let mut out = Assigned::default();
    let before_id = it.assignee_id.clone();
    let before_name = it.assignee.clone();
    let same_person = match to {
        Some(m) => {
            m.id == before_id
                || (before_id.is_empty()
                    && !before_name.trim().is_empty()
                    && m.name.eq_ignore_ascii_case(before_name.trim()))
        }
        None => before_name.is_empty() && before_id.is_empty(),
    };
    if !same_person && !before_name.is_empty() {
        out.moved_from = Some(before_name);
    }
    if let Some(w) = how {
        it.run_where = Some(w);
        if w == RunWhere::Machine {
            it.run_where_by = by.id.clone();
        }
    }
    match to {
        None => {
            it.assignee.clear();
            it.assignee_id.clear();
            it.accept = Accept::None;
            if it.run_where == Some(RunWhere::Machine) || it.run_where == Some(RunWhere::Person) {
                it.run_where = Some(RunWhere::Assignee);
            }
        }
        Some(m) => {
            let self_given = m.id == by.id;
            if !same_person || how.is_some() || it.accept == Accept::Declined {
                it.assignee = m.name.clone();
                it.assignee_id = m.id.clone();
                it.assigned_by = by.name.clone();
                it.assigned_by_id = by.id.clone();
                it.assigned_at = now.to_string();
                it.answered_at.clear();
                it.decline_reason.clear();
                it.accept_print.clear();
                if self_given {
                    it.accept = Accept::None;
                } else {
                    // A new person, a new way of doing it, or after a no:
                    // a request again.
                    it.accept = Accept::Pending;
                    it.told_at.clear();
                }
            }
            out.asks = it.accept == Accept::Pending;
        }
    }
    let w = it.run_where.unwrap_or(RunWhere::Assignee);
    out.text = match to {
        None => format!("{} has nobody now", label(it)),
        Some(m) => format!(
            "{} to {}, {}{}",
            label(it),
            m.name,
            how_words(w, &m.name),
            if out.asks {
                " (waits for their yes)"
            } else {
                ""
            }
        ),
    };
    Ok(out)
}

/// The assignee's answer: yes, or no with a reason. Only the assignee answers.
pub fn answer(
    it: &mut Item,
    me: &Actor,
    yes: bool,
    reason: &str,
    now: &str,
) -> Result<String, String> {
    if it.assignee_id.is_empty() || it.assignee_id != me.id {
        return Err(format!("{} isn't yours to answer.", label(it)));
    }
    if let Some(w) = finished(it) {
        return Err(format!("{} {w}; there's nothing to answer.", label(it)));
    }
    let reason = reason.trim();
    if yes {
        it.accept = Accept::Accepted;
        it.accept_print = fingerprint(it);
        it.decline_reason.clear();
    } else {
        if reason.is_empty() {
            return Err("Say why, so whoever gave it to you can find someone else.".into());
        }
        it.accept = Accept::Declined;
        it.accept_print.clear();
        it.decline_reason = crate::truncate_str(reason, 280).to_string();
        // Their machine was the plan only with them: it goes back.
        if it.run_where == Some(RunWhere::Machine) {
            it.run_where = Some(RunWhere::Assignee);
        }
    }
    it.answered_at = now.to_string();
    Ok(if yes {
        format!("{} accepted {}", me.name, label(it))
    } else {
        format!("{} declined {}: {}", me.name, label(it), it.decline_reason)
    })
}

/// Open items per member id across the given voyages: every item a person
/// answers for, whatever does the work (they review CoderHelm's too).
pub fn load_by_person(voyages: &[&Voyage]) -> BTreeMap<String, u32> {
    let mut out = BTreeMap::new();
    for v in voyages.iter().filter(|v| {
        !matches!(
            v.state,
            VoyageState::Done | VoyageState::Abandoned | VoyageState::Archived
        )
    }) {
        for it in v.items.iter().filter(|i| {
            !i.assignee_id.is_empty() && !i.state.is_finished() && i.accept != Accept::Declined
        }) {
            *out.entry(it.assignee_id.clone()).or_insert(0) += 1;
        }
    }
    out
}

/// Items waiting on `person`'s answer in `v`, as they stand now.
pub fn asks_for<'a>(v: &'a Voyage, person: &str) -> Vec<&'a Item> {
    v.items
        .iter()
        .filter(|i| i.assignee_id == person && !i.state.is_finished())
        .filter(|i| answer_now(i) == Accept::Pending)
        .collect()
}

/// Requests not yet told to their assignee, grouped by assignee id: one
/// message per person per voyage.
pub fn untold(v: &Voyage) -> BTreeMap<String, Vec<&Item>> {
    let mut out: BTreeMap<String, Vec<&Item>> = BTreeMap::new();
    if !matches!(
        v.state,
        VoyageState::Running
            | VoyageState::Paused
            | VoyageState::OverBudget
            | VoyageState::Creating
    ) {
        return out;
    }
    for it in v.items.iter().filter(|i| {
        !i.assignee_id.is_empty()
            && i.told_at.is_empty()
            && !i.state.is_finished()
            && answer_now(i) == Accept::Pending
    }) {
        out.entry(it.assignee_id.clone()).or_default().push(it);
    }
    out
}

/// The "items given to you" email's parameters (without `unsubscribe`):
/// one email for every request `items` holds, all from one voyage.
pub fn asked_params(
    v: &Voyage,
    items: &[&Item],
    app: &str,
) -> serde_json::Map<String, serde_json::Value> {
    use serde_json::json;
    let app = app.trim_end_matches('/');
    let link = format!("{app}/foryou/");
    let mut by: Vec<&str> = items
        .iter()
        .map(|i| i.assigned_by.as_str())
        .filter(|b| !b.is_empty())
        .collect();
    by.dedup();
    let who = match by.as_slice() {
        [one] => one.to_string(),
        _ => "A teammate".to_string(),
    };
    let n = items.len();
    let on_machine = items
        .iter()
        .filter(|i| {
            matches!(
                i.runs_where(&v.settings),
                RunWhere::Machine | RunWhere::Assignee
            )
        })
        .count();
    let by_hand = items
        .iter()
        .filter(|i| i.runs_where(&v.settings) == RunWhere::Person)
        .count();
    let mut parts = Vec::new();
    if on_machine > 0 {
        parts.push(format!(
            "{} can run on your machine with your Claude plan, once you accept",
            if on_machine == 1 {
                "One".to_string()
            } else {
                on_machine.to_string()
            }
        ));
    }
    if by_hand > 0 {
        parts.push(format!(
            "{} {} yours by hand",
            by_hand,
            if by_hand == 1 { "is" } else { "are" }
        ));
    }
    let cloud = n - on_machine - by_hand;
    if cloud > 0 {
        parts.push(format!(
            "{} {} in CoderHelm's cloud and you review {}",
            cloud,
            if cloud == 1 { "runs" } else { "run" },
            if cloud == 1 { "it" } else { "them" }
        ));
    }
    let line = format!("{}.", parts.join("; "));
    let mut m = serde_json::Map::new();
    m.insert("voyage".into(), json!(crate::truncate_str(&v.title, 120)));
    m.insert(
        "headline".into(),
        json!(format!(
            "{who} gave you {} {}",
            n,
            if n == 1 { "item" } else { "items" }
        )),
    );
    m.insert("line".into(), json!(crate::truncate_str(&line, 300)));
    m.insert("kind".into(), json!("asked"));
    m.insert("count".into(), json!(n));
    m.insert("link".into(), json!(link));
    m.insert(
        "settings".into(),
        json!(format!("{app}/settings/notifications/")),
    );
    for (k, it) in items.iter().take(5).enumerate() {
        let k = k + 1;
        m.insert(
            format!("item{k}_title"),
            json!(crate::truncate_str(
                &format!("{} {}", label(it), it.title),
                200
            )),
        );
        m.insert(
            format!("item{k}_note"),
            json!(note_for_you(it.runs_where(&v.settings))),
        );
        m.insert(
            format!("item{k}_link"),
            json!(format!("{app}/voyages/detail?id={}&item={}", v.id, it.id)),
        );
    }
    m
}

/// The "declined" email's parameters (without `unsubscribe`), to whoever
/// gave the item.
pub fn declined_params(
    v: &Voyage,
    it: &Item,
    app: &str,
) -> serde_json::Map<String, serde_json::Value> {
    use serde_json::json;
    let app = app.trim_end_matches('/');
    let mut m = serde_json::Map::new();
    m.insert("voyage".into(), json!(crate::truncate_str(&v.title, 120)));
    m.insert(
        "headline".into(),
        json!(format!("{} declined {}", it.assignee, label(it))),
    );
    let line = if it.decline_reason.is_empty() {
        "It needs someone else.".to_string()
    } else {
        format!(
            "\u{201c}{}\u{201d} It needs someone else.",
            it.decline_reason
        )
    };
    m.insert("line".into(), json!(crate::truncate_str(&line, 300)));
    m.insert("kind".into(), json!("declined"));
    m.insert("count".into(), json!(1));
    m.insert(
        "link".into(),
        json!(format!("{app}/voyages/detail?id={}&tab=people", v.id)),
    );
    m.insert(
        "item1_title".into(),
        json!(crate::truncate_str(
            &format!("{} {}", label(it), it.title),
            200
        )),
    );
    m.insert(
        "item1_link".into(),
        json!(format!("{app}/voyages/detail?id={}&item={}", v.id, it.id)),
    );
    m
}

/// How an item gets done, said to its assignee.
pub fn note_for_you(w: RunWhere) -> &'static str {
    match w {
        RunWhere::Cloud => "CoderHelm in the cloud",
        RunWhere::Person => "By hand",
        _ => "CoderHelm on your machine",
    }
}

/// Declined items whose giver hasn't been told yet.
pub fn untold_declines(v: &Voyage) -> Vec<&Item> {
    v.items
        .iter()
        .filter(|i| i.accept == Accept::Declined && i.told_at.is_empty() && !i.state.is_finished())
        .collect()
}

/// Working days (Monday to Friday) from `since` to `now`, both RFC 3339.
pub fn working_days_since(since: &str, now: &str) -> u32 {
    let p = |s: &str| chrono::DateTime::parse_from_rfc3339(s.trim()).ok();
    let (Some(a), Some(b)) = (p(since), p(now)) else {
        return 0;
    };
    if b <= a {
        return 0;
    }
    let hours = (b - a).num_hours();
    let mut days = 0u32;
    let mut d = a.date_naive();
    let end = b.date_naive();
    while d < end {
        d = d.succ_opt().unwrap_or(end);
        if !matches!(d.format("%a").to_string().as_str(), "Sat" | "Sun") {
            days += 1;
        }
    }
    if hours < 24 {
        0
    } else {
        days
    }
}

// ── Changing hands mid-run, and the voyage's owner ─────────────────────────

/// The item has a run going now (planning, coding, checks or review rounds).
pub fn mid_run(it: &Item) -> bool {
    matches!(it.state, ItemState::Running | ItemState::InReview) && !it.run_id.is_empty()
}

/// Where the item's run is now, in words: "Sam's Mac Studio", "CoderHelm cloud".
pub fn running_on(it: &Item) -> String {
    match &it.runner {
        Some(r) if !r.label.trim().is_empty() => r.label.clone(),
        Some(r) if r.kind == "machine" => "a teammate's machine".into(),
        _ => "CoderHelm cloud".into(),
    }
}

fn runs_on_a_machine(it: &Item) -> bool {
    it.runner.as_ref().is_some_and(|r| r.kind == "machine")
}

/// What happens to one item's run when it changes hands or where it runs,
/// said before the person confirms.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Handover {
    pub item_id: String,
    /// "2.1" or its key.
    pub label: String,
    /// It has a run going now.
    pub mid_run: bool,
    /// Where that run is: "Sam's Mac Studio".
    pub running_on: String,
    /// The plain sentence: what happens if they confirm.
    pub text: String,
    /// The run can move now instead of finishing where it is: it is on a
    /// machine and the item goes to the cloud (its round's lease ends there
    /// and the cloud carries on from the same branch).
    pub can_move_now: bool,
    /// What moving it now does, when it can.
    pub move_text: String,
}

/// What a change does to `it`'s run. `next` names where its next run goes
/// ("Dana Ortiz, CoderHelm on her machine", "CoderHelm cloud");
/// `next_is_cloud`: the change sends it to the cloud. A run is never
/// stopped by a change of hands alone: it finishes where it is and the next
/// round follows the change, unless the person moves it now.
pub fn handover(it: &Item, next: &str, next_is_cloud: bool) -> Handover {
    let l = label(it);
    let mut h = Handover {
        item_id: it.id.clone(),
        label: l.clone(),
        ..Default::default()
    };
    if let Some(w) = finished(it) {
        h.text = format!("{l} {w}; nothing changes for it.");
        return h;
    }
    if !mid_run(it) {
        h.text = format!("{l} isn't running: its next run goes to {next}.");
        return h;
    }
    let on = running_on(it);
    h.mid_run = true;
    h.running_on = on.clone();
    h.text = if it.state == ItemState::InReview {
        format!(
            "{l} has a pull request in review from {on}. Its review rounds finish there; anything new goes to {next}."
        )
    } else {
        format!(
            "{l} is running on {on} now. That run finishes there; the next round goes to {next}."
        )
    };
    if next_is_cloud && runs_on_a_machine(it) {
        h.can_move_now = true;
        h.move_text = format!(
            "The run on {on} stops at its next step and carries on in CoderHelm cloud from the same branch."
        );
    }
    h
}

/// Changes the voyage's owner. `may`: the caller owns it or may auto-run
/// and reorder voyages (the gateway checks the permission). The owner
/// answers for the voyage: its needs-you lines, the digest, and their own
/// machine counts as theirs for its items.
pub fn change_owner(v: &mut Voyage, to: &Member, by: &Actor, may: bool) -> Result<String, String> {
    if !may {
        return Err(
            "Only the voyage's owner, or someone who may run voyages, can change its owner.".into(),
        );
    }
    if matches!(
        v.state,
        VoyageState::Done | VoyageState::Abandoned | VoyageState::Archived
    ) {
        return Err("The voyage is finished; its owner stays as it was.".into());
    }
    if to.role_level < 1 {
        return Err(format!(
            "{} can only read on this team, so they can't own a voyage.",
            to.name
        ));
    }
    if v.owner == to.id {
        return Err(format!("{} already owns it.", to.name));
    }
    let from = if v.owner_name.trim().is_empty() {
        "nobody".to_string()
    } else {
        v.owner_name.clone()
    };
    v.owner = to.id.clone();
    v.owner_name = to.name.clone();
    Ok(if by.id == to.id {
        format!("{} took over the voyage from {from}", to.name)
    } else {
        format!("Owner: {from} to {} (by {})", to.name, by.name)
    })
}

#[cfg(test)]
mod tests;
