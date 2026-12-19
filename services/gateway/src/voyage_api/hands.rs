//! Who answers for a voyage and where its items run: the owner, "Run on"
//! for the voyage and for single items, and what a change of hands does to
//! a run that is going now.
//!
//! - `PUT /api/voyages/{id}/owner`: a new owner (the owner, or someone who
//!   may run voyages, `voyages.autorun`). Logged as a decision and in the
//!   team's audit log.
//! - `PUT /api/voyages/{id}/run-on`: "Run on" for the voyage (its items'
//!   default) or for the named items: the team's row, the cloud, or one
//!   machine. A machine is checked the way every "Run on" is
//!   (`team_route::one_off`: an admin or the machine's owner, and its owner
//!   allows voyage items there); the hand-off checks again when it runs.
//! - `POST /api/voyages/{id}/handover`: before a person confirms giving
//!   items to someone or moving where they run, what happens to each one's
//!   run: it finishes where it is, or (a run on a machine going to the
//!   cloud) it can move now.
//!
//! Giving items to people is the breakdown's `assign` edit (`super::edits`,
//! `common::voyage_assign`), with `move_now` for runs that move at once.

use std::sync::Arc;

use axum::{http::StatusCode, Json};
use common::voyage::{DecisionKind, Item, RunWhere, Voyage};
use common::voyage_assign::{self as va, Handover, Member};
use common::voyage_store as store;
use serde::{Deserialize, Serialize};
use utoipa::ToSchema;

use super::{assign, can_autorun, edits, get, load, log, status_of, voyages};
use crate::models::Claims;
use crate::routes::local_runs::Chosen;
use crate::AppState;

/// A refusal with the sentence a person reads (the API's `error`).
pub type Refusal = (StatusCode, String);
type Res<T> = Result<Json<T>, Refusal>;

fn plain(code: StatusCode) -> Refusal {
    let why = match code {
        StatusCode::NOT_FOUND => "No such voyage on your team.",
        StatusCode::CONFLICT => "Someone changed the voyage at the same time. Try again.",
        StatusCode::FORBIDDEN => "Your role can't do that.",
        _ => "That didn't save. Try again.",
    };
    (code, why.to_string())
}

/// A new owner for the voyage.
#[derive(Debug, Clone, Deserialize, ToSchema)]
pub struct OwnerChange {
    /// The member's user id (`USER#...`).
    #[schema(example = json!("USER#dana"))]
    pub to: String,
}

/// "Run on" for the voyage, or for some of its items.
#[derive(Debug, Clone, Deserialize, ToSchema)]
pub struct RunOnChange {
    /// `default` (the team's "Where work runs" row; for an item, the
    /// voyage's choice), `cloud`, or `machine:<device id>`.
    #[serde(rename = "where")]
    #[schema(example = json!("machine:dev-desk"))]
    pub run_where: String,
    /// Item ids, keys or positions. Empty: the voyage's own choice, the
    /// default for every item without its own.
    #[serde(default)]
    #[schema(example = json!(["2.3", "2.4"]))]
    pub items: Vec<String>,
    /// Runs going on a machine that now go to the cloud move at once
    /// instead of finishing there (see `handover`).
    #[serde(default)]
    #[schema(example = json!(false))]
    pub move_now: bool,
}

/// What a change would do, asked before it is made.
#[derive(Debug, Clone, Deserialize, ToSchema)]
pub struct HandoverAsk {
    /// Item ids, keys or positions.
    #[schema(example = json!(["2.3"]))]
    pub items: Vec<String>,
    /// Giving them to this member (as the `assign` edit).
    #[serde(default)]
    #[schema(example = json!("USER#dana"))]
    pub to: Option<String>,
    /// How they get done (as the `assign` edit).
    #[serde(default)]
    pub how: Option<RunWhere>,
    /// Or moving where they run ("Run on"): `default`, `cloud`, `machine:<id>`.
    #[serde(default, rename = "where")]
    #[schema(example = json!("cloud"))]
    pub run_where: Option<String>,
}

/// What happens to one item's run.
#[derive(Debug, Clone, Serialize, ToSchema, PartialEq, Eq)]
pub struct HandoverLine {
    /// The item's id.
    #[schema(example = json!("01JB8V0K3M5P7R9T1W3Y5A7C9E"))]
    pub item_id: String,
    /// Its position ("2.1"), else its key.
    #[schema(example = json!("2.1"))]
    pub label: String,
    /// It has a run going now.
    #[schema(example = json!(true))]
    pub mid_run: bool,
    /// Where that run is.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    #[schema(example = json!("Sam's Mac Studio"))]
    pub running_on: String,
    /// What happens if the change is confirmed.
    #[schema(example = json!("2.1 is running on Sam's Mac Studio now. That run finishes there; the next round goes to Dana Ortiz, CoderHelm in the cloud."))]
    pub text: String,
    /// It can move now instead (`move_now`).
    #[schema(example = json!(true))]
    pub can_move_now: bool,
    /// What moving it now does, when it can.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    #[schema(example = json!("The run on Sam's Mac Studio stops at its next step and carries on in CoderHelm cloud from the same branch."))]
    pub move_text: String,
}

/// The answer to `handover`.
#[derive(Debug, Clone, Serialize, ToSchema, PartialEq, Eq)]
pub struct HandoverPreview {
    /// One line per item asked about.
    pub lines: Vec<HandoverLine>,
    /// How many have a run going now.
    #[schema(example = json!(1))]
    pub mid_run: u32,
    /// How many could move now.
    #[schema(example = json!(1))]
    pub can_move_now: u32,
}

fn line(h: Handover) -> HandoverLine {
    HandoverLine {
        item_id: h.item_id,
        label: h.label,
        mid_run: h.mid_run,
        running_on: h.running_on,
        text: h.text,
        can_move_now: h.can_move_now,
        move_text: h.move_text,
    }
}

/// The preview for a set of handovers.
pub fn preview_of(hs: Vec<Handover>) -> HandoverPreview {
    HandoverPreview {
        mid_run: hs.iter().filter(|h| h.mid_run).count() as u32,
        can_move_now: hs.iter().filter(|h| h.can_move_now).count() as u32,
        lines: hs.into_iter().map(line).collect(),
    }
}

/// The items `refs` name, all or nothing.
pub fn targets(v: &Voyage, refs: &[String]) -> Result<Vec<usize>, String> {
    let mut out = Vec::new();
    for r in refs {
        let k = edits::find(v, r)
            .ok_or_else(|| format!("There is no item \"{}\" in this voyage.", r.trim()))?;
        if !out.contains(&k) {
            out.push(k);
        }
    }
    Ok(out)
}

/// The owner may be changed by the owner, or by someone who may run voyages.
pub fn may_change_owner(v: &Voyage, me_id: &str, autorun: bool) -> bool {
    autorun || (!me_id.is_empty() && v.owner == me_id)
}

/// Where an item's next run goes after `chosen` ("Run on"): `None` for
/// "default" (the voyage's choice for an item, the team's row for the voyage).
fn next_place(v: &Voyage, it: &Item, chosen: Option<&Chosen>, for_item: bool) -> (String, bool) {
    match chosen {
        Some(c) => (c.label.clone(), c.route == "cloud"),
        None if for_item && !v.settings.run_on.is_empty() => (
            v.settings.run_on_label.clone(),
            v.settings.run_on == "cloud",
        ),
        None => {
            let w = it.runs_where(&v.settings);
            (
                "where the team's \"Where work runs\" sends voyage items".to_string(),
                w == RunWhere::Cloud,
            )
        }
    }
}

/// Sets "Run on" on the voyage (`ks` empty) or on the items `ks`; returns
/// the decision line. Finished items are refused, all or nothing.
pub fn apply_run_on(
    v: &mut Voyage,
    ks: &[usize],
    chosen: Option<&Chosen>,
) -> Result<String, String> {
    let (route, label) = chosen
        .map(|c| (c.route.clone(), c.label.clone()))
        .unwrap_or_default();
    if ks.is_empty() {
        v.settings.run_on = route;
        v.settings.run_on_label = label.clone();
        return Ok(match chosen {
            Some(_) => {
                format!("Run on: the voyage's items run on {label} unless one says otherwise")
            }
            None => "Run on: the voyage's items follow the team's \"Where work runs\"".into(),
        });
    }
    for &k in ks {
        let i = &v.items[k];
        if i.state.is_finished() {
            let l = if i.n.is_empty() { &i.key } else { &i.n };
            return Err(format!("{l} has finished; where it runs can't change."));
        }
    }
    let mut names = Vec::new();
    for &k in ks {
        let i = &mut v.items[k];
        i.run_on = route.clone();
        i.run_on_label = label.clone();
        names.push(if i.n.is_empty() {
            i.key.clone()
        } else {
            i.n.clone()
        });
    }
    let names = names.join(", ");
    Ok(match chosen {
        Some(_) => format!("Run on: {names} on {label}"),
        None => format!("Run on: {names} back to the voyage's choice"),
    })
}

/// The item ids among `ks` whose run moves to the cloud now.
pub fn moving_now(v: &Voyage, ks: &[usize], next_is_cloud: bool) -> Vec<String> {
    ks.iter()
        .map(|&k| &v.items[k])
        .filter(|i| va::handover(i, "", next_is_cloud).can_move_now)
        .map(|i| i.id.clone())
        .collect()
}

async fn chosen_of(state: &AppState, claims: &Claims, w: &str) -> Result<Option<Chosen>, Refusal> {
    crate::routes::local_runs::route_of_where(
        state,
        claims,
        Some(w),
        runner_api::team_work::WorkKind::Voyage,
    )
    .await
    .map_err(|why| refused(&why))
}

/// A refusal people read, as the API's 400/403 body.
fn refused(why: &str) -> Refusal {
    let code = if why.starts_with("Only ") {
        StatusCode::FORBIDDEN
    } else {
        StatusCode::BAD_REQUEST
    };
    (code, why.to_string())
}

pub async fn change_owner(
    state: &Arc<AppState>,
    claims: &Claims,
    voyage_id: &str,
    body: OwnerChange,
) -> Res<Voyage> {
    let v = load(state, claims, voyage_id).await.map_err(plain)?;
    let me = assign::actor(claims);
    let may = may_change_owner(&v, &me.id, can_autorun(claims));
    let members: Vec<Member> = assign::members(state, &claims.team_id)
        .await
        .into_iter()
        .map(|(m, _, _)| m)
        .collect();
    let to = members
        .iter()
        .find(|m| m.id == body.to.trim())
        .ok_or_else(|| refused("That person isn't on this team."))?;
    let mut probe = v.clone();
    let text = va::change_owner(&mut probe, to, &me, may).map_err(|why| {
        if may {
            refused(&why)
        } else {
            (StatusCode::FORBIDDEN, why)
        }
    })?;
    let (id, name) = (probe.owner.clone(), probe.owner_name.clone());
    store::patch(&voyages(state), &claims.team_id, voyage_id, |h| {
        h.owner = id.clone();
        h.owner_name = name.clone();
    })
    .await
    .map_err(|e| plain(status_of(&e)))?;
    assign::audit(state, claims, format!("Voyage \"{}\": {text}", v.title)).await;
    log(
        state,
        claims,
        voyage_id,
        DecisionKind::Assignment,
        text,
        Vec::new(),
    )
    .await;
    get(state, claims, voyage_id).await.map_err(plain)
}

pub async fn set_run_on(
    state: &Arc<AppState>,
    claims: &Claims,
    voyage_id: &str,
    body: RunOnChange,
) -> Res<Voyage> {
    let v = load(state, claims, voyage_id).await.map_err(plain)?;
    let chosen = chosen_of(state, claims, &body.run_where).await?;
    let ks = targets(&v, &body.items).map_err(|w| refused(&w))?;
    let mut next = v.clone();
    let text = apply_run_on(&mut next, &ks, chosen.as_ref()).map_err(|w| refused(&w))?;
    let s = voyages(state);
    if ks.is_empty() {
        let (r, l) = (
            next.settings.run_on.clone(),
            next.settings.run_on_label.clone(),
        );
        store::patch(&s, &claims.team_id, voyage_id, |h| {
            h.settings.run_on = r.clone();
            h.settings.run_on_label = l.clone();
        })
        .await
        .map_err(|e| plain(status_of(&e)))?;
    } else {
        for &k in &ks {
            let it = &next.items[k];
            let (r, l) = (it.run_on.clone(), it.run_on_label.clone());
            store::patch_item(&s, &claims.team_id, voyage_id, &it.id, |i| {
                i.run_on = r.clone();
                i.run_on_label = l.clone();
            })
            .await
            .map_err(|e| plain(status_of(&e)))?;
        }
    }
    if body.move_now {
        let cloud = chosen.as_ref().is_some_and(|c| c.route == "cloud");
        let all: Vec<usize> = if ks.is_empty() {
            (0..v.items.len())
                .filter(|&k| v.items[k].run_on.is_empty())
                .collect()
        } else {
            ks.clone()
        };
        let ids = moving_now(&v, &all, cloud);
        if !ids.is_empty() {
            super::run::move_to_cloud_now(state, &claims.team_id, voyage_id, &ids).await;
        }
    }
    let affects = ks.iter().map(|&k| next.items[k].id.clone()).collect();
    log(
        state,
        claims,
        voyage_id,
        DecisionKind::Setting,
        text,
        affects,
    )
    .await;
    get(state, claims, voyage_id).await.map_err(plain)
}

pub async fn handover(
    state: &Arc<AppState>,
    claims: &Claims,
    voyage_id: &str,
    body: HandoverAsk,
) -> Res<HandoverPreview> {
    let v = load(state, claims, voyage_id).await.map_err(plain)?;
    let ks = targets(&v, &body.items).map_err(|w| refused(&w))?;
    if ks.is_empty() {
        return Err(refused("Name the items."));
    }
    let mut hs = Vec::new();
    if let Some(w) = body.run_where.as_deref() {
        let chosen = chosen_of(state, claims, w).await?;
        for &k in &ks {
            let it = &v.items[k];
            let (next, cloud) = next_place(&v, it, chosen.as_ref(), true);
            hs.push(va::handover(it, &next, cloud));
        }
    } else {
        let members: Vec<Member> = assign::members(state, &claims.team_id)
            .await
            .into_iter()
            .map(|(m, _, _)| m)
            .collect();
        let to = match body.to.as_deref().map(str::trim).filter(|t| !t.is_empty()) {
            None => None,
            Some(t) => Some(
                members
                    .iter()
                    .find(|m| m.id == t || m.name.eq_ignore_ascii_case(t))
                    .ok_or_else(|| refused("That person isn't on this team."))?,
            ),
        };
        for &k in &ks {
            let it = &v.items[k];
            hs.push(assign_handover(&v, it, to, body.how));
        }
    }
    Ok(Json(preview_of(hs)))
}

/// What giving `it` to `to` (done by `how`) does to its run.
pub fn assign_handover(
    v: &Voyage,
    it: &Item,
    to: Option<&Member>,
    how: Option<RunWhere>,
) -> Handover {
    let w = how.unwrap_or_else(|| it.runs_where(&v.settings));
    let next = match to {
        Some(m) => format!("{}, {}", m.name, va::how_words(w, &m.name)),
        None => "nobody yet".to_string(),
    };
    va::handover(it, &next, w == RunWhere::Cloud)
}

#[cfg(test)]
mod tests {
    use super::*;
    use common::voyage::{ItemState, Runner};
    use serde_json::json;

    fn item(n: &str, state: &str) -> Item {
        serde_json::from_value(json!({
            "id": format!("i{n}"), "n": n, "key": format!("HELM-{}", n.replace('.', "")),
            "milestone_id": "m1", "title": "Show saved addresses", "repo": "acme/web",
            "state": state
        }))
        .unwrap()
    }

    fn voyage(items: Vec<Item>) -> Voyage {
        serde_json::from_value(json!({
            "id": "v1", "title": "Saved addresses at checkout", "state": "running",
            "owner": "USER#priya", "owner_name": "Priya Shah", "created_at": "2026-12-15T09:00:00Z",
            "settings": {}, "items": items
        }))
        .unwrap()
    }

    fn on_sams_machine(mut i: Item) -> Item {
        i.run_id = "01JRUN".into();
        i.runner = Some(Runner {
            kind: "machine".into(),
            label: "Sam's Mac Studio".into(),
            user: "USER#sam".into(),
            presence: "online".into(),
        });
        i
    }

    fn cloud() -> Chosen {
        Chosen {
            route: "cloud".into(),
            label: "CoderHelm cloud".into(),
        }
    }

    fn desk() -> Chosen {
        Chosen {
            route: common::local_runs::team_route::machine_route("dev-desk", "Priya Shah"),
            label: "Sam's workstation".into(),
        }
    }

    fn dana() -> Member {
        Member {
            id: "USER#dana".into(),
            name: "Dana Ortiz".into(),
            role_level: 1,
            github_linked: true,
        }
    }

    #[test]
    fn the_owner_or_someone_who_may_run_voyages_changes_the_owner() {
        let v = voyage(vec![]);
        assert!(may_change_owner(&v, "USER#priya", false));
        assert!(!may_change_owner(&v, "USER#sam", false));
        assert!(may_change_owner(&v, "USER#sam", true));
        assert!(!may_change_owner(&v, "", false));
    }

    #[test]
    fn run_on_for_the_voyage_is_its_items_default_and_an_item_can_differ() {
        let mut v = voyage(vec![item("1.1", "waiting"), item("1.2", "waiting")]);
        let t = apply_run_on(&mut v, &[], Some(&desk())).unwrap();
        assert_eq!(
            t,
            "Run on: the voyage's items run on Sam's workstation unless one says otherwise"
        );
        assert_eq!(v.items[0].runs_on(&v.settings).1, "Sam's workstation");

        let t = apply_run_on(&mut v, &[1], Some(&cloud())).unwrap();
        assert_eq!(t, "Run on: 1.2 on CoderHelm cloud");
        assert_eq!(
            v.items[1].runs_on(&v.settings),
            ("cloud", "CoderHelm cloud")
        );
        assert_eq!(v.items[0].runs_on(&v.settings).1, "Sam's workstation");

        let t = apply_run_on(&mut v, &[1], None).unwrap();
        assert_eq!(t, "Run on: 1.2 back to the voyage's choice");
        assert_eq!(v.items[1].runs_on(&v.settings).1, "Sam's workstation");

        let t = apply_run_on(&mut v, &[], None).unwrap();
        assert_eq!(
            t,
            "Run on: the voyage's items follow the team's \"Where work runs\""
        );
        assert_eq!(v.items[0].runs_on(&v.settings), ("", ""));
    }

    #[test]
    fn a_finished_item_keeps_where_it_ran_and_nothing_changes() {
        let mut v = voyage(vec![item("1.1", "waiting"), item("1.2", "merged")]);
        let before = v.clone();
        let e = apply_run_on(&mut v, &[0, 1], Some(&cloud())).unwrap_err();
        assert_eq!(e, "1.2 has finished; where it runs can't change.");
        assert_eq!(v, before);
    }

    #[test]
    fn targets_take_ids_keys_and_positions_once_each() {
        let v = voyage(vec![item("1.1", "waiting"), item("1.2", "waiting")]);
        assert_eq!(
            targets(&v, &["i1.1".into(), "HELM-12".into(), "1.1".into()]).unwrap(),
            vec![0, 1]
        );
        assert!(targets(&v, &["9.9".into()]).is_err());
    }

    #[test]
    fn giving_a_running_item_says_its_run_finishes_where_it_is() {
        let mut it = on_sams_machine(item("2.1", "running"));
        it.assignee = "Sam Lee".into();
        let v = voyage(vec![it.clone()]);
        let h = assign_handover(&v, &it, Some(&dana()), Some(RunWhere::Machine));
        assert_eq!(
            h.text,
            "2.1 is running on Sam's Mac Studio now. That run finishes there; the next round goes to Dana Ortiz, CoderHelm on Dana's machine."
        );
        assert!(!h.can_move_now);
        let h = assign_handover(&v, &it, Some(&dana()), Some(RunWhere::Cloud));
        assert!(h.can_move_now, "a machine's run can move to the cloud now");
    }

    #[test]
    fn the_preview_counts_runs_going_and_those_that_can_move() {
        let v = voyage(vec![
            on_sams_machine(item("1.1", "running")),
            item("1.2", "waiting"),
        ]);
        let p = preview_of(
            v.items
                .iter()
                .map(|i| assign_handover(&v, i, Some(&dana()), Some(RunWhere::Cloud)))
                .collect(),
        );
        assert_eq!((p.lines.len(), p.mid_run, p.can_move_now), (2, 1, 1));
        assert_eq!(moving_now(&v, &[0, 1], true), vec!["i1.1".to_string()]);
        assert!(moving_now(&v, &[0, 1], false).is_empty());
        assert_eq!(v.items[1].state, ItemState::Waiting);
    }

    #[test]
    fn run_on_preview_names_the_voyages_choice_for_an_item_set_back_to_default() {
        let mut v = voyage(vec![on_sams_machine(item("1.1", "running"))]);
        apply_run_on(&mut v, &[], Some(&cloud())).unwrap();
        let (next, is_cloud) = next_place(&v, &v.items[0], None, true);
        assert_eq!((next.as_str(), is_cloud), ("CoderHelm cloud", true));
        let h = va::handover(&v.items[0], &next, is_cloud);
        assert!(h.can_move_now);
    }
}
