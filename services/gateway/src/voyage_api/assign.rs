//! Giving voyage items to people: who can be picked, their answer, and the
//! audit lines. The rules are [`common::voyage_assign`]; the breakdown's
//! `assign` edit applies them in [`super::edits`].
//!
//! - `GET /api/voyages/people`: the team's members as the picker shows them
//!   (GitHub linked, their machine, the open items they answer for).
//! - `POST /api/voyages/{id}/answer`: the assignee's yes or no (with a
//!   reason) on items given to them, and optionally their standing yes
//!   ("accept voyage items others give me"). Only the assignee answers.

use std::collections::BTreeMap;
use std::sync::Arc;

use axum::{http::StatusCode, Json};
use common::voyage::{DecisionKind, Voyage};
use common::voyage_assign::{self as va, Actor, Member};
use common::voyage_store as store;
use serde::{Deserialize, Serialize};
use tracing::warn;
use utoipa::ToSchema;

use super::{internal, load, log, name_of, now, voyages};
use crate::models::Claims;
use crate::AppState;

type Res<T> = Result<Json<T>, StatusCode>;

/// The caller as an [`Actor`]: their user id and the name items carry.
pub fn actor(claims: &Claims) -> Actor {
    Actor {
        id: user_id(&claims.sub),
        name: name_of(claims),
    }
}

/// `USER#<id>` from a token subject either way.
pub fn user_id(sub: &str) -> String {
    if sub.starts_with("USER#") {
        sub.to_string()
    } else {
        format!("USER#{sub}")
    }
}

/// The team's members who can be given work or shown in the picker.
pub async fn members(state: &AppState, team: &str) -> Vec<(Member, String, String)> {
    let items = match crate::routes::sign_in::team_members(state, team).await {
        Ok(i) => i,
        Err(e) => {
            warn!(team, error = %e, "Voyage people: members not read");
            return Vec::new();
        }
    };
    let mut out = Vec::new();
    for i in items {
        let g = |k: &str| {
            i.get(k)
                .and_then(|v| v.as_s().ok())
                .cloned()
                .unwrap_or_default()
        };
        if matches!(g("status").as_str(), "invited" | "suspended" | "removed") {
            continue;
        }
        let email = g("email");
        let name = [g("name"), g("display_name")]
            .into_iter()
            .find(|v| !v.trim().is_empty())
            .unwrap_or_else(|| email.split('@').next().unwrap_or("").to_string());
        let role = Some(g("role"))
            .filter(|r| !r.is_empty())
            .unwrap_or_else(|| "member".into());
        let login = g("github_login");
        out.push((
            Member {
                id: g("sk"),
                name,
                role_level: crate::permissions::role_level(&role),
                github_linked: !login.is_empty(),
            },
            email,
            login,
        ));
    }
    out.sort_by_key(|a| a.0.name.to_lowercase());
    out
}

/// One person in the picker.
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct Person {
    /// User id.
    #[schema(example = json!("USER#dana"))]
    pub id: String,
    /// Name.
    #[schema(example = json!("Dana Ortiz"))]
    pub name: String,
    /// GitHub is linked: CoderHelm can run on their machine.
    #[schema(example = json!(true))]
    pub github_linked: bool,
    /// Their machine in words ("Dana's MacBook"), empty without one.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    #[schema(example = json!("Dana's MacBook"))]
    pub machine: String,
    /// The machine is online now.
    #[schema(example = json!(true))]
    pub machine_online: bool,
    /// Open voyage items they answer for, across running voyages.
    #[schema(example = json!(3))]
    pub open: u32,
    /// They accept voyage items others give them without being asked.
    #[schema(example = json!(false))]
    pub accepts_without_asking: bool,
    /// Can be given work (members and up; viewers only read).
    #[schema(example = json!(true))]
    pub can_be_given: bool,
    /// Why they can't, or why "on their machine" isn't offered.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    #[schema(example = json!("Hasn't linked GitHub"))]
    pub note: String,
    /// This is the caller.
    #[schema(example = json!(false))]
    pub you: bool,
}

/// The middle of the team's loads, for "the team's middle is 2".
pub fn middle(loads: &[u32]) -> u32 {
    if loads.is_empty() {
        return 0;
    }
    let mut l = loads.to_vec();
    l.sort_unstable();
    l[l.len() / 2]
}

/// The people list (pure): members, their machines and loads.
pub fn people_of(
    members: &[(Member, String, String)],
    machines: &[(String, String, bool)],
    load: &BTreeMap<String, u32>,
    accepts: &BTreeMap<String, bool>,
    me: &str,
) -> Vec<Person> {
    members
        .iter()
        .map(|(m, _, _)| {
            let mine: Vec<&(String, String, bool)> =
                machines.iter().filter(|(p, _, _)| p == &m.id).collect();
            let online = mine.iter().find(|(_, _, on)| *on);
            let any = online.or(mine.first());
            let can = m.role_level >= 1;
            let note = if !can {
                "Can only read on this team".to_string()
            } else if !m.github_linked {
                "Hasn't linked GitHub: in the cloud or by hand only".to_string()
            } else if mine.is_empty() {
                "No machine set up".to_string()
            } else {
                String::new()
            };
            Person {
                id: m.id.clone(),
                name: m.name.clone(),
                github_linked: m.github_linked,
                machine: any.map(|(_, l, _)| l.clone()).unwrap_or_default(),
                machine_online: online.is_some(),
                open: load.get(&m.id).copied().unwrap_or(0),
                accepts_without_asking: accepts.get(&m.id).copied().unwrap_or(false),
                can_be_given: can,
                note,
                you: m.id == me,
            }
        })
        .collect()
}

/// What `GET /api/voyages/people` answers.
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct People {
    /// People.
    pub people: Vec<Person>,
    /// The middle of the team's open items per person.
    #[schema(example = json!(2))]
    pub middle: u32,
}

pub async fn people(state: &Arc<AppState>, claims: &Claims) -> Res<People> {
    let team = &claims.team_id;
    let st = voyages(state);
    let t = chrono::Utc::now().timestamp();
    let (ms, machines, list) = tokio::join!(
        members(state, team),
        super::run::pm::machines(state, team, t),
        store::list(&st, team)
    );
    let mut full = Vec::new();
    for v in list.unwrap_or_default() {
        if let Ok(Some(f)) = store::load(&st, team, &v.id).await {
            full.push(f);
        }
    }
    let refs: Vec<&Voyage> = full.iter().collect();
    let load = va::load_by_person(&refs);
    let tables = crate::routes::local_runs::tables(state);
    let mut accepts = BTreeMap::new();
    for (m, _, _) in &ms {
        if let Ok(s) = tables.settings_of(team, &m.id).await {
            accepts.insert(m.id.clone(), s.accept_voyage_items);
        }
    }
    let machines: Vec<(String, String, bool)> = machines
        .into_iter()
        .map(|m| (m.person_id, m.label, m.online))
        .collect();
    let people = people_of(&ms, &machines, &load, &accepts, &user_id(&claims.sub));
    let loads: Vec<u32> = people
        .iter()
        .filter(|p| p.can_be_given)
        .map(|p| p.open)
        .collect();
    Ok(Json(People {
        middle: middle(&loads),
        people,
    }))
}

/// One answer.
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct AnswerOne {
    /// The item: its id, position (`2.1`) or key.
    #[schema(example = json!("2.1"))]
    pub item: String,
    /// Yes: accept it. No: decline it, with a reason.
    #[schema(example = json!(true))]
    pub yes: bool,
    /// Why, for a no ("Not my area").
    #[serde(default)]
    #[schema(example = json!(""))]
    pub reason: String,
}

/// The assignee's answers on items given to them.
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct Answers {
    /// Answers.
    pub answers: Vec<AnswerOne>,
    /// Also accept voyage items others give me from now on. Their machine
    /// settings still decide where and when.
    #[serde(default)]
    #[schema(example = json!(false))]
    pub always: bool,
}

/// What the answers did.
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct Answered {
    /// The voyage.
    pub voyage: Voyage,
    /// Answers refused, with why.
    #[serde(default)]
    #[schema(example = json!(["Say why, so whoever gave it to you can find someone else."]))]
    pub refused: Vec<String>,
}

pub async fn answer(
    state: &Arc<AppState>,
    claims: &Claims,
    voyage_id: &str,
    body: Answers,
) -> Res<Answered> {
    let v = load(state, claims, voyage_id).await?;
    let me = actor(claims);
    let st = voyages(state);
    let at = now();
    let mut refused = Vec::new();
    let mut done = Vec::new();
    for a in &body.answers {
        let Some(k) = super::edits::find(&v, &a.item) else {
            refused.push(format!(
                "There is no item \"{}\" in this voyage.",
                a.item.trim()
            ));
            continue;
        };
        let id = v.items[k].id.clone();
        let mut why = String::new();
        let r = store::patch_item(&st, &claims.team_id, voyage_id, &id, |it| {
            match va::answer(it, &me, a.yes, &a.reason, &at) {
                Ok(text) => {
                    if !a.yes {
                        // The person who gave it is told by the next sweep.
                        it.told_at.clear();
                    }
                    Some(text)
                }
                Err(e) => {
                    why = e;
                    None
                }
            }
        })
        .await;
        match r {
            Ok((it, Some(text))) => done.push((it.id.clone(), text)),
            Ok((_, None)) => refused.push(why),
            Err(e) => {
                warn!(voyage_id, error = %e, "Voyage answer not saved");
                refused.push("That answer wasn't saved. Try again.".into());
            }
        }
    }
    for (id, text) in &done {
        log(
            state,
            claims,
            voyage_id,
            DecisionKind::Assignment,
            text.clone(),
            vec![id.clone()],
        )
        .await;
        audit(state, claims, format!("Voyage \"{}\": {text}", v.title)).await;
    }
    if body.always {
        set_always(state, claims, true).await?;
    }
    let voyage = load(state, claims, voyage_id).await?;
    Ok(Json(Answered { voyage, refused }))
}

/// Turns the caller's standing yes on or off, with an audit line.
pub async fn set_always(state: &AppState, claims: &Claims, on: bool) -> Result<(), StatusCode> {
    let tables = crate::routes::local_runs::tables(state);
    let me = user_id(&claims.sub);
    for _ in 0..3 {
        let cur = tables
            .settings_of(&claims.team_id, &me)
            .await
            .map_err(internal)?;
        if cur.accept_voyage_items == on {
            return Ok(());
        }
        let mut next = cur.clone();
        next.accept_voyage_items = on;
        if tables
            .save_settings(&claims.team_id, &me, &next, cur.version)
            .await
            .is_ok()
        {
            audit(
                state,
                claims,
                if on {
                    "Accepts voyage items others give them without being asked".into()
                } else {
                    "Answers each voyage item others give them".into()
                },
            )
            .await;
            return Ok(());
        }
    }
    Err(StatusCode::CONFLICT)
}

/// A line in the team's audit log.
pub async fn audit(state: &AppState, claims: &Claims, detail: String) {
    if let Err(e) = crate::routes::roles::record(
        state,
        claims,
        crate::routes::roles::AuditEntry {
            action: "voyage_assignment",
            role_id: "",
            role_name: "",
            detail,
        },
    )
    .await
    {
        warn!(error = ?e, "Voyage assignment audit line not written");
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn m(id: &str, name: &str, level: u8, gh: bool) -> (Member, String, String) {
        (
            Member {
                id: id.into(),
                name: name.into(),
                role_level: level,
                github_linked: gh,
            },
            String::new(),
            String::new(),
        )
    }

    #[test]
    fn the_picker_says_who_can_be_given_what_and_why() {
        let ms = vec![
            m("USER#dana", "Dana Ortiz", 1, true),
            m("USER#leo", "Leo Park", 1, false),
            m("USER#vi", "Vi Reader", 0, true),
            m("USER#sam", "Sam Lee", 1, true),
        ];
        let machines = vec![("USER#dana".into(), "Dana's MacBook".into(), true)];
        let load = BTreeMap::from([("USER#dana".to_string(), 3), ("USER#sam".to_string(), 1)]);
        let p = people_of(&ms, &machines, &load, &BTreeMap::new(), "USER#sam");
        assert_eq!(p[0].machine, "Dana's MacBook");
        assert!(p[0].machine_online && p[0].note.is_empty());
        assert_eq!(
            p[1].note,
            "Hasn't linked GitHub: in the cloud or by hand only"
        );
        assert!(!p[2].can_be_given);
        assert_eq!(p[3].note, "No machine set up");
        assert!(p[3].you);
        assert_eq!(middle(&[3, 0, 1]), 1);
    }
}
