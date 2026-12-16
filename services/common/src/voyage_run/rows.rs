//! The run engine's own rows beside a voyage, on the plans table:
//!
//! - `VOYAGE#<id>#PLAN#<item>`: a plan waiting for a yes ([`Pending`]);
//! - `VOYAGE#<id>#YES#<scope>`: a yes ([`PlanYes`]), for a milestone or one item.

use serde::{Deserialize, Serialize};

use super::gates::{PlanShape, PlanYes};
use crate::voyage_store::{Row, VoyageStore};

/// One step of a plan, as the approve page shows it.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Step {
    pub title: String,
    #[serde(default)]
    pub files: Vec<String>,
}

/// A plan that waits for a person's yes.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Pending {
    pub item_id: String,
    pub shape: PlanShape,
    #[serde(default)]
    pub steps: Vec<Step>,
    #[serde(default)]
    pub tokens: u64,
    /// "CoderHelm cloud", "Dana Ortiz's machine".
    #[serde(default)]
    pub runs_on: String,
    /// What one yes covers, in words.
    #[serde(default)]
    pub covers_text: String,
    /// The approval card (`agent_policy::approvals`).
    #[serde(default)]
    pub card_id: String,
    pub asked_at: String,
}

pub fn pending_prefix(voyage_id: &str) -> String {
    format!("VOYAGE#{voyage_id}#PLAN#")
}

pub fn yes_prefix(voyage_id: &str) -> String {
    format!("VOYAGE#{voyage_id}#YES#")
}

async fn put<T: Serialize>(
    store: &dyn VoyageStore,
    team: &str,
    sk: String,
    v: &T,
) -> Result<(), String> {
    let row = Row {
        sk,
        doc: serde_json::to_string(v).map_err(|e| e.to_string())?,
        rev: 1,
        attrs: Vec::new(),
    };
    store.put(team, &row, None).await.map(|_| ())
}

async fn all<T: for<'a> Deserialize<'a>>(
    store: &dyn VoyageStore,
    team: &str,
    prefix: &str,
) -> Vec<T> {
    store
        .query_prefix(team, prefix, false)
        .await
        .unwrap_or_default()
        .iter()
        .filter_map(|r| serde_json::from_str(&r.doc).ok())
        .collect()
}

pub async fn put_pending(
    store: &dyn VoyageStore,
    team: &str,
    voyage_id: &str,
    p: &Pending,
) -> Result<(), String> {
    put(
        store,
        team,
        format!("{}{}", pending_prefix(voyage_id), p.item_id),
        p,
    )
    .await
}

pub async fn pending(store: &dyn VoyageStore, team: &str, voyage_id: &str) -> Vec<Pending> {
    all(store, team, &pending_prefix(voyage_id)).await
}

pub async fn clear_pending(store: &dyn VoyageStore, team: &str, voyage_id: &str, item_id: &str) {
    let _ = store
        .delete(team, &format!("{}{item_id}", pending_prefix(voyage_id)))
        .await;
}

pub async fn put_yes(
    store: &dyn VoyageStore,
    team: &str,
    voyage_id: &str,
    y: &PlanYes,
) -> Result<(), String> {
    put(
        store,
        team,
        format!("{}{}", yes_prefix(voyage_id), y.scope),
        y,
    )
    .await
}

pub async fn yeses(store: &dyn VoyageStore, team: &str, voyage_id: &str) -> Vec<PlanYes> {
    all(store, team, &yes_prefix(voyage_id)).await
}

/// A plan that must wait for a yes whatever the voyage's setting (a new
/// approach after a replan): `VOYAGE#<id>#ASK#<item>`, taken by the next plan.
fn force_sk(voyage_id: &str, item_id: &str) -> String {
    format!("VOYAGE#{voyage_id}#ASK#{item_id}")
}

pub async fn put_force(
    store: &dyn VoyageStore,
    team: &str,
    voyage_id: &str,
    item_id: &str,
) -> Result<(), String> {
    put(store, team, force_sk(voyage_id, item_id), &item_id).await
}

/// Whether the item's next plan must wait for a yes; the marker is taken.
pub async fn take_force(
    store: &dyn VoyageStore,
    team: &str,
    voyage_id: &str,
    item_id: &str,
) -> bool {
    let sk = force_sk(voyage_id, item_id);
    match store.get(team, &sk).await {
        Ok(Some(_)) => {
            let _ = store.delete(team, &sk).await;
            true
        }
        _ => false,
    }
}
