//! The ticket claim's row ([`crate::one_run`]): one implementation for the
//! worker, where every run of CoderHelm's own starts, and the gateway, where
//! a person starts a ticket they work on themselves.

use std::collections::HashMap;

use aws_sdk_dynamodb::error::DisplayErrorContext;
use aws_sdk_dynamodb::types::AttributeValue;
use aws_sdk_dynamodb::Client;

use crate::one_run::{decide, Claim, Holder};

/// Whether a run's record says a person works on it themselves.
pub fn with_person(run: &HashMap<String, AttributeValue>) -> bool {
    text(run, "local_state") == "taken_over"
}

fn s(v: &str) -> AttributeValue {
    AttributeValue::S(v.to_string())
}

fn text(i: &HashMap<String, AttributeValue>, k: &str) -> String {
    i.get(k)
        .and_then(|v| v.as_s().ok())
        .cloned()
        .unwrap_or_default()
}

/// Who holds a claim now.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Taken {
    Mine,
    /// This live run holds it.
    Held(String),
    /// It changed hands on every try.
    Moving,
}

/// The tables the claims are kept beside.
#[derive(Debug, Clone, Copy)]
pub struct ClaimTable<'a> {
    pub dynamo: &'a Client,
    pub teams: &'a str,
    pub runs: &'a str,
}

impl ClaimTable<'_> {
    /// The claim's holder. `Ok(None)`: nobody holds it.
    pub async fn holder(&self, team: &str, sk: &str) -> Result<Option<Holder>, String> {
        let Some(item) = self
            .dynamo
            .get_item()
            .table_name(self.teams)
            .key("team_id", s(team))
            .key("sk", s(sk))
            .send()
            .await
            .map_err(|e| DisplayErrorContext(&e).to_string())?
            .item
        else {
            return Ok(None);
        };
        let run_id = text(&item, "run_id");
        let now = chrono::Utc::now();
        let age = |t: &str| {
            chrono::DateTime::parse_from_rfc3339(t)
                .ok()
                .map(|t| now.signed_duration_since(t))
        };
        let claim_secs = age(&text(&item, "claimed_at")).map_or(i64::MAX, |d| d.num_seconds());
        let run = self
            .dynamo
            .get_item()
            .table_name(self.runs)
            .key("team_id", s(team))
            .key("run_id", s(&run_id))
            .projection_expression("#s, updated_at, local_state")
            .expression_attribute_names("#s", "status")
            .send()
            .await
            .map_err(|e| DisplayErrorContext(&e).to_string())?
            .item;
        Ok(Some(Holder {
            status: run.as_ref().map(|r| text(r, "status")),
            idle_hours: run
                .as_ref()
                .and_then(|r| age(&text(r, "updated_at")))
                .map_or(i64::MAX, |d| d.num_hours()),
            claim_secs,
            with_person: run.as_ref().is_some_and(with_person),
            run_id,
        }))
    }

    /// Writes the claim: new, or over `from` (a run that ended). False when
    /// another writer got there first.
    pub async fn write(
        &self,
        team: &str,
        sk: &str,
        run_id: &str,
        from: Option<&str>,
    ) -> Result<bool, String> {
        let put = self
            .dynamo
            .put_item()
            .table_name(self.teams)
            .item("team_id", s(team))
            .item("sk", s(sk))
            .item("run_id", s(run_id))
            .item("claimed_at", s(&chrono::Utc::now().to_rfc3339()));
        let put = match from {
            None => put.condition_expression("attribute_not_exists(sk) OR run_id = :me"),
            Some(old) => put
                .condition_expression("run_id = :old OR run_id = :me")
                .expression_attribute_values(":old", s(old)),
        }
        .expression_attribute_values(":me", s(run_id));
        match put.send().await {
            Ok(_) => Ok(true),
            Err(e)
                if e.as_service_error()
                    .is_some_and(|x| x.is_conditional_check_failed_exception()) =>
            {
                Ok(false)
            }
            Err(e) => Err(DisplayErrorContext(&e).to_string()),
        }
    }

    /// Takes the claim for `run_id`. An error means nothing is known: a
    /// person's start stops there, and says so.
    pub async fn take(&self, team: &str, sk: &str, run_id: &str) -> Result<Taken, String> {
        let mut from: Option<String> = None;
        for _ in 0..3 {
            if self.write(team, sk, run_id, from.as_deref()).await? {
                return Ok(Taken::Mine);
            }
            match decide(run_id, self.holder(team, sk).await?.as_ref()) {
                Claim::Take => from = None,
                Claim::TakeOver(old) => from = Some(old),
                Claim::Held(live) => return Ok(Taken::Held(live)),
            }
        }
        Ok(Taken::Moving)
    }

    /// Lets go of a claim whose run was never written.
    pub async fn let_go(&self, team: &str, sk: &str, run_id: &str) -> Result<(), String> {
        match self
            .dynamo
            .delete_item()
            .table_name(self.teams)
            .key("team_id", s(team))
            .key("sk", s(sk))
            .condition_expression("run_id = :me")
            .expression_attribute_values(":me", s(run_id))
            .send()
            .await
        {
            Ok(_) => Ok(()),
            Err(e)
                if e.as_service_error()
                    .is_some_and(|x| x.is_conditional_check_failed_exception()) =>
            {
                Ok(())
            }
            Err(e) => Err(DisplayErrorContext(&e).to_string()),
        }
    }
}
