//! The independent judge's team setting: on by default, with its own small
//! daily budget.
//!
//! The judge is a separate Claude model in a clean context
//! ([`super::audit::judge_model_for`]) metered under its own feature
//! ([`crate::usage::feature::REWARD_JUDGE`]). A team can turn it off or set
//! the dollars it may spend a day; with it off (or out of budget for the
//! day) the check reads drift from outcomes alone and says so on the board.

use aws_sdk_dynamodb::types::AttributeValue as Av;
use std::collections::HashMap;

type Item = HashMap<String, Av>;

/// The settings item's sort key (settings table, pk = team).
pub const SETTINGS_SK: &str = "SETTINGS#REWARD_JUDGE";
/// Dollars a day the judge may spend unless the team says otherwise.
pub const DEFAULT_DAILY_USD: f64 = 2.0;
/// The most a team may set.
pub const MAX_DAILY_USD: f64 = 50.0;

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct JudgeSettings {
    pub enabled: bool,
    pub daily_usd: f64,
}

impl Default for JudgeSettings {
    fn default() -> Self {
        Self {
            enabled: true,
            daily_usd: DEFAULT_DAILY_USD,
        }
    }
}

impl JudgeSettings {
    pub fn from_item(item: Option<&Item>) -> Self {
        let mut s = Self::default();
        let Some(i) = item else { return s };
        if let Some(Ok(b)) = i.get("enabled").map(|v| v.as_bool()) {
            s.enabled = *b;
        }
        if let Some(n) = i
            .get("daily_usd")
            .and_then(|v| v.as_n().ok())
            .and_then(|n| n.parse::<f64>().ok())
        {
            s.daily_usd = n.clamp(0.0, MAX_DAILY_USD);
        }
        s
    }

    /// Whether the judge may make a call after `spent_today` dollars.
    pub fn may_spend(&self, spent_today: f64) -> bool {
        self.enabled && spent_today < self.daily_usd
    }

    /// What the board says about how results are checked.
    pub fn board_line(&self, spent_today: f64) -> &'static str {
        if !self.enabled {
            "The judge is off for this team: results are checked from what people and CI did alone."
        } else if !self.may_spend(spent_today) {
            "Judged by a separate Claude model in a clean context; today's judge budget is used, so today's checks read from what people and CI did alone."
        } else {
            "Judged by a separate Claude model in a clean context."
        }
    }
}

pub async fn load(
    db: &aws_sdk_dynamodb::Client,
    settings_table: &str,
    team: &str,
) -> JudgeSettings {
    let item = db
        .get_item()
        .table_name(settings_table)
        .key("pk", Av::S(team.to_string()))
        .key("sk", Av::S(SETTINGS_SK.to_string()))
        .send()
        .await
        .ok()
        .and_then(|o| o.item);
    JudgeSettings::from_item(item.as_ref())
}

pub async fn save(
    db: &aws_sdk_dynamodb::Client,
    settings_table: &str,
    team: &str,
    s: &JudgeSettings,
) -> Result<(), String> {
    db.put_item()
        .table_name(settings_table)
        .item("pk", Av::S(team.to_string()))
        .item("sk", Av::S(SETTINGS_SK.to_string()))
        .item("enabled", Av::Bool(s.enabled))
        .item(
            "daily_usd",
            Av::N(format!("{:.2}", s.daily_usd.clamp(0.0, MAX_DAILY_USD))),
        )
        .send()
        .await
        .map(|_| ())
        .map_err(|e| aws_sdk_dynamodb::error::DisplayErrorContext(&e).to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn it_is_on_by_default_with_a_small_budget() {
        let s = JudgeSettings::from_item(None);
        assert!(s.enabled);
        assert_eq!(s.daily_usd, DEFAULT_DAILY_USD);
        assert!(s.may_spend(0.0));
        assert!(!s.may_spend(2.0));
    }

    #[test]
    fn a_team_can_turn_it_off_or_set_the_budget() {
        let i: Item = [
            ("enabled".to_string(), Av::Bool(false)),
            ("daily_usd".to_string(), Av::N("500".into())),
        ]
        .into();
        let s = JudgeSettings::from_item(Some(&i));
        assert!(!s.enabled);
        assert_eq!(s.daily_usd, MAX_DAILY_USD);
        assert!(!s.may_spend(0.0));
        assert!(s.board_line(0.0).contains("people and CI did alone"));
    }

    #[test]
    fn the_board_names_the_judge_plainly() {
        let s = JudgeSettings::default();
        assert_eq!(
            s.board_line(0.0),
            "Judged by a separate Claude model in a clean context."
        );
        assert!(s.board_line(9.0).contains("budget is used"));
    }
}
