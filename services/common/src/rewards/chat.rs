//! Plan chat outcomes: what people did with an answer.
//!
//! The plan chat answers in the gateway, so its strategy is picked once per
//! chat by the worker's setup call and kept on the chat ([`note_strategy`]).
//! Two things people do are recorded as events for the chat agent under that
//! strategy, each one event however often it is delivered:
//!
//! * a thumbs up or down on one answer (`RatingUp`, `RatingDown`), the first
//!   rating of an answer being the one that counts;
//! * the plan, or tasks of a plan, the chat made being accepted
//!   (`AnswerActedOn`), once per plan.
//!
//! Both are things a person did, never anything the agent said about itself,
//! so they score as they are (`score::default_weight`). A rating belongs to
//! one answer's unit and an accepted plan to the chat's plan unit, so a chat
//! cannot pile up credit by being long.

use super::event::{RewardEvent, RewardKind, AGENT_CHAT};
use aws_sdk_dynamodb::types::AttributeValue as Av;

/// Sort-key prefix of the strategy a chat was answered under.
pub const CHAT_PREFIX: &str = "REWARDCHAT#";

/// A plain id (a chat id or an answer's id): letters, digits, `-` and `_`,
/// at most 64 characters.
pub fn plain_id(s: &str) -> bool {
    let s = s.trim();
    !s.is_empty()
        && s.len() <= 64
        && s.chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_')
}

pub fn strategy_sk(chat_id: &str) -> String {
    format!("{CHAT_PREFIX}{chat_id}")
}

/// The unit of one answer.
pub fn answer_unit(chat_id: &str, message_id: &str) -> String {
    format!("chat:{chat_id}:{message_id}")
}

/// The unit of the plan a chat made.
pub fn plan_unit(chat_id: &str) -> String {
    format!("chat:{chat_id}:plan")
}

/// A thumbs up or down on one answer. `None` when either id is not plain.
pub fn rating_event(
    team: &str,
    chat_id: &str,
    message_id: &str,
    strategy: &str,
    up: bool,
    at: &str,
) -> Option<RewardEvent> {
    if !plain_id(chat_id) || !plain_id(message_id) {
        return None;
    }
    let unit = answer_unit(chat_id, message_id);
    let kind = if up {
        RewardKind::RatingUp
    } else {
        RewardKind::RatingDown
    };
    let mut e = RewardEvent::new(team, kind, AGENT_CHAT, at, &format!("chat_rating#{unit}"))
        .with_detail(if up {
            "A person rated a plan chat answer good"
        } else {
            "A person rated a plan chat answer bad"
        })
        .with_source("dashboard:plan_chat_rating");
    e.run_id = unit;
    e.variant = strategy.to_string();
    Some(e)
}

/// The plan a chat made was accepted: a task approved or the plan run.
pub fn acted_on_event(
    team: &str,
    chat_id: &str,
    plan_id: &str,
    strategy: &str,
    at: &str,
) -> Option<RewardEvent> {
    if !plain_id(chat_id) || !plain_id(plan_id) {
        return None;
    }
    let mut e = RewardEvent::new(
        team,
        RewardKind::AnswerActedOn,
        AGENT_CHAT,
        at,
        &format!("chat_acted#{chat_id}#{plan_id}"),
    )
    .with_detail("The plan the chat made was accepted")
    .with_source("dashboard:plan_chat_acted");
    e.run_id = plan_unit(chat_id);
    e.variant = strategy.to_string();
    Some(e)
}

fn s(v: &str) -> Av {
    Av::S(v.to_string())
}

/// The strategy a chat was answered under, when one was noted.
pub async fn strategy_of(
    db: &aws_sdk_dynamodb::Client,
    table: &str,
    team: &str,
    chat_id: &str,
) -> Option<String> {
    let item = db
        .get_item()
        .table_name(table)
        .key("pk", s(team))
        .key("sk", s(&strategy_sk(chat_id)))
        .send()
        .await
        .ok()?
        .item?;
    item.get("strategy")
        .and_then(|v| v.as_s().ok())
        .filter(|v| !v.is_empty())
        .cloned()
}

/// Notes the strategy a chat is answered under, once: true when this call
/// wrote it (the first writer counts the pull). Kept for 120 days.
pub async fn note_strategy(
    db: &aws_sdk_dynamodb::Client,
    table: &str,
    team: &str,
    chat_id: &str,
    strategy: &str,
) -> bool {
    db.put_item()
        .table_name(table)
        .item("pk", s(team))
        .item("sk", s(&strategy_sk(chat_id)))
        .item("record_type", s("reward_chat"))
        .item("strategy", s(strategy))
        .item("at", s(&chrono::Utc::now().to_rfc3339()))
        .item(
            "ttl",
            Av::N((chrono::Utc::now().timestamp() + 120 * 86_400).to_string()),
        )
        .condition_expression("attribute_not_exists(pk)")
        .send()
        .await
        .is_ok()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::rewards::ledger;
    use crate::rewards::score::Weights;

    #[test]
    fn a_rating_is_one_event_per_answer_under_the_chats_strategy() {
        let up = rating_event(
            "T",
            "c1",
            "msg_1_2",
            "source_first",
            true,
            "2026-12-09T10:00:00Z",
        )
        .unwrap();
        assert_eq!(up.kind, Some(RewardKind::RatingUp));
        assert_eq!(up.agent, AGENT_CHAT);
        assert_eq!(up.variant, "source_first");
        assert_eq!(up.run_id, "chat:c1:msg_1_2");
        assert!(up.counts());
        // Rating the other way later is the same event: the first one counts.
        let down = rating_event(
            "T",
            "c1",
            "msg_1_2",
            "source_first",
            false,
            "2026-12-09T10:05:00Z",
        )
        .unwrap();
        assert_eq!(up.dedup, down.dedup);
        assert!(rating_event("T", "c 1", "m", "s", true, "t").is_none());
        assert!(rating_event("T", "c1", "../x", "s", true, "t").is_none());
    }

    #[test]
    fn an_accepted_plan_is_one_event_per_plan() {
        let a = acted_on_event("T", "c1", "plan9", "standard", "2026-12-09T10:00:00Z").unwrap();
        let b = acted_on_event("T", "c1", "plan9", "standard", "2026-12-09T11:00:00Z").unwrap();
        assert_eq!(a.kind, Some(RewardKind::AnswerActedOn));
        assert_eq!(a.dedup, b.dedup);
        assert_eq!(a.run_id, "chat:c1:plan");
        assert!(acted_on_event("T", "", "p", "s", "t").is_none());
    }

    #[test]
    fn chat_outcomes_settle_to_the_chats_strategy_and_a_thumbs_down_is_a_loss() {
        let w = Weights::defaults();
        let evs = [
            rating_event(
                "T",
                "c1",
                "m1",
                "short_answer",
                true,
                "2026-12-09T10:00:00Z",
            )
            .unwrap(),
            rating_event(
                "T",
                "c1",
                "m2",
                "short_answer",
                false,
                "2026-12-09T10:01:00Z",
            )
            .unwrap(),
            acted_on_event("T", "c1", "p1", "short_answer", "2026-12-09T10:02:00Z").unwrap(),
        ];
        let results = ledger::unit_results(&evs, &w, "2026-12-09T12:00:00Z");
        assert_eq!(results.len(), 3);
        assert!(results.iter().all(|r| r.agent == AGENT_CHAT));
        assert!(results.iter().all(|r| r.strategy == "short_answer"));
        let by = |unit: &str| results.iter().find(|r| r.unit.contains(unit)).unwrap();
        assert!(by("m1").settlement.value > 0.0);
        assert!(by("m2").settlement.value < 0.0);
        assert!(by(":plan").settlement.value > 0.0);
    }
}
