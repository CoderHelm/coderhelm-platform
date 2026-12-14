//! A run's model provider refused the team's key, or stayed busy (spec 6.4).
//!
//! The words a failed model call leaves (`model_retry::ModelCallError`'s
//! "Anthropic API error (<status>): <body>", wherever it was wrapped) are
//! read here into one of two waits:
//!
//! - [`Trouble::Refused`]: 401 (a revoked or wrong key), 402, 403, or a 400
//!   about the account's credit or billing. It is the team's own Anthropic
//!   account, not CoderHelm: the run pauses with the provider's own words
//!   (`token_room::PauseKind::ProviderRefused`) and goes on when a check
//!   call works again.
//! - [`Trouble::Busy`]: 429 or 529 (rate limited or overloaded) after the
//!   call's own retries: the run pauses
//!   (`token_room::PauseKind::ProviderBusy`) and goes on by itself.
//!
//! Only Anthropic API answers are read: a GitHub 403 or a sandbox 429 is
//! never taken for the team's model key.

/// What the model provider's answer means for the run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Trouble {
    /// The provider refused the key; its own words, one line.
    Refused(String),
    /// Overloaded or rate limited past the retries.
    Busy,
}

const LEAD: &str = "Anthropic API error (";

/// Words in a 400's message that mean the account, not the request.
const ACCOUNT_WORDS: &[&str] = &["credit balance", "billing", "purchase credits"];

/// The model a failed call asked, when its words name it
/// (`model_retry::ModelCallError::for_model`).
pub fn model_of(text: &str) -> Option<String> {
    let at = text.rfind(crate::model_retry::MODEL_TAG)?;
    let rest = &text[at + crate::model_retry::MODEL_TAG.len()..];
    let model = rest[..rest.find(']')?].trim();
    (!model.is_empty() && !model.contains(char::is_whitespace)).then(|| model.to_string())
}

/// The words without the model's name at their end.
fn without_model(text: &str) -> &str {
    match text.rfind(crate::model_retry::MODEL_TAG) {
        Some(at) if model_of(text).is_some() => &text[..at],
        _ => text,
    }
}

/// The trouble in an error's text, if a model call's answer says one.
pub fn read(text: &str) -> Option<Trouble> {
    let at = text.find(LEAD)?;
    let rest = &text[at + LEAD.len()..];
    let close = rest.find(')')?;
    let status: u16 = rest[..close].trim().parse().ok()?;
    let body = without_model(rest[close + 1..].trim_start_matches(':')).trim();
    let message = provider_message(body);
    let low = message.to_ascii_lowercase();
    match status {
        401..=403 => Some(Trouble::Refused(message)),
        400 if ACCOUNT_WORDS.iter().any(|w| low.contains(w)) => Some(Trouble::Refused(message)),
        429 | 529 => Some(Trouble::Busy),
        _ => None,
    }
}

/// The provider's own sentence from its error body (`{"error": {"message":
/// "..."}}`), else the body's first line; never more than one line.
pub fn provider_message(body: &str) -> String {
    let from_json = body
        .find('{')
        .and_then(|i| serde_json::from_str::<serde_json::Value>(&body[i..]).ok())
        .and_then(|v| {
            v.pointer("/error/message")
                .or_else(|| v.get("message"))
                .and_then(|m| m.as_str())
                .map(str::to_string)
        });
    let raw = from_json.unwrap_or_else(|| body.lines().next().unwrap_or("").to_string());
    let one = raw.split_whitespace().collect::<Vec<_>>().join(" ");
    crate::truncate_str(&one, crate::token_room::PROVIDER_MESSAGE_CHARS).to_string()
}

#[cfg(test)]
mod tests {
    use super::*;

    const CREDIT: &str = r#"Implement failed: Anthropic API error (400): {"type":"error","error":{"type":"invalid_request_error","message":"Your credit balance is too low to access the Anthropic API. Please go to Plans & Billing to upgrade or purchase credits."}}"#;

    #[test]
    fn a_key_the_provider_refuses_is_read_with_its_words() {
        assert_eq!(
            read(CREDIT),
            Some(Trouble::Refused(
                "Your credit balance is too low to access the Anthropic API. Please go to Plans & \
                 Billing to upgrade or purchase credits."
                    .into()
            ))
        );
        let revoked = r#"Anthropic API error (401): {"type":"error","error":{"type":"authentication_error","message":"invalid x-api-key"}}"#;
        assert_eq!(
            read(revoked),
            Some(Trouble::Refused("invalid x-api-key".into()))
        );
        let denied = "Anthropic API error (403): Your organization has been disabled.\nmore";
        assert_eq!(
            read(denied),
            Some(Trouble::Refused(
                "Your organization has been disabled.".into()
            ))
        );
    }

    #[test]
    fn the_refused_model_is_read_from_the_words() {
        let e = crate::model_retry::ModelCallError::new(
            crate::model_retry::ModelErrorKind::Status(403),
            "permission_error: This organization does not have access to this model.",
        )
        .for_model("claude-opus-4-8");
        let text = format!("Implement failed: {e}");
        assert_eq!(model_of(&text).as_deref(), Some("claude-opus-4-8"));
        // The provider's words stay without the model's tag.
        assert_eq!(
            read(&text),
            Some(Trouble::Refused(
                "permission_error: This organization does not have access to this model.".into()
            ))
        );
        assert_eq!(model_of(CREDIT), None);
    }

    #[test]
    fn busy_is_read_and_everything_else_is_left_alone() {
        assert_eq!(
            read(
                r#"Anthropic API error (529): {"type":"error","error":{"type":"overloaded_error","message":"Overloaded"}}"#
            ),
            Some(Trouble::Busy)
        );
        assert_eq!(
            read("Review failed: Anthropic API error (429): rate_limit_error"),
            Some(Trouble::Busy)
        );
        // A request the team's account has nothing to do with.
        assert_eq!(
            read(r#"Anthropic API error (400): {"error":{"message":"max_tokens: too large"}}"#),
            None
        );
        assert_eq!(read("Anthropic API error (500): internal"), None);
        // Not the model provider: GitHub, the network, a token limit.
        assert_eq!(
            read("HTTP status client error (403 Forbidden) for url (https://api.github.com/x)"),
            None
        );
        assert_eq!(read("Anthropic API request failed: timed out"), None);
        assert_eq!(read("Monthly new tokens limit reached (1M of 1M)."), None);
    }

    #[test]
    fn the_message_is_one_bounded_line() {
        let long = format!("{{\"error\":{{\"message\":\"{}\"}}}}", "a ".repeat(400));
        let m = provider_message(&long);
        assert!(m.len() <= crate::token_room::PROVIDER_MESSAGE_CHARS);
        assert!(!m.contains('\n'));
        assert_eq!(provider_message("  plain words\nsecond"), "plain words");
    }
}
