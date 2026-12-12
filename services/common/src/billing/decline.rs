//! Stripe's card error codes to our own message keys (spec 16.12). The
//! dashboard's `billing-copy.ts` holds the words for each key; Stripe's own
//! `message` is never shown.

/// Every key the copy table has.
pub const KEYS: &[&str] = &[
    "generic",
    "insufficient_funds",
    "expired_card",
    "incorrect_cvc",
    "incorrect_number",
    "invalid_expiry",
    "incorrect_address",
    "processing_error",
    "authentication_required",
    "authentication_required_renewal",
    "authentication_failed",
    "card_not_supported",
    "invalid_amount",
    "duplicate_transaction",
    "our_error",
    "stripe_unavailable",
    "rate_limited",
];

fn key_for(code: &str) -> Option<&'static str> {
    Some(match code {
        "insufficient_funds" | "card_velocity_exceeded" | "withdrawal_count_limit_exceeded" => {
            "insufficient_funds"
        }
        "expired_card" => "expired_card",
        "incorrect_cvc" | "invalid_cvc" => "incorrect_cvc",
        "incorrect_number" | "invalid_number" => "incorrect_number",
        "invalid_expiry_month" | "invalid_expiry_year" => "invalid_expiry",
        "incorrect_zip" | "incorrect_address" => "incorrect_address",
        "processing_error"
        | "issuer_not_available"
        | "reenter_transaction"
        | "try_again_later"
        | "approve_with_id" => "processing_error",
        "authentication_required" | "authentication_not_handled" => "authentication_required",
        "payment_intent_authentication_failure" | "setup_intent_authentication_failure" => {
            "authentication_failed"
        }
        "card_not_supported" | "currency_not_supported" => "card_not_supported",
        "invalid_amount" => "invalid_amount",
        "duplicate_transaction" => "duplicate_transaction",
        "api_error" => "our_error",
        // Word for word the generic decline (Stripe's guidance for fraud
        // codes), and the plain declines.
        "generic_decline"
        | "do_not_honor"
        | "call_issuer"
        | "no_action_taken"
        | "not_permitted"
        | "service_not_allowed"
        | "transaction_not_allowed"
        | "restricted_card"
        | "security_violation"
        | "stop_payment_order"
        | "revocation_of_authorization"
        | "revocation_of_all_authorizations"
        | "pickup_card"
        | "invalid_account"
        | "new_account_information_available"
        | "do_not_try_again"
        | "fraudulent"
        | "lost_card"
        | "stolen_card"
        | "merchant_blacklist" => "generic",
        _ => return None,
    })
}

/// The message key for an on-session error. The decline code is more
/// precise than the error code (`card_declined` + `insufficient_funds`), so
/// it is read first; anything unknown is the generic decline.
pub fn message_key(code: Option<&str>, decline_code: Option<&str>) -> &'static str {
    decline_code
        .and_then(key_for)
        .or_else(|| code.and_then(key_for))
        .unwrap_or("generic")
}

/// The key for a renewal that failed off-session: a bank asking to confirm
/// gets the renewal wording ("Confirm payment" on our page).
pub fn renewal_message_key(code: Option<&str>, decline_code: Option<&str>) -> &'static str {
    match message_key(code, decline_code) {
        "authentication_required" => "authentication_required_renewal",
        k => k,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_code_in_the_copy_table_maps_to_its_key() {
        let table: &[(&str, &[&str])] = &[
            (
                "generic",
                &[
                    "generic_decline",
                    "do_not_honor",
                    "call_issuer",
                    "no_action_taken",
                    "not_permitted",
                    "service_not_allowed",
                    "transaction_not_allowed",
                    "restricted_card",
                    "security_violation",
                    "stop_payment_order",
                    "revocation_of_authorization",
                    "revocation_of_all_authorizations",
                    "pickup_card",
                    "invalid_account",
                    "new_account_information_available",
                    "do_not_try_again",
                    "fraudulent",
                    "lost_card",
                    "stolen_card",
                    "merchant_blacklist",
                ],
            ),
            (
                "insufficient_funds",
                &[
                    "insufficient_funds",
                    "card_velocity_exceeded",
                    "withdrawal_count_limit_exceeded",
                ],
            ),
            ("expired_card", &["expired_card"]),
            ("incorrect_cvc", &["incorrect_cvc", "invalid_cvc"]),
            ("incorrect_number", &["incorrect_number", "invalid_number"]),
            (
                "invalid_expiry",
                &["invalid_expiry_month", "invalid_expiry_year"],
            ),
            ("incorrect_address", &["incorrect_zip", "incorrect_address"]),
            (
                "processing_error",
                &[
                    "processing_error",
                    "issuer_not_available",
                    "reenter_transaction",
                    "try_again_later",
                    "approve_with_id",
                ],
            ),
            (
                "authentication_required",
                &["authentication_required", "authentication_not_handled"],
            ),
            (
                "authentication_failed",
                &[
                    "payment_intent_authentication_failure",
                    "setup_intent_authentication_failure",
                ],
            ),
            (
                "card_not_supported",
                &["card_not_supported", "currency_not_supported"],
            ),
            ("invalid_amount", &["invalid_amount"]),
            ("duplicate_transaction", &["duplicate_transaction"]),
            ("our_error", &["api_error"]),
        ];
        for (key, codes) in table {
            for code in *codes {
                assert_eq!(
                    message_key(Some("card_declined"), Some(code)),
                    *key,
                    "{code}"
                );
                assert_eq!(
                    message_key(Some(code), None),
                    *key,
                    "{code} as the error code"
                );
            }
            assert!(KEYS.contains(key));
        }
    }

    #[test]
    fn unknown_codes_are_the_generic_decline() {
        assert_eq!(
            message_key(Some("card_declined"), Some("something_new")),
            "generic"
        );
        assert_eq!(message_key(None, None), "generic");
    }

    #[test]
    fn a_renewal_needing_the_bank_gets_the_renewal_key() {
        assert_eq!(
            renewal_message_key(Some("authentication_required"), None),
            "authentication_required_renewal"
        );
        assert_eq!(
            renewal_message_key(None, Some("insufficient_funds")),
            "insufficient_funds"
        );
    }
}
