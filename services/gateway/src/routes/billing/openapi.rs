//! The billing API's OpenAPI document: the dashboard's contract for the
//! billing screens (spec 15, 24.0). It is its own document,
//! `docs/api/billing.openapi.json`, not part of the public API
//! (`docs/api/openapi.json` lists only what API keys may call, and no key
//! ever manages billing). Examples are invented.
//!
//! To write it again after changing a billing handler or type:
//!
//! ```sh
//! UPDATE_OPENAPI=1 cargo test -p gateway billing_openapi
//! ```

use utoipa::OpenApi;

#[derive(OpenApi)]
#[openapi(
    info(
        title = "CoderHelm billing API (dashboard)",
        version = "1.0.0",
        description = "The routes the dashboard's billing screens call, with a signed-in session. \
Hosted only: a self-hosted install answers 404. Mutations need an `Idempotency-Key` header (a new \
UUID whenever the body changes) and an `If-Match` header with the summary's `version`. Amounts are \
integers in cents, USD. Errors are `{code, message}`."
    ),
    paths(
        super::get_config,
        super::get_summary,
        super::get_usage,
        super::get_status,
        super::preview,
        super::subscribe,
        super::subscribe_confirm,
        super::subscribe_abandon,
        super::card_setup,
        super::card_default,
        super::card_remove,
        super::list_invoices,
        super::invoices_archive,
        super::get_invoice,
        super::invoice_pay,
        super::invoice_pay_intent,
        super::invoice_send,
        super::restore_preview,
        super::put_details,
        super::add_tax_id,
        super::remove_tax_id,
        super::cancel,
        super::resume,
        super::change_interval,
        super::interval_preview,
        super::unschedule_interval,
        super::stop,
        super::refund_request,
        crate::routes::hybrid_billing::relay_preview,
        crate::routes::billing_admin::list_teams,
        crate::routes::billing_admin::get_team,
        crate::routes::billing_admin::list_installs,
    ),
    components(schemas(
        common::billing::api::ErrorBody,
        common::billing::api::RelayStatus,
        common::billing::api::RelayLinkStart,
        common::billing::api::RelayLinkView,
        common::billing::api::RelayLinkRequest,
        common::billing::api::RelaySubscribeRequest,
        common::billing::api::RelayPreviewRequest,
        common::billing::api::RelayPreviewResponse,
    )),
    tags(
        (name = "Billing", description = "The team's plan, card, invoices and details."),
        (name = "Billing staff", description = "CoderHelm staff (platform admins) only: reads for the staff billing screens."),
    ),
)]
pub struct BillingApiDoc;

/// The document as committed: pretty JSON with a final newline.
pub fn document_json() -> String {
    let mut s = serde_json::to_string_pretty(&BillingApiDoc::openapi())
        .expect("the billing OpenAPI document serializes");
    s.push('\n');
    s
}

#[cfg(test)]
mod tests {
    use super::*;

    fn committed_path() -> std::path::PathBuf {
        std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../docs/api/billing.openapi.json")
    }

    /// Fails when the committed document is not what the code generates.
    #[test]
    fn billing_openapi_committed_document_matches_the_code() {
        let generated = document_json();
        let path = committed_path();
        if std::env::var("UPDATE_OPENAPI").is_ok_and(|v| v == "1") {
            std::fs::write(&path, &generated).unwrap();
            return;
        }
        let committed = std::fs::read_to_string(&path).unwrap_or_default();
        assert!(
            committed == generated,
            "docs/api/billing.openapi.json is out of date. Run \
             `UPDATE_OPENAPI=1 cargo test -p gateway billing_openapi` in services/ and commit it."
        );
    }

    /// The staff reads the staff screens call (the actions are not part of
    /// the dashboard's contract).
    const STAFF_READS: &[&str] = &[
        "billing_admin::list_teams",
        "billing_admin::get_team",
        "billing_admin::list_installs",
    ];

    /// Every team billing route and the staff reads are documented, and
    /// nothing else.
    #[test]
    fn billing_openapi_documents_exactly_the_team_routes() {
        let doc: serde_json::Value = serde_json::from_str(&document_json()).unwrap();
        let mut documented = std::collections::BTreeSet::new();
        for (path, item) in doc["paths"].as_object().unwrap() {
            for m in ["get", "post", "put", "delete"] {
                if item.get(m).is_some() {
                    documented.insert((m.to_ascii_uppercase(), path.clone()));
                }
            }
        }
        // The relay checkout's preview is the dashboard's too.
        let relay_preview = [("POST", "/relay/preview", "hybrid_billing::relay_preview")];
        let routes: std::collections::BTreeSet<(String, String)> = super::super::ROUTES
            .iter()
            .chain(relay_preview.iter())
            .chain(
                crate::routes::billing_admin::ROUTES
                    .iter()
                    .filter(|(_, _, h)| STAFF_READS.contains(h)),
            )
            .map(|(m, p, _)| {
                let p = p
                    .split('/')
                    .map(|seg| match seg.strip_prefix(':') {
                        Some(n) => format!("{{{n}}}"),
                        None => seg.to_string(),
                    })
                    .collect::<Vec<_>>()
                    .join("/");
                (m.to_string(), format!("/api{p}"))
            })
            .collect();
        assert_eq!(documented, routes);
        // The public document never lists them.
        let public = crate::openapi::document_json();
        assert!(!public.contains("/api/billing/"));
        assert!(!public.contains("/api/relay/preview"));
    }
}
