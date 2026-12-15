//! The one producer of this build step's evidence items: `local_review`
//! (the local self-review, design 6.1) and `setup_used` (what of the
//! person's own setup a round used, design 9.6), sent to the evidence
//! endpoint (`POST /api/runner/runs/{run_id}/evidence`, a multipart post
//! with one `meta` JSON part) bound to the round's lease and its last
//! posted change. Produced by the runner, never typed by Claude.

use runner_api::review::LocalReview;
use runner_api::setup::SetupUsed;
use serde_json::{json, Value};

use crate::api::{Api, ApiError};

/// The items, as the endpoint takes them: `kind`, a round-unique `id`,
/// `produced_by: runner`, and the body under the kind's own key.
pub fn items(round: u32, review: Option<&LocalReview>, setup: Option<&SetupUsed>) -> Vec<Value> {
    let mut out = Vec::new();
    if let Some(r) = review {
        if runner_api::review::check(r).is_ok() {
            out.push(json!({
                "kind": "local_review",
                "id": format!("ev_lr{round}"),
                "produced_by": "runner",
                "trust": "recorded_by_runner",
                "local_review": r,
            }));
        }
    }
    if let Some(s) = setup.filter(|s| !s.is_empty() || !s.dropped.is_empty()) {
        if runner_api::setup::check(s).is_ok() {
            out.push(json!({
                "kind": "setup_used",
                "id": format!("ev_su{round}"),
                "produced_by": "runner",
                "trust": "recorded_by_runner",
                "setup_used": s,
            }));
        }
    }
    out
}

/// The multipart body: its content type and bytes.
pub fn body(meta: &Value) -> (String, Vec<u8>) {
    let boundary = format!("coderhelm-{}", hex::encode(rand::random::<[u8; 12]>()));
    let mut b = format!(
        "--{boundary}\r\nContent-Disposition: form-data; name=\"meta\"\r\nContent-Type: application/json\r\n\r\n"
    )
    .into_bytes();
    b.extend_from_slice(meta.to_string().as_bytes());
    b.extend_from_slice(format!("\r\n--{boundary}--\r\n").as_bytes());
    (format!("multipart/form-data; boundary={boundary}"), b)
}

/// Sends the items for the round. Nothing to send is not an error.
#[allow(clippy::too_many_arguments)]
pub fn send(
    api: &Api,
    device_id: &str,
    run_id: &str,
    round: u32,
    epoch: u64,
    base_sha: &str,
    diff_hash: &str,
    items: Vec<Value>,
) -> Result<(), ApiError> {
    if items.is_empty() {
        return Ok(());
    }
    let meta = json!({
        "round": round,
        "epoch": epoch,
        "base_sha": base_sha,
        "diff_hash": diff_hash,
        "items": items,
    });
    let (ct, b) = body(&meta);
    let id: String = run_id
        .chars()
        .filter(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.'))
        .collect();
    api.post_multipart(
        device_id,
        &format!("/api/runner/runs/{id}/evidence"),
        &ct,
        b,
    )
    .map(|_| ())
}

#[cfg(test)]
mod tests {
    use super::*;
    use runner_api::review::{LocalFinding, Severity};
    use runner_api::setup::UsedItem;

    #[test]
    fn items_carry_their_kind_and_body_and_nothing_else() {
        let r = LocalReview {
            findings: vec![LocalFinding {
                id: "f1".into(),
                file: "web/src/cart/restore.ts".into(),
                line: 31,
                severity: Severity::Medium,
                text: "Reads the cart twice".into(),
                suggestion: String::new(),
                fixed: true,
                why_left: String::new(),
            }],
            fixed: vec!["f1".into()],
            tokens: 4000,
        };
        let s = SetupUsed {
            skills: vec![UsedItem {
                name: "acme-migrations".into(),
                sha256: "0123abcd".into(),
                changed: false,
            }],
            ..Default::default()
        };
        let it = items(2, Some(&r), Some(&s));
        assert_eq!(it.len(), 2);
        assert_eq!(it[0]["kind"], "local_review");
        assert_eq!(it[0]["id"], "ev_lr2");
        assert_eq!(it[0]["produced_by"], "runner");
        assert_eq!(it[0]["local_review"]["tokens"], 4000);
        assert_eq!(it[1]["kind"], "setup_used");
        assert!(it[0].get("verdict").is_none());
        // A body that fails the check is never sent.
        let mut bad = r.clone();
        bad.fixed.push("f9".into());
        assert_eq!(items(2, Some(&bad), None).len(), 0);
        assert!(items(2, None, Some(&SetupUsed::default())).is_empty());
        let (ct, b) = body(&json!({"items": it}));
        assert!(ct.starts_with("multipart/form-data; boundary=coderhelm-"));
        let text = String::from_utf8(b).unwrap();
        assert!(text.contains("name=\"meta\"") && text.contains("acme-migrations"));
    }
}
