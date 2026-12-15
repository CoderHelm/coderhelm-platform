//! The one producer of this build step's evidence items: `local_review`
//! (the local self-review, design 6.1) and `setup_used` (what of the
//! person's own setup a round used, design 9.6). They go to the evidence
//! endpoint with the round's other items (`run::send_evidence`), bound to
//! the round's lease and its last posted change, before the upload.
//! Produced by the runner, never typed by Claude.

use runner_api::evidence::{Item, Kind, ProducedBy, Trust};
use runner_api::review::LocalReview;
use runner_api::setup::SetupUsed;

fn item(kind: Kind, id: String) -> Item {
    Item {
        kind,
        id,
        produced_by: ProducedBy::Runner,
        trust: Some(Trust::RecordedByRunner),
        check: String::new(),
        step: String::new(),
        command: String::new(),
        result: None,
        before: None,
        after: None,
        runs: Vec::new(),
        full_step: None,
        env: None,
        skipped: Vec::new(),
        versions: Vec::new(),
        verdict: None,
        reason: String::new(),
        diff_hash: String::new(),
        services: None,
        file: String::new(),
        query: None,
        local_review: None,
        setup_used: None,
    }
}

/// The items, each checked as the server will check it; a body that
/// fails the check is never sent.
pub fn items(round: u32, review: Option<&LocalReview>, setup: Option<&SetupUsed>) -> Vec<Item> {
    let mut out = Vec::new();
    if let Some(r) = review {
        let mut it = item(Kind::LocalReview, format!("ev_lr{round}"));
        it.local_review = Some(r.clone());
        out.push(it);
    }
    if let Some(s) = setup.filter(|s| !s.is_empty() || !s.dropped.is_empty()) {
        let mut it = item(Kind::SetupUsed, format!("ev_su{round}"));
        it.setup_used = Some(s.clone());
        out.push(it);
    }
    out.retain(|it| runner_api::evidence::check_item(it).is_ok());
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use runner_api::review::{LocalFinding, Severity};
    use runner_api::setup::UsedItem;

    #[test]
    fn items_carry_their_kind_and_body_and_pass_the_check() {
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
        assert_eq!(it[0].kind, Kind::LocalReview);
        assert_eq!(it[0].id, "ev_lr2");
        assert_eq!(it[0].produced_by, ProducedBy::Runner);
        assert_eq!(it[1].kind, Kind::SetupUsed);
        let v = serde_json::to_value(&it[0]).unwrap();
        assert_eq!(v["kind"], "local_review");
        assert_eq!(v["local_review"]["tokens"], 4000);
        assert!(v.get("verdict").is_none());
        // A body that fails the check is never sent.
        let mut bad = r.clone();
        bad.fixed.push("f9".into());
        assert!(items(2, Some(&bad), None).is_empty());
        assert!(items(2, None, Some(&SetupUsed::default())).is_empty());
    }

    #[test]
    fn the_server_refuses_a_body_claude_made_or_a_missing_one() {
        let mut it = item(Kind::LocalReview, "ev_lr1".into());
        assert!(runner_api::evidence::check_item(&it).is_err());
        it.local_review = Some(LocalReview::default());
        assert!(runner_api::evidence::check_item(&it).is_ok());
        it.produced_by = ProducedBy::Claude;
        it.trust = None;
        assert_eq!(
            runner_api::evidence::check_item(&it).unwrap_err().code,
            "producer"
        );
    }
}
