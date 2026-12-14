//! Relay billing routes (spec 23.3 and 23.4, relay rows): who may link and
//! pay, the code and address checks, what the install keeps, and the gate's
//! answer for old and new releases.

use super::*;
use axum::http::HeaderValue;
use common::billing::relay::{self, RelayBill};
use common::billing::types::BillingFlags;

fn headers(version: Option<&str>) -> HeaderMap {
    let mut h = HeaderMap::new();
    if let Some(v) = version {
        h.insert(relay::VERSION_HEADER, HeaderValue::from_str(v).unwrap());
    }
    h
}

#[test]
fn billing_is_managed_by_owners_admins_and_the_billing_role() {
    for (role, ok) in [
        ("owner", true),
        ("admin", true),
        ("billing", true),
        ("member", false),
        ("viewer", false),
        ("reader", false),
    ] {
        assert_eq!(may_manage(role, None), ok, "{role}");
    }
    // A custom role only when it holds billing.manage.
    assert!(may_manage(
        "custom:r1",
        Some(&["view".to_string(), "billing.manage".to_string()])
    ));
    assert!(!may_manage("custom:r1", Some(&["view".to_string()])));
}

#[test]
fn the_link_is_checked_on_the_chosen_team() {
    let addr = "acme-prod.coderhelm.com";
    // A member of the chosen team (no billing.manage there): 403.
    assert_eq!(
        link_check("TEAM#b", "TEAM#b", false, true, None, addr),
        LinkCheck::Forbidden
    );
    // Admin of team A, session on A, choosing team B: switch first, so the
    // permission is resolved on B.
    assert_eq!(
        link_check("TEAM#a", "TEAM#b", true, true, None, addr),
        LinkCheck::SwitchTeam
    );
    // No shared GitHub organization: the address must be typed.
    assert_eq!(
        link_check("TEAM#b", "TEAM#b", true, false, None, addr),
        LinkCheck::ConfirmAddress
    );
    assert_eq!(
        link_check(
            "TEAM#b",
            "TEAM#b",
            true,
            false,
            Some("globex.coderhelm.com"),
            addr
        ),
        LinkCheck::ConfirmAddress
    );
    assert_eq!(
        link_check(
            "TEAM#b",
            "TEAM#b",
            true,
            false,
            Some(" https://Acme-Prod.coderhelm.com/ "),
            addr
        ),
        LinkCheck::Go
    );
    assert_eq!(
        link_check("TEAM#b", "TEAM#b", true, true, None, addr),
        LinkCheck::Go
    );
}

#[test]
fn the_install_keeps_no_stripe_ids_or_card_data() {
    let hosted = serde_json::json!({
        "state": "paid",
        "billing_team_name": "Acme",
        "free_until": null,
        "address_until": null,
        "manage_url": "https://app.example.com/relay/billing?install=i1",
        "billed": true,
        "customer": "cus_TEST_ACME",
        "card": {"last4": "4242"},
    });
    let k = kept(&hosted, "2026-12-12T10:00:00Z");
    let keys: Vec<&str> = k.as_object().unwrap().keys().map(String::as_str).collect();
    assert_eq!(
        keys,
        vec![
            "address_until",
            "billed",
            "billing_state",
            "billing_team_name",
            "checked_at",
            "free_until",
            "manage_url"
        ]
    );
    assert!(!k.to_string().contains("cus_") && !k.to_string().contains("4242"));
}

#[test]
fn the_version_a_call_carries_is_kept_when_it_changed() {
    assert_eq!(
        version_to_store(&headers(Some("v0.8.225")), "v0.8.200"),
        Some("v0.8.225".to_string())
    );
    assert_eq!(
        version_to_store(&headers(Some("v0.8.225")), "v0.8.225"),
        None
    );
    assert_eq!(version_to_store(&headers(None), "v0.8.200"), None);
    // Never lower: the header is unsigned.
    assert_eq!(
        version_to_store(&headers(Some("v0.8.100")), "v0.8.225"),
        None
    );
    assert_eq!(version_to_store(&headers(Some("not a release")), ""), None);
}

/// 23.4 "pre-task-3 install never gets a 402": a stopped install calling
/// without the version header (every release before task 3) is served; the
/// same install on a release that sends it gets the refusal.
#[test]
fn an_install_older_than_task_3_never_gets_a_402() {
    let now = Utc::now();
    let flags = BillingFlags {
        enforced: true,
        ..BillingFlags::default()
    };
    let mut row = RelayBill::new("i1", RelayState::Stopped);
    row.stopped_at = Some("2026-12-01T00:00:00Z".into());
    for h in [
        headers(None),
        headers(Some("v0.8.224")),
        headers(Some("v0.8.224-beta.20261212")),
    ] {
        let understands = relay::understands_relay_billing(caller_version(&h).as_deref());
        assert_eq!(
            relay::decide(Some(&row), &flags, understands, now),
            Decision::Serve
        );
    }
    let h = headers(Some(relay::RELAY_BILLING_MIN_VERSION));
    let understands = relay::understands_relay_billing(caller_version(&h).as_deref());
    match relay::decide(Some(&row), &flags, understands, now) {
        Decision::Refuse { since } => {
            let body = relay::unpaid_body("i1", &since);
            assert_eq!(body["code"], "relay_unpaid");
            // The install side reads it as held.
            let e = client::answer_error(402, &body);
            assert!(e.is_held() && e.parks() && !e.is_outage());
        }
        d => panic!("expected a refusal, got {d:?}"),
    }
}

/// The parts that are never billed stay out of the gate: only the billed
/// handlers call it (8.1, 13.4).
#[test]
fn only_billed_parts_call_the_gate() {
    let hybrid = include_str!("hybrid.rs");
    let gated = |src: &str, f: &str| {
        let start = src.find(f).unwrap_or_else(|| panic!("{f} not found"));
        let rest = &src[start..];
        let end = rest[1..]
            .find("\npub async fn ")
            .map_or(rest.len(), |e| e + 1);
        rest[..end].contains("hybrid_billing::gate(")
            || rest[..end].contains("forward_allowed(")
            || rest[..end].contains("holds_events(")
    };
    for f in [
        "pub async fn github_token(",
        "pub async fn claim_name(",
        "pub async fn relay_github(",
        "pub async fn relay_jira(",
        "pub async fn oauth_token(",
    ] {
        assert!(gated(hybrid, f), "{f} must ask the relay gate");
    }
    for f in [
        "pub async fn register(",
        "pub async fn verify(",
        "pub async fn status(",
        "pub async fn unregister(",
        "pub async fn sign_in_start(",
        "pub async fn sign_in_exchange(",
        "pub async fn sign_in_revoke(",
        "pub async fn delete_name(",
    ] {
        assert!(!gated(hybrid, f), "{f} is never billed");
    }
    let email = include_str!("hybrid_email.rs");
    assert!(gated(email, "pub async fn send("));
    let jira = include_str!("hybrid_jira.rs");
    assert!(gated(jira, "pub async fn link_start("));
    assert!(gated(jira, "pub async fn config("));
    let support = include_str!("hybrid_support.rs");
    assert!(!support.contains("hybrid_billing::gate("));
    let release = include_str!("hybrid_release.rs");
    assert!(!release.contains("hybrid_billing::gate("));
}

/// Review finding 2: the gate has a time budget on the hot path; past it
/// the call is served.
#[tokio::test]
async fn a_slow_gate_serves_the_call() {
    let slow = async {
        tokio::time::sleep(std::time::Duration::from_secs(5)).await;
        Decision::Refuse {
            since: "2026-12-01T00:00:00Z".into(),
        }
    };
    let started = std::time::Instant::now();
    assert_eq!(
        within_budget(std::time::Duration::from_millis(50), slow).await,
        Decision::Serve
    );
    assert!(started.elapsed() < std::time::Duration::from_secs(2));
    let quick = async { Decision::Refuse { since: "x".into() } };
    assert_eq!(
        within_budget(GATE_BUDGET, quick).await,
        Decision::Refuse { since: "x".into() }
    );
    assert!(GATE_BUDGET <= std::time::Duration::from_millis(300));
}

/// A live event never overtakes held ones: both event paths ask
/// `holds_events` (the gate, then whether held events still wait), and a
/// wait asks the replay again.
#[test]
fn live_events_wait_behind_held_ones() {
    let hybrid = include_str!("hybrid.rs");
    assert_eq!(
        hybrid
            .matches("hybrid_billing::holds_events(state, &install)")
            .count(),
        2
    );
    let src = include_str!("hybrid_billing.rs");
    let f = &src[src.find("pub async fn holds_events(").unwrap()..];
    let f = &f[..f.find("\n}\n").unwrap()];
    let gate = f.find("forward_allowed(state, install)").unwrap();
    let waiting = f.find("held_waiting(state, &install.id)").unwrap();
    assert!(gate < waiting);
    assert!(f.contains("relay::request_replay(&install.id)"));
    // One bounded read, only while enforced.
    let h = &src[src.find("async fn held_waiting(").unwrap()..];
    let h = &h[..h.find("\n}\n").unwrap()];
    assert!(h.contains(".limit(1)"));
    assert!(h.contains(".enforced"));
}
