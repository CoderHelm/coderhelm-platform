//! Billing emails (spec 23.7): a golden per template, the design's rules,
//! and who gets each one.
//!
//! `UPDATE_GOLDEN=1 cargo test -p common billing::mail` rewrites
//! `mail/golden/billing_*.{txt,html}`; `EMAIL_PREVIEW_DIR=<dir>` also writes
//! each email as a page to open in a browser (light and dark follow the
//! browser's setting).

use super::*;
use crate::mail::templates::{check, Refusal};

/// Every case: its golden name, the template, and the invented context.
fn cases() -> Vec<(String, Template, Ctx)> {
    let mut out: Vec<(String, Template, Ctx)> = Template::ALL
        .iter()
        .map(|t| (format!("billing_{}", t.as_str()), *t, example(*t)))
        .collect();
    // The other side of the plan change: annual to monthly at term end.
    let mut monthly = example(Template::PlanChanged);
    monthly.row.scheduled_interval = Some(Interval::Month);
    monthly.next_amount = Some(9900);
    out.push((
        "billing_plan_changed_to_monthly".into(),
        Template::PlanChanged,
        monthly,
    ));
    // Each Free plan limit.
    for (kind, key) in [
        ("reviews", "2026-12#reviews"),
        ("build_minutes", "2026-12#build_minutes"),
    ] {
        for t in [Template::FreeLimitNear, Template::FreeLimitReached] {
            let mut c = example(t);
            c.key = key.into();
            out.push((format!("billing_{}_{kind}", t.as_str()), t, c));
        }
    }
    // A relay paid by a Free team, not included.
    let mut paid = example(Template::RelayLinked);
    paid.row.state = State::Free;
    out.push((
        "billing_relay_linked_paid".into(),
        Template::RelayLinked,
        paid,
    ));
    out
}

fn golden_dir() -> std::path::PathBuf {
    std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src/mail/golden")
}

fn written(e: &templates::Rendered) -> String {
    format!(
        "From: {}\nReply-To: {}\nSubject: {}\n\n{}\n",
        from_line("noreply@coderhelm.com"),
        crate::public_urls::support_inbox_from(None, None, false),
        e.subject,
        e.text
    )
}

#[test]
fn every_billing_email_matches_its_golden_file() {
    let update = std::env::var("UPDATE_GOLDEN").is_ok();
    let preview = std::env::var("EMAIL_PREVIEW_DIR").ok();
    let dir = golden_dir();
    let mut problems = Vec::new();
    for (name, t, ctx) in cases() {
        let e = render(t, &ctx).unwrap_or_else(|| panic!("{name}: didn't render"));
        let txt = written(&e);
        for (ext, body) in [("txt", &txt), ("html", &e.html)] {
            let path = dir.join(format!("{name}.{ext}"));
            if update {
                std::fs::write(&path, body).unwrap();
            } else {
                let want = std::fs::read_to_string(&path).unwrap_or_default();
                if &want != body {
                    problems.push(format!("{name}.{ext}"));
                }
            }
        }
        if let Some(p) = &preview {
            std::fs::create_dir_all(p).unwrap();
            std::fs::write(format!("{p}/{name}.html"), &e.html).unwrap();
        }
    }
    assert!(
        problems.is_empty(),
        "goldens differ (UPDATE_GOLDEN=1 to rewrite): {problems:?}"
    );
}

#[test]
fn every_billing_template_exists_is_hosted_only_and_an_install_cannot_ask_for_it() {
    for t in Template::ALL {
        let tpl = templates::get(t.as_str()).unwrap_or_else(|| panic!("{t:?} has no template"));
        assert!(!tpl.install_may_send, "{t:?}");
        let ctx = example(t);
        let p = params(t, &ctx).unwrap();
        let host = crate::public_urls::host_of(&ctx.app).to_string();
        assert_eq!(
            check(t.as_str(), &p, &[host], true).err(),
            Some(Refusal::NotForInstalls),
            "{t:?}"
        );
    }
}

#[test]
fn each_email_leads_with_what_happened_says_coderhelm_and_has_one_button() {
    for (name, t, ctx) in cases() {
        let e = render(t, &ctx).unwrap();
        let lower = format!("{} {}", e.subject, e.text).to_lowercase();
        assert!(lower.contains("coderhelm"), "{name}: names CoderHelm");
        assert!(
            e.text.contains("CoderHelm never asks for your password"),
            "{name}: footer"
        );
        // The design's one primary button.
        let primary = e.html.matches("padding:12px 24px").count();
        let wants = !matches!(t, Template::BillingEmailChanged | Template::RelayRestored);
        assert_eq!(primary, usize::from(wants), "{name}: one primary button");
        // Plain words only.
        // Arrow glyphs and one banned word, spelled out so this file has none.
        let banned = [
            concat!("ph", "ase"),
            "\u{2192}",
            "\u{21d2}",
            "\u{279c}",
            "lorem",
            "{",
            "}",
        ];
        for bad in banned {
            assert!(!e.text.to_lowercase().contains(bad), "{name}: {bad}");
        }
        // The heading is the subject.
        assert!(
            e.text.starts_with(&e.subject),
            "{name}: heading is the subject"
        );
    }
}

#[test]
fn red_only_for_what_went_wrong_amber_for_what_waits() {
    use Template as T;
    let bad = [
        T::PaymentFailedFinal,
        T::TeamRestricted,
        T::DisputeOpened,
        T::FreeLimitReached,
        T::RelayStopped,
        T::RelayAddressReleasing,
        T::ModelKeyRefused,
    ];
    let wait = [
        T::PaymentFailed,
        T::PaymentFailedReminder,
        T::PaymentActionRequired,
        T::CardExpiring,
        T::FreeLimitNear,
        T::RelayBillingNeeded,
        T::RelayPaymentWarning,
        T::VatIdUnverified,
        T::RelayAddressEnding,
    ];
    for t in Template::ALL {
        let html = render(t, &example(t)).unwrap().html;
        // The class appears once in the style block; a chip adds another.
        let chip = |c: &str| html.matches(&format!("class=\"{c}\"")).count();
        assert_eq!(chip("chip-bad"), usize::from(bad.contains(&t)), "{t:?} red");
        assert_eq!(
            chip("chip-wait"),
            usize::from(wait.contains(&t)),
            "{t:?} amber"
        );
    }
}

#[test]
fn the_examples_say_what_the_spec_says() {
    let txt = |t: Template| render(t, &example(t)).unwrap().text;
    assert!(txt(Template::SubscriptionStarted)
        .contains("Acme is on Team from today: unlimited repositories, runs and reviews. We charged $107.79 to Visa ending 4242."));
    assert!(txt(Template::PaymentReceipt)
        .contains("We charged $107.79 to Visa ending 4242 for Team, Dec 12 to Jan 12, 2027."));
    assert!(txt(Template::PaymentReceipt).contains("Tax: $8.79"));
    assert!(txt(Template::PaymentFailed)
        .contains("We couldn't charge Visa ending 4242 for $107.79: your bank declined it."));
    assert!(txt(Template::PaymentFailedReminder).contains("We've tried 3 times to charge $107.79"));
    assert!(txt(Template::PaymentFailedFinal).starts_with("CoderHelm Team pauses in 2 days"));
    assert!(txt(Template::TeamRestricted).contains("Pay by Jan 25, 2027 to restore Team at once."));
    assert!(txt(Template::AnnualRenewalUpcoming).contains("for $948.00 plus tax"));
    assert!(txt(Template::CancelScheduled).contains(
        "Acme keeps Team until Jan 12, 2027, then moves to the Free plan. Nothing is deleted."
    ));
    assert!(txt(Template::FreeLimitNear).starts_with("Acme has used 20 of 25 runs this month"));
    assert!(txt(Template::FreeLimitReached).starts_with("Acme reached the Free plan's 25 runs"));
    assert!(txt(Template::RefundIssued).starts_with("Refund of $40.00 from CoderHelm"));
    assert!(txt(Template::RelayFreeStarted)
        .starts_with("CoderHelm's relay is free until Jan 10 for acme-prod"));
    assert!(txt(Template::DisputeOpened)
        .contains("Your bank told us you disputed a $40.00 charge from CoderHelm."));
    let key = txt(Template::ModelKeyRefused);
    assert!(key.starts_with("Anthropic refused CoderHelm's calls for Acme"));
    assert!(key.contains("Your credit balance is too low to access the Anthropic API."));
    assert!(key.contains("Runs are paused and resume by themselves when it works again."));
    assert_eq!(provider_message_of("2026-12-12"), "");
    let mut quiet = example(Template::ModelKeyRefused);
    quiet.key = "2026-12-12".into();
    assert!(render(Template::ModelKeyRefused, &quiet)
        .unwrap()
        .text
        .contains("It didn't say why."));
}

#[test]
fn an_email_missing_what_it_cannot_go_without_is_skipped() {
    let mut c = example(Template::PaymentFailed);
    c.invoice = None;
    assert!(params(Template::PaymentFailed, &c).is_none());
    let mut c = example(Template::FreeLimitNear);
    c.usage = None;
    assert!(params(Template::FreeLimitNear, &c).is_none());
    // A team with no name still gets a readable email.
    let mut c = example(Template::CancelUndone);
    c.team = " ".into();
    assert!(render(Template::CancelUndone, &c)
        .unwrap()
        .text
        .contains("Your team's Team plan renews"));
}

#[test]
fn a_team_name_that_looks_like_a_link_is_not_one() {
    let mut c = example(Template::CancelUndone);
    c.team = "Acme see evil.com".into();
    let e = render(Template::CancelUndone, &c).unwrap();
    assert!(!e.text.contains("evil.com") && !e.html.contains("evil.com"));
    c.team = "<b>Acme</b>".into();
    assert!(!render(Template::CancelUndone, &c)
        .unwrap()
        .html
        .contains("<b>Acme"));
}

#[test]
fn formatting() {
    assert_eq!(money(10779), "$107.79");
    assert_eq!(money(94800), "$948.00");
    assert_eq!(money(123_456_789), "$1,234,567.89");
    assert_eq!(money(5), "$0.05");
    assert_eq!(money(-4000), "-$40.00");
    let t = super::super::derive::parse_time("2027-01-02T00:00:00Z").unwrap();
    assert_eq!(date(t), "Jan 2, 2027");
    assert_eq!(day(t), "Jan 2");
    assert_eq!(limit_kind("2026-12#runs"), "runs");
    assert_eq!(limit_kind("2026-12:reviews"), "reviews");
    assert_eq!(limit_kind("2026-12#build_minutes"), "build_minutes");
    assert_eq!(install_of_key("inst_1:2027-01-10"), "inst_1");
    assert_eq!(
        from_line("noreply@coderhelm.com"),
        "\"CoderHelm Billing\" <noreply@coderhelm.com>"
    );
    assert_eq!(
        from_line("CoderHelm <noreply@coderhelm.com>"),
        "\"CoderHelm Billing\" <noreply@coderhelm.com>"
    );
    let mut row = example(Template::CardChanged).row;
    assert_eq!(card(&row), "Visa ending 4242");
    row.default_pm.as_mut().unwrap().wallet = Some("apple_pay".into());
    assert_eq!(card(&row), "Apple Pay (Visa ending 4242)");
    row.default_pm = None;
    assert_eq!(card(&row), "your card on file");
    for k in [
        "generic",
        "insufficient_funds",
        "expired_card",
        "incorrect_cvc",
        "incorrect_number",
        "invalid_expiry",
        "incorrect_address",
        "processing_error",
        "authentication_required",
        "card_not_supported",
        "invalid_amount",
        "unknown",
    ] {
        assert!(decline_reason(k).ends_with('.'), "{k}");
    }
}

fn m(email: &str, role: &str, off: bool) -> Member {
    Member {
        email: email.into(),
        role: role.into(),
        billing_emails_off: off,
    }
}

#[test]
fn recipients_per_role_for_every_template() {
    let members = vec![
        m("owner@example.com", "owner", false),
        m("admin@example.com", "admin", false),
        m("billing@example.com", "billing", false),
        m("finance@example.com", "custom:fin", false),
        m("design@example.com", "custom:design", false),
        m("member@example.com", "member", false),
        m("viewer@example.com", "viewer", false),
        m("reader@example.com", "reader", false),
        m("quiet@example.com", "owner", true),
    ];
    let roles: BTreeSet<String> = ["fin".to_string()].into();
    for t in Template::ALL {
        if about_model_key(t) {
            continue;
        }
        let to = recipients(t, &members, Some("ap@example.com"), &roles);
        let has = |e: &str| to.iter().any(|x| x == e);
        assert!(has("ap@example.com"), "{t:?}: billing email");
        assert!(has("owner@example.com"), "{t:?}: owner");
        assert!(has("billing@example.com"), "{t:?}: Billing role");
        assert!(
            has("finance@example.com"),
            "{t:?}: custom role with billing.manage"
        );
        assert!(!has("design@example.com"), "{t:?}: custom role without it");
        assert!(
            !has("member@example.com") && !has("viewer@example.com") && !has("reader@example.com"),
            "{t:?}"
        );
        assert_eq!(has("admin@example.com"), adds_admins(t), "{t:?}: admins");
        assert_eq!(
            has("quiet@example.com"),
            !can_turn_off(t),
            "{t:?}: turned off"
        );
    }
}

#[test]
fn a_refused_model_key_goes_to_who_can_fix_the_key() {
    let members = vec![
        m("owner@example.com", "owner", true),
        m("admin@example.com", "admin", false),
        m("billing@example.com", "billing", false),
        m("finance@example.com", "custom:fin", false),
        m("member@example.com", "member", false),
    ];
    let roles: BTreeSet<String> = ["fin".to_string()].into();
    let to = recipients(
        Template::ModelKeyRefused,
        &members,
        Some("ap@example.com"),
        &roles,
    );
    // Owners and admins (who can change the key), even with billing
    // emails turned off; never the invoice address or billing-only roles.
    assert_eq!(to, vec!["owner@example.com", "admin@example.com"]);
    assert!(!can_turn_off(Template::ModelKeyRefused));
}

#[test]
fn the_billing_emails_switch_covers_receipts_and_plan_changes_only() {
    use Template as T;
    let off: Vec<Template> = Template::ALL
        .into_iter()
        .filter(|t| can_turn_off(*t))
        .collect();
    assert_eq!(
        off,
        vec![
            T::SubscriptionStarted,
            T::PaymentReceipt,
            T::CancelScheduled,
            T::CancelUndone,
            T::SubscriptionEnded,
            T::PlanChanged,
            T::RelayLinked,
        ]
    );
    // Only those carry the "Choose billing emails" link.
    for t in Template::ALL {
        let text = render(t, &example(t)).unwrap().text;
        assert_eq!(
            text.contains("Choose billing emails"),
            can_turn_off(t),
            "{t:?}"
        );
    }
}

#[test]
fn critical_emails_cannot_be_turned_off_and_each_address_gets_one() {
    use Template as T;
    for t in [
        T::PaymentFailed,
        T::PaymentFailedReminder,
        T::PaymentFailedFinal,
        T::TeamRestricted,
        T::DisputeOpened,
        T::CardExpiring,
        T::PaymentActionRequired,
    ] {
        assert!(!can_turn_off(t), "{t:?}");
    }
    let members = vec![m("Dana@Example.com", "owner", false)];
    let to = recipients(
        T::PaymentFailed,
        &members,
        Some("dana@example.com"),
        &BTreeSet::new(),
    );
    assert_eq!(to, vec!["dana@example.com".to_string()]);
    // No billing email, nobody who manages billing: nobody.
    assert!(recipients(
        T::PaymentFailed,
        &[m("x@example.com", "member", false)],
        None,
        &BTreeSet::new()
    )
    .is_empty());
}

#[test]
fn every_link_stays_on_the_dashboard() {
    for (name, t, ctx) in cases() {
        let p = params(t, &ctx).unwrap();
        for (k, v) in &p {
            if let Some(s) = v.as_str().filter(|s| s.starts_with("http")) {
                assert!(s.starts_with(&ctx.app), "{name}: {k} = {s}");
            }
        }
    }
}
