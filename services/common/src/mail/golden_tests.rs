//! Every relayed email, written as an install's people get it, kept in
//! `golden/<case>.txt` (From, subject and text) and `golden/<case>.html`.
//! A change to a template shows up as a diff of these files.
//!
//! `UPDATE_GOLDEN=1 cargo test -p common golden` rewrites them;
//! `EMAIL_PREVIEW_DIR=<dir>` also writes each email as a page to open in a
//! browser.

use super::naming;
use super::templates::{check, escape, render, TEMPLATES};
use serde_json::{json, Value};

const APP: &str = "https://helm.example.org";
const HOST: &str = "helm.example.org";
const RELAY_FROM: &str = "notifications@notify.coderhelm.com";

/// The weekly check as the worker builds it: one change reverted, several
/// that went wrong, or a hold on budgets starting.
fn reward_case(kind: &str) -> Value {
    use crate::rewards::audit::Drift;
    use crate::rewards::audit_mail::{weekly, Finding, Item};
    use crate::rewards::earned::Freeze;
    let it = |pr: u64, title: &str, agent: &str, finding, by| Item {
        agent: String::from(agent),
        repo: "acme/web".into(),
        pr,
        title: title.into(),
        page: format!("{APP}/runs/detail?id=r{pr}"),
        pull: format!("https://github.com/acme/web/pull/{pr}"),
        finding,
        when: "Dec 9".into(),
        by,
    };
    let mut items = vec![
        it(
            223,
            "Cache the price lookup for a minute",
            "coder",
            Finding::Reverted,
            230,
        ),
        it(
            214,
            "Show the gift wrap option at checkout",
            "coder",
            Finding::Held,
            0,
        ),
    ];
    let mut d = Drift {
        judged: 12,
        disagreed: 0,
        outranked: 0,
        contradicted: 1,
        checked: 12,
        rate: 0.0,
        lower: 0.0,
    };
    if kind != "one" {
        items.push(it(
            219,
            "Retry the warehouse stock sync after a timeout",
            "coder",
            Finding::Incident,
            0,
        ));
        items.push(it(
            208,
            "Round the paperback price once",
            "coder",
            Finding::Disagreed,
            0,
        ));
        d.contradicted = 2;
        d.disagreed = 1;
        d.checked = 14;
    }
    let frozen = kind == "frozen";
    if frozen {
        d.contradicted = 8;
        d.checked = 24;
    }
    let freeze = if frozen {
        Freeze {
            frozen: true,
            reason: "9 of 24 independently checked results disagreed with the credit".into(),
            since: "2026-12-09T00:00:00Z".into(),
        }
    } else {
        Freeze::default()
    };
    let (_, params) = weekly(
        "Acme Books",
        &d,
        &freeze,
        frozen,
        &items,
        &format!("{APP}/learning/"),
    )
    .expect("something went wrong");
    Value::Object(params)
}

/// One email: a case name, its template and parameters, and the
/// organization the install names.
fn cases() -> Vec<(&'static str, &'static str, Value, Option<&'static str>)> {
    let sys = format!("{APP}/settings/system/");
    let notes = format!("{APP}/settings/system/#version");
    let ready = format!("{APP}/settings/system/#readiness");
    vec![
        ("test_email", "test_email", json!({}), Some("Acme")),
        (
            "team_invite",
            "team_invite",
            json!({"team": "Platform", "inviter": "Dana Lee", "role": "member", "link": format!("{APP}/invite/?code=abc")}),
            Some("Acme"),
        ),
        (
            "welcome",
            "welcome",
            json!({"link": format!("{APP}/")}),
            Some("Acme"),
        ),
        (
            "plugin_approval",
            "plugin_approval",
            json!({
                "plugin": "Release notes", "title": "Weekly release notes for web",
                "excerpt": "Three fixes and one new page this week.", "version": 4,
                "approve_link": format!("{APP}/plugins/approve/?t=SIGNED"),
                "review_link": format!("{APP}/plugins/draft/?id=d1"),
            }),
            Some("Acme"),
        ),
        (
            "skill_run_result",
            "skill_run_result",
            json!({
                "skill": "visit-count",
                "outcome": "Finished: /bestsellers grew from 150 to 600.\nReport: reports/2026-11-30.html",
                "run_link": format!("{APP}/runs/detail?id=r1"),
            }),
            Some("Acme"),
        ),
        (
            "knowledge_signin",
            "knowledge_signin",
            json!({"source": "Engineering wiki", "problem": "The sign-in expired on 2026-10-30.", "link": format!("{APP}/settings/knowledge/")}),
            Some("Acme"),
        ),
        (
            "reward_check_one_reverted",
            "reward_check",
            reward_case("one"),
            Some("Acme"),
        ),
        (
            "reward_check_several",
            "reward_check",
            reward_case("several"),
            Some("Acme"),
        ),
        (
            "reward_frozen",
            "reward_frozen",
            reward_case("frozen"),
            Some("Acme"),
        ),
        (
            "token_warning",
            "token_warning",
            json!({"limit_name": "new tokens", "month": "October 2026", "used": "8.1M", "limit": "10M", "pct": 81, "pace": "At this month's pace the limit runs out on Oct 27, 14:00 UTC. Runs that reach it pause and go on by themselves when the month turns or an admin raises the limit.", "link": format!("{APP}/settings/usage/")}),
            Some("Acme"),
        ),
        (
            "token_limit_reached",
            "token_limit_reached",
            json!({"limit_name": "new tokens", "month": "October 2026", "used": "10.0M", "limit": "10M", "link": format!("{APP}/settings/usage/")}),
            Some("Acme"),
        ),
        (
            "token_spend",
            "token_spend",
            json!({"headline": "review used 1.2M tokens in the last hour", "detail": "About 6 times a usual hour. Most of it: pull request acme_web_7 (12 calls).", "link": format!("{APP}/settings/budget/")}),
            Some("Acme"),
        ),
        (
            "support_update",
            "support_update",
            json!({"ticket": "Runs stop after the build step", "note": "Fixed in v0.8.1: update when you can.", "link": format!("{APP}/support/ticket/?id=7")}),
            Some("Acme"),
        ),
        ("weekly_summary", "weekly_summary", weekly(), Some("Acme")),
        (
            "local_run",
            "local_run",
            json!({"ticket": "SHOP-412", "what": "needs your answer", "link": format!("{APP}/runs/detail?id=r1")}),
            Some("Acme"),
        ),
        (
            "local_runs_link",
            "local_runs_link",
            json!({"link": format!("{APP}/settings/local-runs")}),
            Some("Acme"),
        ),
        (
            "local_runs_ask",
            "local_runs_ask",
            json!({"person": "Priya Raman", "link": format!("{APP}/settings/local-runs/team")}),
            Some("Acme"),
        ),
        (
            "local_moment",
            "local_moment",
            json!({
                "ticket": "SHOP-412", "key": "SHOP-412", "what": "answer",
                "headline": "SHOP-412 needs your answer",
                "line": "CoderHelm asked a question and waits for your answer",
                "link": format!("{APP}/foryou/answer?run=run-1"),
                "settings": format!("{APP}/settings/notifications/"),
                "unsubscribe": format!("{APP}/email/unsubscribe?t=test"),
            }),
            Some("Acme"),
        ),
        (
            "local_moment_stopped",
            "local_moment",
            json!({
                "ticket": "SHOP-415", "key": "SHOP-415", "what": "stopped",
                "headline": "SHOP-415 stopped",
                "line": "It ended without a result",
                "link": format!("{APP}/runs/detail?id=run-2"),
                "settings": format!("{APP}/settings/notifications/"),
                "unsubscribe": format!("{APP}/email/unsubscribe?t=test"),
            }),
            Some("Acme"),
        ),
        (
            "local_digest_waiting",
            "local_digest",
            json!({
                "what": "waiting", "team": "They wait for you", "total": 2,
                "link": format!("{APP}/foryou/"),
                "settings": format!("{APP}/settings/notifications/"),
                "unsubscribe": format!("{APP}/email/unsubscribe?t=test"),
                "item1_title": "SHOP-412 needs your answer", "item1_link": format!("{APP}/foryou/answer?run=run-1"),
                "item2_title": "SHOP-415 stopped", "item2_link": format!("{APP}/runs/detail?id=run-2"),
            }),
            Some("Acme"),
        ),
        (
            "local_digest",
            "local_digest",
            json!({
                "what": "daily", "team": "Monday 14 December", "total": 2,
                "link": format!("{APP}/local-runs/"),
                "settings": format!("{APP}/settings/notifications/"),
                "unsubscribe": format!("{APP}/email/unsubscribe?t=test"),
                "item1_title": "SHOP-412: pull request ready", "item1_link": format!("{APP}/runs/run-1"),
                "item2_title": "SHOP-415: needs your answer", "item2_link": format!("{APP}/runs/run-2"),
            }),
            Some("Acme"),
        ),
        (
            "voyage_digest",
            "voyage_digest",
            json!({
                "voyage": "Saved addresses at checkout", "date": "Monday 14 December",
                "likely": "Tuesday 22 December", "p80": "Wednesday 30 December",
                "moved": "1 day later: ACME-518 is on the longest chain.",
                "merged": 7, "total": 12,
                "tokens": "2.1M", "tokens_yesterday": "310k", "budget": "4M",
                "needs": 2, "stuck": 1, "since": 2, "reason": "owner",
                "link": format!("{APP}/voyages/detail?id=v1"),
                "settings": format!("{APP}/voyages/detail?id=v1&tab=settings"),
                "unsubscribe": format!("{APP}/email/unsubscribe?t=test"),
                "need1_title": "ACME-521: how far back should addresses be copied?",
                "need1_note": "If nobody answers by Wed 16 Dec 10:00, CoderHelm takes the last 12 months.",
                "need1_link": format!("{APP}/voyages/detail?id=v1&item=i21"),
                "need2_title": "1 new item proposed",
                "need2_note": "From the spec update: international postcodes. It waits for your OK; nothing changes until then.",
                "need2_link": format!("{APP}/voyages/detail?id=v1"),
                "stuck1_title": "ACME-518 Quote shipping and tax again",
                "stuck1_note": "26 h: checks fail on a test it doesn't touch. 2 items wait on it.",
                "stuck1_link": format!("{APP}/voyages/detail?id=v1&item=i18"),
                "since1_title": "Merged: ACME-520 Edit and remove an address, with undo",
                "since1_link": format!("{APP}/voyages/detail?id=v1&item=i20"),
                "since2_title": "Started: ACME-517 Preselect the default address, on Dana's MacBook",
                "since2_link": format!("{APP}/voyages/detail?id=v1&item=i17"),
            }),
            Some("Acme"),
        ),
        // A quiet day, for someone the owner added.
        (
            "voyage_digest_quiet",
            "voyage_digest",
            json!({
                "voyage": "Refund status emails", "date": "Monday 14 December",
                "likely": "Friday 8 January", "p80": "Wednesday 13 January",
                "merged": 2, "total": 9, "tokens": "640k", "laptop_tokens": "120k",
                "needs": 0, "stuck": 0, "since": 0, "reason": "chosen",
                "link": format!("{APP}/voyages/detail?id=v3"),
                "unsubscribe": format!("{APP}/email/unsubscribe?t=test"),
            }),
            Some("Acme"),
        ),
        (
            "voyage_assignment",
            "voyage_assignment",
            json!({
                "voyage": "Saved addresses at checkout",
                "headline": "Priya Shah gave you 3 items",
                "line": "Two run on your machine with your Claude plan when their turn comes, once you accept. One runs in CoderHelm's cloud and you review it.",
                "kind": "asked", "count": 3,
                "link": format!("{APP}/foryou/"),
                "settings": format!("{APP}/settings/notifications/"),
                "unsubscribe": format!("{APP}/email/unsubscribe?t=test"),
                "item1_title": "2.1 Address picker on the shipping step",
                "item1_note": "CoderHelm on your machine",
                "item1_link": format!("{APP}/voyages/detail?id=v1&item=i21"),
                "item2_title": "2.2 Save a new address from checkout",
                "item2_note": "CoderHelm in the cloud",
                "item2_link": format!("{APP}/voyages/detail?id=v1&item=i22"),
                "item3_title": "2.3 Preselect the default address",
                "item3_note": "CoderHelm on your machine",
                "item3_link": format!("{APP}/voyages/detail?id=v1&item=i23"),
            }),
            Some("Acme"),
        ),
        (
            "voyage_assignment_declined",
            "voyage_assignment",
            json!({
                "voyage": "Saved addresses at checkout",
                "headline": "Sam Lee declined 3.1",
                "line": "\u{201c}Not my area. Ana wrote useDefaultAddress last month.\u{201d} It needs someone else.",
                "kind": "declined", "count": 1,
                "link": format!("{APP}/voyages/detail?id=v1&tab=people"),
                "unsubscribe": format!("{APP}/email/unsubscribe?t=test"),
                "item1_title": "3.1 Addresses page in account settings",
                "item1_link": format!("{APP}/voyages/detail?id=v1&item=i31"),
            }),
            Some("Acme"),
        ),
        (
            "voyage_weekly",
            "voyage_weekly",
            json!({
                "voyage": "Saved addresses at checkout", "week": "The week to Monday 14 December",
                "likely": "Tuesday 22 December", "p80": "Wednesday 30 December",
                "merged": 7, "total": 12, "merged_week": 2, "needs": 1,
                "link": format!("{APP}/voyages/detail?id=v1"),
                "settings": format!("{APP}/settings/notifications/"),
                "unsubscribe": format!("{APP}/email/unsubscribe?t=test"),
                "need1_title": "ACME-521: how far back should addresses be copied?",
                "need1_note": "Waits on Dana Ortiz",
                "need1_link": format!("{APP}/voyages/detail?id=v1&item=i21"),
                "merged1_title": "ACME-520 Edit and remove an address, with undo",
                "merged1_link": format!("{APP}/voyages/detail?id=v1&item=i20"),
                "merged2_title": "ACME-519 Addresses page in account settings",
                "merged2_link": format!("{APP}/voyages/detail?id=v1&item=i19"),
            }),
            Some("Acme"),
        ),
        // What an install older than the summary's items still sends.
        (
            "weekly_summary_legacy",
            "weekly_summary",
            json!({
                "team": "Acme Books", "period": "Nov 16 to Nov 22", "merged": 7, "runs": 9,
                "reviews": 12, "waiting": 2,
                "highlights": "Merged: Show the gift wrap option at checkout\nMerged: Fix the paperback price rounding",
                "link": format!("{APP}/"), "unsubscribe": format!("{APP}/unsubscribe/?t=SIGNED"),
            }),
            Some("Acme"),
        ),
        (
            "webhook_disabled",
            "webhook_disabled",
            json!({"days": 3, "link": format!("{APP}/settings/webhooks/")}),
            Some("Acme"),
        ),
        (
            "auto_task_off",
            "auto_task_off",
            json!({"task": "Weekly dependency check", "why": "Its last 3 runs failed.", "link": format!("{APP}/automatic-tasks?task=01JB8X6F4M2C9QZ3T7V5W1K0HA")}),
            Some("Acme"),
        ),
        (
            "two_factor_lockout",
            "two_factor_lockout",
            json!({"minutes": 15, "link": format!("{APP}/settings/sign-in/")}),
            Some("Acme"),
        ),
        (
            "two_factor_required",
            "two_factor_required",
            json!({"link": format!("{APP}/settings/security/")}),
            Some("Acme"),
        ),
        (
            "two_factor_changed",
            "two_factor_changed",
            json!({"link": format!("{APP}/settings/security/")}),
            Some("Acme"),
        ),
        (
            "okta_domain_failing",
            "okta_domain_failing",
            json!({"until": "November 28, 2026", "link": format!("{APP}/settings/sign-in/")}),
            Some("Acme"),
        ),
        (
            "okta_domain_released",
            "okta_domain_released",
            json!({"reason": "Another team proved one of your team's Okta email domains with its own DNS record while yours was missing, so the domain is now theirs.", "link": format!("{APP}/settings/sign-in/")}),
            Some("Acme"),
        ),
        (
            "sso_recovered",
            "sso_recovered",
            json!({"provider": "Okta", "link": format!("{APP}/settings/sign-in/")}),
            Some("Acme"),
        ),
        (
            "sso_claim_issued",
            "sso_claim_issued",
            json!({"actor": "Pat Admin", "provider": "Microsoft Entra", "link": format!("{APP}/settings/sign-in/")}),
            Some("Acme"),
        ),
        (
            "sso_claim_used",
            "sso_claim_used",
            json!({"provider": "Okta", "link": format!("{APP}/settings/sign-in/")}),
            Some("Acme"),
        ),
        (
            "two_factor_reset",
            "two_factor_reset",
            json!({"link": format!("{APP}/settings/security/")}),
            Some("Acme"),
        ),
        (
            "update_available",
            "update_notice",
            json!({
                "what": "available", "version": "v0.8.0", "current": "v0.7.4", "link": sys,
                "checked_at": "2026-10-31 14:05 UTC", "waiting": "automatic updates are off",
                "notes": "Faster reviews on large pull requests.\nA guided uninstall.", "notes_link": notes,
            }),
            Some("Acme"),
        ),
        (
            "update_available_major",
            "update_notice",
            json!({
                "what": "available", "version": "v1.0.0", "current": "v0.8.3", "link": sys, "major": "yes",
                "checked_at": "2026-10-31 14:05 UTC", "waiting": "a major release waits for an admin",
                "notes_link": notes,
            }),
            None,
        ),
        (
            "update_blocked",
            "update_notice",
            json!({
                "what": "blocked", "version": "v0.8.0", "current": "v0.7.4", "link": ready,
                "checked_at": "2026-10-31 14:05 UTC",
                "reason": "- claude-opus-5-5: Bedrock refused the call: the model's terms aren't accepted in this account.",
                "action": "In the AWS console, open Amazon Bedrock, then Model access, and request access to Claude Opus 5.5. A person has to do this; CoderHelm only checks.",
                "notes_link": notes,
            }),
            Some("Acme"),
        ),
        (
            "update_succeeded",
            "update_notice",
            json!({"what": "succeeded", "version": "v0.8.0", "current": "v0.7.4", "link": sys, "checked_at": "2026-10-31 14:22 UTC", "notes_link": notes}),
            Some("Acme"),
        ),
        (
            "update_failed",
            "update_notice",
            json!({
                "what": "failed", "version": "v0.8.0", "current": "v0.7.4", "link": sys,
                "checked_at": "2026-10-31 14:22 UTC",
                "reason": "The deploy stopped: the api stack failed to update (resource limit reached).",
                "action": "Open the update's log under Update history, fix what it names, then press Update now.",
                "notes_link": notes,
            }),
            Some("Acme"),
        ),
        (
            "update_rolled_back",
            "update_notice",
            json!({
                "what": "rolled_back", "version": "v0.8.0", "current": "v0.7.4", "link": sys,
                "checked_at": "2026-10-31 14:30 UTC", "reason": "The health check failed after the deploy: the gateway didn't answer.",
                "notes_link": notes,
            }),
            Some("Acme"),
        ),
        (
            "update_review",
            "update_notice",
            json!({
                "what": "review", "version": "v0.8.0", "current": "v0.7.4", "link": sys,
                "checked_at": "2026-10-31 14:05 UTC", "waiting": "2026-10-24 03:10 UTC",
                "reason": "auto-update held: it changes permissions (the api role gains s3:GetObject)",
                "action": "Open Settings, then System, check what it changes and press Apply.",
                "notes_link": notes,
            }),
            Some("Acme"),
        ),
        (
            "update_digest",
            "update_notice",
            json!({
                "what": "digest", "version": "v0.9.0", "current": "v0.8.2", "link": sys,
                "checked_at": "2026-11-01 03:00 UTC", "on_latest": "no",
                "notes": "v0.9.0 (2026-10-30): A guided uninstall.\nv0.8.3 (2026-10-27): Faster reviews on large pull requests.",
            }),
            Some("Acme"),
        ),
        (
            "whats_new",
            "whats_new",
            json!({
                "version": "v1.4.0", "link": sys, "update_link": format!("{APP}/settings/system/#version"),
                "ids": "2030-03-08-plan-on-your-mac,2030-03-07-epics-in-voyages,2030-03-06-voyage-templates,2030-03-05-faster-reviews,2030-03-04-test-email",
                "current": "v1.3.2", "newest": "v1.4.0", "on_latest": "no",
                "since": "Mar 1", "checked_at": "Mar 8, 9:05 AM (Europe/Madrid)",
            }),
            Some("Acme"),
        ),
        (
            "whats_new_up_to_date",
            "whats_new",
            json!({
                "version": "v1.4.0", "link": sys,
                "ids": "2030-03-08-plan-on-your-mac",
                "current": "v1.4.0", "newest": "v1.4.0", "on_latest": "yes",
                "since": "Mar 1", "checked_at": "Mar 8, 9:05 AM (UTC)",
            }),
            Some("Acme"),
        ),
        (
            "domain_live",
            "update_notice",
            json!({"what": "domain_live", "link": format!("{APP}/settings/system/#domain"), "checked_at": "2026-10-31 15:00 UTC"}),
            Some("Acme"),
        ),
        (
            "domain_failed",
            "update_notice",
            json!({"what": "domain_failed", "link": format!("{APP}/settings/system/#domain"), "checked_at": "2026-10-31 15:00 UTC", "reason": "The certificate is still waiting for its DNS record."}),
            Some("Acme"),
        ),
        (
            "domain_removed",
            "update_notice",
            json!({"what": "domain_removed", "link": format!("{APP}/settings/system/#domain"), "checked_at": "2026-10-31 15:00 UTC"}),
            Some("Acme"),
        ),
        // What an install older than these templates still sends.
        (
            "update_blocked_legacy",
            "update_notice",
            json!({"what": "blocked", "version": "v0.8.0", "link": sys}),
            None,
        ),
        (
            "relay_paused",
            "relay_paused",
            json!({"reason": "bounces"}),
            None,
        ),
    ]
}

/// A week at an invented bookstore: two things waiting on a person, five
/// merged pull requests in three repositories, and last week's numbers.
fn weekly() -> Value {
    let run = |id: &str| format!("{APP}/runs/detail/?id={id}");
    json!({
        "team": "Acme Books", "period": "Nov 16 to Nov 22", "merged": 7, "runs": 9,
        "reviews": 12, "waiting": 6,
        "prev_merged": 4, "prev_runs": 9, "prev_reviews": 15,
        "link": format!("{APP}/"), "runs_link": format!("{APP}/"),
        "settings": format!("{APP}/settings/notifications/"),
        "unsubscribe": format!("{APP}/unsubscribe/?t=SIGNED"),
        "need1_title": "Which shipping zones get free delivery over $35?", "need1_repo": "acme/storefront",
        "need1_link": run("R101"), "need1_why": "answer",
        "need2_title": "Add a reading list export to the account page", "need2_repo": "acme/storefront",
        "need2_link": run("R102"), "need2_why": "review",
        "merged1_title": "BOOK-142 Show the gift wrap option at checkout", "merged1_repo": "acme/storefront",
        "merged1_link": run("R091"),
        "merged2_title": "Fix the paperback price rounding", "merged2_repo": "acme/storefront",
        "merged2_link": run("R092"),
        "merged3_title": "Retry the warehouse stock sync after a timeout", "merged3_repo": "acme/inventory",
        "merged3_link": run("R093"),
        "merged4_title": "Cache the bestseller list for ten minutes", "merged4_repo": "acme/storefront",
        "merged4_link": run("R094"),
        "merged5_title": "Send the restock alert once per title", "merged5_repo": "acme/notifications",
        "merged5_link": run("R095"),
        "highlights": "Merged: BOOK-142 Show the gift wrap option at checkout",
    })
}

fn golden_dir() -> std::path::PathBuf {
    std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src/mail/golden")
}

/// The From line, subject, text and HTML of one case, as the relay writes
/// them for an install on `helm.example.org`.
fn written(
    template: &str,
    params: &Value,
    org: Option<&str>,
) -> (String, super::templates::Rendered) {
    let t = super::templates::get(template).unwrap();
    let hosts = vec![HOST.to_string()];
    let (t, v) = check(
        t.id,
        params.as_object().unwrap(),
        &hosts,
        t.install_may_send,
    )
    .unwrap_or_else(|e| panic!("{template}: {e:?}"));
    let mut v = v;
    if t.id == "whats_new" {
        // The relay's words, from the release's notes; links only to the install.
        super::whats_new::fill(&mut v, &super::whats_new::fixtures::sample(), APP, false);
    }
    // As the relay names it: the organization, else the install's domain.
    let label = naming::label(org, Some(HOST), None, "coderhelm.com");
    let from = if t.install_may_send {
        naming::from_header(&naming::display_name(label.as_deref()), RELAY_FROM)
    } else {
        naming::from_header("CoderHelm mail service", RELAY_FROM)
    };
    let r = render(t, &v, HOST, Some("admin@example.org"), label.as_deref());
    (from, r)
}

#[test]
fn every_relayed_email_matches_its_golden_file() {
    let dir = golden_dir();
    let update = std::env::var("UPDATE_GOLDEN").is_ok_and(|v| v == "1");
    let preview = std::env::var("EMAIL_PREVIEW_DIR").ok();
    let mut seen = std::collections::BTreeSet::new();
    for (name, template, params, org) in cases() {
        seen.insert(template);
        let (from, r) = written(template, &params, org);
        let txt = format!("From: {from}\nSubject: {}\n\n{}\n", r.subject, r.text);
        let html = format!("{}\n", r.html);
        let (tp, hp) = (
            dir.join(format!("{name}.txt")),
            dir.join(format!("{name}.html")),
        );
        if update {
            std::fs::create_dir_all(&dir).unwrap();
            std::fs::write(&tp, &txt).unwrap();
            std::fs::write(&hp, &html).unwrap();
        }
        if let Some(p) = &preview {
            let page = format!(
                "<!-- {name} -->\n<div style=\"font:13px/1.5 Menlo,monospace;background:#f4f4f4;padding:12px 24px;border-bottom:1px solid #ddd\">From: {}<br>Subject: {}</div>\n{}",
                escape(&from),
                escape(&r.subject),
                r.html
            );
            std::fs::write(std::path::Path::new(p).join(format!("{name}.html")), page).unwrap();
            // As the install (or the hosted deployment) sends it itself.
            let t = super::templates::get(template).unwrap();
            let hosts = vec![HOST.to_string()];
            let (t, mut v) = check(t.id, params.as_object().unwrap(), &hosts, false).unwrap();
            if t.id == "whats_new" {
                super::whats_new::fill(&mut v, &super::whats_new::fixtures::sample(), APP, true);
            }
            let own = super::templates::render_own(t, &v, HOST, t.id != "whats_new");
            let page = format!(
                "<!-- {name} -->\n<div style=\"font:13px/1.5 Menlo,monospace;background:#f4f4f4;padding:12px 24px;border-bottom:1px solid #ddd\">From: CoderHelm<br>Subject: {}</div>\n{}",
                escape(&own.subject),
                own.html
            );
            std::fs::write(
                std::path::Path::new(p).join(format!("{name}.own.html")),
                page,
            )
            .unwrap();
        }
        let want = std::fs::read_to_string(&tp)
            .unwrap_or_else(|_| panic!("{name}: no golden file; run with UPDATE_GOLDEN=1"));
        assert_eq!(
            txt, want,
            "{name}: text changed (UPDATE_GOLDEN=1 to accept)"
        );
        let want = std::fs::read_to_string(&hp).unwrap();
        assert_eq!(
            html, want,
            "{name}: HTML changed (UPDATE_GOLDEN=1 to accept)"
        );
    }
    // Billing emails are never relayed; their goldens are written by
    // `billing::mail`'s tests (`golden/billing_*`).
    for t in TEMPLATES
        .iter()
        .filter(|t| crate::billing::Template::parse(t.id).is_none())
    {
        assert!(seen.contains(t.id), "{} has no golden case", t.id);
    }
}

#[test]
fn every_email_states_whose_install_what_happened_and_where_to_go() {
    for (name, template, params, org) in cases() {
        let (from, r) = written(template, &params, org);
        assert!(!from.contains("cloudfront"), "{name}: {from}");
        assert!(r.text.contains(HOST), "{name}: names the install");
        // A plain subject: never the old one-word kind.
        assert!(
            !r.subject.to_lowercase().ends_with("update notice"),
            "{name}"
        );
        // Every email but the relay's own pause notice has a working link.
        if !matches!(template, "relay_paused" | "test_email") {
            assert!(r.html.contains(&format!("href=\"{APP}/")), "{name}: a link");
        }
    }
}

#[test]
fn the_update_notice_says_which_versions_why_and_what_to_do() {
    let (_, r) = written(
        "update_notice",
        &cases()
            .into_iter()
            .find(|c| c.0 == "update_blocked")
            .unwrap()
            .2,
        Some("Acme"),
    );
    assert_eq!(r.subject, "Acme CoderHelm: update to v0.8.0 needs your OK");
    for want in [
        "Install: helm.example.org",
        "Running now: v0.7.4",
        "Waiting to install: v0.8.0",
        "Checked: 2026-10-31 14:05 UTC",
        "Why it's blocked:",
        "terms aren't accepted",
        "What to do:",
        "Update readiness",
        "Check again",
        "Read the release notes: https://helm.example.org/settings/system/#version",
    ] {
        assert!(r.text.contains(want), "missing {want:?} in\n{}", r.text);
    }
    assert!(!r.text.contains("update --to"), "{}", r.text);
}

#[test]
fn a_cloudfront_install_still_gets_a_human_sender_name() {
    // No organization, no domain, no CoderHelm name: plain CoderHelm, never
    // the CloudFront host.
    let label = super::relay::sender_label(None, None, None, 0);
    let from = naming::from_header(&naming::display_name(label.as_deref()), RELAY_FROM);
    assert_eq!(from, "\"CoderHelm\" <notifications@notify.coderhelm.com>");
}

/// Highlights are their own rows, each with its link, grouped under their
/// repository; nothing runs together on one line.
#[test]
fn the_summary_lists_each_item_on_its_own_linked_row() {
    let (_, r) = written("weekly_summary", &weekly(), Some("Acme"));
    for (title, id) in [
        ("BOOK-142 Show the gift wrap option at checkout", "R091"),
        ("Fix the paperback price rounding", "R092"),
        ("Retry the warehouse stock sync after a timeout", "R093"),
        ("Cache the bestseller list for ten minutes", "R094"),
        ("Send the restock alert once per title", "R095"),
        ("Which shipping zones get free delivery over $35?", "R101"),
    ] {
        let row = format!("<a href=\"{APP}/runs/detail/?id={id}\"");
        let at = r
            .html
            .find(&row)
            .unwrap_or_else(|| panic!("{title}: no link"));
        let cell = &r.html[r.html[..at].rfind("<td").unwrap()..];
        let cell = &cell[..cell.find("</td>").unwrap()];
        assert!(cell.contains(&escape(title)), "{title}: {cell}");
        // One item per row: no other item's link in the same cell.
        assert_eq!(cell.matches("<a href").count(), 1, "{cell}");
        assert!(
            r.text.contains(&format!("- {title}\n")),
            "{title}\n{}",
            r.text
        );
    }
    // Grouped: each repository named once, storefront's items under it.
    assert_eq!(r.html.matches(">acme/storefront</td>").count(), 1);
    assert!(r.html.contains(">acme/inventory</td>"));
    let text_store = r.text.find("acme/storefront\n- BOOK-142").unwrap();
    let text_inv = r.text.find("acme/inventory\n- Retry").unwrap();
    assert!(text_store < text_inv, "{}", r.text);
    // Who or what each waiting item waits for, and the rest counted.
    assert!(r.text.contains("Waiting for your answer · acme/storefront"));
    assert!(r.text.contains("Waiting for a review · acme/storefront"));
    assert!(r.text.contains("and 4 more"), "{}", r.text);
    // The change since last week.
    assert!(r.text.contains("Pull requests merged: 7 (+3 vs last week)"));
    assert!(r.text.contains("Runs finished: 9 (same as last week)"));
    assert!(r.text.contains("Reviews written: 12 (-3 vs last week)"));
    // Needs you comes before the numbers and the merged list.
    let needs = r.text.find("NEEDS YOU").unwrap();
    assert!(needs < r.text.find("Pull requests merged:").unwrap());
    assert!(needs < r.text.find("MERGED THIS WEEK").unwrap());
}

/// An older install's highlights still read as one item per row.
#[test]
fn an_older_installs_highlights_are_separate_rows() {
    let case = cases()
        .into_iter()
        .find(|c| c.0 == "weekly_summary_legacy")
        .unwrap();
    let (_, r) = written("weekly_summary", &case.2, case.3);
    assert_eq!(
        r.html.matches(r#"class="ln item""#).count(),
        2,
        "{}",
        r.html
    );
    assert!(r.text.contains("- Fix the paperback price rounding\n"));
    assert!(r.text.contains("2 items are waiting on someone."));
}

/// The only button is the way in; unsubscribing is a small footer link in
/// every email, never the primary button.
#[test]
fn unsubscribe_is_never_the_primary_button() {
    for (name, template, params, org) in cases() {
        let (_, r) = written(template, &params, org);
        let buttons = r.html.matches("<td align=\"center\" bgcolor=").count();
        assert!(buttons <= 1, "{name}: {buttons} primary buttons");
        if let Some(at) = r.html.find("<td align=\"center\" bgcolor=") {
            let button = &r.html[at..at + r.html[at..].find("</td>").unwrap()];
            assert!(!button.contains("unsubscribe"), "{name}: {button}");
        }
        if let Some(u) = params.get("unsubscribe").and_then(Value::as_str) {
            let at = r.html.find(&format!("href=\"{}\"", escape(u))).unwrap();
            let footer = r.html.rfind("</table>\n<table role=\"presentation\" width=\"100%\" cellpadding=\"0\" cellspacing=\"0\" border=\"0\"><tr><td align=\"center\" class=\"t3\"").unwrap();
            assert!(
                at > footer,
                "{name}: the unsubscribe link is above the footer"
            );
            assert!(!r.text.contains("Stop these emails"), "{name}");
            let foot = &r.text[r.text.rfind("\n--\n").unwrap()..];
            assert!(
                foot.contains(&format!("Unsubscribe: {u}")),
                "{name}: {foot}"
            );
        }
    }
}

/// The plain-text part reads on its own: a heading, every link written
/// out, no HTML, and the footer after a signature line.
#[test]
fn the_plain_text_part_stands_on_its_own() {
    for (name, template, params, org) in cases() {
        let (_, r) = written(template, &params, org);
        assert!(
            !r.text.contains('<') || template == "support_update",
            "{name}"
        );
        assert!(
            !r.text.contains("&amp;") && !r.text.contains("&#39;"),
            "{name}"
        );
        assert!(r.text.contains("\n\n--\n"), "{name}: footer");
        assert!(r.text.lines().all(|l| l.chars().count() <= 400), "{name}");
        let first = r.text.lines().next().unwrap();
        let c = first.chars().next().unwrap();
        assert!(c.is_uppercase() || c.is_ascii_digit(), "{name}: {first}");
    }
    let (_, r) = written("weekly_summary", &weekly(), Some("Acme"));
    assert!(
        r.text
            .starts_with("Your week with CoderHelm\nAcme Books · Nov 16 to Nov 22\n\n"),
        "{}",
        r.text
    );
    assert!(r.text.contains(&format!("  {APP}/runs/detail/?id=R091")));
    assert!(r.text.contains(&format!("Open CoderHelm: {APP}/")));
    // Small enough that no mail app clips it.
    assert!(r.html.len() < 80_000, "{}", r.html.len());
}
