//! The order of For you, checked against the dashboard's own fixtures
//! (`dashboard/e2e/foryou-heavy.ts`, `foryou-turns.spec.ts`): the same page
//! must give the same next thing, groups and counts here as there. All data
//! is invented.

use super::*;

/// 2026-03-02T12:00:00Z, a Monday.
const NOW: i64 = 1_772_452_800_000;
const DAY: i64 = 24 * 60;

/// `minutes` before now, as the page writes times.
fn ago(minutes: i64) -> String {
    chrono::DateTime::from_timestamp_millis(NOW - minutes * 60_000)
        .unwrap()
        .to_rfc3339_opts(chrono::SecondsFormat::Millis, true)
}

fn empty() -> Value {
    json!({
        "viewer": { "name": "Dana", "github": "dana" },
        "header": { "needs": 0, "working": 0, "waiting": 0 },
        "needs": { "fix": [], "reviews": [], "suggested_reviews": [], "returned": [], "asks": [] },
        "sprint": { "state": "ok", "detail": "", "meta": null, "tickets": [] },
        "working": [], "waiting": [], "later": [],
        "stats": { "waiting_on_you": { "count": 0, "oldest": null } },
        "suggestions": [],
    })
}

fn need(key: &str, kind: &str, title: &str, since: Option<String>) -> Value {
    json!({
        "key": key, "group": "asks", "kind": kind, "label": kind, "where": "acme/web", "title": title,
        "why": "", "since": since, "who": null, "action": { "label": "Open", "href": format!("/x/{key}") },
        "href": format!("/x/{key}"),
    })
}

fn pr_need(repo: &str, n: u64, kind: &str, title: &str, since: Option<String>) -> Value {
    let mut v = need(&format!("pr:{repo}#{n}"), kind, title, since);
    v["group"] = json!("returned");
    v["pr"] = json!({ "repo": repo, "number": n });
    v["href"] = json!(format!("https://github.com/{repo}/pull/{n}"));
    v
}

/// The heavy week of `foryou-heavy.ts`: many plans (most months old), 46
/// security findings, four of her own pull requests (one an old draft),
/// reviews nobody asked her for, a run at work and a pull request CoderHelm
/// is working on.
fn heavy_week() -> Value {
    const PLAN_TITLES: [&str; 10] = [
        "Move the nightly stock export to the new queue",
        "Cache the catalog search results for a minute",
        "Send the refund email from the billing service",
        "Split the order page into smaller parts",
        "Rename the coupon tables to match the API",
        "Retry webhook deliveries with backoff",
        "Show the shipping estimate on the cart page",
        "Store gift card balances in cents",
        "Add a health check to the search worker",
        "Drop the old wishlist endpoint",
    ];
    const PLAN_AGES: [i64; 10] = [234, 114, 113, 90, 86, 77, 23, 23, 22, 17];
    const PACKAGES: [&str; 8] = [
        "left-pad-ish",
        "tiny-json",
        "url-parse-lite",
        "yaml-mini",
        "fast-glob-lite",
        "date-fmt",
        "img-size",
        "md-lite",
    ];
    let mut b = empty();
    let mut asks: Vec<Value> = PLAN_TITLES
        .iter()
        .enumerate()
        .map(|(i, t)| {
            let mut v = need(
                &format!("plan:p{i}"),
                "plan",
                t,
                Some(ago(PLAN_AGES[i] * DAY)),
            );
            v["by_coderhelm"] = json!(true);
            v
        })
        .collect();
    for i in 0..46 {
        asks.push(need(
            &format!("security:f{i}"),
            "security",
            &format!(
                "P1 {} 1.{}.0: a crafted input can slow the parser. No fixed version yet",
                PACKAGES[i % 8],
                i % 7
            ),
            Some(ago((3 + (i as i64 % 20)) * DAY)),
        ));
    }
    b["needs"]["asks"] = json!(asks);
    b["needs"]["returned"] = json!([
        pr_need(
            "acme/web",
            224,
            "draft",
            "Try a lighter font on the receipts",
            Some(ago(284 * DAY))
        ),
        pr_need(
            "acme/web",
            552,
            "needs_merge_main",
            "Show stock on the wishlist",
            Some(ago(2 * DAY))
        ),
        pr_need(
            "acme/api",
            634,
            "approval_dismissed",
            "Paginate the orders export",
            Some(ago(2 * DAY))
        ),
        pr_need(
            "acme/billing",
            373,
            "ready_to_merge",
            "Round tax per line instead of per invoice",
            Some(ago(90))
        ),
    ]);
    let suggested: Vec<Value> = [25, 17, 1, 1, 1]
        .iter()
        .enumerate()
        .map(|(i, d)| {
            let mut v = pr_need(
                "acme/web",
                613 + i as u64,
                "not_requested",
                &format!("Bump the build tools, part {}", i + 1),
                Some(ago(d * DAY)),
            );
            v["suggested"] = json!(true);
            v
        })
        .collect();
    b["suggestions"] = json!(suggested
        .iter()
        .map(|r| json!({ "key": format!("review:{}", s(r, "key")), "kind": "review", "target": r["key"] }))
        .collect::<Vec<_>>());
    b["needs"]["suggested_reviews"] = json!(suggested);
    b["working"] = json!([{
        "run_id": "run_p1", "ticket": null, "repo": "acme/api", "title": "Add an index for the orders lookup",
        "stage": "waiting", "waiting_on_you": false, "pr": null, "href": "/runs/detail?id=run_p1",
    }]);
    b["waiting"] = json!([{
        "key": "pr:acme/api#640", "where": "acme/api#640", "title": "Log slow checkout requests",
        "next": { "who": null, "what": "CoderHelm is working on it", "turn": "coderhelm" },
        "since": ago(3 * DAY), "href": "https://github.com/acme/api/pull/640",
        "pr": { "repo": "acme/api", "number": 640 }, "nudge": { "to": null, "sent": null },
    }]);
    b["later"] = json!([105, 32, 32, 41, 42, 29, 29]
        .iter()
        .enumerate()
        .map(|(i, d)| json!({ "key": format!("jira:BOOK-0{}", 40 + i), "later": "not_in_sprint", "title": format!("Older ticket {}", i + 1), "where": format!("BOOK-0{}", 40 + i), "since": ago(d * DAY) }))
        .collect::<Vec<_>>());
    b["unowned"] = json!({ "count": 4, "items": [] });
    b
}

fn group<'a>(a: &'a Value, key: &str) -> Option<&'a Value> {
    a["groups"]
        .as_array()
        .unwrap()
        .iter()
        .find(|g| g["key"] == key)
}

fn yours_keys(a: &Value) -> Vec<String> {
    group(a, "yours")
        .map(|g| {
            g["items"]
                .as_array()
                .unwrap()
                .iter()
                .map(|r| s(&r["item"], "key").to_string())
                .collect()
        })
        .unwrap_or_default()
}

#[test]
fn heavy_week_is_eight_things_with_one_bundle() {
    let a = arrange(&heavy_week(), NOW);
    // The first fresh plan: its steps wait for her.
    assert_eq!(a["next"]["item"]["key"], "plan:p6");
    assert_eq!(a["next"]["group"], "answer");
    assert_eq!(a["next"]["why"], "First because the plan waits for you");
    // Three more fresh plans, three fresh pull requests of hers, one bundle.
    assert_eq!(
        yours_keys(&a),
        [
            "plan:p7",
            "plan:p8",
            "plan:p9",
            "pr:acme/web#552",
            "pr:acme/api#634",
            "pr:acme/billing#373"
        ]
    );
    let yours = group(&a, "yours").unwrap();
    assert_eq!(yours["count"], 7);
    let bundles = yours["bundles"].as_array().unwrap();
    assert_eq!(bundles.len(), 1);
    assert_eq!(bundles[0]["title"], "46 security findings to decide");
    assert_eq!(bundles[0]["action"]["href"], "/security");
    assert_eq!(bundles[0]["keys"].as_array().unwrap().len(), 46);
    assert_eq!(a["counts"]["needs"], 8);
    assert_eq!(
        a["counts"]["status"],
        "8 things need you \u{b7} 2 with CoderHelm."
    );
    // Nothing waits on others; CoderHelm has the run and the pull request.
    assert!(group(&a, "waiting").is_none());
    assert_eq!(group(&a, "working").unwrap()["count"], 2);
    // The old ones are folded and never counted.
    let later = a["folded"]
        .as_array()
        .unwrap()
        .iter()
        .find(|f| f["key"] == "later")
        .unwrap();
    assert_eq!(later["summary"], "7 quiet for over 30 days, 7 for later");
    let suggested = a["folded"]
        .as_array()
        .unwrap()
        .iter()
        .find(|f| f["key"] == "suggested")
        .unwrap();
    assert_eq!(suggested["summary"], "5 with no reviewer yet");
    let unowned = a["folded"]
        .as_array()
        .unwrap()
        .iter()
        .find(|f| f["key"] == "unowned")
        .unwrap();
    assert_eq!(unowned["title"], "4 runs with no owner");
}

#[test]
fn two_findings_stay_rows_three_are_one() {
    let mut p = empty();
    p["needs"]["asks"] = json!([
        need(
            "security:a",
            "security",
            "P2 tiny-json: one",
            Some(ago(DAY))
        ),
        need(
            "security:b",
            "security",
            "P2 tiny-json: two",
            Some(ago(DAY))
        ),
        need("plan:x", "plan", "Add a cache", Some(ago(DAY))),
    ]);
    let a = arrange(&p, NOW);
    assert_eq!(a["next"]["item"]["key"], "plan:x");
    assert_eq!(yours_keys(&a), ["security:a", "security:b"]);
    assert_eq!(group(&a, "yours").unwrap()["items"][0]["group"], "security");
    assert_eq!(group(&a, "yours").unwrap()["bundles"], json!([]));

    p["needs"]["asks"].as_array_mut().unwrap().push(need(
        "security:c",
        "security",
        "P2 tiny-json: three",
        Some(ago(2 * DAY)),
    ));
    let a = arrange(&p, NOW);
    assert!(yours_keys(&a).is_empty());
    let b = &group(&a, "yours").unwrap()["bundles"][0];
    assert_eq!(b["count"], 3);
    assert_eq!(b["since"], json!(ago(2 * DAY)));
    // The bundle counts once.
    assert_eq!(a["counts"]["needs"], 2);
}

#[test]
fn a_broken_main_is_first_over_everything() {
    let mut p = empty();
    p["needs"]["asks"] = json!([need("plan:x", "plan", "Add a cache", Some(ago(DAY)))]);
    p["needs"]["fix"] = json!([
        need("stuck:1", "stuck", "Nobody picked it up", Some(ago(DAY))),
        need(
            "main:acme/web",
            "main_red",
            "main is red in acme/web",
            Some(ago(60))
        ),
    ]);
    let a = arrange(&p, NOW);
    assert_eq!(a["next"]["item"]["key"], "main:acme/web");
    assert_eq!(a["next"]["why"], "First because it holds up everyone");
    assert_eq!(yours_keys(&a), ["plan:x", "stuck:1"]);
    assert_eq!(
        group(&a, "yours").unwrap()["items"][1]["group_title"],
        "Get things moving again"
    );
}

#[test]
fn a_draft_waits_on_nobody_so_a_review_goes_first() {
    let mut p = empty();
    p["needs"]["returned"] = json!([
        pr_need("acme/web", 1, "draft", "A draft", Some(ago(DAY))),
        pr_need(
            "acme/web",
            2,
            "changes_requested",
            "Changes asked",
            Some(ago(DAY))
        ),
    ]);
    let a = arrange(&p, NOW);
    assert_eq!(a["next"]["item"]["key"], "pr:acme/web#2");
    assert_eq!(
        a["next"]["why"],
        "First because it is your own work and it waits on you"
    );
    assert_eq!(yours_keys(&a), ["pr:acme/web#1"]);

    p["needs"]["returned"] = json!([pr_need("acme/web", 1, "draft", "A draft", Some(ago(DAY)))]);
    p["needs"]["reviews"] = json!([
        pr_need("acme/api", 9, "review", "Newer", Some(ago(DAY))),
        pr_need("acme/api", 8, "review", "No date", None),
        pr_need("acme/api", 7, "review", "Older", Some(ago(3 * DAY))),
    ]);
    let a = arrange(&p, NOW);
    assert_eq!(a["next"]["item"]["key"], "pr:acme/api#7");
    assert_eq!(
        a["next"]["why"],
        "First because it has waited on you the longest"
    );
    // Oldest first, the one with no date last; the draft after them all.
    assert_eq!(
        yours_keys(&a),
        ["pr:acme/web#1", "pr:acme/api#9", "pr:acme/api#8"]
    );

    // Only a draft: it is first, and says why.
    p["needs"]["reviews"] = json!([]);
    let a = arrange(&p, NOW);
    assert_eq!(
        a["next"]["why"],
        "First because nothing else is waiting on you"
    );
}

#[test]
fn copies_of_one_ask_are_one_row_that_counts_each() {
    let mut p = empty();
    p["needs"]["asks"] = json!([
        need("q:1", "question", "Which queue?", Some(ago(DAY))),
        need("q:2", "question", "  which QUEUE? ", Some(ago(DAY))),
        need("q:3", "question", "Another one", Some(ago(DAY))),
    ]);
    let a = arrange(&p, NOW);
    assert_eq!(a["next"]["item"]["key"], "q:1");
    assert_eq!(a["next"]["more"].as_array().unwrap().len(), 1);
    assert_eq!(a["counts"]["needs"], 3);
}

#[test]
fn each_thing_shows_once_across_the_groups() {
    let mut p = empty();
    // Run r1 is paused on her with no row: it becomes one, never also at work.
    // Run r2 works on ACME-2, which is already a row of hers. Run r3 has #40.
    p["working"] = json!([
        { "run_id": "r1", "ticket": "ACME-1", "repo": "acme/web", "title": "Paused one", "waiting_on_you": true, "pr": null, "href": "/runs/detail?id=r1" },
        { "run_id": "r2", "ticket": "ACME-2", "repo": "acme/web", "title": "Its ticket is hers", "waiting_on_you": false, "pr": null, "href": "/runs/detail?id=r2" },
        { "run_id": "r3", "ticket": "ACME-3", "repo": "acme/web", "title": "Has a pull request", "waiting_on_you": false, "pr": { "number": 40, "url": "https://github.com/acme/web/pull/40" }, "href": "/runs/detail?id=r3" },
    ]);
    let mut stuck = need("stuck:ACME-2", "stuck", "ACME-2", Some(ago(DAY)));
    stuck["ticket"] = json!("ACME-2");
    p["needs"]["fix"] = json!([stuck]);
    p["sprint"]["tickets"] =
        json!([{ "key": "ACME-2", "title": "Speed up search", "status_category": "new" }]);
    p["needs"]["returned"] = json!([pr_need(
        "acme/web",
        30,
        "changes_requested",
        "Hers and waiting",
        Some(ago(DAY))
    )]);
    let waits = |n: u64, turn: &str| {
        json!({
            "key": format!("pr:acme/web#{n}"), "where": format!("acme/web#{n}"), "title": format!("PR {n}"),
            "next": { "who": "mara", "what": "review", "turn": turn }, "since": ago(DAY),
            "href": format!("https://github.com/acme/web/pull/{n}"), "pr": { "repo": "acme/web", "number": n },
        })
    };
    p["waiting"] = json!([
        waits(30, "reviewer"),
        waits(31, "reviewer"),
        waits(40, "coderhelm"),
        waits(41, "coderhelm")
    ]);
    let a = arrange(&p, NOW);
    assert_eq!(a["next"]["item"]["key"], "run:r1");
    assert_eq!(a["next"]["item"]["action"]["href"], "/foryou/answer?run=r1");
    // The stuck ticket gets its sprint title.
    let yours = group(&a, "yours").unwrap();
    assert_eq!(yours["items"][0]["item"]["title"], "Speed up search");
    let waiting: Vec<&str> = group(&a, "waiting").unwrap()["items"]
        .as_array()
        .unwrap()
        .iter()
        .map(|w| s(w, "key"))
        .collect();
    assert_eq!(waiting, ["pr:acme/web#31"]);
    let working: Vec<String> = group(&a, "working").unwrap()["items"]
        .as_array()
        .unwrap()
        .iter()
        .map(|w| {
            if w["kind"] == "run" {
                format!("run:{}", s(&w["work"], "run_id"))
            } else {
                s(&w["item"], "key").to_string()
            }
        })
        .collect();
    assert_eq!(working, ["run:r3", "pr:acme/web#41"]);
    assert_eq!(
        a["counts"]["status"],
        "3 things need you \u{b7} 1 waits on others \u{b7} 2 with CoderHelm."
    );
}

#[test]
fn an_admin_kind_shows_only_when_the_item_says_so() {
    let mut p = empty();
    let mut held = need("held:1", "update_held", "An update is held", Some(ago(DAY)));
    p["needs"]["fix"] = json!([held.clone()]);
    assert!(arrange(&p, NOW)["next"].is_null());
    held["admin"] = json!(true);
    p["needs"]["fix"] = json!([held]);
    assert_eq!(arrange(&p, NOW)["next"]["item"]["key"], "held:1");
}

#[test]
fn counts_say_only_what_is_not_zero() {
    assert_eq!(status_words(0, 0, 0), "Nothing needs you.");
    assert_eq!(status_words(1, 0, 0), "1 thing needs you.");
    assert_eq!(
        status_words(0, 1, 3),
        "Nothing needs you \u{b7} 1 waits on others \u{b7} 3 with CoderHelm."
    );
    let a = arrange(&empty(), NOW);
    assert!(a["next"].is_null());
    assert_eq!(a["groups"], json!([]));
    assert_eq!(a["counts"]["status"], "Nothing needs you.");
}

#[test]
fn stuck_work_joins_once_and_counts() {
    let mut p = empty();
    let mut mine = need("pr:x", "changes_requested", "Hers", Some(ago(DAY)));
    mine["ticket"] = json!("ACME-5");
    p["needs"]["returned"] = json!([mine]);
    let mut same = need("stuck:ACME-5", "stuck", "ACME-5", Some(ago(DAY)));
    same["ticket"] = json!("ACME-5");
    let other = need("stuck:ACME-6", "stuck", "ACME-6", Some(ago(DAY)));
    let later =
        json!({ "key": "stuck:ACME-7", "later": "snoozed", "title": "ACME-7", "where": "" });
    assert_eq!(
        with_stuck(&mut p, &[same, other], &[later.clone(), later]),
        1
    );
    assert_eq!(p["needs"]["fix"].as_array().unwrap().len(), 1);
    assert_eq!(p["later"].as_array().unwrap().len(), 1);
    assert_eq!(p["header"]["needs"], 1);
    assert_eq!(p["stats"]["waiting_on_you"]["count"], 1);
}

#[test]
fn working_days_left_skip_the_weekend() {
    // From Monday noon to the next Monday: five working days.
    assert_eq!(
        days_left_words("2026-03-09T00:00:00Z", NOW),
        "5 working days left"
    );
    assert_eq!(
        days_left_words("2026-03-03T00:00:00Z", NOW),
        "1 working day left"
    );
    assert_eq!(days_left_words("2026-03-01T00:00:00Z", NOW), "ended");
    assert_eq!(days_left_words("", NOW), "");
}

#[test]
fn attach_adds_the_order_beside_the_page() {
    let mut p = heavy_week();
    attach(&mut p, NOW);
    assert!(has_order(&p));
    assert_eq!(p["counts"]["needs"], 8);
    // The page's own lists are untouched.
    assert_eq!(p["needs"]["asks"].as_array().unwrap().len(), 56);
}

/// The first thing's sentence, for one ask of this kind and code.
fn first_why(group: &str, kind: &str, code: &str) -> String {
    let mut p = empty();
    let mut item = need("run:x", kind, "Show the tabs", Some(ago(DAY)));
    item["code"] = json!(code);
    p["needs"][group] = json!([item]);
    arrange(&p, NOW)["next"]["why"]
        .as_str()
        .unwrap()
        .to_string()
}

#[test]
fn only_what_is_answered_says_coderhelm_waits_for_an_answer() {
    let stopped = "First because CoderHelm has stopped until you answer";
    for kind in ["question", "wait", "approval"] {
        assert_eq!(first_why("asks", kind, ""), stopped, "{kind}");
        assert_eq!(first_why("asks", kind, "needs_input"), stopped, "{kind}");
    }
    assert_eq!(
        first_why("asks", "plan", "needs_input"),
        "First because the plan waits for you"
    );
    let without = "First because it can't go on without you";
    for kind in ["merge_blocked", "update_held", "handoff", "something_new"] {
        let mut item = need("x", kind, "Show the tabs", Some(ago(DAY)));
        item["admin"] = json!(true);
        assert_eq!(reason_for("answer", &item), without, "{kind}");
    }
    // A run that ended on a change outside the code asks nothing.
    assert_eq!(first_why("asks", "wait", "needs_outside_change"), without);
}

#[test]
fn every_standing_says_what_it_waits_on() {
    for s in common::merge_standing::examples() {
        for group in ["asks", "returned"] {
            let why = first_why(group, "handoff", &s.code);
            assert!(!why.contains("answer"), "{}: {why}", s.code);
            if s.needs_person {
                let words = common::merge_standing::first_because(&s.code);
                assert_eq!(Some(why.as_str()), words, "{}", s.code);
            }
        }
    }
    let why = first_why("returned", "checks_failing", common::outside_cause::CODE);
    assert_eq!(
        why,
        "First because its checks can't pass until that changes"
    );
}
