//! For you: the page, built from fake reads (invented data: acme, BOOK).

use super::*;
use common::pr_record::{PrRecord, RequestEvent, ReviewEvent};
use common::pr_view::{Author, NextOut, Row, SizeOut};

pub const NOW: i64 = 1_800_000_000;
const DAY: i64 = 86_400;

pub fn row(repo: &str, number: u64, author: &str, state: &str, turn: &str, from: &[&str]) -> Row {
    Row {
        key: format!("{repo}#{number}"),
        org: "acme".into(),
        repo: repo.into(),
        number,
        title: format!("Change {number}"),
        url: format!("https://github.com/{repo}/pull/{number}"),
        author: Author {
            login: author.into(),
            coderhelm: author.ends_with("[bot]"),
        },
        for_person: None,
        draft: false,
        base: "main".into(),
        head: format!("branch-{number}"),
        created_at: iso(NOW - DAY),
        updated_at: iso(NOW - 3600),
        state: state.into(),
        state_label: state.replace('_', " "),
        status: Some("review".into()),
        ready_at: iso(NOW - DAY),
        turn: turn.into(),
        next: NextOut {
            code: state.into(),
            text: format!("{state} sentence"),
            from: from.iter().map(|s| s.to_string()).collect(),
            since: iso(NOW - 2 * 3600),
            rule: None,
            class: None,
        },
        modifiers: vec![],
        people: vec![],
        checks: Default::default(),
        reviews: Default::default(),
        approval: Default::default(),
        conflict: None,
        open_threads: 0,
        labels: vec![],
        size: Some(SizeOut {
            additions: 70,
            deletions: 14,
        }),
        last_action: None,
        coderhelm: None,
        links: vec![],
        waiting_since: iso(NOW - 2 * 3600),
        rank: (0, 0, 0),
        involves: vec![],
    }
}

pub fn reads() -> Reads {
    Reads {
        report: needs::Report::default(),
        runs: Vec::new(),
        sprint: Sprint::Ok(Vec::new()),
        history: Vec::new(),
        given: BTreeMap::new(),
        seen_users: Vec::new(),
        sources: Vec::new(),
        site: "https://acme.atlassian.net".into(),
        read_at: NOW,
        kept: Default::default(),
    }
}

/// A waiting run Dana started (the page asks only the person a run is for).
pub fn dana_run(id: &str) -> Item {
    let mut i: Item = HashMap::new();
    for (k, v) in [
        ("run_id", id),
        ("status", "needs_input"),
        ("requester_key", "github:dana-ortiz"),
        ("requester_name", "Dana Ortiz"),
        ("requester_email", "dana@example.com"),
    ] {
        i.insert(k.into(), AttributeValue::S(v.into()));
    }
    i
}

pub fn dana() -> Viewer {
    Viewer {
        user: "USER#dana".into(),
        name: "Dana Ortiz".into(),
        email: "dana@example.com".into(),
        github: Some("dana-ortiz".into()),
        jira: Some("557058:dana0001".into()),
        jira_name: "Dana Ortiz".into(),
        jira_how: "code".into(),
        jira_state: crate::identity::JiraState::Linked,
        jira_conflict: None,
        is_admin: false,
    }
}

pub fn page(v: &Viewer, rows: &[Row], records: &[PrRecord], r: &Reads, prefs: &mut Prefs) -> Value {
    build(
        &Input {
            viewer: v,
            rows,
            records,
            reads: r,
            team_repos: &[
                "acme/web".to_string(),
                "acme/api".to_string(),
                "acme/billing".to_string(),
            ],
            layout: prefs.layout.normalized(),
            now: NOW,
            repo_tests: &BTreeMap::new(),
            nudges: &BTreeMap::new(),
            gathered: None,
            decisions: &[],
        },
        prefs,
    )
}

fn ticket(
    key: &str,
    title: &str,
    desc: &str,
    points: f64,
    category: &str,
    labels: &[&str],
) -> Value {
    json!({
        "key": key, "summary": title, "status": if category == "new" { "To Do" } else { "In Progress" },
        "status_category": category, "type": "Story", "priority": "Medium",
        "labels": labels, "components": [], "points": points, "description": desc,
        "sprint": {"name": "Sprint 24", "end_date": iso(NOW + 3 * DAY)},
    })
}

const GOOD: &str =
    "Acceptance criteria\n- [ ] The list says it is empty\nChange web/src/carts/SavedCartsList.tsx";

fn keys(v: &Value) -> Vec<String> {
    v.as_array()
        .into_iter()
        .flatten()
        .filter_map(|i| i["key"].as_str().map(str::to_string))
        .collect()
}

#[test]
fn needs_are_grouped_by_whose_turn_it_is_and_counted() {
    let rows = vec![
        row(
            "acme/web",
            482,
            "theo",
            "needs_review",
            "you",
            &["person:dana-ortiz"],
        ),
        row(
            "acme/api",
            479,
            "dana-ortiz",
            "checks_failing",
            "you",
            &["person:dana-ortiz"],
        ),
        row(
            "acme/api",
            477,
            "dana-ortiz",
            "needs_review",
            "person",
            &["person:mara"],
        ),
        row(
            "acme/web",
            1,
            "theo",
            "needs_review",
            "person",
            &["person:mara"],
        ),
    ];
    let mut p = Prefs::default();
    let out = page(&dana(), &rows, &[], &reads(), &mut p);
    assert_eq!(keys(&out["needs"]["reviews"]), vec!["pr:acme/web#482"]);
    assert_eq!(out["needs"]["reviews"][0]["label"], "Review requested");
    assert_eq!(out["needs"]["reviews"][0]["who"], "theo");
    // 84 changed lines to read; your own returned pull request has no size.
    assert_eq!(
        out["needs"]["reviews"][0]["size"],
        json!({"lines": 84, "minutes": 8})
    );
    assert!(out["needs"]["returned"][0]["size"].is_null());
    // One review says nothing about a team.
    assert!(out["stats"]["team_review"].is_null());
    assert!(out["needs"]["reviews"][0]["action"]["href"]
        .as_str()
        .unwrap()
        .starts_with("/foryou/pr?repo=acme%2Fweb&number=482"));
    assert_eq!(keys(&out["needs"]["returned"]), vec!["pr:acme/api#479"]);
    assert_eq!(
        out["needs"]["returned"][0]["action"]["label"],
        "Open checks"
    );
    assert_eq!(keys(&out["waiting"]), vec!["pr:acme/api#477"]);
    assert_eq!(out["waiting"][0]["next"]["who"], "mara");
    assert_eq!(out["header"]["needs"], 2);
    assert_eq!(out["stats"]["waiting_on_you"]["count"], 2);
    assert_eq!(out["stats"]["waiting_on_others"]["count"], 1);
    assert!(
        !out.to_string().contains("acme/web#1\""),
        "someone else's pull request that isn't your turn stays off your page"
    );
    // Only these numbers: no streaks, counts of lines or rankings.
    let stats = out["stats"].as_object().unwrap();
    assert_eq!(
        stats.keys().cloned().collect::<Vec<_>>(),
        vec![
            "review_turnaround",
            "team_review",
            "waiting_on_others",
            "waiting_on_you"
        ]
    );
}

#[test]
fn snoozed_items_go_to_later_and_done_ones_stay_gone_until_they_come_back() {
    let rows = vec![
        row(
            "acme/web",
            482,
            "theo",
            "needs_review",
            "you",
            &["person:dana-ortiz"],
        ),
        row(
            "acme/billing",
            215,
            "jun",
            "needs_review",
            "you",
            &["person:dana-ortiz"],
        ),
    ];
    let mut p = Prefs::default();
    p.set_mark(
        "pr:acme/web#482",
        Mark {
            snoozed_until: NOW + 3600,
            at: NOW,
            ..Default::default()
        },
    );
    let since = iso(NOW - 2 * 3600).unwrap();
    p.set_mark(
        "pr:acme/billing#215",
        Mark {
            done_since: since,
            at: NOW,
            ..Default::default()
        },
    );
    let out = page(&dana(), &rows, &[], &reads(), &mut p);
    assert!(keys(&out["needs"]["reviews"]).is_empty());
    assert_eq!(keys(&out["later"]), vec!["pr:acme/web#482"]);
    assert_eq!(out["later"][0]["later"], "snoozed");
    // A new wait on the done one brings it back.
    let mut moved = rows.clone();
    moved[1].waiting_since = iso(NOW - 60);
    let out = page(&dana(), &moved, &[], &reads(), &mut p);
    assert_eq!(keys(&out["needs"]["reviews"]), vec!["pr:acme/billing#215"]);
}

#[test]
fn coderhelm_asks_come_from_gather_with_their_question() {
    let mut r = reads();
    r.runs = vec![dana_run("01RUN"), dana_run("02RUN")];
    r.report.needs = vec![
        needs::Need {
            urgency: needs::Urgency::Now,
            rank: 60,
            kind: "run",
            what: "BOOK-101 Store stock counts as whole numbers".into(),
            action: "Answer the run's question".into(),
            link: "/runs/detail?id=01RUN".into(),
            since: iso(NOW - 1500).unwrap(),
            detail: "Should counts stored as 2.5 round down to 2 or up to 3?".into(),
            loc: "acme/api".into(),
        },
        needs::Need {
            urgency: needs::Urgency::Now,
            rank: 60,
            kind: "run",
            what: "BOOK-112 Add an empty state".into(),
            action: "Answer the run's question".into(),
            link: "/runs/detail?id=02RUN".into(),
            since: iso(NOW - 600).unwrap(),
            detail: format!("{}\n  - {}", foryou::PLAN_QUESTION, foryou::PLAN_APPROVE),
            loc: "acme/web".into(),
        },
    ];
    let mut p = Prefs::default();
    let out = page(&dana(), &[], &[], &r, &mut p);
    let asks = &out["needs"]["asks"];
    assert_eq!(asks[0]["label"], "Question");
    assert_eq!(asks[0]["where"], "BOOK-101 \u{b7} acme/api");
    assert_eq!(asks[0]["title"], "Store stock counts as whole numbers");
    assert_eq!(
        asks[0]["why"],
        "CoderHelm asks: Should counts stored as 2.5 round down to 2 or up to 3?"
    );
    assert_eq!(asks[0]["action"]["href"], "/foryou/answer?run=01RUN");
    assert_eq!(asks[1]["label"], "Plan to approve");
    assert_eq!(asks[1]["action"]["label"], "Review plan");
}

#[test]
fn the_sprint_carries_fit_bands_and_a_good_fit_gets_one_inline_suggestion() {
    let mut r = reads();
    r.sprint = Sprint::Ok(vec![
        ticket(
            "BOOK-112",
            "Add an empty state to the saved carts list",
            GOOD,
            2.0,
            "new",
            &["coderhelm:acme/web"],
        ),
        ticket(
            "BOOK-118",
            "Fix the broken help link in the refund email",
            GOOD,
            1.0,
            "new",
            &["coderhelm:acme/web"],
        ),
        ticket(
            "BOOK-115",
            "Retry failed webhook deliveries with backoff",
            "Retry them in acme/api and acme/billing.",
            3.0,
            "new",
            &[],
        ),
        ticket(
            "BOOK-121",
            "Rotate the payment provider signing keys",
            GOOD,
            5.0,
            "new",
            &["coderhelm:acme/billing"],
        ),
        ticket(
            "BOOK-109",
            "Split invoice PDFs by billing period",
            "",
            5.0,
            "indeterminate",
            &[],
        ),
    ]);
    let mut p = Prefs::default();
    let out = page(&dana(), &[], &[], &r, &mut p);
    let t = &out["sprint"]["tickets"];
    assert_eq!(out["sprint"]["state"], "ok");
    assert_eq!(out["sprint"]["meta"]["name"], "Sprint 24");
    assert_eq!(out["sprint"]["meta"]["points"], 16.0);
    assert_eq!(out["sprint"]["meta"]["days_left"], 3);
    assert_eq!(t[0]["fit"]["band"], "good");
    assert_eq!(t[2]["fit"]["band"], "maybe");
    assert_eq!(t[2]["repos"], json!(["acme/api", "acme/billing"]));
    assert_eq!(t[3]["fit"]["band"], "not");
    assert_eq!(t[3]["fit"]["excluded"], "security");
    assert!(t[4]["fit"].is_null(), "only tickets not started get a band");
    assert_eq!(t[0]["url"], "https://acme.atlassian.net/browse/BOOK-112");
    // One suggestion per good-fit row, with the reason on the line.
    let s = &out["suggestions"];
    assert_eq!(keys(s), vec!["give:BOOK-112", "give:BOOK-118"]);
    assert_eq!(s[0]["target"], "ticket:BOOK-112");
    assert_eq!(
        s[0]["reason"],
        "Acceptance criteria and the files are named; 2 points"
    );
    for f in [
        "reason",
        "evidence",
        "effect",
        "effort",
        "deadline",
        "as_of",
        "dismiss_reasons",
    ] {
        assert!(!s[0][f].is_null(), "{f}");
    }
    assert!(s[0]["deadline"]
        .as_str()
        .unwrap()
        .starts_with("Sprint ends "));
    assert_eq!(
        s[0]["dismiss_reasons"][3]["label"],
        "Don't suggest UI changes"
    );
    // The summary under the heading, with a batch behind a preview.
    assert_eq!(out["suggestion_summary"]["count"], 2);
    assert_eq!(
        out["suggestion_summary"]["kinds"][0]["text"],
        "2 tickets CoderHelm can take"
    );
    assert_eq!(
        out["suggestion_summary"]["batch"]["keys"],
        json!(["BOOK-112", "BOOK-118"])
    );
    assert_eq!(
        out["suggestion_summary"]["batch"]["text"],
        "Give both to CoderHelm"
    );
    // No percentages or scores anywhere in a fit or suggestion.
    let text = format!("{}{}", t, s);
    assert!(!text.contains('%') && !text.contains("confidence") && !text.contains("score"));
}

#[test]
fn a_suggestion_is_withdrawn_when_its_ticket_goes_to_coderhelm() {
    let mut r = reads();
    r.sprint = Sprint::Ok(vec![ticket(
        "BOOK-118",
        "Fix the broken help link in the refund email",
        GOOD,
        1.0,
        "new",
        &["coderhelm:acme/web"],
    )]);
    let mut p = Prefs::default();
    page(&dana(), &[], &[], &r, &mut p);
    assert!(p.shown.contains_key("give:BOOK-118"));
    r.given.insert(
        "BOOK-118".into(),
        foryou::Given {
            ticket: "BOOK-118".into(),
            owner: "USER#dana".into(),
            given_at: NOW - 10,
            ..Default::default()
        },
    );
    let out = page(&dana(), &[], &[], &r, &mut p);
    assert!(keys(&out["suggestions"]).is_empty());
    assert_eq!(
        out["withdrawn"][0]["withdrawn_reason"],
        "BOOK-118 is already with CoderHelm"
    );
    assert_eq!(
        out["sprint"]["tickets"][0]["delegated"]["stage"],
        "starting"
    );
    assert!(out["sprint"]["tickets"][0]["fit"].is_null());
}

#[test]
fn a_ticket_given_to_start_after_another_says_what_it_waits_for() {
    let mut r = reads();
    r.sprint = Sprint::Ok(vec![ticket(
        "BOOK-118",
        "Fix the broken help link in the refund email",
        GOOD,
        1.0,
        "new",
        &["coderhelm:acme/web"],
    )]);
    let given = |at: i64| foryou::Given {
        ticket: "BOOK-118".into(),
        owner: "USER#dana".into(),
        given_at: at,
        waits_for: "BOOK-112 to merge".into(),
        ..Default::default()
    };
    // Before its run is there.
    r.given.insert("BOOK-118".into(), given(NOW - 10));
    let out = page(&dana(), &[], &[], &r, &mut Prefs::default());
    let d = &out["sprint"]["tickets"][0]["delegated"];
    assert_eq!(d["label"], "Waiting for BOOK-112 to merge");
    assert_eq!(d["waiting_for"]["what"], "BOOK-112 to merge");
    // Then the run says it, on the ticket and under what CoderHelm has.
    let mut run = dana_run("run-1");
    for (k, v) in [
        ("status", "awaiting_change"),
        ("ticket_id", "BOOK-118"),
        ("created_at", &iso(NOW).unwrap()),
        (
            "waiting_change",
            r#"{"ticket":"BOOK-112","rule_id":"r1","waits_for":"BOOK-112 to reach staging"}"#,
        ),
    ] {
        run.insert(k.into(), AttributeValue::S(v.into()));
    }
    r.runs = vec![run];
    let out = page(&dana(), &[], &[], &r, &mut Prefs::default());
    let d = &out["sprint"]["tickets"][0]["delegated"];
    assert_eq!(d["run_id"], "run-1");
    assert_eq!(d["label"], "Waiting for BOOK-112 to reach staging");
    let w = &out["working"][0];
    assert_eq!(w["stage_label"], "Waiting for BOOK-112 to reach staging");
    assert_eq!(w["waiting_for"]["by_order"], true);
    assert_eq!(w["waiting_on_you"], false);
}

fn rec(repo: &str, number: u64, author: &str, files: &[&str]) -> PrRecord {
    PrRecord {
        repo: repo.into(),
        number,
        author: author.into(),
        files: files.iter().map(|f| f.to_string()).collect(),
        ..Default::default()
    }
}

fn merged_by(login: &str, n: u64, files: &[&str]) -> History {
    History {
        repo: "acme/billing".into(),
        number: n,
        author: login.into(),
        merged: true,
        merged_at: NOW - 5 * DAY,
        closed_at: NOW - 5 * DAY,
        files: files.iter().map(|f| f.to_string()).collect(),
        ..Default::default()
    }
}

#[test]
fn a_sprint_ticket_has_the_stage_navigator_gives_it() {
    let mut r = reads();
    let t = |key: &str, category: &str, status: &str| {
        let mut t = ticket(key, "Show the delivery window", "", 1.0, category, &[]);
        t["status"] = json!(status);
        t
    };
    r.sprint = Sprint::Ok(vec![
        t("BOOK-130", "indeterminate", "QA"),
        t("BOOK-131", "indeterminate", "In Progress"),
        t("BOOK-13", "indeterminate", "In Progress"),
        t("BOOK-132", "new", "To Do"),
    ]);
    let mut pr = row(
        "acme/web",
        7,
        "dana-ortiz",
        "needs_review",
        "person",
        &["person:lee"],
    );
    pr.title = "BOOK-131 Show the window".into();
    let mut closed = row("acme/web", 8, "dana-ortiz", "closed", "done", &[]);
    closed.title = "BOOK-13 A first try".into();
    closed.status = None;
    let out = page(&dana(), &[pr, closed], &[], &r, &mut Prefs::default());
    assert_eq!(out["sprint"]["tickets"][2]["note"], "In progress");
    let stages: Vec<&str> = out["sprint"]["tickets"]
        .as_array()
        .unwrap()
        .iter()
        .map(|t| t["stage"].as_str().unwrap())
        .collect();
    // An open pull request is in review; BOOK-13 is not BOOK-131.
    assert_eq!(stages, ["in_review", "in_review", "building", "to_plan"]);
}

#[test]
fn your_own_pull_request_with_no_reviewer_asks_for_one_and_never_offers_you_a_review() {
    let r = row(
        "acme/billing",
        219,
        "dana-ortiz",
        "needs_reviewer",
        "you",
        &["person:dana-ortiz"],
    );
    let out = page(
        &dana(),
        std::slice::from_ref(&r),
        &[],
        &reads(),
        &mut Prefs::default(),
    );
    let it = &out["needs"]["returned"][0];
    assert_eq!(it["label"], "No reviewer yet");
    assert_eq!(it["action"]["label"], "Ask a reviewer");
    assert_eq!(it["action"]["href"], r.url);
}

#[test]
fn a_review_nobody_was_asked_for_is_suggested_on_its_own_row_and_withdrawn_when_taken() {
    let mut r = reads();
    r.history = vec![
        merged_by("dana-ortiz", 200, &["invoice/tax.ts"]),
        merged_by("dana-ortiz", 201, &["invoice/tax.ts", "invoice/pdf.ts"]),
        merged_by("dana-ortiz", 202, &["README.md"]),
        merged_by("mara", 203, &["invoice/tax.ts"]),
    ];
    let mut open = row(
        "acme/billing",
        218,
        "jun",
        "needs_reviewer",
        "person",
        &["nobody"],
    );
    open.status = Some("review".into());
    open.approval.by = "nobody".into();
    let records = vec![rec("acme/billing", 218, "jun", &["invoice/tax.ts"])];
    let mut p = Prefs::default();
    let out = page(&dana(), &[open.clone()], &records, &r, &mut p);
    let s = &out["suggestions"][0];
    assert_eq!(s["key"], "review:acme/billing#218");
    assert_eq!(s["action"], "Add to my reviews");
    assert_eq!(
        s["reason"],
        "You changed invoice/tax.ts in 2 of your 3 merged pull requests here; no reviewer yet"
    );
    assert_eq!(s["effort"], "84 lines, about 8 min");
    assert_eq!(
        s["effect"],
        "Adds you as a reviewer on GitHub. No comment is posted."
    );
    let row_out = &out["needs"]["suggested_reviews"][0];
    assert_eq!(row_out["label"], "Not requested of you");
    assert_eq!(row_out["why"], "Opened by @jun \u{b7} no reviewer yet");
    assert_eq!(
        out["header"]["needs"], 0,
        "a suggested review isn't counted as waiting on you"
    );
    // Mara takes the review: withdrawn, saying who.
    open.reviews.requested = vec!["mara".into()];
    let out = page(&dana(), &[open], &records, &r, &mut p);
    assert!(keys(&out["suggestions"]).is_empty());
    assert!(keys(&out["needs"]["suggested_reviews"]).is_empty());
    assert_eq!(
        out["withdrawn"][0]["withdrawn_reason"],
        "Someone else picked it up: @mara took the review of acme/billing#218"
    );
    assert_eq!(out["withdrawn"][0]["target"], "pr:acme/billing#218");
}

#[test]
fn a_run_that_asks_nothing_is_paused_not_waiting_on_you() {
    let mut r = reads();
    // Dana's own waiting run, and nothing in it for her to answer.
    r.runs = vec![dana_run("01RUN")];
    let mut p = Prefs::default();
    let out = page(&dana(), &[], &[], &r, &mut p);
    assert_eq!(out["needs"]["asks"], json!([]));
    assert_eq!(out["working"][0]["waiting_on_you"], false);
    assert_eq!(out["working"][0]["stage_label"], "Paused");
    // With a question, both lists say it waits on her.
    r.report.needs = vec![needs::Need {
        kind: "run",
        urgency: needs::Urgency::Now,
        rank: 60,
        what: "BOOK-101 Store stock counts as whole numbers".into(),
        loc: "acme/api".into(),
        detail: "1. Round down or up?".into(),
        action: "Answer".into(),
        link: "/runs/detail?id=01RUN".into(),
        since: iso(NOW - 600).unwrap_or_default(),
    }];
    let out = page(&dana(), &[], &[], &r, &mut p);
    assert_eq!(keys(&out["needs"]["asks"]), vec!["run:01RUN"]);
    assert_eq!(out["working"][0]["waiting_on_you"], true);
    assert_eq!(out["working"][0]["stage_label"], "Waiting on you");
}

#[test]
fn a_waiting_run_comes_first_in_the_words_of_what_it_waits_on() {
    let why = |action: &str, standing: &common::merge_standing::Standing| {
        let mut run = dana_run("01RUN");
        run.insert(
            common::merge_standing::FIELD.into(),
            AttributeValue::S(standing.to_json()),
        );
        let mut r = reads();
        r.runs = vec![run];
        r.report.needs = vec![needs::Need {
            kind: "run",
            urgency: needs::Urgency::Now,
            rank: 60,
            what: "BOOK-101 Store stock counts as whole numbers".into(),
            loc: "acme/api".into(),
            detail: "1. Round down or up?".into(),
            action: action.into(),
            link: "/runs/detail?id=01RUN".into(),
            since: iso(NOW - 600).unwrap_or_default(),
        }];
        let mut out = page(&dana(), &[], &[], &r, &mut Prefs::default());
        super::foryou_turns::attach(&mut out, NOW * 1000);
        out["next"]["why"].as_str().unwrap().to_string()
    };
    let stopped = "First because CoderHelm has stopped until you answer";
    for s in common::merge_standing::examples() {
        // A question stops the run, whatever its pull request waits on.
        assert_eq!(why("Answer the run's question", &s), stopped, "{}", s.code);
        let words = common::merge_standing::first_because(&s.code).filter(|_| s.needs_person);
        assert_eq!(why("Open it", &s), words.unwrap_or(stopped), "{}", s.code);
    }
}

#[test]
fn a_returned_pull_request_comes_first_in_the_words_of_its_standing() {
    for (code, want) in [
        (
            common::outside_cause::CODE,
            "First because its checks can't pass until that changes",
        ),
        (
            "checks_failing",
            "First because it is your own work and it waits on you",
        ),
    ] {
        let mut mine = row("acme/api", 7, "dana-ortiz", "checks_failing", "you", &[]);
        mine.next.code = code.into();
        let mut out = page(&dana(), &[mine], &[], &reads(), &mut Prefs::default());
        super::foryou_turns::attach(&mut out, NOW * 1000);
        assert_eq!(out["next"]["why"], want, "{code}");
    }
}

#[test]
fn plans_and_findings_are_counted_with_the_rest_and_can_be_snoozed() {
    let since = iso(NOW - DAY).unwrap();
    let rows: Vec<Value> = ["plan:01PLAN", "security:f1"]
        .iter()
        .map(|k| json!({"key": k, "group": "asks", "since": since}))
        .collect();
    let r = reads();
    let mut p = Prefs::default();
    p.set_mark(
        "security:f1",
        Mark {
            snoozed_until: NOW + 3600,
            at: NOW,
            ..Default::default()
        },
    );
    let out = build(
        &Input {
            viewer: &dana(),
            rows: &[],
            records: &[],
            reads: &r,
            team_repos: &[],
            layout: p.layout.normalized(),
            now: NOW,
            repo_tests: &BTreeMap::new(),
            nudges: &BTreeMap::new(),
            gathered: None,
            decisions: &rows,
        },
        &mut p,
    );
    assert_eq!(keys(&out["needs"]["asks"]), vec!["plan:01PLAN"]);
    assert_eq!(out["header"]["needs"], 1);
    assert_eq!(out["later"][0]["key"], "security:f1");
}

#[test]
fn review_turnaround_is_only_yours() {
    let mut r = reads();
    let mut h = merged_by("jun", 300, &[]);
    h.request_log = vec![
        RequestEvent {
            who: "dana-ortiz".into(),
            at: NOW - 3 * DAY,
            removed_at: 0,
        },
        RequestEvent {
            who: "mara".into(),
            at: NOW - 3 * DAY,
            removed_at: 0,
        },
    ];
    h.review_log = vec![
        ReviewEvent {
            who: "dana-ortiz".into(),
            state: "APPROVED".into(),
            sha: String::new(),
            at: NOW - 3 * DAY + 15_000,
            human: true,
            has_body: false,
        },
        ReviewEvent {
            who: "mara".into(),
            state: "APPROVED".into(),
            sha: String::new(),
            at: NOW - 3 * DAY + 60,
            human: true,
            has_body: false,
        },
    ];
    r.history = vec![h];
    let mut p = Prefs::default();
    let out = page(&dana(), &[], &[], &r, &mut p);
    assert_eq!(out["stats"]["review_turnaround"]["median_secs"], 15_000);
    assert_eq!(out["stats"]["review_turnaround"]["reviews"], 1);
    assert_eq!(out["stats"]["review_turnaround"]["days"], 28);
    let mut mara = dana();
    mara.github = Some("mara".into());
    let out = page(&mara, &[], &[], &r, &mut Prefs::default());
    assert_eq!(out["stats"]["review_turnaround"]["median_secs"], 60);
}

#[test]
fn an_unlinked_person_gets_a_suggestion_never_a_link() {
    let mut r = reads();
    r.sprint = Sprint::NotLinked;
    r.seen_users = vec![foryou::SeenJiraUser {
        account_id: "557058:dana0001".into(),
        name: "Dana Ortiz".into(),
        email: "dana@example.com".into(),
        linked: false,
        seen_on: vec!["BOOK-112".into()],
        linked_method: String::new(),
    }];
    let mut v = dana();
    v.jira = None;
    let mut p = Prefs::default();
    let out = page(&v, &[], &[], &r, &mut p);
    assert_eq!(out["accounts"]["jira"]["state"], "not_linked");
    assert_eq!(
        out["accounts"]["jira"]["suggestion"]["seen_on"],
        json!(["BOOK-112"])
    );
    assert_eq!(out["accounts"]["jira"]["suggestion"]["name"], "Dana Ortiz");
    assert_eq!(out["sprint"]["state"], "not_linked");
    assert!(out["sprint"]["tickets"].as_array().unwrap().is_empty());
    // "No" makes it go.
    p.identity_no.insert("557058:dana0001".into());
    let out = page(&v, &[], &[], &r, &mut p);
    assert!(out["accounts"]["jira"]["suggestion"].is_null());
}

#[test]
fn snoozes_end_later_today_tomorrow_or_after_the_sprint() {
    assert_eq!(snooze_until("later_today", NOW, 0), Some(NOW + 4 * 3600));
    assert_eq!(
        snooze_until("tomorrow", NOW, 0),
        Some(foryou::tomorrow_nine(NOW))
    );
    assert_eq!(
        snooze_until("after_sprint", NOW, NOW + 2 * DAY),
        Some(NOW + 2 * DAY + 3600)
    );
    assert_eq!(snooze_until("after_sprint", NOW, 0), Some(NOW + 7 * DAY));
    assert_eq!(snooze_until("someday", NOW, 0), None);
}

#[test]
fn repositories_are_known_from_a_label_the_ticket_or_past_runs() {
    let t = |labels: &[&str], desc: &str| SprintTicket {
        key: "BOOK-7".into(),
        labels: labels.iter().map(|s| s.to_string()).collect(),
        description: desc.into(),
        ..Default::default()
    };
    let repos = vec!["acme/web".to_string(), "acme/api".to_string()];
    assert_eq!(
        repo_hints(&t(&["coderhelm:acme/web"], ""), &repos, &[]),
        (vec!["acme/web".into()], "label")
    );
    assert_eq!(
        repo_hints(&t(&[], "In acme/api, retry"), &repos, &[]),
        (vec!["acme/api".into()], "ticket")
    );
    let run = |tk: &str, repo: &str| -> Item {
        HashMap::from([
            ("ticket_id".to_string(), AttributeValue::S(tk.into())),
            ("repo".to_string(), AttributeValue::S(repo.into())),
        ])
    };
    let runs = vec![
        run("BOOK-1", "acme/web"),
        run("BOOK-2", "acme/web"),
        run("OTHER-1", "acme/api"),
    ];
    assert_eq!(
        repo_hints(&t(&[], ""), &repos, &runs),
        (vec!["acme/web".into()], "history")
    );
    assert_eq!(
        repo_hints(&t(&[], ""), &repos, &runs[..1]),
        (Vec::new(), "")
    );
}

fn page_with(
    rows: &[Row],
    r: &Reads,
    repo_tests: &BTreeMap<String, foryou::RepoTests>,
    nudges: &BTreeMap<String, foryou::Nudged>,
) -> Value {
    let mut prefs = Prefs::default();
    build(
        &Input {
            viewer: &dana(),
            rows,
            records: &[],
            reads: r,
            team_repos: &["acme/web".to_string()],
            layout: prefs.layout.normalized(),
            now: NOW,
            repo_tests,
            nudges,
            gathered: None,
            decisions: &[],
        },
        &mut prefs,
    )
}

#[test]
fn a_waiting_pull_request_offers_a_nudge_to_the_one_person_and_shows_one_sent() {
    let rows = vec![
        row(
            "acme/api",
            477,
            "dana-ortiz",
            "needs_review",
            "person",
            &["person:mara"],
        ),
        row(
            "acme/api",
            478,
            "dana-ortiz",
            "needs_review",
            "person",
            &["team:acme/api"],
        ),
    ];
    let none = BTreeMap::new();
    let out = page_with(&rows, &reads(), &BTreeMap::new(), &none);
    let by = |k: &str| {
        out["waiting"]
            .as_array()
            .unwrap()
            .iter()
            .find(|w| w["key"] == k)
            .cloned()
            .unwrap()
    };
    assert_eq!(by("pr:acme/api#477")["nudge"]["to"], "mara");
    assert!(by("pr:acme/api#477")["nudge"]["sent"].is_null());
    assert!(
        by("pr:acme/api#478")["nudge"]["to"].is_null(),
        "a team has no one person to nudge"
    );

    let mut sent = BTreeMap::new();
    sent.insert(
        "acme/api#477".to_string(),
        foryou::Nudged {
            by_user: dana().user,
            by_login: "dana-ortiz".into(),
            to: "mara".into(),
            at: NOW - 600,
            comment_id: 9,
            comment_url: "https://github.com/acme/api/pull/477#issuecomment-9".into(),
        },
    );
    let out = page_with(&rows, &reads(), &BTreeMap::new(), &sent);
    let w = out["waiting"]
        .as_array()
        .unwrap()
        .iter()
        .find(|w| w["key"] == "pr:acme/api#477")
        .cloned()
        .unwrap();
    assert_eq!(w["nudge"]["sent"]["to"], "mara");
    assert_eq!(w["nudge"]["sent"]["mine"], true);
    assert_eq!(w["nudge"]["sent"]["until"], NOW - 600 + 86_400);
}

#[test]
fn the_tests_signal_comes_from_the_repository_not_check_names() {
    let mut r = reads();
    r.sprint = Sprint::Ok(vec![ticket(
        "BOOK-118",
        "Fix the broken help link in the refund email",
        "Acceptance criteria\n- [ ] The link opens /help/refunds\nChange web/src/emails/refund.tsx\nRepo: acme/web",
        1.0,
        "new",
        &["coderhelm:acme/web"],
    )]);
    let mut tests = BTreeMap::new();
    tests.insert(
        "acme/web".to_string(),
        foryou::RepoTests {
            command: Some("npm test".into()),
            ci: "ci.yml test".into(),
            test_paths: vec!["web/src/emails/refund.test.tsx".into()],
        },
    );
    let out = page_with(&[], &r, &tests, &BTreeMap::new());
    let why = out["sprint"]["tickets"][0]["fit"]["why"].to_string();
    assert!(
        why.contains("Tests run in acme/web's CI (`npm test`)"),
        "{why}"
    );
    assert!(why.contains("web/src/emails/refund.test.tsx"), "{why}");

    let mut none = BTreeMap::new();
    none.insert("acme/web".to_string(), foryou::RepoTests::default());
    let out = page_with(&[], &r, &none, &BTreeMap::new());
    let missing = out["sprint"]["tickets"][0]["fit"]["missing"].to_string();
    assert!(
        missing.contains("has no tests CoderHelm can run"),
        "{missing}"
    );
    assert_ne!(out["sprint"]["tickets"][0]["fit"]["band"], "good");
}

// ── Signals on the page ─────────────────────────────────────────────────────

mod signals {
    use super::super::super::foryou_signals::Gathered;
    use super::*;
    use common::pr_ci::MainCi;

    fn red(repo: &str) -> MainCi {
        let mut m = MainCi::new(repo);
        let ev = json!({"action": "completed", "repository": {"default_branch": "main"},
            "check_run": {"name": "test (api)", "head_sha": "b2b2b2b2", "status": "completed", "conclusion": "failure",
                          "completed_at": iso(NOW - 3600), "check_suite": {"head_branch": "main", "id": 1}}});
        m.apply_event("check_run", &ev, NOW - 3600);
        m
    }

    fn merged(n: u64, author: &str, by: &str) -> PrRecord {
        let mut r = PrRecord::new("acme/api", n);
        r.known = true;
        r.status = "merged".into();
        r.author = author.into();
        r.merged_by = by.into();
        r.base_ref = "main".into();
        r.closed_at = NOW - 3600 - 30;
        r.head_sha = "b2b2b2b2".into();
        r.files = vec!["api/orders/model.py".into()];
        r
    }

    fn page_for(viewer_login: &str, g: &Gathered, recs: &[PrRecord], rows: &[Row]) -> Value {
        let mut v = dana();
        v.github = Some(viewer_login.into());
        let mut prefs = Prefs::default();
        build(
            &Input {
                viewer: &v,
                rows,
                records: recs,
                reads: &reads(),
                team_repos: &[],
                layout: prefs.layout.normalized(),
                now: NOW,
                repo_tests: &BTreeMap::new(),
                nudges: &BTreeMap::new(),
                gathered: Some(g),
                decisions: &[],
            },
            &mut prefs,
        )
    }

    #[test]
    fn a_red_main_is_the_first_group_for_the_person_it_concerns_and_nobody_else() {
        let g = Gathered {
            mains: vec![red("acme/api")],
            ..Default::default()
        };
        let recs = [merged(412, "theo", "mara")];
        let mara = page_for("mara", &g, &recs, &[]);
        assert_eq!(mara["needs"]["fix"][0]["key"], "main_red:acme/api");
        assert_eq!(mara["header"]["needs"], 1);
        assert_eq!(mara["stats"]["waiting_on_you"]["count"], 1);
        // The server never sends it to a person it doesn't concern.
        let lena = page_for("lena", &g, &recs, &[]);
        assert_eq!(lena["needs"]["fix"], json!([]));
        assert!(!lena.to_string().contains("main_red"), "{lena}");
    }

    #[test]
    fn a_pull_request_is_in_one_section_only_and_a_flaky_note_sits_on_its_row() {
        let mut r = PrRecord::new("acme/api", 77);
        r.known = true;
        r.status = "open".into();
        r.author = "mara".into();
        r.head_sha = "abc1234".into();
        r.checks_sha = "abc1234".into();
        r.checks.insert(
            "unit".into(),
            common::pr_record::Check {
                status: "completed".into(),
                conclusion: "failure".into(),
                at: NOW - 60,
            },
        );
        let rows = [row("acme/api", 77, "mara", "checks_failing", "you", &[])];
        let out = page_for("mara", &Gathered::default(), &[r.clone()], &rows);
        let all = out["needs"]["returned"].as_array().unwrap();
        assert_eq!(
            all.len(),
            1,
            "one row, not the ordinary one and the signal: {all:?}"
        );
        assert_eq!(all[0]["label"], "Checks failed after your push");
        assert!(out["waiting"].as_array().unwrap().is_empty());
        // Flaky: failed then passed on the same head; the row is waiting.
        for (c, at) in [("failure", NOW - 900), ("success", NOW - 600)] {
            r.check_attempts.push(common::pr_record::CheckAttempt {
                name: "e2e/cart".into(),
                sha: "abc1234".into(),
                conclusion: c.into(),
                at,
            });
        }
        r.checks.clear();
        let rows = [row(
            "acme/api",
            77,
            "mara",
            "needs_review",
            "theo",
            &["person:theo"],
        )];
        let out = page_for("mara", &Gathered::default(), &[r], &rows);
        assert_eq!(
            out["waiting"][0]["notes"][0]["text"],
            "e2e/cart failed then passed on retry; known flaky"
        );
        assert!(out["needs"]["returned"].as_array().unwrap().is_empty());
    }

    #[test]
    fn a_run_waiting_on_you_still_shows_beside_the_signals() {
        let mut r = reads();
        r.runs = vec![dana_run("01RUN")];
        r.report.needs = vec![needs::Need {
            kind: "run",
            urgency: needs::Urgency::Now,
            rank: 60,
            what: "BOOK-101 Store stock counts as whole numbers".into(),
            loc: "acme/api".into(),
            detail: "1. Should counts stored as 2.5 round down to 2 or up to 3?".into(),
            action: "Answer".into(),
            link: "/runs/detail?id=01RUN".into(),
            since: iso(NOW - 600).unwrap_or_default(),
        }];
        let g = Gathered {
            mains: vec![red("acme/api")],
            ..Default::default()
        };
        let mut v = dana();
        v.github = Some("mara".into());
        let mut prefs = Prefs::default();
        let out = build(
            &Input {
                viewer: &v,
                rows: &[],
                records: &[merged(412, "theo", "mara")],
                reads: &r,
                team_repos: &[],
                layout: prefs.layout.normalized(),
                now: NOW,
                repo_tests: &BTreeMap::new(),
                nudges: &BTreeMap::new(),
                gathered: Some(&g),
                decisions: &[],
            },
            &mut prefs,
        );
        assert_eq!(out["needs"]["asks"][0]["key"], "run:01RUN");
        assert_eq!(out["needs"]["fix"][0]["key"], "main_red:acme/api");
        assert_eq!(out["header"]["needs"], 2);
    }

    #[test]
    fn a_snoozed_signal_goes_to_later_like_any_row() {
        let g = Gathered {
            mains: vec![red("acme/api")],
            ..Default::default()
        };
        let recs = [merged(412, "theo", "mara")];
        let mut v = dana();
        v.github = Some("mara".into());
        let mut prefs = Prefs::default();
        prefs.set_mark(
            "main_red:acme/api",
            Mark {
                snoozed_until: NOW + 3600,
                at: NOW,
                ..Default::default()
            },
        );
        let out = build(
            &Input {
                viewer: &v,
                rows: &[],
                records: &recs,
                reads: &reads(),
                team_repos: &[],
                layout: prefs.layout.normalized(),
                now: NOW,
                repo_tests: &BTreeMap::new(),
                nudges: &BTreeMap::new(),
                gathered: Some(&g),
                decisions: &[],
            },
            &mut prefs,
        );
        assert_eq!(out["needs"]["fix"], json!([]));
        assert_eq!(out["later"][0]["key"], "main_red:acme/api");
    }
}

#[test]
fn only_a_linked_identity_makes_a_jira_account_the_viewers_for_ownership() {
    use crate::identity::JiraState;
    let mut v = dana();
    assert_eq!(v.proven_jira().map(String::as_str), Some("557058:dana0001"));
    for st in [
        JiraState::Unconfirmed,
        JiraState::Contested,
        JiraState::NameMismatch,
        JiraState::NotLinked,
    ] {
        v.jira_state = st;
        assert_eq!(v.proven_jira(), None, "{st:?} doesn't act");
    }
    v.jira = None;
    v.jira_state = JiraState::Linked;
    assert_eq!(v.proven_jira(), None);
}

// ── The same person, the same page (invented data: acme, dana-ortiz) ────────

fn open_rec(repo: &str, number: u64, author: &str) -> PrRecord {
    PrRecord {
        repo: repo.into(),
        number,
        author: author.into(),
        status: "open".into(),
        ..Default::default()
    }
}

#[test]
fn whose_pull_requests_go_by_the_record_not_by_the_session_that_asked() {
    use super::super::foryou_link::{github_of_record, with_github};
    let mut session = crate::models::Claims {
        sub: "USER#dana".into(),
        team_id: "TEAM#acme".into(),
        email: "dana@example.com".into(),
        role: "member".into(),
        github_login: Some("dana-old".into()),
        aud: "coderhelm-dashboard".into(),
        exp: 0,
        iat: 0,
        support_view: None,
        custom: None,
        api_key: None,
        held: false,
        via_okta: false,
        okta_sub: None,
        entra: None,
    };
    // The record holds the login linked since; the session kept the one it
    // signed in with.
    let mut item: Item = HashMap::new();
    item.insert(
        "github_login".into(),
        AttributeValue::S("dana-ortiz".into()),
    );
    let now = with_github(&session, github_of_record(Some(&item)));
    assert_eq!(now.github_login.as_deref(), Some("dana-ortiz"));
    // A record that holds none: the person isn't linked, whatever the
    // session says.
    item.insert("github_login".into(), AttributeValue::S("  ".into()));
    assert_eq!(github_of_record(Some(&item)), Some(None));
    assert_eq!(with_github(&session, Some(None)).github_login, None);
    // No record to go by: the session's own login.
    assert_eq!(github_of_record(None), None);
    session.github_login = Some("dana-ortiz".into());
    assert_eq!(
        with_github(&session, None).github_login.as_deref(),
        Some("dana-ortiz")
    );
}

#[test]
fn a_page_built_for_another_login_shows_none_of_the_persons_pull_requests_and_says_so() {
    // The replayed pattern: the records hold Dana's open pull requests; a
    // page built for the login an older session carried places none of
    // them, though every read answered.
    let rows = vec![
        row(
            "acme/web",
            41,
            "dana-ortiz",
            "needs_reviewer",
            "person",
            &["sam-lee"],
        ),
        row(
            "acme/api",
            42,
            "dana-ortiz",
            "needs_reviewer",
            "person",
            &["sam-lee"],
        ),
    ];
    let records = vec![
        open_rec("acme/web", 41, "dana-ortiz"),
        open_rec("acme/api", 42, "dana-ortiz"),
    ];
    let r = reads();
    let mut stale = dana();
    stale.github = Some("dana-old".into());
    let mut prefs = Prefs::default();
    let wrong = page(&stale, &rows, &records, &r, &mut prefs);
    assert_eq!(
        own_open_unplaced(&records, "dana-old", &wrong, &prefs),
        0,
        "dana-old has none open"
    );
    assert_eq!(own_open_unplaced(&records, "dana-ortiz", &wrong, &prefs), 2);
    let right = page(&dana(), &rows, &records, &r, &mut Prefs::default());
    assert_eq!(own_open_unplaced(&records, "dana-ortiz", &right, &prefs), 0);
    // One the person marked done is placed on purpose.
    let mut done = Prefs::default();
    for k in ["pr:acme/web#41", "pr:acme/api#42"] {
        done.marks.insert(
            k.into(),
            Mark {
                done_since: "x".into(),
                ..Default::default()
            },
        );
    }
    assert_eq!(own_open_unplaced(&records, "dana-ortiz", &wrong, &done), 0);
}

#[test]
fn a_read_is_whole_only_when_nothing_failed_was_late_or_is_still_coming() {
    let ok = vec![json!({"name": "Pull requests", "read": "ok", "detail": ""})];
    let r = reads();
    assert!(whole_read(&ok, &r, true, false));
    assert!(!whole_read(&ok, &r, false, false), "no signals read");
    assert!(!whole_read(&ok, &r, true, true), "signals still coming");
    let mut late = ok.clone();
    late.push(json!({"name": "Repository owners", "read": "failed", "detail": "late"}));
    assert!(!whole_read(&late, &r, true, false));
    let mut history = reads();
    history.sources.push(
        json!({"name": "Review history", "read": "failed", "detail": "it didn't answer in time"}),
    );
    assert!(!whole_read(&ok, &history, true, false));
    let mut jira = reads();
    jira.kept.pending = true;
    assert!(!whole_read(&ok, &jira, true, false));
    // Off is a true answer (no GitHub linked), not a miss.
    let off = vec![json!({"name": "Pull requests", "read": "off", "detail": ""})];
    assert!(whole_read(&off, &r, true, false));
}

#[test]
fn the_records_read_says_what_it_could_not_read() {
    let read = vec![
        json!({"name": "records", "read": "ok", "detail": ""}),
        json!({"name": "reviewer", "read": "failed", "detail": "the reviewer's records couldn't be read"}),
    ];
    let out = failed_parts_of_prs(&read);
    assert_eq!(out.len(), 1);
    assert_eq!(out[0]["read"], "failed");
    assert_eq!(out[0]["name"], "Pull request reviews");
}

#[test]
fn a_kept_page_counts_as_whole_only_for_the_same_login_and_while_usable() {
    let k = |doc: Value, at: i64| foryou_cache::Kept {
        doc,
        at,
        dirty: false,
    };
    let whole = json!({"page": {}, "whole": true, "login": "dana-ortiz"});
    assert!(whole_for(&k(whole.clone(), NOW - 60), "Dana-Ortiz", NOW));
    assert!(!whole_for(&k(whole.clone(), NOW - 60), "dana-old", NOW));
    assert!(!whole_for(
        &k(whole.clone(), NOW - foryou_cache::USABLE_SECS - 1),
        "dana-ortiz",
        NOW
    ));
    assert!(!whole_for(
        &k(json!({"whole": false, "login": "dana-ortiz"}), NOW),
        "dana-ortiz",
        NOW
    ));
    // A page kept before the login was kept with it is another's.
    assert!(!made_for(&json!({"page": {}}), "dana-ortiz"));
    assert!(made_for(&whole, "DANA-ORTIZ"));
}

#[test]
fn a_suggested_review_is_one_thing_and_never_beside_another_row_for_the_same_pull_request() {
    let one = |key: String, kind: &str, target: Option<String>| Suggestion {
        key,
        kind: kind.into(),
        target,
        text: String::new(),
        action: String::new(),
        href: None,
        reason: String::new(),
        evidence: Vec::new(),
        effect: String::new(),
        effort: String::new(),
        deadline: None,
        as_of: String::new(),
        kind_words: String::new(),
        dismiss_reasons: Vec::new(),
        back_because: None,
        basis: String::new(),
        basis_words: String::new(),
    };
    let sug = |pr: &str| one(format!("review:{pr}"), "review", Some(format!("pr:{pr}")));
    let give = one("give:BOOK-7".into(), "give", None);
    let mut visible = vec![
        sug("acme/web#7"),
        sug("acme/web#7"),
        sug("acme/api#8"),
        give,
    ];
    let mut rows = vec![
        json!({"key": "pr:acme/web#7", "suggestion": "review:acme/web#7"}),
        json!({"key": "pr:acme/web#7", "suggestion": "review:acme/web#7"}),
        json!({"key": "pr:acme/api#8", "suggestion": "review:acme/api#8"}),
    ];
    // acme/api#8 was asked of the person since: it is a review, not a
    // suggestion.
    let carried: BTreeSet<String> = ["pr:acme/api#8".to_string()].into();
    dedupe_suggested(&mut visible, &mut rows, &carried);
    let keys: Vec<&str> = visible.iter().map(|s| s.key.as_str()).collect();
    assert_eq!(keys, ["review:acme/web#7", "give:BOOK-7"]);
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0]["key"], "pr:acme/web#7");
}
