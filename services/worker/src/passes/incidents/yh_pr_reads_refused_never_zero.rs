//! yh. The Pull requests overview's Review health said that of 56 merged
//! pull requests in 7 days, 13 were human-approved, 6 AI-reviewed only and
//! 37 had no review. It was wrong: GitHub's GraphQL had refused the
//! `reviews`, `latestOpinionatedReviews`, `commits` and `baseRef` fields for
//! that installation (its sync log said `fields_unavailable`), so every
//! pull request arrived with no reviews at all, and "no reviews data" was
//! counted as "No review".
//!
//! Guarantees:
//! - a field GitHub refused is read from REST (`pr_record::rest_*`), and
//!   the overview's numbers are then the same as when GraphQL answered;
//! - when REST refuses as well, the number is "not available" with a count
//!   and the permission to add: never 0, never "No review", and the
//!   verdict is not driven by it;
//! - a bot is a bot whichever way GitHub spells its login.
//!
//! The pull requests are one org's real week (CoderHelm's own two
//! repositories, read from GitHub, with invented names), in
//! `common/tests/pr_reads/org_week.json`.

use aws_sdk_dynamodb::types::AttributeValue;
use common::pr_history::{self, Backfill, History};
use common::pr_overview::{self, Input, Open, Sla};
use common::pr_record::{self, Item, PrRecord};
use common::pr_view::{self, Joins};
use serde_json::{json, Value};
use std::collections::BTreeMap;

const TEAM: &str = "TEAM#acme";

struct Week {
    now: i64,
    closed: Vec<Value>,
    open: Vec<Value>,
    rest: BTreeMap<String, Vec<Value>>,
}

fn week() -> Week {
    let path = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../common/tests/pr_reads/org_week.json"
    );
    let text = std::fs::read_to_string(path).expect("the week's fixture");
    let v: Value = serde_json::from_str(&text).expect("fixture");
    Week {
        now: v["now"].as_i64().unwrap(),
        closed: v["closed"].as_array().unwrap().clone(),
        open: v["open"].as_array().unwrap().clone(),
        rest: serde_json::from_value(v["rest_reviews"].clone()).unwrap(),
    }
}

fn key(n: &Value) -> String {
    format!(
        "{}#{}",
        n["repository"]["nameWithOwner"].as_str().unwrap(),
        n["number"]
    )
}

fn ts(v: &Value) -> i64 {
    chrono::DateTime::parse_from_rfc3339(v.as_str().unwrap_or(""))
        .map(|d| d.timestamp())
        .unwrap_or(0)
}

/// What GitHub does to an installation that may not read them: the four
/// fields are gone from every node.
fn refuse(n: &mut Value) {
    let o = n.as_object_mut().unwrap();
    for f in ["reviews", "latestOpinionatedReviews", "commits", "baseRef"] {
        o.remove(f);
    }
}

/// The incident's week: 56 merged pull requests, 13 of them approved by a
/// person (Alice), 6 approved by CoderHelm's reviewer alone, 37 with no
/// review at all. The reviews are in the GraphQL nodes and in the REST
/// lists alike.
fn incident() -> Week {
    let mut w = week();
    // Pull requests CoderHelm's reviewer approved, newest first.
    let mut ok: Vec<usize> = (0..w.closed.len())
        .filter(|i| {
            w.closed[*i]["reviews"]["nodes"]
                .as_array()
                .unwrap()
                .iter()
                .any(|r| r["state"] == "APPROVED" && r["author"]["login"] == "coderhelm")
        })
        .collect();
    ok.sort_by_key(|i| std::cmp::Reverse(ts(&w.closed[*i]["mergedAt"])));
    ok.truncate(56);
    assert_eq!(ok.len(), 56, "the fixture holds a week of 56 or more");
    let mut keep = Vec::new();
    for (rank, i) in ok.iter().enumerate() {
        let mut n = w.closed[*i].clone();
        let k = key(&n);
        let created = ts(&n["createdAt"]);
        match rank {
            0..=12 => {
                // Between its opening and its merge.
                let merged = ts(&n["mergedAt"]);
                let at =
                    chrono::DateTime::from_timestamp(created + ((merged - created) / 2).max(1), 0)
                        .unwrap()
                        .to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
                let alice = json!({"state": "APPROVED", "submittedAt": at, "body": "",
                    "author": {"login": "alice", "__typename": "User"},
                    "commit": {"oid": n["headRefOid"]}});
                for f in ["reviews", "latestOpinionatedReviews"] {
                    n[f]["nodes"].as_array_mut().unwrap().push(alice.clone());
                }
                w.rest.get_mut(&k).unwrap().push(json!({"user": {"login": "alice", "type": "User"},
                    "state": "APPROVED", "submitted_at": at, "commit_id": n["headRefOid"], "body": ""}));
            }
            13..=18 => {}
            _ => {
                for f in ["reviews", "latestOpinionatedReviews"] {
                    n[f]["nodes"] = json!([]);
                }
                w.rest.insert(k, vec![]);
            }
        }
        keep.push(n);
    }
    w.closed = keep;
    w
}

/// The truth, from the REST lists only: (human-approved, AI-only, none) of
/// the merged pull requests, a human being a non-author user whose approval
/// came before the merge.
fn truth(w: &Week) -> (usize, usize, usize) {
    let (mut h, mut a, mut n) = (0, 0, 0);
    for p in &w.closed {
        let merged = ts(&p["mergedAt"]);
        let author = p["author"]["login"].as_str().unwrap();
        let approved = |bot: bool| {
            w.rest[&key(p)].iter().any(|r| {
                r["state"] == "APPROVED"
                    && ts(&r["submitted_at"]) <= merged
                    && (r["user"]["type"] == "Bot") == bot
                    && r["user"]["login"] != author
            })
        };
        if approved(false) {
            h += 1;
        } else if approved(true) {
            a += 1;
        } else {
            n += 1;
        }
    }
    (h, a, n)
}

fn item(rec: &PrRecord) -> Item {
    let mut i = Item::new();
    i.insert("pk".into(), AttributeValue::S(TEAM.into()));
    i.insert(
        "sk".into(),
        AttributeValue::S(pr_record::record_sk(&rec.repo, rec.number)),
    );
    i.insert(
        "doc".into(),
        AttributeValue::S(serde_json::to_string(rec).expect("record")),
    );
    i
}

/// The overview over the week's merged and open pull requests, each node as
/// given (`closed` and `open` already refused or filled as the case says).
fn overview(w: &Week, closed: &[Value], open: &[Value]) -> Value {
    let hist: Vec<History> = closed
        .iter()
        .filter_map(|n| {
            pr_history::history_of_node(
                n["repository"]["nameWithOwner"].as_str().unwrap(),
                n,
                w.now,
            )
        })
        .collect();
    let recs: Vec<PrRecord> = open
        .iter()
        .map(|n| {
            let mut r = PrRecord::new(
                n["repository"]["nameWithOwner"].as_str().unwrap(),
                n["number"].as_u64().unwrap(),
            );
            r.apply_node(n, w.now, w.now);
            r
        })
        .collect();
    let items: Vec<Item> = recs.iter().map(item).collect();
    let rows = pr_view::rows(TEAM, &items, &Joins::default(), None, w.now);
    let open: Vec<Open> = pr_view::records_of(TEAM, &items)
        .into_iter()
        .filter_map(|rec| {
            let row = rows
                .iter()
                .find(|r| r.key == format!("{}#{}", rec.repo, rec.number))?
                .clone();
            Some(Open { rec, row })
        })
        .collect();
    let backfill = vec![Backfill {
        owner: "acme".into(),
        done: true,
        months_read: 14,
        repos: BTreeMap::from([("acme/storefront".into(), 1), ("acme/platform".into(), 1)]),
        ..Default::default()
    }];
    let repo_snaps = BTreeMap::new();
    pr_overview::build(&Input {
        open: &open,
        hist: &hist,
        snaps: &[],
        repo_snaps: &repo_snaps,
        backfill: &backfill,
        org: Some("acme"),
        repo: None,
        window_days: 7,
        sla: Sla::default(),
        now: w.now,
        main_ci: &[],
        findings: &[],
        settings: &Default::default(),
        alerts: &Default::default(),
    })
}

/// Fills a refused node from REST, as the sync does: the reviews from the
/// list of reviews, and the checks and the branch rule from their own reads
/// (which answer what the search would have: `orig`'s).
fn fill(w: &Week, n: &mut Value, orig: &Value) {
    let (all, latest) = pr_record::rest_reviews_nodes(&w.rest[&key(n)]);
    n["reviews"] = all;
    n["latestOpinionatedReviews"] = latest;
    n["commits"] = orig["commits"].clone();
    n["baseRef"] = orig["baseRef"].clone();
}

fn coverage(o: &Value) -> (u64, u64, u64, u64, u64) {
    let c = &o["review"]["coverage"];
    (
        c["human"].as_u64().unwrap(),
        c["ai_only"].as_u64().unwrap(),
        c["none"].as_u64().unwrap(),
        c["unknown"].as_u64().unwrap(),
        c["merged"].as_u64().unwrap(),
    )
}

#[test]
fn graphql_answering_whole_matches_github() {
    let w = incident();
    assert_eq!(
        truth(&w),
        (13, 6, 37),
        "the incident's week, from REST alone"
    );
    let o = overview(&w, &w.closed, &w.open);
    assert_eq!(coverage(&o), (13, 6, 37, 0, 56));
    assert!(o["unavailable"]
        .as_array()
        .unwrap()
        .iter()
        .all(|u| u["what"] != "reviews"));
}

#[test]
fn a_refused_field_is_filled_from_rest_and_the_numbers_match() {
    let w = incident();
    let whole = overview(&w, &w.closed, &w.open);
    let mut closed = w.closed.clone();
    let mut open = w.open.clone();
    for n in closed.iter_mut().chain(open.iter_mut()) {
        let orig = n.clone();
        refuse(n);
        fill(&w, n, &orig);
    }
    let o = overview(&w, &closed, &open);
    assert_eq!(coverage(&o), (13, 6, 37, 0, 56));
    // The first review by a person, and every count beside it.
    assert_eq!(
        o["review"]["first_review_human"],
        whole["review"]["first_review_human"]
    );
    assert_eq!(
        o["review"]["first_review_any"],
        whole["review"]["first_review_any"]
    );
    assert_eq!(o["open"], whole["open"]);
    assert_eq!(o["strip"], whole["strip"]);
}

#[test]
fn refused_by_rest_too_it_is_not_available_never_zero() {
    let w = incident();
    let mut closed = w.closed.clone();
    let mut open = w.open.clone();
    for n in closed.iter_mut().chain(open.iter_mut()) {
        refuse(n);
    }
    let o = overview(&w, &closed, &open);
    // Not 0 human, 0 AI, 56 none: 56 unknown.
    assert_eq!(coverage(&o), (0, 0, 0, 56, 56));
    assert!(o["review"]["depth"]["merged_without_review"].is_null());
    assert!(
        o["summary"]["tiles"][2]["value"].is_null(),
        "the reviewed tile has no number"
    );
    let gap = o["missing"]
        .as_array()
        .unwrap()
        .iter()
        .find(|m| m["path"] == "review.coverage")
        .expect("review.coverage is named");
    assert_eq!(gap["reason"], "unavailable");
    let text = gap["text"].as_str().unwrap();
    assert!(
        text.starts_with("Not available: GitHub didn't return reviews for"),
        "{text}"
    );
    assert!(text.contains("Pull requests: read"), "{text}");
    let u = o["unavailable"]
        .as_array()
        .unwrap()
        .iter()
        .find(|u| u["what"] == "reviews")
        .expect("reviews are listed");
    assert!(u["prs"].as_u64().unwrap() >= 56);
    assert_eq!(u["needs"], "Pull requests: read");
    // The checks and the branch rules came without as well.
    for what in ["checks", "rules"] {
        assert!(
            o["unavailable"]
                .as_array()
                .unwrap()
                .iter()
                .any(|u| u["what"] == what),
            "{what}"
        );
    }
    // Nothing unknown drives the verdict: no repository is slipping on it.
    for r in o["repos"].as_array().unwrap() {
        assert_ne!(r["health"], "slipping", "{r}");
        assert_eq!(r["bypasses_unreviewed"], 0);
    }
    assert_ne!(o["rollup"]["health"], "slipping");
    assert_eq!(o["security"]["no_human_approval"]["total"], 0);
    assert_eq!(o["security"]["no_human_approval"]["unknown"], 56);
    // CI first try can't be told from checks GitHub didn't give.
    assert!(o["failures"]["ci_first_try"].is_null());
    let ci = o["missing"]
        .as_array()
        .unwrap()
        .iter()
        .find(|m| m["path"] == "failures.ci_first_try")
        .expect("named");
    assert_eq!(ci["reason"], "unavailable");
}

#[test]
fn a_refused_commit_leaves_the_review_in_place() {
    let w = week();
    let mut n = w.closed[0].clone();
    let errs = vec![
        json!({"path": ["search", "nodes", 0, "reviews", "nodes", 0, "commit"],
        "type": "FORBIDDEN", "message": "Resource not accessible by integration"}),
    ];
    let mut data = json!({"search": {"nodes": [n.clone()]}});
    let refused = pr_record::strip_refused(&mut data, &errs);
    assert_eq!(
        refused.into_iter().collect::<Vec<_>>(),
        vec!["reviews.commit"]
    );
    n = data["search"]["nodes"][0].clone();
    let rv = &n["reviews"]["nodes"][0];
    assert!(rv.get("commit").is_none());
    assert!(rv["state"].is_string() && rv["author"]["login"].is_string());
    assert!(pr_record::node_lacks(&n).contains(&"review_shas"));
}

#[test]
fn a_bot_is_a_bot_however_github_spells_it() {
    let w = week();
    let count = |closed: &[Value]| -> (usize, usize) {
        let hist: Vec<History> = closed
            .iter()
            .filter_map(|n| pr_history::history_of_node("acme/platform", n, w.now))
            .collect();
        (
            hist.iter().filter(|h| h.author_type == "bot").count(),
            hist.iter().filter(|h| h.author_type == "person").count(),
        )
    };
    let (bots, people) = count(&w.closed);
    // Fifteen of the week's merges were Dependabot's, ninety-six people's.
    assert_eq!((bots, people), (15, 96));
    // The REST spelling ("dependabot[bot]") is the same author.
    let rest = pr_record::rest_reviews_nodes(&[
        json!({"user": {"login": "dependabot[bot]", "type": "Bot"},
        "state": "APPROVED", "submitted_at": "2026-12-01T10:00:00Z", "commit_id": "abc", "body": ""}),
    ]);
    let log = pr_record::review_events(rest.0["nodes"].as_array().unwrap(), "mara");
    assert!(!log[0].human);
}

/// The real week, all 111 merged pull requests: every number the overview
/// shows from them against what GitHub says (the REST reviews, read apart).
#[test]
fn the_whole_week_matches_github() {
    let w = week();
    let o = overview(&w, &w.closed, &w.open);
    println!("{}", serde_json::to_string(&o["review"]).unwrap());
    println!("{}", serde_json::to_string(&o["strip"]).unwrap());
    println!("{}", serde_json::to_string(&o["conditions"]).unwrap());
    println!("{}", serde_json::to_string(&o["failures"]).unwrap());
    println!("{}", serde_json::to_string(&o["missing"]).unwrap());
    // Merged: 111 by GitHub's merged_at in the 7 days; every one approved
    // by CoderHelm's reviewer alone, none by a person.
    assert_eq!(coverage(&o), (0, 111, 0, 0, 111));
    assert_eq!(truth(&w), (0, 111, 0));
    // No person reviewed any of them, so there is no first review by a
    // person: GitHub's code scanning bot commenting is not one (GraphQL
    // spells that bot without its [bot]).
    assert!(o["review"]["first_review_human"].is_null());
    // The first review by anyone but the author (CoderHelm's reviewer, here),
    // from ready to its submission: GitHub's own times give a median of 141
    // seconds and a p85 of 328 (the ready-for-review event, else the
    // creation, to the first review of any state).
    assert_eq!(
        o["review"]["first_review_any"],
        json!({"p50": 141, "p85": 328})
    );
    // Ready to merged over the same 111: p50, p85 and p95 from GitHub's times.
    assert_eq!(
        o["thresholds"]["cycle"],
        json!({"p50": 3708, "p85": 33007, "p95": 131540})
    );
    assert_eq!(o["review"]["depth"]["median_size"], 730);
    // Open: the fixture's eight open pull requests, none a draft counted
    // as ready, as GitHub lists them.
    let drafts = w.open.iter().filter(|n| n["isDraft"] == true).count();
    assert_eq!(o["open"].as_u64().unwrap() as usize, w.open.len() - drafts);
    assert_eq!(o["drafts"].as_u64().unwrap() as usize, drafts);
    let staged: u64 = o["strip"]
        .as_array()
        .unwrap()
        .iter()
        .map(|s| s["count"].as_u64().unwrap())
        .sum();
    assert_eq!(staged as usize, w.open.len());
}

/// The old query named a bot without its type: "github-advanced-security"
/// and "dependabot" read as people.
#[test]
fn the_old_spelling_counted_a_bot_as_a_person() {
    let w = week();
    let mut old = w.closed.clone();
    fn strip_types(v: &mut Value) {
        match v {
            Value::Object(m) => {
                m.remove("__typename");
                m.values_mut().for_each(strip_types);
            }
            Value::Array(a) => a.iter_mut().for_each(strip_types),
            _ => {}
        }
    }
    old.iter_mut().for_each(strip_types);
    let o_old = overview(&w, &old, &w.open);
    let o_new = overview(&w, &w.closed, &w.open);
    assert!(
        o_old["review"]["first_review_human"].is_object(),
        "a code scanning comment was a person's first review"
    );
    assert!(o_new["review"]["first_review_human"].is_null());
}

/// The REST list of reviews, turned into the search's two nodes, is what the
/// search itself gave: for every pull request of the week (open and merged),
/// each reviewer's latest review that took a side, and every review's state,
/// author and time.
#[test]
fn rest_reviews_are_what_the_search_gave() {
    let w = week();
    for n in w.closed.iter().chain(w.open.iter()) {
        let (all, latest) = pr_record::rest_reviews_nodes(&w.rest[&key(n)]);
        let side = |v: &Value| -> Vec<(String, String)> {
            let mut out: Vec<(String, String)> = v["nodes"]
                .as_array()
                .unwrap()
                .iter()
                .map(|r| {
                    let who = r["author"]["login"]
                        .as_str()
                        .unwrap()
                        .trim_end_matches("[bot]");
                    (who.to_string(), r["state"].as_str().unwrap().to_string())
                })
                .collect();
            out.sort();
            out
        };
        assert_eq!(
            side(&latest),
            side(&n["latestOpinionatedReviews"]),
            "{}",
            key(n)
        );
        assert_eq!(side(&all), side(&n["reviews"]), "{}", key(n));
    }
}
