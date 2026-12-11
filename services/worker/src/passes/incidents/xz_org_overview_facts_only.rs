//! xz. A leader opened the pull requests page to understand the state of
//! the org's pull requests and found only a list: no summary of what was
//! stuck, on whom, or whether that was usual. The overview above the list
//! answered that, then answered it in words only someone who knew "cycle
//! time" and "p85" could read. It now says where every pull request is in
//! plain words, and it is still the one place a page could rank people,
//! write a number nothing computed, or mix two teams' pull requests.
//!
//! Guarantees:
//! - no per-person ranking, count or duration is ever returned; a GitHub
//!   login appears only as the owner of one open pull request;
//! - the headline, the groups, the forgotten, the age chart and the list
//!   agree: every open pull request is in exactly one group, and they add up
//!   to the total;
//! - nothing a person reads says p50, p85, p95, cycle time, stage or scope;
//! - one team never sees another's data: every read is keyed by the
//!   session's team and the cache by the installation and the team;
//! - an org with no CoderHelm pull requests still gets the whole overview,
//!   and no share is given on fewer than 10.

use aws_sdk_dynamodb::types::AttributeValue;
use common::pr_history::{Backfill, History};
use common::pr_needs::Status;
use common::pr_overview::{self, Input, Open, Sla};
use common::pr_record::{self, Item, PrRecord, RequestEvent, ReviewEvent};
use common::pr_view::{self, Joins};
use serde_json::Value;
use std::collections::BTreeMap;
use std::collections::BTreeSet;

const NOW: i64 = 1_800_000_000;
const H: i64 = 3_600;
const D: i64 = 86_400;
const PEOPLE: [&str; 4] = ["octocat", "mara", "theo", "jun"];

fn item(team: &str, rec: &PrRecord) -> Item {
    let mut i = Item::new();
    i.insert("pk".into(), AttributeValue::S(team.into()));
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

fn src(path: &str) -> String {
    let root = concat!(env!("CARGO_MANIFEST_DIR"), "/..");
    std::fs::read_to_string(format!("{root}/{path}")).unwrap_or_else(|e| panic!("{path}: {e}"))
}

/// An open pull request by a person, waiting on a review by another.
fn open_pr(repo: &str, n: u64, author: &str, reviewer: &str, ready_ago: i64) -> PrRecord {
    let mut r = PrRecord::new(repo, n);
    r.known = true;
    r.title = format!("Show stock per warehouse, part {n}");
    r.author = author.into();
    r.created_at = NOW - ready_ago - H;
    r.ready_at = NOW - ready_ago;
    r.additions = 120;
    r.deletions = 30;
    r.requested = vec![reviewer.into()];
    r.request_log.push(RequestEvent {
        who: reviewer.into(),
        at: NOW - ready_ago,
        removed_at: 0,
    });
    r.last_author_action_at = NOW - ready_ago;
    r.people.insert(author.into(), vec!["author".into()]);
    r.people.insert(reviewer.into(), vec!["requested".into()]);
    r
}

/// A merged pull request by a person, reviewed by another.
fn merged(repo: &str, n: u64, author: &str, reviewer: &str, ready_ago: i64, took: i64) -> History {
    History {
        repo: repo.into(),
        number: n,
        title: format!("Cache the bestseller list, part {n}"),
        author: author.into(),
        author_type: if pr_record::is_coderhelm(author) {
            "coderhelm".to_string()
        } else {
            "person".into()
        },
        created_at: NOW - ready_ago - H,
        ready_at: NOW - ready_ago,
        first_human_review_at: NOW - ready_ago + took / 2,
        final_approval_at: NOW - ready_ago + took - H,
        merged: true,
        merged_at: NOW - ready_ago + took,
        closed_at: NOW - ready_ago + took,
        merged_by: author.into(),
        additions: 80,
        deletions: 20,
        coverage: "human_approved".into(),
        review_log: vec![ReviewEvent {
            who: reviewer.into(),
            state: "APPROVED".into(),
            at: NOW - ready_ago + took - H,
            human: true,
            ..Default::default()
        }],
        request_log: vec![RequestEvent {
            who: reviewer.into(),
            at: NOW - ready_ago,
            removed_at: 0,
        }],
        ..Default::default()
    }
}

struct World {
    open: Vec<Open>,
    hist: Vec<History>,
    backfill: Vec<Backfill>,
}

/// The bookstore's org: people's pull requests only, unless `coderhelm`.
fn world(team: &str, coderhelm: bool) -> World {
    let mut recs = Vec::new();
    for n in 0..24u64 {
        let author = PEOPLE[(n % 4) as usize];
        let reviewer = PEOPLE[((n + 1) % 4) as usize];
        let repo = ["acme/web", "acme/checkout", "acme/api"][(n % 3) as usize];
        let mut r = open_pr(repo, 100 + n, author, reviewer, (n as i64 + 1) * 9 * H);
        if n % 5 == 0 {
            r.conflict = Some(true);
        }
        recs.push(r);
    }
    if coderhelm {
        recs.push(open_pr("acme/web", 300, "coderhelm[bot]", "mara", 2 * D));
    }
    let items: Vec<Item> = recs.iter().map(|r| item(team, r)).collect();
    let rows = pr_view::rows(team, &items, &Joins::default(), None, NOW);
    let open = pr_view::records_of(team, &items)
        .into_iter()
        .filter_map(|rec| {
            let k = format!("{}#{}", rec.repo, rec.number);
            let row = rows.iter().find(|r| r.key == k)?.clone();
            Some(Open { rec, row })
        })
        .collect();
    let mut hist = Vec::new();
    for n in 0..60u64 {
        let author = PEOPLE[(n % 4) as usize];
        let reviewer = PEOPLE[((n + 2) % 4) as usize];
        let repo = ["acme/web", "acme/checkout", "acme/api"][(n % 3) as usize];
        hist.push(merged(
            repo,
            1 + n,
            author,
            reviewer,
            (n as i64 + 2) * D,
            (n as i64 % 7 + 1) * 6 * H,
        ));
    }
    let backfill = vec![Backfill {
        owner: "acme".into(),
        done: true,
        months_read: 14,
        repos: BTreeMap::from([
            ("acme/web".into(), 20),
            ("acme/checkout".into(), 20),
            ("acme/api".into(), 20),
        ]),
        ..Default::default()
    }];
    World {
        open,
        hist,
        backfill,
    }
}

fn overview(w: &World) -> Value {
    pr_overview::build(&Input {
        open: &w.open,
        hist: &w.hist,
        backfill: &w.backfill,
        org: Some("acme"),
        repo: None,
        sla: Sla::default(),
        now: NOW,
        main_ci: &[],
        alerts: &[],
        cleaned: &Default::default(),
    })
}

/// Every string and key in the answer, with its path.
fn strings(v: &Value, path: &str, out: &mut Vec<(String, String)>) {
    match v {
        Value::String(s) => out.push((path.to_string(), s.clone())),
        Value::Array(a) => a
            .iter()
            .enumerate()
            .for_each(|(i, x)| strings(x, &format!("{path}[{i}]"), out)),
        Value::Object(m) => {
            for (k, x) in m {
                out.push((format!("{path}.{k}#key"), k.clone()));
                strings(x, &format!("{path}.{k}"), out);
            }
        }
        _ => {}
    }
}

#[test]
fn no_person_is_ranked_counted_or_timed() {
    let o = overview(&world("TEAM#bookstore", true));
    let mut all = Vec::new();
    strings(&o, "", &mut all);
    let owner = |path: &str| {
        (path.starts_with(".groups[") || path.starts_with(".forgotten.prs["))
            && path.ends_with(".owner")
    };
    for (path, s) in &all {
        for p in PEOPLE {
            let named = s
                .to_ascii_lowercase()
                .split(|c: char| !c.is_ascii_alphanumeric() && c != '-')
                .any(|w| w == p);
            if named {
                // The only place: who has to act on one open pull request.
                assert!(owner(path), "{p} appears at {path}: {s}");
            }
        }
    }
}

#[test]
fn every_count_agrees_and_adds_up_to_the_total() {
    for coderhelm in [true, false] {
        let w = world("TEAM#bookstore", coderhelm);
        let o = overview(&w);
        assert!(pr_overview::counts_agree(&o), "{}", o["headline"]);
        assert_eq!(o["total"].as_u64().unwrap() as usize, w.open.len());
        // Each open pull request in exactly one group: the group of its
        // row's status, the one the list shows.
        let mut seen = BTreeSet::new();
        for g in o["groups"].as_array().unwrap() {
            let code = g["code"].as_str().unwrap();
            let n = w
                .open
                .iter()
                .filter(|x| x.row.status.as_deref() == Some(code))
                .count();
            assert_eq!(g["count"].as_u64().unwrap() as usize, n, "{code}");
            let st = Status::from_code(code).unwrap();
            if st != Status::Draft {
                assert_eq!(g["label"], st.label());
            }
            assert!(seen.insert(code.to_string()), "{code} twice");
            assert!(g["prs"].as_array().unwrap().len() <= pr_overview::SHOWN);
        }
        // The age chart's dots carry the same statuses.
        for d in o["ages"]["dots"].as_array().unwrap() {
            let row = &w
                .open
                .iter()
                .find(|x| x.row.key == d["key"].as_str().unwrap())
                .unwrap()
                .row;
            assert_eq!(d["status"].as_str(), row.status.as_deref());
        }
    }
}

#[test]
fn nothing_a_person_reads_is_jargon() {
    let o = overview(&world("TEAM#bookstore", true));
    let mut all = Vec::new();
    strings(&o, "", &mut all);
    for (path, s) in all.iter().filter(|(p, _)| !p.ends_with("#key")) {
        let low = s.to_ascii_lowercase();
        for w in [
            "p50",
            "p85",
            "p95",
            "cycle time",
            "stage",
            "scope",
            "percentile",
        ] {
            assert!(!low.contains(w), "{w} at {path}: {s}");
        }
    }
    assert!(!o["headline"]["text"].as_str().unwrap().is_empty());
}

#[test]
fn one_team_never_sees_another() {
    let mine = open_pr("acme/web", 1, "mara", "theo", D);
    let mut theirs = open_pr("acme/web", 2, "jun", "theo", D);
    theirs.title = "Another team's pull request".into();
    let items = vec![item("TEAM#a", &mine), item("TEAM#b", &theirs)];
    let recs = pr_view::records_of("TEAM#a", &items);
    assert_eq!(recs.len(), 1);
    let rows = pr_view::rows("TEAM#a", &items, &Joins::default(), None, NOW);
    let open: Vec<Open> = recs
        .into_iter()
        .map(|rec| {
            let row = rows
                .iter()
                .find(|r| r.number == rec.number)
                .unwrap()
                .clone();
            Open { rec, row }
        })
        .collect();
    let o = pr_overview::build(&Input {
        open: &open,
        hist: &[],
        backfill: &[],
        org: Some("acme"),
        repo: None,
        sla: Sla::default(),
        now: NOW,
        main_ci: &[],
        alerts: &[],
        cleaned: &Default::default(),
    });
    assert!(!o.to_string().contains("Another team's"));
    assert_eq!(o["total"], 1);

    // The route reads only the session's team, and the cache names the
    // installation and the team.
    // Compared without whitespace, so formatting never hides a read.
    let flat = |t: &str| t.chars().filter(|c| !c.is_whitespace()).collect::<String>();
    let r = flat(&src("gateway/src/routes/prs_overview.rs"));
    assert!(r.contains(&flat("let team_id = claims.team_id.as_str();")));
    assert!(r.contains(&flat("read_all(&state, team_id)")));
    assert!(r.contains(&flat("common::pr_overview_read::read(")));
    assert!(
        r.contains(&flat("read_key(installation_id,"))
            && r.contains(&flat("prs_overview#{team_id}#"))
    );
    // The shared reader (the page and the digest alike) keys every read by
    // the team.
    let reader = flat(&src("common/src/pr_overview_read.rs"));
    for read in [
        "pr_view::records_of(team_id, items)",
        "pr_history::all_since(t.dynamo, t.settings, team_id,",
        "items_under(t, team_id, pr_history::BACKFILL_PREFIX)",
        "items_under(t, team_id, crate::pr_ci::MAIN_PREFIX)",
        "items_under(t, team_id, crate::stale_prs::LOG_PREFIX)",
        "crate::pr_settings::load(t.dynamo, t.settings, team_id)",
        "items_under(t, team_id, sec::FINDING_PREFIX)",
        r#"if s(item, "team_id") != team_id {"#,
    ] {
        assert!(
            reader.contains(&flat(read)),
            "the overview's read {read} isn't keyed by the team"
        );
    }
    assert!(!r.contains(&flat("q.team")) && !r.contains(&flat("team: Option")));
    let perms = src("gateway/src/permissions.rs");
    let view = &perms[perms.find("\"prs::list_prs\"").expect("view list")..];
    assert!(
        view[..400].contains("\"prs_overview::get_overview\""),
        "the overview is under \"view\""
    );
    let teams = src("worker/src/passes/incidents/bm_teams_never_cross.rs");
    assert!(teams.contains("gateway/src/routes/prs_overview.rs::OVERVIEW"));
}

#[test]
fn an_org_with_no_coderhelm_pull_requests_gets_the_whole_overview() {
    let o = overview(&world("TEAM#bookstore", false));
    assert_eq!(o["total"], 24);
    assert!(
        o["ages"]["usual"].is_object(),
        "what is usual, from people's merges"
    );
    assert!(o["better"]["speed"]["text"]
        .as_str()
        .unwrap()
        .starts_with("Half of pull requests merge within"));
    assert_eq!(o["details"]["repos"].as_array().unwrap().len(), 3);
    assert!(o["details"]["reviewed"]["merged"].as_u64().unwrap() > 0);
    assert!(o["better"]["rate"]["coderhelm"].is_null());
}

#[test]
fn no_share_on_fewer_than_ten() {
    let w = world("TEAM#bookstore", true);
    let few = World {
        open: Vec::new(),
        hist: w
            .hist
            .into_iter()
            .take(3)
            .map(|mut h| {
                h.merged_at = NOW - H;
                h.closed_at = NOW - H;
                h
            })
            .collect(),
        backfill: w.backfill,
    };
    let o = overview(&few);
    assert!(o["better"]["rate"]["now"]["rate"].is_null());
    assert!(o["better"]["speed"].is_null());
    assert!(o["ages"]["usual"].is_null());
    assert_eq!(o["headline"]["text"], "No pull requests are open.");
}

#[test]
fn what_isnt_read_yet_is_named_never_estimated() {
    // Before the backfill finishes, the trends say so.
    let mut w = world("TEAM#bookstore", true);
    w.backfill[0].done = false;
    let o = overview(&w);
    assert_eq!(o["history_read"], false);
    assert!(o["better"]["open"].is_null());
    assert!(o["missing"]
        .as_array()
        .unwrap()
        .iter()
        .any(|m| m["path"] == "better"));
}
