//! For you's signals (invented data: acme/api, @mara, @theo, @jun, @dana-ortiz).

use super::*;
use crate::pr_record::{Check, CheckAttempt, Event, Review, ReviewEvent};
use crate::pr_view::{Author, NextOut};
use serde_json::json;

const NOW: i64 = 1_800_000_000;
const DAY: i64 = 86_400;

fn rec(repo: &str, n: u64, author: &str) -> PrRecord {
    let mut r = PrRecord::new(repo, n);
    r.known = true;
    r.title = format!("Orders change {n}");
    r.url = format!("https://github.com/{repo}/pull/{n}");
    r.author = author.into();
    r.status = "open".into();
    r.base_ref = "main".into();
    r.head_ref = format!("branch-{n}");
    r.head_sha = format!("abcdef{n}0000");
    r.checks_sha = r.head_sha.clone();
    r.created_at = NOW - 2 * 3600;
    r.updated_at = NOW - 3600;
    r.files = vec!["api/orders/model.py".into()];
    r
}

fn fail(r: &mut PrRecord, name: &str) {
    r.checks.insert(
        name.into(),
        Check {
            status: "completed".into(),
            conclusion: "failure".into(),
            at: NOW - 600,
        },
    );
}

fn row(repo: &str, n: u64, author: &str, state: &str, turn: &str) -> Row {
    Row {
        key: format!("{repo}#{n}"),
        org: "acme".into(),
        repo: repo.into(),
        number: n,
        title: format!("Orders change {n}"),
        url: format!("https://github.com/{repo}/pull/{n}"),
        author: Author {
            login: author.into(),
            coderhelm: author.ends_with("[bot]"),
        },
        for_person: None,
        draft: false,
        base: "main".into(),
        head: format!("branch-{n}"),
        created_at: rfc3339(NOW - 2 * 3600),
        updated_at: rfc3339(NOW - 3600),
        state: state.into(),
        state_label: state.replace('_', " "),
        status: Some("review".into()),
        ready_at: rfc3339(NOW - 2 * 3600),
        turn: turn.into(),
        next: NextOut {
            code: state.into(),
            text: format!("{state} sentence"),
            from: vec![],
            since: rfc3339(NOW - 3600),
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
        size: None,
        last_action: None,
        coderhelm: None,
        links: vec![],
        waiting_since: rfc3339(NOW - 3600),
        rank: (0, 0, 0),
        involves: vec![],
    }
}

/// acme/api turned red at NOW - 1h by #412, which theo wrote and mara merged.
struct World {
    recs: Vec<PrRecord>,
    rows: Vec<Row>,
    mains: Vec<MainCi>,
    repos: Vec<RepoFacts>,
    changed: BTreeMap<String, Changed>,
}

fn red_main(repo: &str, sha: &str, check: &str, at: i64) -> MainCi {
    let mut m = MainCi::new(repo);
    let ev = json!({"action": "completed", "repository": {"default_branch": "main"},
        "check_run": {"name": check, "head_sha": sha, "status": "completed", "conclusion": "failure",
                      "completed_at": rfc3339(at), "check_suite": {"head_branch": "main", "id": 1}}});
    assert!(m.apply_event("check_run", &ev, at));
    m
}

fn world() -> World {
    let mut merged = rec("acme/api", 412, "theo");
    merged.status = "merged".into();
    merged.merged_by = "mara".into();
    merged.closed_at = NOW - 3600 - 60;
    merged.head_sha = "b2b2b2b2".into();
    merged.merge_sha = "b2b2b2b2".into();
    merged.files = vec!["api/orders/model.py".into(), "api/orders/views.py".into()];
    World {
        recs: vec![merged],
        rows: vec![],
        mains: vec![red_main("acme/api", "b2b2b2b2", "test (api)", NOW - 3600)],
        repos: vec![RepoFacts {
            repo: "acme/api".into(),
            owners: vec!["dana-ortiz".into()],
            codeowners: Some("* @dana-ortiz\napi/orders/ @jun\n".into()),
        }],
        changed: BTreeMap::new(),
    }
}

#[allow(clippy::too_many_arguments)]
fn run<'a>(
    w: &'a World,
    login: &'a str,
    admin: bool,
    deploys: &'a [Deploy],
    alerts: &'a [Alert],
    risk: &'a [RiskTicket],
    blocked: &'a [BlockedMerge],
    held: Option<&'a HeldUpdate>,
    claims: &'a [ActClaim],
) -> Signals {
    compute(&Ctx {
        login,
        is_admin: admin,
        now: NOW,
        rows: &w.rows,
        records: &w.recs,
        mains: &w.mains,
        repos: &w.repos,
        deploys,
        worse: &[],
        alerts,
        sla: Sla::default(),
        risk,
        blocked,
        held_update: held,
        claims,
        changed: &w.changed,
    })
}

fn go(w: &World, login: &str) -> Signals {
    run(w, login, false, &[], &[], &[], &[], None, &[])
}

fn keys(v: &[Value]) -> Vec<String> {
    v.iter()
        .map(|i| i["key"].as_str().unwrap_or("").to_string())
        .collect()
}

// ── 1. Main is red ──────────────────────────────────────────────────────────

#[test]
fn main_red_is_shown_to_who_merged_it_who_wrote_it_the_owners_and_the_code_owners() {
    let w = world();
    for (login, words) in [
        ("mara", "Your merge of #412 started it"),
        ("theo", "which you wrote"),
        ("dana-ortiz", "You own acme/api"),
        ("jun", "code owner of api/orders"),
    ] {
        let s = go(&w, login);
        assert_eq!(keys(&s.fix), ["main_red:acme/api"], "{login}");
        let item = &s.fix[0];
        assert!(
            item["why"].as_str().unwrap().contains(words),
            "{login}: {item}"
        );
        assert_eq!(item["group"], "fix");
        assert_eq!(item["action"]["label"], "Open failing check");
        assert!(item["action"]["href"]
            .as_str()
            .unwrap()
            .contains("/commit/b2b2b2b2/checks"));
        assert!(offers(item, "fix") && offers(item, "revert"));
        assert!(item["title"]
            .as_str()
            .unwrap()
            .contains("test (api) failing after #412"));
    }
}

#[test]
fn main_red_is_hidden_from_everyone_else_who_gets_one_line_under_waiting() {
    let mut w = world();
    for n in [501, 502, 503] {
        let mut r = rec("acme/api", n, "kai");
        fail(&mut r, "test (api)");
        w.recs.push(r);
        w.rows
            .push(row("acme/api", n, "kai", "checks_failing", "you"));
    }
    // A fourth pull request of kai's fails something else: it isn't blocked.
    let mut other = rec("acme/api", 504, "kai");
    fail(&mut other, "lint");
    w.recs.push(other);
    w.rows
        .push(row("acme/api", 504, "kai", "checks_failing", "you"));
    let s = go(&w, "kai");
    assert!(
        s.fix.is_empty(),
        "kai is not shown the red-main task: {:?}",
        s.fix
    );
    assert_eq!(s.waiting_summary.len(), 1);
    assert_eq!(
        s.waiting_summary[0]["text"],
        "3 of your PRs wait on red main in acme/api"
    );
    assert_eq!(s.waiting_summary[0]["count"], 3);
    // Their own failing checks are main's, so no checks_failing task for
    // those three; the fourth is theirs.
    assert_eq!(keys(&s.returned), ["pr:acme/api#504"]);
    // A person with no part in it sees nothing at all.
    let nobody = go(&w, "lena");
    assert!(
        nobody.fix.is_empty() && nobody.waiting_summary.is_empty() && nobody.returned.is_empty()
    );
    // And a person the red concerns gets no summary line for it.
    assert!(go(&w, "mara").waiting_summary.is_empty());
}

#[test]
fn a_green_main_shows_nothing() {
    let mut w = world();
    let ok = json!({"action": "completed", "repository": {"default_branch": "main"},
        "check_run": {"name": "test (api)", "head_sha": "c3c3c3c3", "status": "completed", "conclusion": "success",
                      "completed_at": rfc3339(NOW - 600), "check_suite": {"head_branch": "main", "id": 2, "status": "completed"}}});
    w.mains[0].apply_event("check_run", &ok, NOW - 600);
    assert!(w.mains[0].red_now().is_none());
    assert!(go(&w, "mara").fix.is_empty());
}

#[test]
fn someone_is_on_it_when_a_revert_or_fix_pull_request_is_open_after_the_red() {
    let mut w = world();
    let mut revert = rec("acme/api", 415, "theo");
    revert.title = "Revert \"Orders change 412\"".into();
    revert.head_ref = "revert-412".into();
    revert.created_at = NOW - 1800;
    w.recs.push(revert);
    let s = go(&w, "mara");
    let item = &s.fix[0];
    assert_eq!(item["on_it"]["who"], "@theo");
    assert!(item["on_it"]["what"]
        .as_str()
        .unwrap()
        .contains("acme/api#415"));
    assert_eq!(item["action"]["label"], "Open @theo's fix");
    assert_eq!(
        item["action"]["href"],
        "https://github.com/acme/api/pull/415"
    );
    assert!(
        item["more"].as_array().unwrap().is_empty(),
        "no second fix while one is open"
    );
    // A pull request opened before the red is not a fix for it.
    w.recs.last_mut().unwrap().created_at = NOW - 2 * 3600;
    assert!(go(&w, "mara").fix[0]["on_it"].is_null());
}

#[test]
fn someone_is_on_it_when_coderhelm_was_already_asked() {
    let w = world();
    let claims = [ActClaim {
        key: "main_red:acme/api".into(),
        op: "fix".into(),
        by: "@mara".into(),
        at: NOW - 60,
        href: "/runs/detail?id=r1".into(),
        what: claim_words("fix").into(),
    }];
    let s = run(&w, "theo", false, &[], &[], &[], &[], None, &claims);
    let item = &s.fix[0];
    assert_eq!(item["on_it"]["who"], "CoderHelm");
    assert_eq!(item["action"]["label"], "Open CoderHelm's fix");
    assert!(!offers(item, "fix"), "asked once, not twice");
    // The claim is about that item only.
    assert!(go(&w, "theo").fix[0]["on_it"].is_null());
}

#[test]
fn a_revert_is_offered_only_when_the_change_that_started_it_is_known() {
    let mut w = world();
    w.recs.clear();
    let s = go(&w, "dana-ortiz");
    assert_eq!(keys(&s.fix), ["main_red:acme/api"]);
    assert!(offers(&s.fix[0], "fix") && !offers(&s.fix[0], "revert"));
}

// ── 2, 3. Checks failed, flaky ──────────────────────────────────────────────

#[test]
fn checks_failed_after_your_push_is_yours_and_only_yours() {
    let mut w = World {
        mains: vec![],
        ..world()
    };
    let mut r = rec("acme/web", 77, "mara");
    fail(&mut r, "e2e/cart");
    w.recs.push(r);
    w.rows
        .push(row("acme/web", 77, "mara", "checks_failing", "you"));
    let s = go(&w, "mara");
    assert_eq!(keys(&s.returned), ["pr:acme/web#77"]);
    let item = &s.returned[0];
    assert_eq!(item["kind"], "checks_failing");
    assert!(item["why"]
        .as_str()
        .unwrap()
        .contains("e2e/cart failed on abcdef7"));
    assert!(s.claimed.contains("pr:acme/web#77"));
    assert!(go(&w, "theo").returned.is_empty());
    assert!(go(&w, "dana-ortiz").returned.is_empty());
}

#[test]
fn a_flaky_failure_is_a_muted_note_never_a_task() {
    let mut w = World {
        mains: vec![],
        ..world()
    };
    let mut r = rec("acme/web", 78, "mara");
    for (conclusion, at) in [("failure", NOW - 900), ("success", NOW - 600)] {
        r.check_attempts.push(CheckAttempt {
            name: "e2e/cart".into(),
            sha: r.head_sha.clone(),
            conclusion: conclusion.into(),
            at,
        });
    }
    w.recs.push(r);
    // Waiting on a reviewer now: the row is under Waiting on others.
    w.rows
        .push(row("acme/web", 78, "mara", "needs_review", "theo"));
    let s = go(&w, "mara");
    assert!(s.returned.is_empty() && s.fix.is_empty());
    let notes = &s.notes["pr:acme/web#78"];
    assert_eq!(notes.len(), 1);
    assert_eq!(
        notes[0]["text"],
        "e2e/cart failed then passed on retry; known flaky"
    );
    // Nobody else gets the note.
    assert!(go(&w, "theo").notes.is_empty());
    // A flaky check that still fails is not a task either.
    w.recs.last_mut().unwrap().checks.insert(
        "e2e/cart".into(),
        Check {
            status: "completed".into(),
            conclusion: "failure".into(),
            at: NOW,
        },
    );
    *w.rows.last_mut().unwrap() = row("acme/web", 78, "mara", "checks_failing", "you");
    assert!(go(&w, "mara").returned.is_empty());
}

#[test]
fn checks_failing_on_a_coderhelm_pull_request_can_be_given_to_coderhelm() {
    let mut w = World {
        mains: vec![],
        ..world()
    };
    let mut r = rec("acme/web", 79, "coderhelm[bot]");
    fail(&mut r, "unit");
    w.recs.push(r);
    let mut rw = row("acme/web", 79, "coderhelm[bot]", "checks_failing", "you");
    rw.for_person = Some("mara".into());
    w.rows.push(rw);
    let s = go(&w, "mara");
    assert_eq!(keys(&s.returned), ["pr:acme/web#79"]);
    assert!(offers(&s.returned[0], "fix"));
    assert!(go(&w, "theo").returned.is_empty());
}

#[test]
fn a_check_only_something_outside_turns_green_says_what_and_offers_no_fix() {
    let mut w = World {
        mains: vec![],
        ..world()
    };
    let mut r = rec("acme/web", 79, "coderhelm[bot]");
    fail(&mut r, "e2e / tabs");
    w.recs.push(r);
    let mut rw = row("acme/web", 79, "coderhelm[bot]", "checks_failing", "you");
    rw.for_person = Some("mara".into());
    rw.next.code = crate::outside_cause::CODE.into();
    rw.next.text = "`E2E` waits on a change outside this repository: keep the cache key.".into();
    assert_eq!(
        crate::foryou::pr_group(&rw, "mara"),
        Some(crate::foryou::PrGroup::Returned)
    );
    w.rows.push(rw);
    let s = go(&w, "mara");
    assert_eq!(keys(&s.returned), ["pr:acme/web#79"]);
    let item = &s.returned[0];
    assert!(item["why"].as_str().unwrap().contains("keep the cache key"));
    assert!(!offers(item, "fix"), "no code change fixes it");
}

// ── 4. Merge main ───────────────────────────────────────────────────────────

#[test]
fn a_conflict_with_main_names_the_files_and_belongs_to_the_author() {
    let mut w = World {
        mains: vec![],
        ..world()
    };
    let mut r = rec("acme/web", 80, "mara");
    r.conflict = Some(true);
    r.drift_files = vec!["web/src/cart.tsx".into(), "web/src/total.ts".into()];
    w.recs.push(r);
    w.rows.push(row("acme/web", 80, "mara", "conflicts", "you"));
    let s = go(&w, "mara");
    let item = &s.returned[0];
    assert_eq!(item["kind"], "needs_merge_main");
    assert_eq!(
        item["files"],
        json!(["web/src/cart.tsx", "web/src/total.ts"])
    );
    assert!(item["why"]
        .as_str()
        .unwrap()
        .contains("web/src/cart.tsx, web/src/total.ts"));
    assert!(go(&w, "theo").returned.is_empty());
}

#[test]
fn far_behind_with_files_changed_under_it_asks_for_a_merge_of_main() {
    let mut w = World {
        mains: vec![],
        ..world()
    };
    let mut r = rec("acme/web", 81, "mara");
    r.drift_behind = 14;
    r.drift_overlap = 2;
    r.drift_files = vec!["web/src/cart.tsx".into()];
    w.recs.push(r);
    w.rows
        .push(row("acme/web", 81, "mara", "needs_review", "theo"));
    let s = go(&w, "mara");
    assert_eq!(s.returned[0]["kind"], "needs_merge_main");
    assert!(s.returned[0]["why"]
        .as_str()
        .unwrap()
        .contains("14 commits"));
    // Behind with nothing of its own under it is not a task.
    w.recs.last_mut().unwrap().drift_files.clear();
    assert!(go(&w, "mara").returned.is_empty());
}

// ── 5, 6. Merge, dismissed approval ─────────────────────────────────────────

#[test]
fn approved_and_green_needs_the_authors_merge_and_nobody_elses() {
    let mut w = World {
        mains: vec![],
        ..world()
    };
    w.recs.push(rec("acme/web", 82, "mara"));
    w.rows
        .push(row("acme/web", 82, "mara", "ready_to_merge", "you"));
    let s = go(&w, "mara");
    assert_eq!(s.returned[0]["kind"], "ready_to_merge");
    assert_eq!(s.returned[0]["more"][0]["label"], "Merge");
    assert!(offers(&s.returned[0], "merge"));
    assert!(go(&w, "theo").returned.is_empty());
}

#[test]
fn a_dismissed_approval_says_who_approves_again() {
    let mut w = World {
        mains: vec![],
        ..world()
    };
    let mut r = rec("acme/web", 83, "mara");
    for (state, at) in [("APPROVED", NOW - 7200), ("DISMISSED", NOW - 3000)] {
        r.review_log.push(ReviewEvent {
            who: "theo".into(),
            state: state.into(),
            sha: "x".into(),
            at,
            human: true,
            has_body: false,
        });
    }
    w.recs.push(r);
    let mut rw = row("acme/web", 83, "mara", "needs_review", "theo");
    rw.reviews.required = 1;
    w.rows.push(rw);
    let s = go(&w, "mara");
    assert_eq!(s.returned[0]["kind"], "approval_dismissed");
    assert!(s.returned[0]["why"]
        .as_str()
        .unwrap()
        .contains("@theo needs to approve again"));
    assert!(go(&w, "jun").returned.is_empty());
}

// ── 7. Re-review ────────────────────────────────────────────────────────────

#[test]
fn a_re_review_goes_to_the_reviewer_with_what_changed_since_they_looked() {
    let mut w = World {
        mains: vec![],
        ..world()
    };
    let mut r = rec("acme/web", 84, "mara");
    r.reviews.insert(
        "theo".into(),
        Review {
            state: "APPROVED".into(),
            sha: "old0000".into(),
            at: NOW - 5000,
        },
    );
    r.last_author_action_at = NOW - 900;
    for at in [NOW - 2000, NOW - 900] {
        r.events.push(Event {
            at,
            actor: "mara".into(),
            kind: "pushed".into(),
            text: "pushed".into(),
            run_id: String::new(),
        });
    }
    w.recs.push(r);
    w.rows.push(row("acme/web", 84, "mara", "re_review", "you"));
    w.changed.insert(
        "acme/web#84".into(),
        Changed {
            commits: 3,
            files: vec!["web/src/cart.tsx".into()],
        },
    );
    let s = go(&w, "theo");
    let item = &s.reviews[0];
    assert_eq!(item["kind"], "re_review");
    assert_eq!(item["changed"]["commits"], 3);
    assert_eq!(item["changed"]["files"], json!(["web/src/cart.tsx"]));
    assert!(item["why"]
        .as_str()
        .unwrap()
        .contains("pushed 3 commits since you approved"));
    // The author and a person who never reviewed it see nothing.
    assert!(go(&w, "mara").reviews.is_empty());
    assert!(go(&w, "jun").reviews.is_empty());
    // Their review is still on the head: nothing to look at again.
    let last = w.recs.last_mut().unwrap();
    last.reviews.get_mut("theo").unwrap().sha = last.head_sha.clone();
    assert!(go(&w, "theo").reviews.is_empty());
}

// ── 8. Failed deploy ────────────────────────────────────────────────────────

#[test]
fn a_failed_deploy_is_shown_to_the_people_who_merged_into_it_until_a_later_one_succeeds() {
    let w = World {
        mains: vec![],
        ..world()
    };
    let failed = Deploy {
        repo: "acme/api".into(),
        env: "production".into(),
        env_class: "production".into(),
        outcome: "failed".into(),
        head_sha: "b2b2b2b2".into(),
        run_id: 9001,
        at: NOW - 3000,
    };
    let s = run(
        &w,
        "mara",
        false,
        std::slice::from_ref(&failed),
        &[],
        &[],
        &[],
        None,
        &[],
    );
    assert_eq!(keys(&s.fix), ["deploy:acme/api:9001"]);
    assert!(s.fix[0]["title"]
        .as_str()
        .unwrap()
        .contains("production failed after your merge of #412"));
    assert!(offers(&s.fix[0], "revert"));
    assert!(
        run(
            &w,
            "theo",
            false,
            std::slice::from_ref(&failed),
            &[],
            &[],
            &[],
            None,
            &[]
        )
        .fix
        .len()
            == 1
    );
    assert!(run(
        &w,
        "jun",
        false,
        std::slice::from_ref(&failed),
        &[],
        &[],
        &[],
        None,
        &[]
    )
    .fix
    .is_empty());
    let fixed = Deploy {
        outcome: "succeeded".into(),
        run_id: 9002,
        at: NOW - 600,
        ..failed.clone()
    };
    assert!(run(
        &w,
        "mara",
        false,
        &[failed, fixed],
        &[],
        &[],
        &[],
        None,
        &[]
    )
    .fix
    .is_empty());
}

// ── 9. Security past its deadline ───────────────────────────────────────────

#[test]
fn a_security_alert_past_its_deadline_goes_to_the_repository_owners() {
    let w = World {
        mains: vec![],
        ..world()
    };
    let alerts = [Alert {
        repo: "acme/api".into(),
        id: "17".into(),
        severity: "critical".into(),
        age_secs: 9 * DAY,
        has_pr: false,
    }];
    let s = run(&w, "dana-ortiz", false, &[], &alerts, &[], &[], None, &[]);
    assert_eq!(keys(&s.fix), ["security:acme/api:17"]);
    assert!(s.fix[0]["why"]
        .as_str()
        .unwrap()
        .contains("Open 9 days; the deadline is 7 days"));
    assert!(run(&w, "mara", false, &[], &alerts, &[], &[], None, &[])
        .fix
        .is_empty());
    let young = [Alert {
        age_secs: 2 * DAY,
        ..alerts[0].clone()
    }];
    assert!(
        run(&w, "dana-ortiz", false, &[], &young, &[], &[], None, &[])
            .fix
            .is_empty()
    );
}

#[test]
fn a_dependabot_pull_request_past_its_deadline_goes_to_the_owner_and_who_it_waits_on() {
    let mut w = World {
        mains: vec![],
        ..world()
    };
    let mut r = rec("acme/api", 90, "dependabot[bot]");
    r.category = "security".into();
    r.severity = "high".into();
    r.created_at = NOW - 40 * DAY;
    w.recs.push(r);
    let mut rw = row("acme/api", 90, "dependabot[bot]", "needs_review", "you");
    rw.state = "needs_review".into();
    w.rows.push(rw);
    for login in ["dana-ortiz", "mara"] {
        let s = go(&w, login);
        assert_eq!(keys(&s.fix), ["pr:acme/api#90"], "{login}");
        assert!(s.claimed.contains("pr:acme/api#90"));
    }
    // Waiting on someone else, and not an owner: not shown.
    w.rows[0].turn = "theo".into();
    assert!(go(&w, "mara").fix.is_empty());
    assert_eq!(keys(&go(&w, "dana-ortiz").fix), ["pr:acme/api#90"]);
}

// ── 10. Sprint risk ─────────────────────────────────────────────────────────

#[test]
fn a_ticket_with_no_pull_request_in_the_last_two_days_offers_give_to_coderhelm() {
    let w = World {
        mains: vec![],
        ..world()
    };
    let t = |key: &str, secs: i64, category: &str, fit: &str| RiskTicket {
        key: key.into(),
        title: "Order totals".into(),
        url: format!("https://acme.atlassian.net/browse/{key}"),
        category: category.into(),
        secs_left: secs,
        fit: fit.into(),
    };
    let risk = [
        t("BOOK-12", DAY + 3600, "new", "good"),
        t("BOOK-13", DAY, "new", "not"),
        t("BOOK-14", 5 * DAY, "new", "good"),
        t("BOOK-15", DAY, "indeterminate", "good"),
    ];
    let s = run(&w, "mara", false, &[], &[], &risk, &[], None, &[]);
    assert_eq!(
        keys(&s.fix),
        ["sprint:BOOK-12", "sprint:BOOK-13", "sprint:BOOK-15"]
    );
    let by = |k: &str| {
        s.fix
            .iter()
            .find(|i| i["key"] == format!("sprint:{k}"))
            .unwrap()
    };
    assert_eq!(by("BOOK-12")["action"]["label"], "Give to CoderHelm");
    assert!(by("BOOK-12")["why"]
        .as_str()
        .unwrap()
        .contains("ends in 2 days"));
    assert_eq!(by("BOOK-13")["action"]["label"], "Open ticket");
    assert_eq!(by("BOOK-15")["action"]["label"], "Open ticket");
}

#[test]
fn a_ticket_that_has_a_pull_request_is_not_at_risk() {
    let mut w = World {
        mains: vec![],
        ..world()
    };
    let mut rw = row("acme/web", 91, "mara", "needs_review", "theo");
    rw.title = "BOOK-12 Order totals".into();
    w.rows.push(rw);
    let risk = [RiskTicket {
        key: "BOOK-12".into(),
        category: "new".into(),
        secs_left: DAY,
        fit: "good".into(),
        ..Default::default()
    }];
    assert!(run(&w, "mara", false, &[], &[], &risk, &[], None, &[])
        .fix
        .is_empty());
}

// ── 12. Admins only ─────────────────────────────────────────────────────────

#[test]
fn held_updates_and_blocked_merges_are_for_admins_only() {
    let w = World {
        mains: vec![],
        ..world()
    };
    let held = HeldUpdate {
        version: "1.42.0".into(),
        why: "It changes permissions, so an admin confirms it first.".into(),
        since: NOW - 3600,
    };
    let blocked = [BlockedMerge {
        repo: "acme/web".into(),
        number: 92,
        title: "Orders change 92".into(),
        url: "https://github.com/acme/web/pull/92".into(),
        reason:
            "GitHub reports the merge BLOCKED: the branch's rules still need 1 approval of abcdef9."
                .into(),
        since: NOW - 7200,
    }];
    let a = run(
        &w,
        "dana-ortiz",
        true,
        &[],
        &[],
        &[],
        &blocked,
        Some(&held),
        &[],
    );
    assert_eq!(keys(&a.asks), ["blocked:acme/web#92", "update:1.42.0"]);
    assert!(a.asks.iter().all(|i| i["admin"] == true));
    assert!(a.asks[0]["why"]
        .as_str()
        .unwrap()
        .contains("still need 1 approval"));
    let m = run(&w, "mara", false, &[], &[], &[], &blocked, Some(&held), &[]);
    assert!(m.asks.is_empty());
}

#[test]
fn the_updater_says_an_update_is_held_only_while_it_waits_in_review() {
    let held = json!({"pending": {"status": "review", "version": "1.42.0", "hold": "It adds a role.", "started_at": "2026-12-05T10:00:00Z"}});
    let u = held_update_of(&held, NOW).unwrap();
    assert_eq!(
        (u.version.as_str(), u.why.as_str()),
        ("1.42.0", "It adds a role.")
    );
    assert!(held_update_of(
        &json!({"pending": {"status": "applied", "version": "1.42.0"}}),
        NOW
    )
    .is_none());
    assert!(held_update_of(&json!({}), NOW).is_none());
}

#[test]
fn a_blocked_merge_reads_the_standing_the_watch_stored() {
    use crate::merge_standing::Standing;
    use crate::own_push::Blocked;
    use crate::pr_view::RunJoin;
    let mut r = rec("acme/web", 92, "coderhelm[bot]");
    r.coderhelm.run_id = "run-1".into();
    let s = Standing {
        code: "repo_requires_person_review".into(),
        text: "t".into(),
        next: "n".into(),
        needs_person: true,
        link: String::new(),
        approvals: 0,
        blocked_why: Some(Blocked::Approvals { needed: 1 }),
        file: String::new(),
        outside: None,
        ended: false,
    };
    let runs = std::collections::HashMap::from([(
        "run-1".to_string(),
        RunJoin {
            run_id: "run-1".into(),
            standing: Some(s),
            ..Default::default()
        },
    )]);
    let list = blocked_merges(&[r], &runs);
    assert_eq!(list.len(), 1);
    assert!(
        list[0]
            .reason
            .starts_with("GitHub reports the merge BLOCKED"),
        "{}",
        list[0].reason
    );
}

// ── The act route reads the item again ──────────────────────────────────────

#[test]
fn an_item_is_found_again_only_among_the_viewers_own_signals() {
    let w = world();
    let mine = go(&w, "mara");
    assert!(find(&mine, "main_red:acme/api").is_some());
    let other = go(&w, "lena");
    assert!(find(&other, "main_red:acme/api").is_none());
    assert!(offers(find(&mine, "main_red:acme/api").unwrap(), "revert"));
    assert!(!offers(find(&mine, "main_red:acme/api").unwrap(), "merge"));
}

#[test]
fn the_area_is_the_deepest_folder_the_files_share() {
    assert_eq!(
        area_of(&["api/orders/model.py".into(), "api/orders/views.py".into()]),
        "api/orders"
    );
    assert_eq!(
        area_of(&["api/orders/model.py".into(), "api/users/x.py".into()]),
        "api"
    );
    assert_eq!(area_of(&["README.md".into()]), "the repository");
    assert_eq!(area_of(&[]), "the repository");
}

#[test]
fn a_preview_or_staging_deploy_is_not_a_signal() {
    let w = World {
        mains: vec![],
        ..world()
    };
    for class in ["preview", "staging", "other"] {
        let d = Deploy {
            repo: "acme/api".into(),
            env: "pr-412".into(),
            env_class: class.into(),
            outcome: "failed".into(),
            head_sha: "b2b2b2b2".into(),
            run_id: 7,
            at: NOW - 600,
        };
        assert!(
            run(&w, "mara", false, &[d], &[], &[], &[], None, &[])
                .fix
                .is_empty(),
            "{class}"
        );
    }
}

#[test]
fn a_revert_is_offered_only_for_the_pull_request_whose_commit_is_the_red_head() {
    let mut w = world();
    // The red head is some other commit than the merge of #412.
    w.recs[0].head_sha = "1111111".into();
    w.recs[0].merge_sha = "2222222".into();
    let s = go(&w, "mara");
    assert_eq!(
        keys(&s.fix),
        ["main_red:acme/api"],
        "still shown: it was the last merge"
    );
    assert!(offers(&s.fix[0], "fix") && !offers(&s.fix[0], "revert"));
    // A squash merge: the merge commit is the red head.
    w.recs[0].merge_sha = "b2b2b2b2".into();
    assert!(offers(&go(&w, "mara").fix[0], "revert"));
}

#[test]
fn a_claim_for_another_op_is_not_someone_on_it() {
    let mut w = World {
        mains: vec![],
        ..world()
    };
    w.recs.push(rec("acme/web", 82, "mara"));
    w.rows
        .push(row("acme/web", 82, "mara", "ready_to_merge", "you"));
    let fix_claim = [ActClaim {
        key: "pr:acme/web#82".into(),
        op: "fix".into(),
        by: "@mara".into(),
        at: NOW - 60,
        href: "/runs".into(),
        what: claim_words("fix").into(),
    }];
    let s = run(&w, "mara", false, &[], &[], &[], &[], None, &fix_claim);
    assert!(s.returned[0]["on_it"].is_null());
    assert!(offers(&s.returned[0], "merge"));
}

#[test]
fn a_pull_request_one_signal_carries_is_not_carried_again_by_the_security_signal() {
    let mut w = World {
        mains: vec![],
        ..world()
    };
    let mut r = rec("acme/api", 95, "dana-ortiz");
    r.category = "security".into();
    r.severity = "high".into();
    r.created_at = NOW - 40 * DAY;
    r.conflict = Some(true);
    w.recs.push(r);
    w.rows
        .push(row("acme/api", 95, "dana-ortiz", "conflicts", "you"));
    let s = go(&w, "dana-ortiz");
    assert_eq!(keys(&s.returned), ["pr:acme/api#95"]);
    assert!(s.fix.is_empty(), "{:?}", s.fix);
}

#[test]
fn a_change_that_made_something_worse_goes_to_who_merged_it_with_a_fix_and_a_revert() {
    let w = world();
    let mut n = Notice {
        repo: "acme/api".into(),
        pr: 412,
        title: "Totals with tax".into(),
        url: "https://github.com/acme/api/pull/412".into(),
        merge_sha: "b2b2b2b2".into(),
        base_branch: "main".into(),
        merged_by: "mara".into(),
        author: "lena".into(),
        run_id: String::new(),
        why: "1 new error in `/ecs/api` that the same hours of earlier days didn't have.".into(),
        at: NOW - 600,
    };
    let of = |n: &Notice, login: &str| {
        let worse = std::slice::from_ref(n);
        let mut out = Signals::default();
        worse_changes(
            &Ctx {
                login,
                is_admin: false,
                now: NOW,
                rows: &w.rows,
                records: &w.recs,
                mains: &w.mains,
                repos: &w.repos,
                deploys: &[],
                worse,
                alerts: &[],
                sla: Sla::default(),
                risk: &[],
                blocked: &[],
                held_update: None,
                claims: &[],
                changed: &w.changed,
            },
            &mut out,
        );
        out.fix
    };
    let got = of(&n, "mara");
    assert_eq!(got.len(), 1);
    assert_eq!(got[0]["kind"], "change_worse");
    assert_eq!(
        got[0]["title"],
        "Something got worse after #412 was deployed"
    );
    assert!(!got[0]["why"].as_str().unwrap().contains('`'));
    let ops: Vec<&str> = got[0]["more"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|m| m["op"].as_str())
        .collect();
    assert_eq!(ops, ["fix", "revert"]);
    // Its author isn't asked when somebody else merged it, and is when a bot did.
    assert!(of(&n, "lena").is_empty());
    n.merged_by = "merge-queue[bot]".into();
    assert_eq!(of(&n, "lena").len(), 1);
    // It leaves the page after a few days.
    n.at = NOW - after_deploy::WORSE_KEEP_SECS - 1;
    assert!(of(&n, "lena").is_empty());
}
