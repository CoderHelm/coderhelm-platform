//! Give the sprint to CoderHelm: the order, the skips, the recommendation,
//! and the queue that gives one ticket after another. Invented data: team
//! Acme, ACME tickets, Dana as the person who gives them.

use super::*;

const TEAM: &str = "TEAM#acme";
const T0: i64 = 1_790_000_000;

fn fit(band: Band, why: &[&str], missing: &[&str]) -> Fit {
    Fit {
        band,
        label: band.label(),
        kind: "story".into(),
        why: why.iter().map(|s| s.to_string()).collect(),
        missing: missing.iter().map(|s| s.to_string()).collect(),
        excluded: None,
    }
}

/// A ticket of Dana's that can be given, a good fit with its plan written.
fn cand(key: &str, wave: usize, priority: &str, pos: usize) -> Candidate {
    Candidate {
        key: key.into(),
        title: format!("Invented work for {key}"),
        stage: "ready".into(),
        mine: true,
        repos: vec!["acme/web".into()],
        priority: priority.into(),
        wave: Some(wave),
        pos,
        runs_where: "CoderHelm cloud".into(),
        fit: Some(fit(
            Band::Good,
            &["Acceptance criteria are written", "Small: 2 points"],
            &[],
        )),
        criteria: 3,
        description_len: 400,
        tests: Some(true),
        plan_written: true,
        words: "Order history page".into(),
        ..Candidate::default()
    }
}

#[test]
fn the_order_is_the_waves_then_priority_and_skipped_tickets_come_last() {
    let mut done = cand("ACME-401", 0, "High", 0);
    done.stage = "merged".into();
    let rows = preview(&[
        cand("ACME-410", 1, "Highest", 1),
        cand("ACME-411", 0, "Low", 2),
        cand("ACME-412", 0, "High", 3),
        done,
        cand("ACME-413", 0, "High", 4),
    ]);
    let keys: Vec<(&str, usize)> = rows.iter().map(|r| (r.key.as_str(), r.place)).collect();
    // Wave 0 first (High before Low, then their place), then wave 1, then
    // what can't be given, with no place.
    assert_eq!(
        keys,
        vec![
            ("ACME-412", 1),
            ("ACME-413", 2),
            ("ACME-411", 3),
            ("ACME-410", 4),
            ("ACME-401", 0)
        ]
    );
    assert_eq!(rows[4].skip.as_deref(), Some("Already done"));
}

#[test]
fn each_skip_says_why() {
    let mut coderhelm = cand("ACME-420", 0, "", 0);
    coderhelm.coderhelm_has = true;
    let mut theirs = cand("ACME-421", 0, "", 1);
    theirs.mine = false;
    theirs.assignee_name = "Ravi Shah".into();
    let mut nobody = cand("ACME-422", 0, "", 2);
    nobody.mine = false;
    let mut decide = cand("ACME-423", 0, "", 3);
    decide.decision = Some("its plan waits for your OK".into());
    let mut norepo = cand("ACME-424", 0, "", 4);
    norepo.repos.clear();
    let said: Vec<Option<String>> = [coderhelm, theirs, nobody, decide, norepo]
        .iter()
        .map(skip_reason)
        .collect();
    assert_eq!(
        said,
        vec![
            Some("CoderHelm already has it".into()),
            Some("Ravi Shah has it. Only its assignee can give it".into()),
            Some("Nobody is assigned. Assign it to yourself in Jira to give it".into()),
            Some("Needs a decision first: its plan waits for your OK".into()),
            Some("No repository: add a repository label so CoderHelm knows where it goes".into()),
        ]
    );
    // A skipped ticket is never ticked, and a confirm that names it is refused.
    let rows = preview(&[cand("ACME-425", 0, "", 0), {
        let mut c = cand("ACME-426", 0, "", 1);
        c.coderhelm_has = true;
        c
    }]);
    assert!(rows.iter().all(|r| r.skip.is_none() || !r.ticked));
    assert_eq!(
        chosen(&rows, &["ACME-426".into()]).unwrap_err(),
        "ACME-426 can't be given: CoderHelm already has it."
    );
    assert_eq!(
        chosen(&rows, &["ACME-999".into()]).unwrap_err(),
        "ACME-999 isn't in this sprint."
    );
    assert_eq!(
        chosen(&rows, &[]).unwrap_err(),
        "Tick at least one ticket to give."
    );
}

#[test]
fn the_recommendation_gives_one_line_either_way_and_ticks_what_it_recommends() {
    let good = cand("ACME-430", 0, "High", 0);
    let mut history = cand("ACME-431", 0, "High", 1);
    history.fit = Some(fit(Band::Maybe, &[], &["No estimate"]));
    history.similar_merged = 3;
    let mut person = cand("ACME-432", 0, "High", 2);
    person.for_person = Some("it asks which plan tier gets the feature, a product call".into());
    let mut payments = cand("ACME-433", 0, "High", 3);
    payments.words = "Refund a partial payment".into();
    payments.tests = Some(false);
    let mut vague = cand("ACME-434", 0, "High", 4);
    vague.criteria = 0;
    vague.description_len = 40;
    vague.plan_written = false;
    vague.fit = Some(fit(Band::Maybe, &[], &["No acceptance criteria"]));
    let mut failed = cand("ACME-435", 0, "High", 5);
    failed.similar_failed = 3;
    failed.similar_merged = 1;
    let mut wide = cand("ACME-436", 0, "High", 6);
    wide.touches = vec![
        "Checkout journey".into(),
        "Orders API".into(),
        "Search".into(),
        "Accounts".into(),
    ];
    wide.words = "Rename the customer id".into();
    let rows = preview(&[good, history, person, payments, vague, failed, wide]);
    let said: Vec<(&str, bool, &str)> = rows
        .iter()
        .map(|r| (r.key.as_str(), r.ticked, r.reason.as_str()))
        .collect();
    assert_eq!(
        said,
        vec![
            ("ACME-430", true, "Clear plan and small scope"),
            (
                "ACME-431",
                true,
                "Its plan is written, and 3 similar tickets in acme/web merged cleanly before"
            ),
            (
                "ACME-432",
                false,
                "Better for a person: It asks which plan tier gets the feature, a product call"
            ),
            (
                "ACME-433",
                false,
                "Touches payment code and its repository has no tests CoderHelm can run"
            ),
            (
                "ACME-434",
                false,
                "Too vague: no acceptance criteria and a short description"
            ),
            (
                "ACME-435",
                false,
                "Similar tickets didn't go well before: 3 of 4 in acme/web failed"
            ),
            (
                "ACME-436",
                false,
                "Reaches 4 parts of the app (Checkout journey, Orders API, Search): split it first"
            ),
        ]
    );
    // A payments ticket whose repository has tests is CoderHelm's again.
    let mut tested = cand("ACME-437", 0, "", 0);
    tested.words = "Refund a partial payment".into();
    assert!(recommend(&tested).0);
    // Navigator's readiness verdict, when it has one, is the answer.
    let mut verdict = cand("ACME-438", 0, "", 0);
    verdict.readiness = Some((
        false,
        "too big: split it into the two screens it names".into(),
    ));
    assert_eq!(
        recommend(&verdict),
        (
            false,
            "Too big: split it into the two screens it names".to_string()
        )
    );
    // The same inputs, the same answer.
    assert_eq!(recommend(&tested), recommend(&tested));
    // The pre-ticked set is exactly the recommended set.
    let ticked: Vec<String> = rows
        .iter()
        .filter(|r| r.ticked)
        .map(|r| r.key.clone())
        .collect();
    assert_eq!(ticked, vec!["ACME-430", "ACME-431"]);
    assert_eq!(
        chosen(&rows, &ticked).unwrap(),
        vec![
            (
                "ACME-430".to_string(),
                "Invented work for ACME-430".to_string()
            ),
            (
                "ACME-431".to_string(),
                "Invented work for ACME-431".to_string()
            ),
        ]
    );
}

// ── The queue ──────────────────────────────────────────────────────────────

fn keys(k: &[&str]) -> Vec<String> {
    k.iter().map(|s| s.to_string()).collect()
}

fn queue(k: &[&str], parallel: u8) -> Queue {
    let t: Vec<(String, String)> = k
        .iter()
        .map(|k| (k.to_string(), format!("Invented work for {k}")))
        .collect();
    Queue::new(
        "71",
        "Sprint 14",
        "ACME",
        parallel,
        "USER#dana",
        "Dana Ortiz",
        &t,
        T0,
    )
}

fn live_of<'a>(m: &'a [(&'a str, Live)]) -> impl Fn(&str) -> Live + 'a {
    move |k: &str| {
        m.iter()
            .find(|(x, _)| *x == k)
            .map(|(_, l)| l.clone())
            .unwrap_or(Live::Unknown)
    }
}

#[test]
fn one_after_the_other_is_the_start_after_rule_and_two_at_a_time_when_asked() {
    let k = keys(&["ACME-412", "ACME-415", "ACME-418", "ACME-420"]);
    let pairs = |v: Vec<(String, String)>| -> Vec<String> {
        v.into_iter()
            .map(|(s, o)| format!("{s} after {o}"))
            .collect()
    };
    assert_eq!(
        pairs(chain(&k, 1)),
        vec![
            "ACME-415 after ACME-412",
            "ACME-418 after ACME-415",
            "ACME-420 after ACME-418"
        ]
    );
    assert_eq!(
        pairs(chain(&k, 2)),
        vec!["ACME-418 after ACME-412", "ACME-420 after ACME-415"]
    );
    // Never more than two at once.
    assert_eq!(chain(&k, 9), chain(&k, 2));
    assert_eq!(queue(&["ACME-412"], 9).parallel, MAX_PARALLEL);
    // A give Jira refused: who waited on it waits on what it waited on.
    assert_eq!(
        rechain(&k, 1, "ACME-415"),
        Some(("ACME-418".into(), Some("ACME-412".into())))
    );
    assert_eq!(rechain(&k, 1, "ACME-412"), Some(("ACME-415".into(), None)));
    assert_eq!(rechain(&k, 1, "ACME-420"), None);
}

#[test]
fn the_strip_says_what_is_done_what_runs_and_what_is_next() {
    let mut q = queue(
        &["ACME-410", "ACME-412", "ACME-415", "ACME-418", "ACME-420"],
        1,
    );
    flag(
        &mut q,
        "ACME-420",
        "Jira didn't take it: the app is offline",
        T0,
    );
    let live = [
        ("ACME-410", Live::Done),
        ("ACME-412", Live::Working),
        ("ACME-415", Live::Held),
        ("ACME-418", Live::Held),
    ];
    let v = view(&q, &live_of(&live));
    assert_eq!(v.words, "1 of 5 done, running ACME-412, next ACME-415");
    assert_eq!(v.failed, 1);
    assert!(!v.finished);
    assert_eq!(v.entries[4].why, "Jira didn't take it: the app is offline");
    assert_eq!(v.entries[2].place, 3);
    // Everything merged or flagged: finished.
    let live = [
        ("ACME-410", Live::Done),
        ("ACME-412", Live::Done),
        ("ACME-415", Live::Ended("Its run failed".into())),
        ("ACME-418", Live::Done),
    ];
    let v = view(&q, &live_of(&live));
    assert!(v.finished);
    assert_eq!(v.words, "3 of 5 done");
    assert_eq!(v.entries[2].state, Shown::Failed);
}

#[test]
fn a_failed_or_stopped_ticket_never_holds_the_rest() {
    assert_eq!(
        moves_on(&Live::Ended("Its run failed".into())),
        Some("Its run failed".into())
    );
    assert_eq!(moves_on(&Live::Gone), Some("It left the sprint".into()));
    // Still at work, waiting its turn, or merged: the rule holds as written.
    for l in [
        Live::Working,
        Live::Held,
        Live::Open,
        Live::Done,
        Live::Unknown,
    ] {
        assert_eq!(moves_on(&l), None, "{l:?}");
    }
    let mut q = queue(&["ACME-412", "ACME-415"], 1);
    flag(&mut q, "ACME-412", "Its run was stopped", T0);
    assert_eq!(q.entries[0].state, EntryState::Failed);
    // Flagged once: a second read changes nothing.
    flag(&mut q, "ACME-412", "Its run failed", T0 + 60);
    assert_eq!(q.entries[0].why, "Its run was stopped");
}

#[test]
fn a_token_limit_pauses_the_queue_and_says_so_then_it_goes_on_by_itself() {
    let mut q = queue(&["ACME-412", "ACME-415"], 1);
    let limit = "Monthly token limit exceeded (2000000 / 2000000 tokens)";
    let (g, changed) = gate(&mut q, Some(limit), Ok(()), T0);
    assert!(changed);
    assert_eq!(q.state, QueueState::Paused);
    assert_eq!(q.pause.as_ref().unwrap().by, PauseBy::Limit);
    assert_eq!(
        g,
        Gate::Hold {
            line: format!("The queue for Sprint 14 is paused: {limit}"),
            waits_for: "the queue to go on".into(),
        }
    );
    // Read again with the same limit: nothing to write.
    assert!(!gate(&mut q, Some(limit), Ok(()), T0 + 60).1);
    // The limit is raised: it goes on, nobody has to press anything.
    assert_eq!(gate(&mut q, None, Ok(()), T0 + 120), (Gate::Go, true));
    assert_eq!(q.state, QueueState::Running);
}

#[test]
fn a_persons_pause_waits_for_a_person_and_a_lost_role_pauses_it() {
    let mut q = queue(&["ACME-412", "ACME-415"], 1);
    pause_by_person(&mut q, "Dana Ortiz", T0).unwrap();
    // Neither a cleared limit nor anything else lifts a person's pause.
    assert!(matches!(
        gate(&mut q, None, Ok(()), T0).0,
        Gate::Hold { .. }
    ));
    assert_eq!(q.pause.as_ref().unwrap().why, "Paused by Dana Ortiz");
    resume(&mut q, T0).unwrap();
    assert_eq!(gate(&mut q, None, Ok(()), T0).0, Gate::Go);
    // Dana is a viewer now: nothing starts in her name.
    let (g, _) = gate(
        &mut q,
        None,
        Err("Dana Ortiz can no longer give tickets"),
        T0,
    );
    assert!(matches!(g, Gate::Hold { .. }));
    assert_eq!(q.pause.as_ref().unwrap().by, PauseBy::Role);
    assert_eq!(gate(&mut q, None, Ok(()), T0).0, Gate::Go);
}

#[test]
fn stop_gives_the_rest_back_and_holds_nothing_after() {
    let mut q = queue(&["ACME-412", "ACME-415", "ACME-418"], 1);
    stop(&mut q, "USER#dana", &keys(&["ACME-415", "ACME-418"]), T0).unwrap();
    assert_eq!(q.state, QueueState::Stopped);
    assert_eq!(q.entries[0].state, EntryState::Given);
    assert_eq!(q.entries[1].state, EntryState::NotGiven);
    // A stopped queue holds nothing: the order rules alone say what waits.
    assert_eq!(gate(&mut q, Some("over"), Ok(()), T0), (Gate::Go, false));
    assert!(stop(&mut q, "USER#dana", &[], T0).is_err());
    assert!(resume(&mut q, T0).is_err());
    let v = view(&q, &live_of(&[("ACME-412", Live::Working)]));
    assert_eq!(v.words, "0 of 1 done, running ACME-412");
}

#[tokio::test]
async fn one_queue_per_sprint_and_a_stale_write_never_lands() {
    let store = MemoryQueues::default();
    let k = ["ACME-412", "ACME-415"];
    let q = store.put(TEAM, &queue(&k, 1)).await.unwrap();
    // A second start of the same sprint (a re-click) is refused.
    assert_eq!(
        store.put(TEAM, &queue(&k, 1)).await.unwrap_err(),
        StoreError::Conflict
    );
    // Two readers of the same version: only the first write lands.
    let (mut a, mut b) = (q.clone(), q.clone());
    pause_by_person(&mut a, "Dana Ortiz", T0).unwrap();
    stop(&mut b, "USER#ravi", &[], T0).unwrap();
    assert!(store.put(TEAM, &a).await.is_ok());
    assert_eq!(store.put(TEAM, &b).await.unwrap_err(), StoreError::Conflict);
    // Once it ends, the sprint can be given again.
    let mut c = store.get(TEAM, "71").await.unwrap().unwrap();
    stop(&mut c, "USER#dana", &[], T0).unwrap();
    store.put(TEAM, &c).await.unwrap();
    assert!(store.open(TEAM).await.unwrap().is_empty());
    assert!(store.put(TEAM, &queue(&k, 1)).await.is_ok());
    // Another team's sprint is its own.
    assert!(store.put("TEAM#other", &queue(&k, 1)).await.is_ok());
}

#[test]
fn the_record_reads_back_as_written() {
    let mut q = queue(&["ACME-412"], 1);
    pause_by_person(&mut q, "Dana Ortiz", T0).unwrap();
    let back: Queue = serde_json::from_str(&serde_json::to_string(&q).unwrap()).unwrap();
    assert_eq!(back, q);
    assert_eq!(q.rule_by(), "give-all:71");
}
