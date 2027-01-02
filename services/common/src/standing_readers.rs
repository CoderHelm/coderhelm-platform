//! Every standing code through every reader of it.
//!
//! [`ROWS`] says what each reader shows for each code. A code without a row
//! fails, and so does a reader that lets one fall through to its words for
//! a code it doesn't know. A standing that says CoderHelm's work on it has
//! ended ([`Standing::ended`]) promises no fix in any of them.

use crate::merge_standing::{examples, Standing, CODES};
use crate::plan_state::{chip, task_view, PrFacts, RunFacts};
use crate::pr_needs::{decide, Facts, Needs, Own, OwnStanding, State, Turn};
use crate::{outside_cause, rendered, wait_deadline, waiting_line};

const HEAD: &str = "9f8e7d6c5b4a39281706f5e4d3c2b1a098765432";

struct Row {
    code: &'static str,
    state: State,
    turn: Turn,
    /// The chip's checks on a plan.
    chip: &'static str,
    /// Its wait has a deadline and a place on the team's list.
    waits: bool,
    /// How the waiting line begins.
    line: &'static str,
}

const fn row(
    code: &'static str,
    state: State,
    turn: Turn,
    chip: &'static str,
    waits: bool,
    line: &'static str,
) -> Row {
    Row {
        code,
        state,
        turn,
        chip,
        waits,
        line,
    }
}

const ROWS: &[Row] = &[
    row(
        "merged",
        State::Merged,
        Turn::Done,
        "unknown",
        false,
        "Nothing: ",
    ),
    row(
        "closed",
        State::Closed,
        Turn::Done,
        "unknown",
        false,
        "Nothing: ",
    ),
    row(
        "building_plan",
        State::CoderHelmWorking,
        Turn::CoderHelm,
        "unknown",
        false,
        "Waiting on: CoderHelm building",
    ),
    row(
        "conflict_refused",
        State::Conflicts,
        Turn::Person,
        "unknown",
        true,
        "Needs a person",
    ),
    row(
        "conflict",
        State::Conflicts,
        Turn::CoderHelm,
        "unknown",
        true,
        "Waiting on: CoderHelm resolving",
    ),
    row(
        outside_cause::CODE,
        State::ChecksFailing,
        Turn::Person,
        "failed",
        true,
        "Needs ",
    ),
    row(
        "checks_failing",
        State::ChecksFailing,
        Turn::CoderHelm,
        "failed",
        false,
        "Waiting on: CoderHelm's fix",
    ),
    row(
        "fixing_review",
        State::CoderHelmWorking,
        Turn::CoderHelm,
        "unknown",
        false,
        "Waiting on: CoderHelm's fix round",
    ),
    row(
        "review_changes_requested",
        State::ChangesRequested,
        Turn::Person,
        "unknown",
        true,
        "Waiting on: CoderHelm's review notes",
    ),
    row(
        "reviewing",
        State::CoderHelmWorking,
        Turn::CoderHelm,
        "unknown",
        false,
        "Waiting on: CoderHelm's review",
    ),
    row(
        "checks_running",
        State::ChecksRunning,
        Turn::Machines,
        "running",
        false,
        "Waiting on: the checks still running",
    ),
    row(
        "draft",
        State::Draft,
        Turn::CoderHelm,
        "unknown",
        false,
        "Waiting on: #7 leaving draft",
    ),
    row(
        "plan_needs_access",
        State::NeedsDecision,
        Turn::Person,
        "unknown",
        true,
        "Needs a person",
    ),
    row(
        "auto_merge_off",
        State::ReadyToMerge,
        Turn::Person,
        "passed",
        true,
        "Needs a person on your team to merge",
    ),
    row(
        "needs_person_approval",
        State::NeedsReview,
        Turn::Person,
        "passed",
        true,
        "Needs 1 approval",
    ),
    row(
        "repo_requires_person_review",
        State::NeedsReview,
        Turn::Person,
        "passed",
        true,
        "Needs 1 approval",
    ),
    row(
        "merging",
        State::ReadyToMerge,
        Turn::CoderHelm,
        "passed",
        false,
        "Nothing: ",
    ),
];

fn needs_of(s: &Standing) -> Needs {
    decide(
        "acme/web",
        &Facts {
            known: true,
            head: HEAD.into(),
            author: "coderhelm[bot]".into(),
            author_is_coderhelm: true,
            own: Some(Own {
                requester: "mara".into(),
                standing: Some(OwnStanding::Decided(s.clone())),
                ..Default::default()
            }),
            ..Default::default()
        },
    )
}

fn line_of(s: &Standing) -> String {
    waiting_line::line(&waiting_line::Inputs {
        pr: 7,
        standing: Some(s),
        ..Default::default()
    })
}

fn run_of(s: &Standing) -> RunFacts {
    RunFacts {
        run_id: "R1".into(),
        status: "completed".into(),
        standing: Some(s.clone()),
        prs: vec![PrFacts {
            number: 7,
            url: "https://github.com/acme/web/pull/7".into(),
            ..Default::default()
        }],
        ..Default::default()
    }
}

/// The codes `decide` can write are the listed ones, each with an example
/// and a row.
#[test]
fn a_new_code_is_listed_shown_and_read_everywhere() {
    let src = include_str!("merge_standing.rs");
    let body = &src[src.find("fn decide_raw(").unwrap()..src.find("pub fn examples(").unwrap()];
    let mut written: Vec<String> = Vec::new();
    for part in body.split("Standing::new(").skip(1) {
        let first = part.trim_start();
        let code = match first.strip_prefix('"') {
            Some(r) => r.split('"').next().unwrap().to_string(),
            None => {
                assert!(
                    first.starts_with("crate::outside_cause::CODE"),
                    "{first:.60}"
                );
                outside_cause::CODE.to_string()
            }
        };
        if !written.contains(&code) {
            written.push(code);
        }
    }
    let sorted = |mut v: Vec<String>| {
        v.sort();
        v.dedup();
        v
    };
    let listed = sorted(CODES.iter().map(|c| c.to_string()).collect());
    assert_eq!(sorted(written), listed, "CODES lists what decide writes");
    assert_eq!(
        sorted(examples().into_iter().map(|s| s.code).collect()),
        listed,
        "examples() has every code"
    );
    assert_eq!(
        sorted(ROWS.iter().map(|r| r.code.to_string()).collect()),
        listed,
        "every code has a row here"
    );
}

#[test]
fn every_reader_handles_every_code_on_purpose() {
    for s in examples() {
        let r = ROWS.iter().find(|r| r.code == s.code).expect(&s.code);
        let n = needs_of(&s);
        assert_eq!(n.state, r.state, "{}", s.code);
        assert_eq!(n.next.code, s.code);
        let chip = chip(&run_of(&s), &run_of(&s).prs[0]);
        assert_eq!(chip.checks, r.chip, "{}", s.code);
        assert_eq!(
            wait_deadline::deadline_secs(&s.code).is_some(),
            r.waits,
            "{}",
            s.code
        );
        assert_eq!(
            wait_deadline::KINDS.contains(&r.code),
            r.waits,
            "{}",
            s.code
        );
        // An ended round and a cause that is CoderHelm's own are read below.
        if s.needs_person || !s.ended || s.code == "review_changes_requested" {
            assert_eq!(n.turn, r.turn, "{}", s.code);
            let l = line_of(&s);
            assert!(l.starts_with(r.line), "{}: {l}", s.code);
        }
        // The line, the turn and the plan name a person from one state.
        let l = line_of(&s);
        assert_eq!(waiting_line::names_a_person(&l), s.needs_person, "{l}");
        if s.needs_person {
            assert_eq!(n.turn, Turn::Person, "{}", s.code);
            assert!(s.person_only().is_some());
        }
        for t in [&s.text, &s.next, &l] {
            assert_eq!(rendered::person_text(t), None, "{}: {t}", s.code);
        }
    }
}

#[test]
fn a_standing_whose_work_ended_promises_no_fix_anywhere() {
    let promises = [
        "coderhelm fixes",
        "coderhelm is fixing",
        "coderhelm's fix for",
        "fix round is taking",
        "the fix is pushed",
    ];
    let mut ended = 0;
    for s in examples().into_iter().filter(|s| s.ended) {
        ended += 1;
        let n = needs_of(&s);
        let v = task_view(&Default::default(), &[run_of(&s)], None);
        let item = v
            .needs
            .as_ref()
            .map(|i| format!("{} {}", i.ask, i.detail))
            .unwrap_or_default();
        for t in [
            s.text.clone(),
            s.next.clone(),
            line_of(&s),
            n.next.text.clone(),
            v.detail.clone(),
            item,
        ] {
            let low = t.to_lowercase();
            for p in promises {
                assert!(!low.contains(p), "{}: {t}", s.code);
            }
        }
        // CoderHelm's turn only for what it owns itself.
        let own = s.outside.is_some() && !s.needs_person;
        assert_eq!(n.turn == Turn::CoderHelm, own, "{}: {:?}", s.code, n.turn);
    }
    assert!(ended >= 4, "outside, permission, own, ended checks, review");
}

#[test]
fn a_cause_outside_the_code_is_named_with_its_step_in_every_reader() {
    let waits: Vec<Standing> = examples()
        .into_iter()
        .filter(|s| s.code == outside_cause::CODE && s.needs_person)
        .collect();
    assert!(!waits.is_empty());
    for s in waits {
        let c = s.outside.clone().unwrap();
        let n = needs_of(&s);
        assert!(line_of(&s).contains(&c.what));
        assert!(n.next.text.contains(&c.what) && n.next.text.contains(&s.next));
        assert_eq!(n.next.from, ["person:mara"]);
        let v = task_view(&Default::default(), &[run_of(&s)], None);
        let item = v.needs.expect("the plan names it");
        assert_eq!(item.kind, "checks");
        assert!(!item.ask.contains("Approve"), "{}", item.ask);
        assert!(item.detail.contains(&c.what) && item.detail.contains(&s.next));
        // The list tells the team once, with no reminder in between.
        let e = wait_deadline::track(None, &s.code, 0);
        let at = wait_deadline::PERSON_SECS;
        assert_eq!(wait_deadline::next(&e, at), wait_deadline::Step::HandToTeam);
        let e = wait_deadline::after(&e, &wait_deadline::Step::HandToTeam, at);
        assert_eq!(
            wait_deadline::next(&e, 100 * at),
            wait_deadline::Step::Nothing
        );
    }
}

#[test]
fn a_stored_cause_is_let_go_when_the_pull_request_moved_on() {
    let s = examples()
        .into_iter()
        .find(|s| s.code == outside_cause::CODE)
        .unwrap();
    let mut f = Facts {
        known: true,
        head: HEAD.into(),
        author: "coderhelm[bot]".into(),
        author_is_coderhelm: true,
        own: Some(Own {
            requester: "mara".into(),
            standing: Some(OwnStanding::Decided(s)),
            ..Default::default()
        }),
        ..Default::default()
    };
    f.checks.known = true;
    f.checks.failed = vec!["e2e / tabs".into()];
    let holds = |f: &Facts| decide("acme/web", f).next.code == outside_cause::CODE;
    assert!(holds(&f));
    // Running again: the same wait.
    let mut again = f.clone();
    again.checks.failed.clear();
    again.checks.running = vec!["e2e / tabs".into()];
    assert!(holds(&again));
    // Green, or a new head.
    let mut green = f.clone();
    green.checks.failed.clear();
    assert!(!holds(&green));
    f.head = "0000000".into();
    assert!(!holds(&f));
}

/// The team's list and overview, from the stored record and the run's
/// stored standing: no comment asks CoderHelm for a fix no code makes.
#[test]
fn the_list_and_the_overview_offer_no_fix_for_a_cause_outside_the_code() {
    use crate::pr_record::{record_sk, Check, Item, PrRecord};
    use crate::pr_view::{decided, Joins, RunJoin};
    use aws_sdk_dynamodb::types::AttributeValue as A;
    let mut rec = PrRecord::new("acme/web", 7);
    rec.known = true;
    rec.status = "open".into();
    rec.author = "coderhelm[bot]".into();
    rec.head_sha = HEAD.into();
    rec.checks_sha = HEAD.into();
    rec.coderhelm.run_id = "R1".into();
    rec.checks.insert(
        "e2e / tabs".into(),
        Check {
            status: "completed".into(),
            conclusion: "failure".into(),
            at: 1_800_000_000,
        },
    );
    let item = Item::from([
        ("pk".to_string(), A::S("TEAM#acme".into())),
        ("sk".to_string(), A::S(record_sk("acme/web", 7))),
        (
            "doc".to_string(),
            A::S(serde_json::to_string(&rec).unwrap()),
        ),
    ]);
    let open = |s: Standing| {
        let joins = Joins {
            runs: [(
                "R1".to_string(),
                RunJoin {
                    run_id: "R1".into(),
                    status: "completed".into(),
                    sender: "mara".into(),
                    standing: Standing::from_json(&s.to_json()),
                    ..Default::default()
                },
            )]
            .into(),
            ..Default::default()
        };
        let d = decided(
            "TEAM#acme",
            std::slice::from_ref(&item),
            &joins,
            Some("mara"),
            1_800_000_000,
        )
        .remove(0);
        crate::pr_overview::Open {
            rec: d.record,
            row: d.row,
        }
    };
    let status = crate::pr_needs::Status::ChecksFailing;
    let of = |code: &str| examples().into_iter().find(|s| s.code == code).unwrap();
    let waits = open(of(outside_cause::CODE));
    assert_eq!(waits.row.next.code, outside_cause::CODE);
    assert_eq!(waits.row.status.as_deref(), Some("checks_failing"));
    assert_eq!(waits.row.turn, "you");
    assert_eq!(waits.row.next.class.as_deref(), Some("outside"));
    assert_eq!(crate::pr_overview::ask_of(&waits, status), None);
    assert_eq!(
        crate::pr_overview::note_of(&waits, status),
        "Waits on something outside the code"
    );
    let plain = open(of("checks_failing"));
    assert_eq!(plain.row.next.class, None);
    assert!(crate::pr_overview::ask_of(&plain, status).is_some());
}

/// For you says why a pull request is first by what it waits on, for every
/// standing that asks a person and no other.
#[test]
fn for_you_says_what_each_standing_waits_on() {
    for code in CODES {
        let asks = examples().iter().any(|s| s.code == *code && s.needs_person);
        let why = crate::merge_standing::first_because(code);
        assert_eq!(why.is_some(), asks, "{code}");
        let why = why.unwrap_or("");
        assert!(!why.contains("answer"), "{code}: {why}");
        assert_eq!(rendered::person_text(why), None, "{code}");
    }
}
