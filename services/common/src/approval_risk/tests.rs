use super::*;
use crate::pr_record::ReviewEvent;

fn file(path: &str, add: u64, del: u64) -> Changed {
    Changed {
        path: path.into(),
        status: "modified".into(),
        additions: add,
        deletions: del,
        has_patch: true,
        ..Default::default()
    }
}

/// A small tested change with nothing in its way.
fn small() -> Evidence {
    Evidence {
        head: "a".repeat(40),
        base_ref: "main".into(),
        base_sha: "b".repeat(40),
        files: vec![
            file("src/cart/total.ts", 12, 3),
            file("src/cart/total.test.ts", 20, 0),
        ],
        complete: true,
        floor: Level::Low,
        owners_read: true,
        history_read: true,
        base_guarded: true,
        checks: Checks::Green,
        ..Default::default()
    }
}

fn level(e: &Evidence) -> Level {
    rate(&reasons(e))
}

fn blocked(e: &Evidence, p: &PolicyRead) -> Vec<String> {
    decide(level(e), e, p)
}

fn policy(text: &str) -> PolicyRead {
    PolicyRead::of(Ok(Some(text.into())), "base")
}

#[test]
fn a_small_tested_change_is_low_and_allowed() {
    let e = small();
    assert_eq!(level(&e), Level::Low, "{:?}", reasons(&e));
    assert_eq!(blocked(&e, &PolicyRead::default()), Vec::<String>::new());
    // Every kind of reason is said, the good ones too.
    let about: Vec<About> = reasons(&e).iter().map(|r| r.about).collect();
    for a in [About::Size, About::Tests, About::History, About::Owners] {
        assert!(about.contains(&a), "{a:?}");
    }
}

#[test]
fn each_of_these_keeps_a_change_from_being_low() {
    type Change = fn(&mut Evidence);
    let cases: &[(&str, Change, Level)] = &[
        (
            "a workflow",
            |e| e.files.push(file(".github/workflows/ci.yml", 1, 1)),
            Level::High,
        ),
        (
            "the code owners",
            |e| e.files.push(file(".github/CODEOWNERS", 1, 0)),
            Level::High,
        ),
        (
            "the policy itself",
            |e| e.files.push(file(POLICY_PATH, 1, 0)),
            Level::High,
        ),
        (
            "the policy, renamed away",
            |e| {
                let mut f = file("notes.yml", 0, 0);
                (f.from, f.status) = (POLICY_PATH.into(), "renamed".into());
                e.files.push(f)
            },
            Level::High,
        ),
        (
            "the diff's own floor",
            |e| e.floor = Level::High,
            Level::High,
        ),
        (
            "a deleted file",
            |e| e.files[0].status = "removed".into(),
            Level::Medium,
        ),
        (
            "a lockfile alone",
            |e| e.files = vec![file("package-lock.json", 5, 5)],
            Level::Medium,
        ),
        (
            "a manifest",
            |e| e.files.push(file("requirements-dev.txt", 1, 1)),
            Level::Medium,
        ),
        (
            "words an agent follows",
            |e| e.files = vec![file("docs/AGENTS.md", 1, 0)],
            Level::Medium,
        ),
        (
            "many lines",
            |e| e.files[0].additions = MEDIUM_LINES + 1,
            Level::Medium,
        ),
        (
            "very many lines",
            |e| e.files[0].additions = HIGH_LINES + 1,
            Level::High,
        ),
        (
            "code without a test",
            |e| {
                e.files.pop();
            },
            Level::Medium,
        ),
        ("fewer tests", |e| e.files[1].deletions = 21, Level::Medium),
        ("one revert", |e| e.reverted = vec![41], Level::Medium),
        ("two reverts", |e| e.reverted = vec![41, 44], Level::High),
        (
            "reverts not read",
            |e| e.history_read = false,
            Level::Medium,
        ),
        ("owners not read", |e| e.owners_read = false, Level::Medium),
        ("files not all listed", |e| e.complete = false, Level::High),
        ("no files at all", |e| e.files.clear(), Level::High),
        (
            "lines not shown",
            |e| e.files[0].has_patch = false,
            Level::Medium,
        ),
    ];
    for (what, change, want) in cases {
        let mut e = small();
        change(&mut e);
        assert_eq!(level(&e), *want, "{what}: {:?}", reasons(&e));
        assert!(!blocked(&e, &PolicyRead::default()).is_empty(), "{what}");
    }
    // Nothing known is never low.
    assert_eq!(level(&Evidence::default()), Level::High);
    assert_eq!(rate(&[]), Level::High);
}

#[test]
fn a_low_risk_change_still_waits_for_a_person_when_one_must_decide() {
    type Change = fn(&mut Evidence);
    let cases: &[(&str, Change)] = &[
        ("has code owners", |e| {
            e.owned
                .insert("src/cart/total.ts".into(), "@fernway/checkout".into());
        }),
        ("fork", |e| e.fork = true),
        ("CoderHelm wrote some of it", |e| e.own = true),
        ("neither the default branch", |e| e.base_guarded = false),
        ("draft", |e| e.draft = true),
        ("asked for changes", |e| {
            e.changes_asked = vec!["dana".into()]
        }),
        ("still running", |e| e.checks = Checks::Running),
        ("are red", |e| e.checks = Checks::Red),
        ("No check has passed", |e| e.checks = Checks::None),
    ];
    for (words, change) in cases {
        let mut e = small();
        change(&mut e);
        assert_eq!(level(&e), Level::Low, "{words}");
        let no = blocked(&e, &PolicyRead::default());
        assert!(no.len() == 1 && no[0].contains(words), "{words}: {no:?}");
    }
}

#[test]
fn the_policy_narrows_and_never_widens() {
    let e = small();
    for (text, allowed) in [
        ("max_lines: 35", true),
        ("max_lines: 34", false),
        ("max_files: 1", false),
        ("only: [src/cart/**]", true),
        ("only: [docs/**]", false),
        // A folder can be written three ways; all keep it out.
        ("never: [src/cart/**]", false),
        ("never: [src/cart/]", false),
        ("never: [cart]", false),
        ("never: [\"*.ts\"]", false),
        ("never: [infra]", true),
        ("# nothing chosen yet\n", true),
    ] {
        let p = policy(text);
        assert_eq!(p.error, None, "{text}");
        assert_eq!(
            blocked(&e, &p).is_empty(),
            allowed,
            "{text}: {:?}",
            blocked(&e, &p)
        );
    }
    // A generous policy doesn't make a risky change approvable.
    let mut risky = small();
    risky.floor = Level::High;
    assert!(!blocked(&risky, &policy("max_lines: 99999\nmax_files: 999")).is_empty());
}

#[test]
fn a_policy_that_is_not_understood_approves_nothing() {
    for text in [
        "nevr: [infra]",
        "max_lines: lots",
        "never: [\"infra/{a,b}\"]",
        "never: [\"!infra\"]",
        "never: [\"\"]",
        "never: [\"/\"]",
        "- a list",
        "max_lines: -1",
    ] {
        let p = policy(text);
        assert!(p.error.is_some(), "{text}");
        let no = blocked(&small(), &p);
        assert!(
            no[0].starts_with("The policy can't be used"),
            "{text}: {no:?}"
        );
    }
    let unread = PolicyRead::of(Err("502".into()), "base");
    assert!(!blocked(&small(), &unread).is_empty());
    let none = PolicyRead::of(Ok(None), "base");
    assert!(!none.from_file && blocked(&small(), &none).is_empty());
}

#[test]
fn a_mode_nobody_set_watches_and_one_that_is_not_known_is_off() {
    assert_eq!(Mode::default(), Mode::Watch);
    for m in [Mode::Off, Mode::Watch, Mode::Approve] {
        assert_eq!(Mode::parse(m.as_str()), Some(m));
    }
    assert_eq!(
        mode_of(&HashMap::from([("mode".to_string(), s("APPROVE!"))])),
        Mode::Off
    );
    assert_eq!(mode_of(&HashMap::new()), Mode::Off);
}

#[test]
fn it_says_how_people_decided_beside_it() {
    let review = |who: &str, state: &str, human| ReviewEvent {
        who: who.into(),
        state: state.into(),
        human,
        ..Default::default()
    };
    let p = People::of_log(&[
        review("dana", "CHANGES_REQUESTED", true),
        review("dana", "APPROVED", true),
        review("sam", "COMMENTED", true),
        review("coderhelm[bot]", "APPROVED", false),
    ]);
    assert_eq!(
        (p.approved_by.clone(), p.changes_by.clone()),
        (vec!["dana".to_string()], vec!["dana".to_string()])
    );

    let mut r = Rating {
        head: "a".into(),
        ..Default::default()
    };
    assert_eq!(beside(&r, &p), Beside::PeopleDisagreed);
    assert_eq!(beside(&r, &People::default()), Beside::Open);
    let merged = People {
        merged: true,
        closed: true,
        ..Default::default()
    };
    assert_eq!(beside(&r, &merged), Beside::Same);
    let undone = People {
        reverted_by: Some(9),
        ..merged.clone()
    };
    assert_eq!(beside(&r, &undone), Beside::PeopleDisagreed);
    let closed = People {
        closed: true,
        ..Default::default()
    };
    assert_eq!(beside(&r, &closed), Beside::PeopleDisagreed);
    r.blocked_by = vec!["It is a draft.".into()];
    assert_eq!(beside(&r, &merged), Beside::LeftToPeople);
    // Nothing rated allows nothing.
    assert!(!Rating::default().allowed());
}

#[test]
fn an_approval_is_for_one_commit_one_base_and_one_decision() {
    let a = Approval {
        review_id: 7,
        head: "a".into(),
        base_ref: "main".into(),
        at: 1,
        ..Default::default()
    };
    let r = Rating {
        head: "a".into(),
        base_ref: "main".into(),
        ..Default::default()
    };
    assert_eq!(take_back(&a, &r, Mode::Approve), None);
    let pushed = Rating {
        head: "b".into(),
        ..r.clone()
    };
    assert!(take_back(&a, &pushed, Mode::Approve)
        .unwrap()
        .contains("new commit"));
    let moved = Rating {
        base_ref: "release".into(),
        ..r.clone()
    };
    assert!(take_back(&a, &moved, Mode::Approve)
        .unwrap()
        .contains("another branch"));
    for m in [Mode::Off, Mode::Watch] {
        assert!(take_back(&a, &r, m).unwrap().contains("turned off"));
    }
    let blocked = |b: &str| Rating {
        blocked_by: vec![b.into()],
        ..r.clone()
    };
    assert_eq!(
        take_back(&a, &blocked("Its checks are red."), Mode::Approve),
        Some("Its checks are red.".into())
    );
    assert_eq!(take_back(&a, &blocked(CHECKS_RUNNING), Mode::Approve), None);
    // One already taken back isn't taken back twice.
    let gone = Approval {
        taken_back_at: 5,
        ..a
    };
    assert_eq!(take_back(&gone, &pushed, Mode::Approve), None);
}

#[test]
fn the_approval_says_what_it_rests_on() {
    let e = small();
    let r = Rating {
        head: e.head.clone(),
        base_ref: "main".into(),
        level: Level::Low,
        reasons: reasons(&e),
        policy: policy("max_lines: 50"),
        ..Default::default()
    };
    let body = approval_body(&r);
    assert!(is_risk_approval(&body));
    assert_eq!(
        body.split_once('\n').unwrap().1,
        "Approved as low risk: 35 changed lines in 2 files. A new commit takes this back."
    );
    assert!(!is_risk_approval("Approved"));
}
