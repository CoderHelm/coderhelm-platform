use super::*;

const CLEAR: &str = "Show the gift card balance on the account page under the saved cards.\n\nAcceptance criteria:\n- The balance shows\n- It updates after a purchase";

fn ready() -> Facts {
    Facts {
        key: "ACME-12".into(),
        title: "Show the gift card balance on the account page".into(),
        description: CLEAR.into(),
        description_read: true,
        criteria: 2,
        stage: "to_plan".into(),
        assignee: "Dana Ortiz".into(),
        points: Some(3.0),
        repos: vec!["acme/web".into()],
        touches: vec!["Account page".into()],
        comments: Some(vec![]),
        ..Default::default()
    }
}

fn codes(r: &Readiness) -> Vec<&str> {
    r.reasons.iter().map(|x| x.code.as_str()).collect()
}

#[test]
fn a_clear_ticket_is_ready_and_says_what_is_fine() {
    let r = assess(&ready(), &Rules::default());
    assert_eq!(r.verdict, Some(Verdict::Ready));
    assert_eq!(r.label, "Ready");
    assert!(r.reasons.is_empty());
    assert!(r.fine.iter().any(|f| f.contains("Acceptance criteria (2)")));
    assert!(r.fine.iter().any(|f| f.contains("acme/web")));
    assert!(for_give(&r).unwrap().0);
}

#[test]
fn started_work_gets_no_verdict() {
    for stage in [
        "building",
        "in_review",
        "merged",
        "deployed",
        "done_no_code",
    ] {
        let f = Facts {
            stage: stage.into(),
            criteria: 0,
            description: String::new(),
            ..ready()
        };
        let r = assess(&f, &Rules::default());
        assert_eq!(r.verdict, None, "{stage}");
        assert!(r.reasons.is_empty());
        assert!(for_give(&r).is_none());
    }
}

#[test]
fn no_criteria_and_a_thin_description_need_a_plan() {
    let f = Facts {
        description: "Make the cart nicer.".into(),
        criteria: 0,
        ..ready()
    };
    let r = assess(&f, &Rules::default());
    assert_eq!(r.verdict, Some(Verdict::NeedsPlan));
    assert_eq!(codes(&r), vec!["no_criteria", "thin"]);
    assert_eq!(r.reasons[0].text, "No acceptance criteria in the ticket.");
    assert!(r.reasons[1].text.contains("short (20 characters)"));
    assert!(r.reasons.iter().all(|x| x.fix == fix::PLAN));
    // A team that doesn't ask for criteria still hears the description is thin.
    let lax = Rules {
        require_criteria: false,
        ..Rules::default()
    };
    assert_eq!(codes(&assess(&f, &lax)), vec!["thin"]);
}

#[test]
fn vague_words_need_a_plan_unless_something_concrete_is_named() {
    let f = Facts {
        title: "Improve the cart page".into(),
        ..ready()
    };
    let r = assess(&f, &Rules::default());
    assert_eq!(r.verdict, Some(Verdict::NeedsPlan));
    assert_eq!(codes(&r), vec!["vague"]);
    assert!(r.reasons[0].text.contains("\"improve\""));
    assert_eq!(vague("Investigate slow search", ""), Some("investigate"));
    assert_eq!(vague("Refactor apps/web/src/cart.tsx", ""), None);
    assert_eq!(vague("Show the balance", "Improve things"), Some("improve"));
    assert_eq!(vague("Add a savings row", ""), None);
}

#[test]
fn a_ticket_that_reaches_many_parts_is_too_big_and_that_wins() {
    let f = Facts {
        touches: vec![
            "Checkout journey".into(),
            "Orders API".into(),
            "Cart".into(),
            "Receipt email".into(),
            "Admin".into(),
        ],
        criteria: 0,
        ..ready()
    };
    let r = assess(&f, &Rules::default());
    assert_eq!(r.verdict, Some(Verdict::TooBig));
    assert_eq!(r.label, "Too big: split it");
    assert_eq!(r.reasons[0].code, "many_parts");
    assert!(r.reasons[0]
        .text
        .starts_with("Reaches 5 parts of the app: Checkout journey"));
    assert_eq!(r.reasons[0].fix, fix::SPLIT);
    // The plan reason is still listed, after it.
    assert!(codes(&r).contains(&"no_criteria"));
}

#[test]
fn size_limits_follow_the_teams_rules() {
    let big = Facts {
        points: Some(13.0),
        ..ready()
    };
    let r = assess(&big, &Rules::default());
    assert_eq!(codes(&r), vec!["large_estimate"]);
    assert_eq!(
        r.reasons[0].text,
        "13 points; the team's limit for one ticket is 8."
    );
    let roomy = Rules {
        max_points: 13.0,
        ..Rules::default()
    };
    assert_eq!(assess(&big, &roomy).verdict, Some(Verdict::Ready));
    let repos = Facts {
        repos: vec!["acme/web".into(), "acme/api".into(), "acme/admin".into()],
        ..ready()
    };
    assert_eq!(
        codes(&assess(&repos, &Rules::default())),
        vec!["many_repos"]
    );
    // Rules sent from a page are held to sane bounds.
    let odd = Rules {
        max_points: -3.0,
        max_parts: 0,
        ..Rules::default()
    }
    .clamped();
    assert_eq!((odd.max_points, odd.max_parts), (1.0, 2));
}

#[test]
fn an_unknown_repository_needs_a_decision() {
    let f = Facts {
        repos: vec![],
        ..ready()
    };
    let r = assess(&f, &Rules::default());
    assert_eq!(r.verdict, Some(Verdict::NeedsDecision));
    assert_eq!(r.reasons[0].code, "unknown_repo");
    assert_eq!(r.reasons[0].fix, fix::REPO);
}

fn c(author: &str, created: &str, text: &str) -> Comment {
    Comment {
        author: author.into(),
        created: created.into(),
        text: text.into(),
    }
}

#[test]
fn an_unanswered_question_in_the_comments_needs_a_decision() {
    let f = Facts {
        comments: Some(vec![
            c("Priya Raman", "2026-12-08T10:00:00Z", "Looks good."),
            c(
                "Sam Lee",
                "2026-12-09T10:00:00Z",
                "Which currency do we show for cards bought abroad? Thanks.",
            ),
        ]),
        ..ready()
    };
    let r = assess(&f, &Rules::default());
    assert_eq!(r.verdict, Some(Verdict::NeedsDecision));
    assert_eq!(
        r.reasons[0].text,
        "Sam asked on Dec 9: \"Which currency do we show for cards bought abroad?\" Nobody answered."
    );
    assert!(r.comments_read);
    // Answered by someone else: fine.
    let mut answered = f.clone();
    answered.comments.as_mut().unwrap().push(c(
        "Dana Ortiz",
        "2026-12-10T10:00:00Z",
        "The card's own currency.",
    ));
    assert_eq!(
        assess(&answered, &Rules::default()).verdict,
        Some(Verdict::Ready)
    );
    // The asker adding more is no answer.
    let mut self_reply = f.clone();
    self_reply.comments.as_mut().unwrap().push(c(
        "Sam Lee",
        "2026-12-10T10:00:00Z",
        "Bumping this.",
    ));
    assert_eq!(
        codes(&assess(&self_reply, &Rules::default())),
        vec!["open_question"]
    );
    // Comments not read say nothing either way.
    let unread = Facts {
        comments: None,
        ..f
    };
    let r = assess(&unread, &Rules::default());
    assert_eq!(r.verdict, Some(Verdict::Ready));
    assert!(!r.comments_read);
}

#[test]
fn a_design_mentioned_but_not_linked_needs_a_decision() {
    let f = Facts {
        description: format!("{CLEAR}\nMatch the Figma mockup for spacing."),
        ..ready()
    };
    assert_eq!(
        codes(&assess(&f, &Rules::default())),
        vec!["design_missing"]
    );
    let linked = Facts {
        links: vec!["https://www.figma.com/file/abc/Cart".into()],
        ..f.clone()
    };
    assert_eq!(
        assess(&linked, &Rules::default()).verdict,
        Some(Verdict::Ready)
    );
    assert!(!design_missing("Add a savings row", CLEAR, &[]));
}

#[test]
fn likely_duplicates_are_paired_with_the_earlier_ticket() {
    let list = vec![
        (
            "ACME-250".to_string(),
            "Remove the old checkout flag".to_string(),
        ),
        (
            "ACME-251".to_string(),
            "Email receipt shows saved address".to_string(),
        ),
        (
            "ACME-259".to_string(),
            "Remove old checkout flag".to_string(),
        ),
    ];
    let d = duplicates(&list);
    assert_eq!(d.len(), 1);
    assert_eq!(d[0].0, "ACME-259");
    assert_eq!(d[0].1 .0, "ACME-250");
    let f = Facts {
        duplicate_of: Some(d[0].1.clone()),
        ..ready()
    };
    let r = assess(&f, &Rules::default());
    assert_eq!(
        r.reasons[0].text,
        "Looks like ACME-250 Remove the old checkout flag."
    );
    // Short titles are never paired.
    assert!(duplicates(&[
        ("A-1".into(), "Fix bug".into()),
        ("A-2".into(), "Fix bug".into())
    ])
    .is_empty());
}

#[test]
fn owner_and_estimate_count_only_when_the_team_asks() {
    let f = Facts {
        assignee: String::new(),
        points: None,
        ..ready()
    };
    assert_eq!(assess(&f, &Rules::default()).verdict, Some(Verdict::Ready));
    let strict = Rules {
        require_owner: true,
        require_estimate: true,
        ..Rules::default()
    };
    let r = assess(&f, &strict);
    assert_eq!(codes(&r), vec!["no_owner", "no_estimate"]);
    assert_eq!(r.reasons[0].text, "Nobody has it.");
}

#[test]
fn failed_runs_in_the_same_repository_ask_for_a_plan_first() {
    let f = Facts {
        runs_failed: 3,
        runs_merged: 1,
        ..ready()
    };
    let r = assess(&f, &Rules::default());
    assert_eq!(
        r.reasons[0].text,
        "3 of 4 CoderHelm runs in acme/web failed: write the plan first."
    );
    let fine = Facts {
        runs_failed: 2,
        runs_merged: 5,
        ..ready()
    };
    assert_eq!(
        assess(&fine, &Rules::default()).verdict,
        Some(Verdict::Ready)
    );
}

fn attached(stale: bool) -> PlanFacts {
    PlanFacts {
        kind: "attached".into(),
        version: 2,
        stale,
        steps: 5,
        files: 4,
        questions: 1,
        by: "Marco Diaz".into(),
        source: "claude".into(),
        ..Default::default()
    }
}

#[test]
fn a_current_plan_clears_what_a_plan_answers_and_nothing_else() {
    let vague_thin = Facts {
        title: "Improve the cart page".into(),
        description: "Nicer.".into(),
        criteria: 0,
        runs_failed: 3,
        repos: vec![],
        plan: Some(attached(false)),
        ..ready()
    };
    let r = assess(&vague_thin, &Rules::default());
    // The plan answers the writing; the repository is still a person's call.
    assert_eq!(codes(&r), vec!["unknown_repo"]);
    assert!(r.fine.iter().any(|f| f == "Plan v2 is attached."));
    // A stale plan answers nothing and says so.
    let stale = Facts {
        plan: Some(attached(true)),
        repos: vec!["acme/web".into()],
        ..vague_thin.clone()
    };
    let r = assess(&stale, &Rules::default());
    assert_eq!(r.verdict, Some(Verdict::NeedsPlan));
    assert!(codes(&r).contains(&"plan_stale"));
    assert!(codes(&r).contains(&"no_criteria"));
    assert!(r.reasons.iter().any(
        |x| x.text == "The ticket changed after its plan was attached." && x.fix == fix::REPLAN
    ));
}

#[test]
fn the_planners_own_confidence_counts() {
    let questions = Facts {
        plan: Some(PlanFacts {
            kind: "approach".into(),
            questions: 3,
            steps: 4,
            files: 2,
            ..Default::default()
        }),
        ..ready()
    };
    let r = assess(&questions, &Rules::default());
    assert_eq!(r.reasons[0].text, "CoderHelm's plan has 3 open questions.");
    let unplaced = Facts {
        plan: Some(PlanFacts {
            kind: "approach".into(),
            steps: 4,
            files: 0,
            dropped_files: 3,
            ..Default::default()
        }),
        ..ready()
    };
    assert_eq!(
        codes(&assess(&unplaced, &Rules::default())),
        vec!["plan_unplaced"]
    );
    let huge = Facts {
        plan: Some(PlanFacts {
            kind: "attached".into(),
            version: 1,
            steps: 14,
            files: 16,
            ..Default::default()
        }),
        ..ready()
    };
    let r = assess(&huge, &Rules::default());
    assert_eq!(r.verdict, Some(Verdict::TooBig));
    assert_eq!(
        r.reasons[0].text,
        "Its plan has 14 steps and names 16 files."
    );
}

#[test]
fn what_wasnt_read_is_never_taken_as_fine() {
    let f = Facts {
        description: String::new(),
        description_read: false,
        criteria: 0,
        ..ready()
    };
    let r = assess(&f, &Rules::default());
    assert_eq!(r.verdict, Some(Verdict::NeedsPlan));
    assert_eq!(codes(&r), vec!["unread"]);
}

#[test]
fn waits_are_shown_but_never_change_the_verdict() {
    let f = Facts {
        waits_on: vec!["ACME-241 to merge".into()],
        ..ready()
    };
    let r = assess(&f, &Rules::default());
    assert_eq!(r.verdict, Some(Verdict::Ready));
    assert_eq!(r.waits_on, vec!["ACME-241 to merge".to_string()]);
}

#[test]
fn the_summary_line_and_counts_leave_out_zeros() {
    let a = assess(&ready(), &Rules::default());
    let b = assess(
        &Facts {
            title: "Improve the cart page".into(),
            ..ready()
        },
        &Rules::default(),
    );
    let started = assess(
        &Facts {
            stage: "building".into(),
            ..ready()
        },
        &Rules::default(),
    );
    let all = vec![a.clone(), a, b, started];
    assert_eq!(summary(&all), "2 ready · 1 needs a plan");
    assert_eq!(counts(&all)["too_big"], 0);
    assert_eq!(counts(&all)["ready"], 2);
}

#[test]
fn the_give_preview_reads_the_first_reason() {
    let r = assess(
        &Facts {
            repos: vec![],
            ..ready()
        },
        &Rules::default(),
    );
    let (ok, why) = for_give(&r).unwrap();
    assert!(!ok);
    assert!(why.starts_with("Needs a decision: No repository"));
}
