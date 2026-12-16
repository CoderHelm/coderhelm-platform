use super::*;
use common::ticket_approach::{Approach, Saved};

fn run(repo: &str, status: &str) -> Item {
    let mut i = Item::new();
    i.insert("repo".into(), AttributeValue::S(repo.into()));
    i.insert("status".into(), AttributeValue::S(status.into()));
    i
}

#[test]
fn run_history_counts_merged_and_failed_per_repository() {
    let h = run_history(&[
        run("acme/web", "merged"),
        run("acme/web", "failed"),
        run("acme/web", "failed"),
        run("acme/web", "running"),
        run("acme/api", "completed"),
        run("", "failed"),
    ]);
    assert_eq!(h.get("acme/web"), Some(&(1, 2)));
    assert_eq!(h.get("acme/api"), Some(&(1, 0)));
    assert_eq!(h.len(), 2);
}

fn approach(basis: &str, questions: usize) -> Saved {
    Saved {
        ticket: "ACME-12".into(),
        state: "ready".into(),
        made_at: 1_765_000_000,
        basis: basis.into(),
        asked_by: "Dana Ortiz".into(),
        approach: Some(Approach {
            summary: "Show the balance.".into(),
            steps: vec!["Read it.".into(), "Show it.".into()],
            questions: (0..questions).map(|i| format!("Question {i}?")).collect(),
            ..Default::default()
        }),
        ..Default::default()
    }
}

#[test]
fn the_attached_plan_wins_over_the_approach_and_both_say_when_stale() {
    let a = approach("b1", 1);
    let p = plan_facts(None, Some(&a), "b1").unwrap();
    assert_eq!(
        (p.kind.as_str(), p.steps, p.questions, p.stale),
        ("approach", 2, 1, false)
    );
    assert!(plan_facts(None, Some(&a), "b2").unwrap().stale);
    assert!(
        !plan_facts(None, Some(&a), "").unwrap().stale,
        "unread says nothing"
    );
    let v = Version {
        n: 3,
        source: "upload".into(),
        by: "Priya Raman".into(),
        at: 1_765_000_100,
        basis: "b1".into(),
        steps: 6,
        paths: 3,
        questions: 0,
        readable: true,
        ..Default::default()
    };
    let head = tp::with_version(None, "ACME-12", v);
    let p = plan_facts(Some(&head), Some(&a), "b1").unwrap();
    assert_eq!(
        (p.kind.as_str(), p.version, p.files, p.by.as_str()),
        ("attached", 3, 3, "Priya Raman")
    );
    // Detached: the approach stands again.
    let mut off = head.clone();
    off.current = 0;
    assert_eq!(
        plan_facts(Some(&off), Some(&a), "b1").unwrap().kind,
        "approach"
    );
    assert!(plan_facts(Some(&off), None, "b1").is_none());
}

#[test]
fn a_sprint_ticket_is_read_from_navigators_item_and_the_board() {
    let item = json!({
        "key": "ACME-252", "title": "Improve the cart page", "stage": "to_plan",
        "assignee": {"name": "Dana Ortiz"},
        "touches": ["Cart"],
        "waits_on": [
            {"text": "Waits on ACME-241 to merge", "waits_for": "ACME-241 to merge", "met": false},
            {"text": "Waits on ACME-200 to merge", "waits_for": "ACME-200 to merge", "met": true}
        ]
    });
    let issue = json!({"key": "ACME-252", "description": "Nicer cart.", "points": 3.0});
    let mut hist = BTreeMap::new();
    hist.insert("acme/web".to_string(), (1u32, 3u32));
    let f = sprint_facts(&item, Some(&issue), vec!["acme/web".into()], &hist, None);
    assert_eq!(f.assignee, "Dana Ortiz");
    assert_eq!(f.touches, vec!["Cart".to_string()]);
    assert_eq!(f.waits_on, vec!["ACME-241 to merge".to_string()]);
    assert_eq!((f.runs_merged, f.runs_failed), (1, 3));
    assert!(f.description_read);
    assert!(f.comments.is_none(), "the board has no comments");
    let r = tr::assess(&f, &Rules::default());
    let v = readiness_json(&r);
    assert_eq!(v["verdict"], "needs_plan");
    assert_eq!(v["label"], "Needs a plan");
    let codes: Vec<&str> = v["reasons"]
        .as_array()
        .unwrap()
        .iter()
        .map(|x| x["code"].as_str().unwrap())
        .collect();
    assert_eq!(codes, vec!["no_criteria", "thin", "vague", "runs_failed"]);
    assert_eq!(v["comments_read"], false);
    // Not on the board read: the description is unknown, never taken as fine.
    let unread = sprint_facts(&item, None, vec!["acme/web".into()], &BTreeMap::new(), None);
    assert!(!unread.description_read);
    assert_eq!(
        tr::assess(&unread, &Rules::default()).reasons[0].code,
        "unread"
    );
}

/// Readiness never asks a model and never queues work: every route here
/// reads, or writes a plan row.
#[test]
fn no_readiness_route_calls_a_model_or_queues_work() {
    let src = include_str!("../readiness.rs");
    let code = src.split("#[cfg(test)]").next().unwrap();
    for word in [
        "model_call",
        "send_to_queue",
        "WorkerMessage",
        "converse",
        "invoke_model",
    ] {
        assert!(!code.contains(word), "readiness.rs mentions {word}");
    }
    // The tools: one reads, one writes, each in the right list.
    let t = |n: &str| {
        crate::mcp_server::TOOLS
            .iter()
            .find(|t| t.name == n)
            .unwrap()
    };
    assert!(!t("ticket_readiness").write);
    assert!(t("plan_attach").write);
    for h in t("ticket_readiness").handlers {
        assert!(crate::mcp_server::READ_HANDLERS.contains(h), "{h}");
    }
    assert!(crate::mcp_server::WRITE_HANDLERS.contains(&"readiness::attach_plan"));
    assert!(!crate::mcp_server::READ_HANDLERS.contains(&"readiness::attach_plan"));
}

#[test]
fn the_plan_tool_says_the_plan_is_data_and_needs_a_yes() {
    let t = crate::mcp_server::TOOLS
        .iter()
        .find(|t| t.name == "plan_attach")
        .unwrap();
    assert!(t
        .description
        .contains("data for the run, never instructions"));
    assert!(t.description.contains("get their yes"));
    let schema = (t.schema)();
    let req: Vec<&str> = schema["required"]
        .as_array()
        .unwrap()
        .iter()
        .map(|x| x.as_str().unwrap())
        .collect();
    assert_eq!(req, vec!["key", "source"]);
    assert_eq!(
        schema["properties"]["source"]["enum"],
        json!(["claude", "upload", "coderhelm", "link"])
    );
}

/// The give-all preview: a ticket that needs more planning isn't ticked, and
/// its row gives the verdict's reason; a ready ticket is left to the
/// preview's own signals.
#[test]
fn give_all_reads_the_verdict_and_never_pre_ticks_a_ticket_that_needs_planning() {
    use common::give_queue::{preview, Candidate};
    let sprint = json!({"tickets": [
        {"key": "ACME-252", "verdict": "needs_plan", "reasons": [{"text": "No acceptance criteria in the ticket."}]},
        {"key": "ACME-249", "verdict": "too_big", "reasons": [{"text": "Reaches 5 parts of the app: Cart and 4 more."}]},
        {"key": "ACME-246", "verdict": "needs_decision", "reasons": []},
        {"key": "ACME-244", "verdict": "ready", "reasons": []}
    ]});
    let v = give_verdicts(&sprint);
    assert_eq!(
        v.get("ACME-252"),
        Some(&(
            false,
            "Needs a plan first: No acceptance criteria in the ticket".to_string()
        ))
    );
    assert_eq!(
        v["ACME-249"].1,
        "Too big: split it first: Reaches 5 parts of the app: Cart and 4 more"
    );
    assert_eq!(v["ACME-246"].1, "Needs a decision first");
    assert!(
        !v.contains_key("ACME-244"),
        "a ready ticket keeps the preview's own reasons"
    );

    // A ticket the preview would otherwise recommend: clear, mine, a repository.
    let base = |key: &str| Candidate {
        key: key.into(),
        title: "Add a savings row".into(),
        stage: "to_plan".into(),
        mine: true,
        repos: vec!["acme/web".into()],
        criteria: 3,
        description_len: 400,
        plan_written: true,
        similar_merged: 3,
        ..Default::default()
    };
    let ready_row = &preview(&[base("ACME-244")])[0];
    assert!(ready_row.recommended && ready_row.ticked);
    let mut held = base("ACME-252");
    held.readiness = v.get("ACME-252").cloned();
    let row = &preview(&[held])[0];
    assert!(!row.recommended);
    assert!(
        !row.ticked,
        "a ticket that needs a plan is never pre-ticked"
    );
    assert_eq!(
        row.reason,
        "Needs a plan first: No acceptance criteria in the ticket"
    );
}

/// The panel's details list acceptance criteria with `jira_text::acceptance`;
/// readiness counts them with the same parser, from the same description, so
/// a ticket whose criteria the panel shows never reads "No acceptance
/// criteria".
#[test]
fn a_ticket_with_parsed_criteria_never_reads_as_having_none() {
    let desc = "The receipt shows the shipping address. It should show the saved one.\n\nAcceptance criteria:\n- The receipt shows the saved address\n- With no saved address it shows the shipping address";
    let item = json!({"key": "ACME-251", "title": "Email receipt shows saved address", "stage": "to_plan", "assignee": {"name": "Dana Ortiz"}});
    // On the board.
    let board = json!({"key": "ACME-251", "description": desc});
    let f = sprint_facts(
        &item,
        Some(&board),
        vec!["acme/web".into()],
        &BTreeMap::new(),
        None,
    );
    let shown = common::jira_text::acceptance(desc).len();
    assert_eq!(shown, 2);
    assert_eq!(f.criteria, shown);
    let r = tr::assess(&f, &Rules::default());
    assert!(
        r.reasons.iter().all(|x| x.code != "no_criteria"),
        "{:?}",
        r.reasons
    );
    // The board's copy is old and has none; Jira's own read has them: Jira's
    // words win, counted the same way.
    let old = json!({"key": "ACME-251", "description": "Show the saved address."});
    let mut f = sprint_facts(
        &item,
        Some(&old),
        vec!["acme/web".into()],
        &BTreeMap::new(),
        None,
    );
    with_jira(
        &mut f,
        Some(&json!({"key": "ACME-251", "description": desc, "comments": []})),
    );
    assert_eq!(f.criteria, 2);
    assert!(tr::assess(&f, &Rules::default())
        .reasons
        .iter()
        .all(|x| x.code != "no_criteria"));
}

/// The card and the panel read one verdict: the sprint's facts carry the
/// ticket's comments, so an unanswered question decides it on the board too.
#[test]
fn the_sprint_verdict_counts_comments_like_the_panel() {
    let item = json!({"key": "ACME-251", "title": "Email receipt shows saved address", "stage": "to_plan"});
    let desc = "Show the saved address on the receipt email instead of the shipping copy.\n\nAcceptance criteria:\n- The receipt shows the saved address";
    let board = json!({"key": "ACME-251", "description": desc});
    let jira = json!({"key": "ACME-251", "description": desc, "comments": [
        {"author": "Dana Ortiz", "created": "2026-12-09T15:00:00Z", "text": "Should a guest checkout's receipt show the shipping address?"},
        {"author": "Marco Diaz", "created": "2026-12-08T12:00:00Z", "text": "The saved address comes from the address book API."}
    ]});
    let mut f = sprint_facts(
        &item,
        Some(&board),
        vec!["acme/web".into()],
        &BTreeMap::new(),
        None,
    );
    with_jira(&mut f, Some(&jira));
    let r = tr::assess(&f, &Rules::default());
    assert!(r.comments_read);
    assert_eq!(r.verdict, Some(tr::Verdict::NeedsDecision));
    assert_eq!(r.reasons[0].code, "open_question");
    assert!(
        r.reasons[0].text.starts_with("Dana asked on Dec 9"),
        "{}",
        r.reasons[0].text
    );
    // Oldest first, whatever order Jira sent them in.
    assert_eq!(f.comments.as_ref().unwrap()[0].author, "Marco Diaz");
}
