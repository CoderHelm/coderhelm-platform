//! Permission asks against the AWS stand-in: a held round asks, only its
//! person answers, "always" writes the person's own lists (bounded by the
//! team for commands), a learned host can't be allowed once, and the next
//! poll carries the host. Invented data only.

use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::{Extension, Json};
use runner_api::asks::{AskAnswer, AskAnswerBody, AskKind, AskPost};
use runner_api::run::ClaimRequest;

use super::asks;
use super::runner;
use super::tests::{bearer, beat, claims, enrol, poll, read, seed_run, setup, PRIYA, SAM, TEAM};

#[tokio::test]
async fn a_round_asks_its_person_and_always_writes_their_lists() {
    let (f, state) = setup().await;
    let (tok, _, _) = enrol(&state, "Priya's MacBook").await;
    seed_run(&f, &state, "RUN7", "SHOP-418").await;
    let (_, v) = poll(&state, &tok, beat()).await;
    let offer = v["offers"][0].clone();
    let (s, claimed) = read(
        runner::claim(
            State(state.clone()),
            bearer(&tok),
            Path("RUN7".into()),
            Json(ClaimRequest {
                offer_id: offer["offer_id"].as_str().unwrap().into(),
            }),
        )
        .await,
    )
    .await;
    assert_eq!(s, StatusCode::OK, "{claimed}");
    let epoch = claimed["epoch"].as_u64().unwrap();
    let post = |kind, subject: &str, learned| AskPost {
        round: 1,
        epoch,
        kind,
        subject: subject.into(),
        learned,
    };

    // A stale epoch is refused.
    let (s, _) = read(
        asks::ask(
            State(state.clone()),
            bearer(&tok),
            Path("RUN7".into()),
            Json(AskPost {
                epoch: epoch + 5,
                ..post(AskKind::Command, "pnpm test:e2e", false)
            }),
        )
        .await,
    )
    .await;
    assert_eq!(s, StatusCode::CONFLICT);

    let (s, cmd) = read(
        asks::ask(
            State(state.clone()),
            bearer(&tok),
            Path("RUN7".into()),
            Json(post(AskKind::Command, "pnpm  test:e2e", false)),
        )
        .await,
    )
    .await;
    assert_eq!(s, StatusCode::OK, "{cmd}");
    assert_eq!(cmd["subject"], "pnpm test:e2e");
    assert_eq!(cmd["answer"], "pending");
    assert_eq!(cmd["can_always"], true);
    let cmd_id = cmd["ask_id"].as_str().unwrap().to_string();

    // A setup command's ask is for one commit: never for good.
    let (s, setup_ask) = read(
        asks::ask(
            State(state.clone()),
            bearer(&tok),
            Path("RUN7".into()),
            Json(post(
                AskKind::Setup,
                "pnpm install at commit 0123456789ab",
                false,
            )),
        )
        .await,
    )
    .await;
    assert_eq!(s, StatusCode::OK, "{setup_ask}");
    assert_eq!(setup_ask["can_always"], false);
    let setup_id = setup_ask["ask_id"].as_str().unwrap().to_string();
    for (who, login, code) in [
        (SAM, None, StatusCode::FORBIDDEN),
        (PRIYA, Some("priya-raman"), StatusCode::OK),
    ] {
        let (s, a) = read(
            asks::run_answer(
                State(state.clone()),
                Extension(claims(who, "member", login)),
                Path(("RUN7".into(), setup_id.clone())),
                Json(AskAnswerBody {
                    answer: AskAnswer::Always,
                }),
            )
            .await,
        )
        .await;
        assert_eq!(s, code, "{a}");
        if code == StatusCode::OK {
            assert_eq!(a["answer"], "once", "{a}");
        }
    }

    // The list has what waits, and the one that is named when it is over.
    for (id, want) in [
        (None, vec![&cmd_id]),
        (Some(&setup_id), vec![&setup_id, &cmd_id]),
        (Some(&cmd_id), vec![&cmd_id]),
    ] {
        let named = asks::Named { id: id.cloned() };
        let list = asks::machine_asks(State(state.clone()), bearer(&tok), Query(named));
        let (s, v) = read(list.await).await;
        assert_eq!(s, StatusCode::OK, "{v}");
        let all = v["asks"].as_array().unwrap();
        assert_eq!(all.len(), want.len(), "{v}");
        for a in all {
            let id = a["ask_id"].as_str().unwrap();
            assert!(want.iter().any(|w| *w == id), "{v}");
            let over = id == setup_id;
            assert_eq!(a["answer"], if over { "once" } else { "pending" });
        }
    }

    // A secret is never kept.
    let (s, _) = read(
        asks::ask(
            State(state.clone()),
            bearer(&tok),
            Path("RUN7".into()),
            Json(post(
                AskKind::Command,
                "export TOKEN=q8Xr2LmZ7vNw4KpT9sYb3HcJ",
                false,
            )),
        )
        .await,
    )
    .await;
    assert_eq!(s, StatusCode::BAD_REQUEST);

    // Someone else can't answer.
    let (s, _) = read(
        asks::run_answer(
            State(state.clone()),
            Extension(claims(SAM, "member", None)),
            Path(("RUN7".into(), cmd_id.clone())),
            Json(AskAnswerBody {
                answer: AskAnswer::Always,
            }),
        )
        .await,
    )
    .await;
    assert_eq!(s, StatusCode::FORBIDDEN);

    // "Always" with no team list of commands: kept for good. A team list
    // only narrows; it is never needed first.
    let (s, a) = read(
        asks::run_answer(
            State(state.clone()),
            Extension(claims(PRIYA, "member", Some("priya-raman"))),
            Path(("RUN7".into(), cmd_id.clone())),
            Json(AskAnswerBody {
                answer: AskAnswer::Always,
            }),
        )
        .await,
    )
    .await;
    assert_eq!(s, StatusCode::OK, "{a}");
    assert_eq!(a["answer"], "always", "{a}");

    // The round reads it.
    let (_, a) = read(
        asks::ask_status(
            State(state.clone()),
            bearer(&tok),
            Path(("RUN7".into(), cmd_id.clone())),
        )
        .await,
    )
    .await;
    assert_eq!(a["answer"], "always");

    // A host the sandbox refused: learned, no "once", "always" writes it.
    let (_, host) = read(
        asks::ask(
            State(state.clone()),
            bearer(&tok),
            Path("RUN7".into()),
            Json(post(AskKind::Domain, "npm.registry.larkspur.example", true)),
        )
        .await,
    )
    .await;
    assert_eq!(host["learned"], true);
    let host_id = host["ask_id"].as_str().unwrap().to_string();
    // The same host again in the round is the same ask.
    let (_, again) = read(
        asks::ask(
            State(state.clone()),
            bearer(&tok),
            Path("RUN7".into()),
            Json(post(AskKind::Domain, "npm.registry.larkspur.example", true)),
        )
        .await,
    )
    .await;
    assert_eq!(again["ask_id"], host["ask_id"]);
    let answer = |choice| {
        let state = state.clone();
        let id = host_id.clone();
        async move {
            read(
                asks::run_answer(
                    State(state),
                    Extension(claims(PRIYA, "member", Some("priya-raman"))),
                    Path(("RUN7".into(), id)),
                    Json(AskAnswerBody { answer: choice }),
                )
                .await,
            )
            .await
        }
    };
    let (s, _) = answer(AskAnswer::Once).await;
    assert_eq!(s, StatusCode::BAD_REQUEST);
    let (s, a) = answer(AskAnswer::Always).await;
    assert_eq!(s, StatusCode::OK, "{a}");
    assert_eq!(a["answer"], "always");
    let (s, _) = answer(AskAnswer::Deny).await;
    assert_eq!(s, StatusCode::CONFLICT, "answered once only");

    // The next poll carries the host and the command for this machine and
    // repository.
    let (_, v) = poll(&state, &tok, beat()).await;
    assert_eq!(
        v["person"]["allowed_commands"][0]["shape"], "pnpm test:e2e *",
        "{v}"
    );
    let kept = v["person"]["allowed_commands"].as_array().unwrap().len();
    assert_eq!(kept, 1, "the setup command isn't kept: {v}");
    assert_eq!(
        v["person"]["allowed_domains"][0]["host"], "npm.registry.larkspur.example",
        "{v}"
    );

    // The person's list on Your machine, newest first.
    let (_, mine) = read(
        asks::my_asks(
            State(state.clone()),
            Extension(claims(PRIYA, "member", Some("priya-raman"))),
        )
        .await,
    )
    .await;
    // The setup command's, the test command's and the host's.
    assert_eq!(mine["asks"].as_array().unwrap().len(), 3);
    // A production-looking host can't be added for good.
    let (_, prod) = read(
        asks::ask(
            State(state.clone()),
            bearer(&tok),
            Path("RUN7".into()),
            Json(post(AskKind::Domain, "db.prod.larkspur.example", true)),
        )
        .await,
    )
    .await;
    assert_eq!(prod["can_always"], false);
}

#[tokio::test]
async fn a_tool_of_the_persons_own_mcp_server_is_asked_and_always_allows_it_here() {
    let (f, state) = setup().await;
    let (tok, _, _) = enrol(&state, "Priya's MacBook").await;
    seed_run(&f, &state, "RUN9", "SHOP-420").await;
    let (_, v) = poll(&state, &tok, beat()).await;
    let offer = v["offers"][0].clone();
    let (s, claimed) = read(
        runner::claim(
            State(state.clone()),
            bearer(&tok),
            Path("RUN9".into()),
            Json(ClaimRequest {
                offer_id: offer["offer_id"].as_str().unwrap().into(),
            }),
        )
        .await,
    )
    .await;
    assert_eq!(s, StatusCode::OK, "{claimed}");
    let epoch = claimed["epoch"].as_u64().unwrap();
    let post = |subject: &str| AskPost {
        round: 1,
        epoch,
        kind: AskKind::Tool,
        subject: subject.into(),
        learned: false,
    };
    // Not a server and a tool: refused.
    let (s, _) = read(
        asks::ask(
            State(state.clone()),
            bearer(&tok),
            Path("RUN9".into()),
            Json(post("delete everything")),
        )
        .await,
    )
    .await;
    assert_eq!(s, StatusCode::BAD_REQUEST);
    let (s, a) = read(
        asks::ask(
            State(state.clone()),
            bearer(&tok),
            Path("RUN9".into()),
            Json(post("aws-admin/delete_stack {\"StackName\":\"web-dev\"}")),
        )
        .await,
    )
    .await;
    assert_eq!(s, StatusCode::OK, "{a}");
    assert_eq!(a["kind"], "tool");
    assert_eq!(a["can_always"], true);
    let id = a["ask_id"].as_str().unwrap().to_string();
    let (s, a) = read(
        asks::run_answer(
            State(state.clone()),
            Extension(claims(PRIYA, "member", Some("priya-raman"))),
            Path(("RUN9".into(), id)),
            Json(AskAnswerBody {
                answer: AskAnswer::Always,
            }),
        )
        .await,
    )
    .await;
    assert_eq!(s, StatusCode::OK, "{a}");
    assert_eq!(a["answer"], "always");
    // The next poll carries the tool for this machine and repository; the
    // arguments of that one call are not part of it. The machine runs a
    // version that handles "Use my MCP servers" safely, so the server
    // delivers it (older runners get the feature turned off).
    let mut poll_beat = beat();
    poll_beat.runner_version = runner_api::own_mcp::MIN_SAFE_VERSION.into();
    let (_, v) = poll(&state, &tok, poll_beat).await;
    let t = &v["person"]["allowed_tools"][0];
    assert_eq!(t["server"], "aws-admin", "{v}");
    assert_eq!(t["tool"], "delete_stack");
    assert_eq!(t["on"], true);
    assert!(t["note"].as_str().unwrap().contains("SHOP-420"), "{t}");
    assert!(!v.to_string().contains("web-dev"));
}

#[tokio::test]
async fn only_the_machines_owner_answers_and_the_run_knows_whose_ticket_it_is() {
    use aws_sdk_dynamodb::types::AttributeValue;
    for (assignee, theirs) in [(PRIYA, true), (SAM, false)] {
        let (f, state) = setup().await;
        let (tok, _, _) = enrol(&state, "Priya's MacBook").await;
        seed_run(&f, &state, "RUN11", "SHOP-421").await;
        let set = [("assignee_id", AttributeValue::S(assignee.into()))];
        super::tables(&state)
            .set_run(TEAM, "RUN11", &set)
            .await
            .unwrap();
        let (_, v) = poll(&state, &tok, beat()).await;
        let offer = v["offers"][0]["offer_id"].as_str().unwrap().to_string();
        let (s, claimed) = read(
            runner::claim(
                State(state.clone()),
                bearer(&tok),
                Path("RUN11".into()),
                Json(ClaimRequest { offer_id: offer }),
            )
            .await,
        )
        .await;
        assert_eq!(s, StatusCode::OK, "{claimed}");
        assert_eq!(claimed["owners_ticket"], theirs, "{claimed}");
        for (kind, subject) in [
            (AskKind::Tool, "notes/create_page"),
            (AskKind::Command, "pnpm test:e2e"),
        ] {
            let post = AskPost {
                round: 1,
                epoch: claimed["epoch"].as_u64().unwrap(),
                kind,
                subject: subject.into(),
                learned: false,
            };
            let (s, a) = read(
                asks::ask(
                    State(state.clone()),
                    bearer(&tok),
                    Path("RUN11".into()),
                    Json(post),
                )
                .await,
            )
            .await;
            assert_eq!(s, StatusCode::OK, "{a}");
            let id = a["ask_id"].as_str().unwrap().to_string();
            for (who, code) in [(SAM, StatusCode::FORBIDDEN), (PRIYA, StatusCode::OK)] {
                let (s, a) = read(
                    asks::run_answer(
                        State(state.clone()),
                        Extension(claims(who, "member", None)),
                        Path(("RUN11".into(), id.clone())),
                        Json(AskAnswerBody {
                            answer: AskAnswer::Once,
                        }),
                    )
                    .await,
                )
                .await;
                assert_eq!(s, code, "{a}");
            }
        }
    }
}

/// A round of `run` that Priya's machine holds: the machine's token and the
/// ask it made of `subject`.
async fn asked(
    f: &crate::fake_aws::Fake,
    state: &super::Shared,
    run: &str,
    subject: &str,
) -> (String, AskPost, String) {
    let (tok, _, _) = enrol(state, "Priya's MacBook").await;
    seed_run(f, state, run, "SHOP-430").await;
    let (_, v) = poll(state, &tok, beat()).await;
    let offer_id = v["offers"][0]["offer_id"].as_str().unwrap().to_string();
    let claimed = runner::claim(
        State(state.clone()),
        bearer(&tok),
        Path(run.into()),
        Json(ClaimRequest { offer_id }),
    );
    let (s, claimed) = read(claimed.await).await;
    assert_eq!(s, StatusCode::OK, "{claimed}");
    let post = AskPost {
        round: 1,
        epoch: claimed["epoch"].as_u64().unwrap(),
        kind: AskKind::Command,
        subject: subject.into(),
        learned: false,
    };
    let (s, a) = put(state, &tok, run, &post).await;
    assert_eq!(s, StatusCode::OK, "{a}");
    (tok, post, a["ask_id"].as_str().unwrap().into())
}

async fn put(
    state: &super::Shared,
    tok: &str,
    run: &str,
    post: &AskPost,
) -> (StatusCode, serde_json::Value) {
    let to = Path(run.to_string());
    read(asks::ask(State(state.clone()), bearer(tok), to, Json(post.clone())).await).await
}

/// Priya answers on the run page.
async fn says(
    state: &super::Shared,
    run: &str,
    id: &str,
    answer: AskAnswer,
) -> (StatusCode, serde_json::Value) {
    let answered = asks::run_answer(
        State(state.clone()),
        Extension(claims(PRIYA, "member", Some("priya-raman"))),
        Path((run.into(), id.into())),
        Json(AskAnswerBody { answer }),
    );
    read(answered.await).await
}

async fn status(state: &super::Shared, tok: &str, run: &str, id: &str) -> serde_json::Value {
    let to = Path((run.to_string(), id.to_string()));
    let (s, a) = read(asks::ask_status(State(state.clone()), bearer(tok), to).await).await;
    assert_eq!(s, StatusCode::OK, "{a}");
    a
}

/// `first` is about to be written when `then` happens.
async fn overtaken<T>(
    f: &crate::fake_aws::Fake,
    first: impl std::future::Future<Output = (StatusCode, serde_json::Value)> + Send + 'static,
    then: impl std::future::Future<Output = T>,
) -> ((StatusCode, serde_json::Value), T) {
    let held = f.store.stop_object_write("/asks.json");
    let first = tokio::spawn(first);
    held.came.notified().await;
    let then = then.await;
    held.go.notify_one();
    (first.await.unwrap(), then)
}

#[tokio::test]
async fn of_two_answers_at_once_one_counts_and_the_other_is_told() {
    let (f, state) = setup().await;
    let (tok, _, id) = asked(&f, &state, "RUN21", "pnpm test:e2e").await;
    let (st, i) = (state.clone(), id.clone());
    let yes = async move { says(&st, "RUN21", &i, AskAnswer::Once).await };
    let no = says(&state, "RUN21", &id, AskAnswer::Deny);
    let ((yes, why), (no, _)) = overtaken(&f, yes, no).await;
    assert_eq!((yes, no), (StatusCode::CONFLICT, StatusCode::OK), "{why}");
    assert_eq!(why["message"], "This ask is already answered.");
    assert_eq!(status(&state, &tok, "RUN21", &id).await["answer"], "deny");
}

#[tokio::test]
async fn an_ask_that_comes_during_an_answer_stays_and_so_does_the_answer() {
    let (f, state) = setup().await;
    let (tok, post, id) = asked(&f, &state, "RUN22", "pnpm test:e2e").await;
    let next = AskPost {
        subject: "pnpm build".into(),
        ..post
    };
    // The answer is overtaken by the ask, then an ask by an answer.
    let (st, i) = (state.clone(), id.clone());
    let yes = async move { says(&st, "RUN22", &i, AskAnswer::Once).await };
    let ((s, a), (s2, second)) = overtaken(&f, yes, put(&state, &tok, "RUN22", &next)).await;
    assert_eq!((s, s2), (StatusCode::OK, StatusCode::OK), "{a} {second}");
    let second = second["ask_id"].as_str().unwrap().to_string();
    let (st, t) = (state.clone(), tok.clone());
    let third = async move { put(&st, &t, "RUN22", &next).await };
    let no = says(&state, "RUN22", &second, AskAnswer::Deny);
    let ((s, third), (s2, a)) = overtaken(&f, third, no).await;
    assert_eq!((s, s2), (StatusCode::OK, StatusCode::OK), "{third} {a}");
    let third = third["ask_id"].as_str().unwrap();
    for (id, answer) in [(&*id, "once"), (&*second, "deny"), (third, "pending")] {
        assert_eq!(status(&state, &tok, "RUN22", id).await["answer"], answer);
    }
}

#[tokio::test]
async fn an_always_that_a_no_overtakes_leaves_no_rule() {
    let (f, state) = setup().await;
    let (tok, _, id) = asked(&f, &state, "RUN23", "pnpm test:e2e").await;
    let (st, i) = (state.clone(), id.clone());
    let always = async move { says(&st, "RUN23", &i, AskAnswer::Always).await };
    let no = says(&state, "RUN23", &id, AskAnswer::Deny);
    let ((always, why), (no, _)) = overtaken(&f, always, no).await;
    assert_eq!(
        (always, no),
        (StatusCode::CONFLICT, StatusCode::OK),
        "{why}"
    );
    let set = super::tables(&state)
        .settings_of(TEAM, PRIYA)
        .await
        .unwrap();
    assert!(
        set.allowed_commands.is_empty(),
        "{:?}",
        set.allowed_commands
    );
    assert_eq!(status(&state, &tok, "RUN23", &id).await["answer"], "deny");
}

#[tokio::test]
async fn an_always_whose_rule_cannot_be_saved_allows_it_once_and_says_so() {
    let (f, state) = setup().await;
    let (tok, _, id) = asked(&f, &state, "RUN24", "pnpm test:e2e").await;
    let (st, i) = (state.clone(), id.clone());
    let always = async move { says(&st, "RUN24", &i, AskAnswer::Always).await };
    // The answer counts, then the person's settings can't be read.
    let table = state.config.settings_table_name.clone();
    let breaks = async { f.store.fail_reads(&table, TEAM) };
    let ((s, a), ()) = overtaken(&f, always, breaks).await;
    f.store.works_again();
    assert_eq!((s, &a["answer"]), (StatusCode::OK, &"once".into()), "{a}");
    assert!(a["note"].as_str().unwrap().contains("Allowed once"), "{a}");
    let kept = status(&state, &tok, "RUN24", &id).await;
    assert_eq!((&kept["answer"], &kept["note"]), (&a["answer"], &a["note"]));
    let set = super::tables(&state)
        .settings_of(TEAM, PRIYA)
        .await
        .unwrap();
    assert!(set.allowed_commands.is_empty());
}

/// Not even the note about it can be written: the person still hears that it
/// was allowed once only.
#[tokio::test]
async fn an_always_that_cannot_be_put_right_is_still_told_as_once() {
    let (f, state) = setup().await;
    let (_, _, id) = asked(&f, &state, "RUN26", "pnpm test:e2e").await;
    let first = f.store.stop_object_write("/asks.json");
    let st = state.clone();
    let always = tokio::spawn(async move { says(&st, "RUN26", &id, AskAnswer::Always).await });
    first.came.notified().await;
    f.store.fail_reads(&state.config.settings_table_name, TEAM);
    let second = f.store.stop_object_write("/asks.json");
    first.go.notify_one();
    second.came.notified().await;
    f.store.fail_puts(Some("/asks.json"));
    second.go.notify_one();
    let (s, a) = always.await.unwrap();
    f.store.fail_puts(None);
    f.store.works_again();
    assert_eq!((s, &a["answer"]), (StatusCode::OK, &"once".into()), "{a}");
    assert!(a["note"].as_str().unwrap().contains("Allowed once"), "{a}");
}

#[tokio::test]
async fn a_new_rule_that_would_not_hold_is_not_saved_and_an_old_one_stays() {
    use super::dash;
    use axum::http::HeaderMap;
    use runner_api::machines::{AllowedCommand, PersonSettings};
    let (_f, state) = setup().await;
    enrol(&state, "Priya's MacBook").await;
    let t = super::tables(&state);
    let device = t.devices(TEAM).await.unwrap()[0].device_id.clone();
    let rule = |shape: &str| AllowedCommand {
        shape: shape.into(),
        repo: super::tests::REPO.into(),
        note: String::new(),
        on: true,
    };
    let save = |set: PersonSettings| {
        let state = state.clone();
        async move {
            let who = Extension(claims(PRIYA, "member", Some("priya-raman")));
            let saved = dash::save_settings(State(state), who, HeaderMap::new(), Json(set));
            read(saved.await).await
        }
    };
    // One that was saved before this was looked at.
    let mut set = t.settings_of(TEAM, PRIYA).await.unwrap();
    let old = rule("npm test && npm run build *");
    set.allowed_commands.insert(device.clone(), vec![old]);
    t.save_settings(TEAM, PRIYA, &set, set.version)
        .await
        .unwrap();
    let mut set = t.settings_of(TEAM, PRIYA).await.unwrap();
    set.slots = 2;
    let (s, v) = save(set).await;
    assert_eq!(s, StatusCode::OK, "{v}");
    for (shape, code) in [
        ("bash -lc ls *", StatusCode::BAD_REQUEST),
        ("./gradlew test *", StatusCode::BAD_REQUEST),
        ("make lint *", StatusCode::OK),
    ] {
        let mut set = t.settings_of(TEAM, PRIYA).await.unwrap();
        let list = set.allowed_commands.get_mut(&device).unwrap();
        list.push(rule(shape));
        let (s, v) = save(set).await;
        assert_eq!(s, code, "{shape}: {v}");
        if code != StatusCode::OK {
            assert!(v["message"].as_str().unwrap().contains(shape), "{v}");
        }
    }
}

/// The second line runs too, whatever the comment before it says.
#[tokio::test]
async fn a_command_of_two_lines_is_shown_as_two_and_never_becomes_a_rule() {
    let (f, state) = setup().await;
    let two = "pnpm test # quick check\nnode clean.js --all";
    let (tok, _, id) = asked(&f, &state, "RUN25", two).await;
    let a = status(&state, &tok, "RUN25", &id).await;
    assert_eq!(
        a["subject"],
        "pnpm test # quick check [new line] node clean.js --all"
    );
    assert_eq!(a["can_always"], false);
    let (s, a) = says(&state, "RUN25", &id, AskAnswer::Always).await;
    assert_eq!((s, &a["answer"]), (StatusCode::OK, &"once".into()), "{a}");
    let set = super::tables(&state)
        .settings_of(TEAM, PRIYA)
        .await
        .unwrap();
    assert!(set.allowed_commands.is_empty());
}
