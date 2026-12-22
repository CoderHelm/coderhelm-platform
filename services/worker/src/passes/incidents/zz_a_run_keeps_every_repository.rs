//! zz. A run across two repositories planned both and got both built on a
//! person's machine. The next step read the saved plan back without its
//! repositories and went on in one of them; where it still knew both, the
//! branches held the person's commits, so it took them for a teammate's,
//! started a second branch in each and built the work again.
//!
//! Guarantee: a plan read back has every repository it was written for, and
//! a later step of the run works on the branch the run's own checkpoint
//! names, whoever its commits are by.

use std::collections::HashMap;
use std::sync::Arc;

use serde_json::{json, Value};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

use crate::models::TicketMessage;

// Shared with any other test that needs the stand-in state.
#[allow(clippy::duplicate_mod)]
#[path = "../../fake_aws_state.rs"]
mod fake_aws_state;

const TEAM: &str = "TEAM#fernway";
const RUN: &str = "run-two-repositories";
const TASKS: &str = "## fernway/shop\n\n- [ ] [modify] `src/cart/summary.ts`: show the gift note\n\n## fernway/mail\n\n- [ ] [modify] `src/order/receipt.ts`: show the gift note\n";

/// The run's storage: S3 objects by their key's last part, and the
/// checkpoints of its repositories by their sort key.
async fn storage(files: HashMap<&'static str, String>, rows: HashMap<String, Value>) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let kept = Arc::new((files, rows));
    tokio::spawn(async move {
        while let Ok((mut sock, _)) = listener.accept().await {
            let kept = kept.clone();
            tokio::spawn(async move {
                let mut buf = Vec::new();
                let mut chunk = [0u8; 8192];
                let (head, body) = loop {
                    let n = sock.read(&mut chunk).await.unwrap_or(0);
                    if n == 0 {
                        return;
                    }
                    buf.extend_from_slice(&chunk[..n]);
                    let text = String::from_utf8_lossy(&buf).to_string();
                    let Some((head, body)) = text.split_once("\r\n\r\n") else {
                        continue;
                    };
                    let len = head
                        .lines()
                        .filter_map(|l| l.split_once(':'))
                        .find(|(k, _)| k.eq_ignore_ascii_case("content-length"))
                        .and_then(|(_, v)| v.trim().parse::<usize>().ok())
                        .unwrap_or(0);
                    if body.len() >= len {
                        break (head.to_string(), body.to_string());
                    }
                };
                let (files, rows) = &*kept;
                let path = head.split(' ').nth(1).unwrap_or("");
                let name = path.split('?').next().unwrap_or("").rsplit('/').next();
                let (status, answer) = if head.starts_with("GET ") {
                    match name.and_then(|n| files.get(n)) {
                        Some(text) => (200, text.clone()),
                        None => (404, String::new()),
                    }
                } else {
                    let asked: Value = serde_json::from_str(&body).unwrap_or(Value::Null);
                    match asked["Key"]["sk"]["S"].as_str().and_then(|k| rows.get(k)) {
                        Some(item) => (200, json!({ "Item": item }).to_string()),
                        None => (200, "{}".to_string()),
                    }
                };
                let out = format!(
                    "HTTP/1.1 {status} X\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{answer}",
                    answer.len()
                );
                let _ = sock.write_all(out.as_bytes()).await;
            });
        }
    });
    url
}

/// The run's message at its `step`th step after the first.
fn message(step: u32) -> TicketMessage {
    TicketMessage {
        team_id: TEAM.into(),
        ticket_id: "SHOP-42".into(),
        repo_owner: "fernway".into(),
        repo_name: "shop".into(),
        continuation: step,
        ..Default::default()
    }
}

#[tokio::test]
async fn the_next_step_reads_the_plan_back_with_every_repository() {
    let files = HashMap::from([
        (
            "triage.json",
            json!({"triage": {"complexity": "simple", "summary": "Show the gift note.",
                "branch_slug": "gift-note", "clarity": "clear", "questions": [],
                "intent": "feature"}})
            .to_string(),
        ),
        (crate::passes::plan::PLAN_RUN_FILE, RUN.to_string()),
        ("proposal.md", "Show the gift note.".to_string()),
        ("design.md", "The note goes under the name.".to_string()),
        ("tasks.md", TASKS.to_string()),
        ("spec.md", String::new()),
    ]);
    let url = storage(files, HashMap::new()).await;
    let state = fake_aws_state::state(&url);
    let own = crate::passes::load_run_plan(&state, &message(2), RUN)
        .await
        .expect("the run's own plan is read back");
    let repos: Vec<String> = own
        .plan
        .repo_tasks
        .iter()
        .map(|r| format!("{}/{}", r.owner, r.name))
        .collect();
    assert_eq!(repos, ["fernway/shop", "fernway/mail"]);
    assert!(own.plan.repo_tasks[1]
        .tasks
        .contains("src/order/receipt.ts"));
}

#[tokio::test]
async fn a_later_step_stays_on_the_branch_the_machine_wrote() {
    // The landing's checkpoint for each repository, as `land_parts` keeps it.
    let row = |repo: &str| {
        (
            crate::passes::repo_checkpoint_key(RUN, "fernway", repo),
            json!({"last_pass": {"S": "implement"},
                "branch": {"S": format!("coderhelm/shop-42-{repo}")}}),
        )
    };
    let url = storage(HashMap::new(), HashMap::from([row("shop"), row("mail")])).await;
    let state = fake_aws_state::state(&url);
    for repo in ["shop", "mail"] {
        assert_eq!(
            crate::passes::repo_branch_of_run(&state, &message(2), RUN, "fernway", repo).await,
            Some(format!("coderhelm/shop-42-{repo}"))
        );
        // A run's first step has no branch of its own yet: whose work a
        // branch holds is still read then.
        assert_eq!(
            crate::passes::repo_branch_of_run(&state, &message(0), RUN, "fernway", repo).await,
            None
        );
    }
    assert_eq!(
        crate::passes::repo_branch_of_run(&state, &message(2), RUN, "fernway", "docs").await,
        None
    );
}

/// The step asks for the run's own branch before it reads whose commits a
/// branch holds.
#[test]
fn the_step_asks_for_its_own_branch_first() {
    let code = include_str!("../mod.rs");
    let from = code
        .find("let mut repo_branches: Vec<String>")
        .expect("the step names each repository's branch");
    let part = &code[from..];
    let own = part.find("repo_branch_of_run(").expect("its own branch");
    let others = part.find("resolve_run_branch(").expect("whose work it is");
    assert!(own < others);
}
