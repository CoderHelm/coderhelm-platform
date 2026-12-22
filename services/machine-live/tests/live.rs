//! A person's terminal and changes, through the program's own routes.

use std::path::{Path, PathBuf};
use std::time::Duration;

use axum::body::Body;
use axum::http::{Request, StatusCode};
use axum::Router;
use futures::StreamExt;
use tower::ServiceExt;

fn repo(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("machine-live-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    git(&dir, &["init", "-q"]);
    std::fs::write(dir.join("basket.ts"), "export const max = 3;\n").unwrap();
    std::fs::write(dir.join("old.ts"), "old\n").unwrap();
    std::fs::write(dir.join(".gitignore"), "node_modules\n").unwrap();
    git(&dir, &["add", "-A"]);
    git(&dir, &["commit", "-q", "-m", "start"]);
    dir
}

fn git(dir: &Path, args: &[&str]) {
    let ok = std::process::Command::new("git")
        .arg("-C")
        .arg(dir)
        .args(["-c", "user.name=t", "-c", "user.email=t@example.com"])
        .args(["-c", "commit.gpgsign=false"])
        .args(args)
        .status()
        .unwrap();
    assert!(ok.success(), "git {args:?}");
}

async fn post(app: &Router, path: &str, id: &str, body: &str) -> StatusCode {
    let req = Request::post(path)
        .header("x-id", id)
        .body(Body::from(body.to_string()))
        .unwrap();
    app.clone().oneshot(req).await.unwrap().status()
}

/// Reads the output from `after` until `want` shows; what it read and where
/// the answer started.
async fn until(app: &Router, after: u64, want: &str) -> (String, u64) {
    let req = Request::get(format!("/output?after={after}"))
        .body(Body::empty())
        .unwrap();
    let res = app.clone().oneshot(req).await.unwrap();
    let from: u64 = res.headers()["x-from"].to_str().unwrap().parse().unwrap();
    let mut s = res.into_body().into_data_stream();
    let mut got = String::new();
    let read = tokio::time::timeout(Duration::from_secs(20), async {
        while !got.contains(want) {
            got.push_str(&String::from_utf8_lossy(&s.next().await.unwrap().unwrap()));
        }
    })
    .await;
    assert!(read.is_ok(), "no {want:?} in {got:?}");
    (got, from)
}

#[tokio::test]
async fn what_is_typed_runs_once_and_shows_again_to_who_connects_later() {
    let dir = repo("shell");
    let app = machine_live::app(dir.clone());
    // The sum shows only when the shell ran it.
    for _ in 0..2 {
        let code = post(&app, "/input", "a1", "echo sum=$((20+22))\n").await;
        assert_eq!(code, StatusCode::OK);
    }
    let (_, from) = until(&app, 0, "sum=42").await;
    assert_eq!(from, 0);
    post(&app, "/size?cols=132&rows=40", "", "").await;
    post(
        &app,
        "/input",
        "a2",
        "stty size; pwd; test -t 0 && echo is=$((1+1))\n",
    )
    .await;
    // Somebody else, from the start: everything, and the typing once.
    let (all, _) = until(&app, 0, "is=2").await;
    assert_eq!(all.matches("sum=42").count(), 1, "{all}");
    assert!(all.contains("40 132"), "{all}");
    assert!(
        all.contains(dir.file_name().unwrap().to_str().unwrap()),
        "{all}"
    );
    // A password is asked for: what is typed then is in no answer.
    post(&app, "/input", "p1", "read -s P; echo len=${#P}\n").await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    let req = Request::post("/input")
        .header("x-id", "p2")
        .body(Body::from("fernway\n"))
        .unwrap();
    let res = app.clone().oneshot(req).await.unwrap().into_body();
    let said = axum::body::to_bytes(res, 1024).await.unwrap();
    assert!(!String::from_utf8_lossy(&said).contains("fernway"));
    until(&app, 0, "len=7").await;
    // Leaving the shell starts another, in the same terminal.
    post(&app, "/input", "a3", "exit\n").await;
    until(&app, 0, "The shell ended.").await;
    post(&app, "/input", "a4", "echo again=$((3*3))\n").await;
    until(&app, 0, "again=9").await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn every_change_counts_committed_or_not_and_the_patch_applies() {
    let dir = repo("changes");
    std::fs::write(dir.join("basket.ts"), "export const max = 5;\n").unwrap();
    git(&dir, &["commit", "-q", "-am", "mine"]);
    std::fs::write(dir.join("new file.ts"), "new\n").unwrap();
    std::fs::write(dir.join("logo.png"), [0u8, 159, 146, 150, 0, 1]).unwrap();
    std::fs::remove_file(dir.join("old.ts")).unwrap();
    std::fs::create_dir_all(dir.join("node_modules")).unwrap();
    std::fs::write(dir.join("node_modules/x"), "x").unwrap();
    let got = machine_live::changes::of(&dir).await.unwrap();
    let names: Vec<String> = got
        .files
        .iter()
        .map(|f| format!("{} {}", f.status, f.path))
        .collect();
    assert_eq!(
        names,
        ["M basket.ts", "A logo.png", "A new file.ts", "D old.ts"]
    );
    assert!(!got.too_large);
    let modes: Vec<&str> = got.files.iter().map(|f| f.mode.as_str()).collect();
    assert_eq!(modes, ["100644", "100644", "100644", ""]);
    // What a commit is made of: the bytes as they are.
    assert_eq!(got.files[1].content, "AJ+SlgAB");
    assert_eq!(got.files[2].content, "bmV3Cg==");
    assert_eq!(got.files[3].content, "");

    // On a fresh copy of the start, the patch gives the same files.
    let fresh = repo("changes-fresh");
    std::fs::write(fresh.join("../p.patch"), &got.patch).unwrap();
    git(&fresh, &["apply", "--index", "../p.patch"]);
    assert_eq!(
        std::fs::read(fresh.join("logo.png")).unwrap(),
        [0u8, 159, 146, 150, 0, 1]
    );
    assert!(!fresh.join("old.ts").exists());
    for d in [dir, fresh] {
        let _ = std::fs::remove_dir_all(d);
    }
}
