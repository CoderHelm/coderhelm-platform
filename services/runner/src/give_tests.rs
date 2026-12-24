//! Giving back against a real repository on disk that stands in for
//! GitHub, and a small server that stands in for CoderHelm. What must hold
//! in every one: the person's work is whole in their copy, and CoderHelm
//! hears of it only once the branch has it.

use std::io::{BufRead, BufReader, Read, Write};
use std::os::unix::fs::PermissionsExt;
use std::sync::{Arc, Mutex};

use serde_json::{json, Value};

use super::*;
use crate::mainline::tests::{commit, git_in, put};

const REPO: &str = "larkspur/checkout";
const URL: &str = "https://github.com/larkspur/checkout.git";
const BRANCH: &str = "coderhelm/shop-412";

/// The server: what it was sent, and its answers to a give back, in order
/// (then it accepts).
#[derive(Default)]
struct Heard {
    posts: Mutex<Vec<(String, Value)>>,
    answers: Mutex<Vec<(u16, Value)>>,
    push_to: Mutex<String>,
    /// Why there is no branch, from a server that says so.
    no_push: Mutex<Option<Value>>,
}

fn serve(heard: Arc<Heard>) -> String {
    let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let at = format!("http://{}", l.local_addr().unwrap());
    std::thread::spawn(move || {
        for mut s in l.incoming().flatten() {
            let mut r = BufReader::new(s.try_clone().unwrap());
            let mut first = String::new();
            r.read_line(&mut first).unwrap();
            let path = first.split_whitespace().nth(1).unwrap_or("").to_string();
            let mut len = 0;
            loop {
                let mut h = String::new();
                r.read_line(&mut h).unwrap();
                match h.trim().split_once(':') {
                    Some((k, v)) if k.eq_ignore_ascii_case("content-length") => {
                        len = v.trim().parse().unwrap()
                    }
                    Some(_) => {}
                    None => break,
                }
            }
            let mut body = vec![0; len];
            r.read_exact(&mut body).unwrap();
            let body = serde_json::from_slice(&body).unwrap_or_default();
            let (status, a) = if path.ends_with("/takeover") {
                let to = heard.push_to.lock().unwrap().clone();
                let why = heard.no_push.lock().unwrap().clone();
                (
                    200,
                    json!({"run_id": "run_1", "ticket": "SHOP-412", "repo": REPO, "push_to": to, "no_push": why,
                        "was_writing": false, "message": "You already have this run."}),
                )
            } else {
                let mut next = heard.answers.lock().unwrap();
                if path.ends_with("/handed") && !next.is_empty() {
                    next.remove(0)
                } else {
                    (200, json!({"verdict": "accepted", "message": "Taken."}))
                }
            };
            heard.posts.lock().unwrap().push((path, body));
            let a = a.to_string();
            let _ = write!(
                s,
                "HTTP/1.1 {status} X\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{a}",
                a.len()
            );
        }
    });
    at
}

struct World {
    _h: home::testenv::Home,
    heard: Arc<Heard>,
    api: Api,
    /// GitHub's side.
    hub: PathBuf,
    wt: PathBuf,
    h: Handed,
}

/// A run taken over: CoderHelm's own commit is in the copy, the branch
/// isn't on GitHub yet.
fn world(name: &str) -> World {
    let _h = home::testenv::home(name);
    home::ensure().unwrap();
    let heard = Arc::new(Heard::default());
    *heard.push_to.lock().unwrap() = BRANCH.into();
    let api = Api::signed_in(&serve(heard.clone()));
    let hub = home::root().join("hub.git");
    let clone = home::clone_dir(REPO);
    std::fs::create_dir_all(&clone).unwrap();
    git_in(&clone, &["init", "-q", "-b", "main"]);
    put(&clone, "total.txt", "1\n2\n3\n4\n5\n6\n7\n8\n");
    put(&clone, ".gitignore", ".env\n");
    let base = commit(&clone, "main");
    let to = hub.to_string_lossy().to_string();
    git_in(&clone, &["clone", "-q", "--bare", ".", &to]);
    git_in(&clone, &["remote", "add", "origin", URL]);
    git::stand_in::set(URL, &hub);
    let wt = home::work_dir().join("run_1");
    git::add_worktree(&clone, &wt, "coderhelm/run_1", &base).unwrap();
    put(&wt, "saved.txt", "CoderHelm\n");
    let h = handover::keep("run_1", "SHOP-412", REPO, 1, &base, &wt, "", false);
    World {
        _h,
        heard,
        api,
        hub,
        wt,
        h,
    }
}

impl World {
    fn give(&mut self) -> Result<String, Stuck> {
        give(
            &self.api,
            "dev_maple",
            &mut self.h,
            "Keep the icon",
            false,
            &|_| {},
        )
    }
    fn on_hub(&self, args: &[&str]) -> String {
        git_in(&self.hub, args).trim().to_string()
    }
    fn branch(&self) -> String {
        let name = format!("refs/heads/{BRANCH}");
        self.on_hub(&["for-each-ref", "--format=%(objectname)", &name])
    }
    fn file(&self, f: &str) -> String {
        self.on_hub(&["show", &format!("{BRANCH}:{f}")])
    }
    fn told(&self) -> Vec<Value> {
        let p = self.heard.posts.lock().unwrap();
        p.iter()
            .filter(|(p, _)| p.ends_with("/handed"))
            .map(|(_, b)| b.clone())
            .collect()
    }
    /// The run is still theirs and `total.txt` says what they wrote.
    fn still_theirs(&self, says: &str) {
        let kept = handover::mine("run_1").expect("the run is still with them");
        assert!(!kept.given);
        let now = std::fs::read_to_string(self.wt.join("total.txt")).unwrap();
        assert_eq!(now, says);
    }
    /// CoderHelm's commit is on the branch already.
    fn coderhelm_pushed(&self) -> String {
        let to = self.hub.to_string_lossy().to_string();
        let what = format!("{}:refs/heads/{BRANCH}", self.h.tip);
        git_in(&self.wt, &["push", "-q", &to, &what]);
        self.h.tip.clone()
    }
    /// Somebody else's commit on the branch, on top of `from`.
    fn other_push(&self, from: &str, file: &str, text: &str) -> String {
        let other = home::root().join(format!("other-{:x}", rand::random::<u32>()));
        let at = other.to_string_lossy().to_string();
        git_in(&self.hub, &["worktree", "add", "-q", "--detach", &at, from]);
        put(&other, file, text);
        let sha = commit(&other, "a teammate's");
        let name = format!("refs/heads/{BRANCH}");
        git_in(&self.hub, &["update-ref", &name, &sha]);
        sha
    }
    fn hook(&self, name: &str, script: &str) -> PathBuf {
        let p = self.hub.join("hooks").join(name);
        std::fs::create_dir_all(p.parent().unwrap()).unwrap();
        std::fs::write(&p, format!("#!/bin/sh\n{script}\n")).unwrap();
        std::fs::set_permissions(&p, std::fs::Permissions::from_mode(0o755)).unwrap();
        p
    }
}

const MINE: &str = "1\n2\n3\n4\n5\n6\n7\nmine\n";

#[test]
fn everything_goes_on_the_branch_and_then_coderhelm_is_told() {
    let mut w = world("give-all");
    put(&w.wt, "total.txt", MINE);
    git_in(&w.wt, &["commit", "-q", "-am", "My own commit"]);
    put(&w.wt, "new file.txt", "new\n");
    let l = look(&w.h);
    assert_eq!((l.files, l.stuck), (2, None));

    let said = w.give().unwrap();
    assert!(said.contains("goes on from your work"), "{said}");
    assert_eq!(w.file("total.txt"), MINE.trim());
    assert_eq!(w.file("new file.txt"), "new");
    assert_eq!(w.file("saved.txt"), "CoderHelm");
    let subjects = w.on_hub(&["log", "--format=%s", BRANCH]);
    assert_eq!(
        subjects.lines().take(3).collect::<Vec<_>>(),
        [
            "SHOP-412: my changes",
            "My own commit",
            "SHOP-412: work so far, handed over"
        ]
    );
    let told = w.told();
    assert_eq!(told.len(), 1);
    assert_eq!(
        told[0]["pushed"],
        json!({"repo": REPO, "branch": BRANCH, "head": w.branch()})
    );
    assert_eq!(told[0]["note"], "Keep the icon");
    assert_eq!(told[0]["commits"], json!([]));
    // The copy stays, whole, and isn't theirs to give back any more.
    assert!(w.wt.join("new file.txt").is_file());
    assert!(handover::mine("run_1").is_none() && handover::keeps(&w.wt));
}

#[test]
fn a_push_that_fails_leaves_everything_and_works_the_second_time() {
    let mut w = world("give-nopush");
    put(&w.wt, "total.txt", MINE);
    let hook = w.hook(
        "pre-receive",
        "echo 'GH006: Protected branch update failed' >&2; exit 1",
    );
    let s = w.give().unwrap_err();
    assert!(s.why.starts_with("GitHub refused the push"), "{}", s.why);
    w.still_theirs(MINE);
    assert!(w.told().is_empty() && w.branch().is_empty());

    std::fs::remove_file(&hook).unwrap();
    w.give().unwrap();
    assert_eq!(w.file("total.txt"), MINE.trim());
    assert_eq!(w.told().len(), 1);
}

#[test]
fn a_branch_that_doesnt_show_the_work_is_not_given_back() {
    let mut w = world("give-noread");
    put(&w.wt, "total.txt", MINE);
    w.hook(
        "post-receive",
        &format!("git update-ref -d refs/heads/{BRANCH}"),
    );
    let s = w.give().unwrap_err();
    assert!(s.why.contains("doesn't show it"), "{}", s.why);
    assert!(w.told().is_empty());
    w.still_theirs(MINE);
}

#[test]
fn only_a_yes_gives_it_back_and_a_second_try_sends_the_same_commit() {
    let mut w = world("give-no");
    put(&w.wt, "total.txt", MINE);
    let verdict = |v: &str| {
        (
            200,
            json!({"verdict": v, "notes": [], "message": "Not now"}),
        )
    };
    *w.heard.answers.lock().unwrap() = vec![
        verdict("refused"),
        verdict("held"),
        (409, json!({"code": "epoch_moved", "message": "It went on"})),
        (503, json!({"code": "unavailable", "message": "Try again"})),
    ];
    for _ in 0..4 {
        let s = w.give().unwrap_err();
        assert!(s.why.contains("still here"), "{}", s.why);
        w.still_theirs(MINE);
    }
    w.give().unwrap();
    let heads: BTreeSet<String> = w
        .told()
        .iter()
        .map(|t| t["pushed"]["head"].to_string())
        .collect();
    assert_eq!((w.told().len(), heads.len()), (5, 1));
}

#[test]
fn without_a_branch_nothing_is_pushed_or_told() {
    let mut w = world("give-nowhere");
    w.heard.push_to.lock().unwrap().clear();
    put(&w.wt, "total.txt", MINE);
    let s = w.give().unwrap_err();
    assert_eq!((s.why.as_str(), s.closed), (NOT_YET, true));
    // The server's own words, whatever their code; only two pass by
    // themselves.
    for (code, closed) in [
        ("planning", true),
        ("something_new", true),
        ("updating", false),
        ("unknown", false),
    ] {
        let why = json!({"code": code, "message": format!("Because of {code}.")});
        *w.heard.no_push.lock().unwrap() = Some(why);
        let s = w.give().unwrap_err();
        assert_eq!((s.why, s.closed), (format!("Because of {code}."), closed));
    }
    assert!(w.told().is_empty() && w.branch().is_empty());
    // Not committed either: the copy is as it was.
    let git = git_in(&w.wt, &["status", "--porcelain"]);
    assert_eq!(git.trim(), "M total.txt");
    w.still_theirs(MINE);
}

#[test]
fn newer_commits_on_the_branch_are_joined() {
    let mut w = world("give-join");
    let tip = w.coderhelm_pushed();
    let other = w.other_push(&tip, "team.txt", "theirs\n");
    put(&w.wt, "total.txt", MINE);
    w.give().unwrap();
    assert_eq!(w.file("total.txt"), MINE.trim());
    assert_eq!(w.file("team.txt"), "theirs");
    git_in(&w.hub, &["merge-base", "--is-ancestor", &other, BRANCH]);
}

#[test]
fn a_clash_with_newer_commits_stops_and_names_the_file() {
    let mut w = world("give-clash");
    let tip = w.coderhelm_pushed();
    let other = w.other_push(&tip, "total.txt", "1\n2\n3\n4\n5\n6\n7\ntheirs\n");
    put(&w.wt, "total.txt", MINE);
    let s = w.give().unwrap_err();
    assert!(s.why.contains("clash with yours in total.txt"), "{}", s.why);
    assert!(s.ask.contains(&other[..12]), "{}", s.ask);
    assert_eq!(w.branch(), other, "the teammate's commit stays on top");
    assert!(w.told().is_empty());
    w.still_theirs(MINE);
}

/// The person squashed CoderHelm's commit into theirs. What they have is
/// what counts, and the branch is never forced.
#[test]
fn a_rewritten_history_goes_back_as_they_have_it() {
    let mut w = world("give-rewrite");
    let tip = w.coderhelm_pushed();
    git_in(&w.wt, &["reset", "-q", "--soft", &w.h.base_sha]);
    git_in(&w.wt, &["rm", "-q", "-f", "saved.txt"]);
    put(&w.wt, "total.txt", MINE);
    git_in(&w.wt, &["commit", "-q", "-am", "All in one"]);
    w.give().unwrap();
    assert_eq!(
        w.on_hub(&["ls-tree", "--name-only", BRANCH]),
        ".gitignore\ntotal.txt"
    );
    assert_eq!(w.file("total.txt"), MINE.trim());
    git_in(&w.hub, &["merge-base", "--is-ancestor", &tip, BRANCH]);
}

#[test]
fn a_secret_never_leaves_also_when_it_was_taken_out_later() {
    let key = format!("AKIA{}", "Q3EGZ7XHTBNW5KPD");
    let mut w = world("give-secret");
    put(&w.wt, "total.txt", MINE);
    put(&w.wt, "config.txt", &format!("aws_access_key_id = {key}\n"));
    let s = w.give().unwrap_err();
    assert!(
        s.why.contains("config.txt line 1") && !s.why.contains(&key),
        "{}",
        s.why
    );
    git_in(&w.wt, &["add", "-A"]);
    git_in(&w.wt, &["commit", "-q", "-m", "oops"]);
    std::fs::remove_file(w.wt.join("config.txt")).unwrap();
    let s = w.give().unwrap_err();
    assert!(s.why.contains("out of the history"), "{}", s.why);
    assert!(w.branch().is_empty() && w.told().is_empty());
    w.still_theirs(MINE);
}

/// A file the setup brought is left out by itself, and stops it when the
/// person committed it.
#[test]
fn the_persons_local_files_never_leave() {
    let mut w = world("give-brought");
    w.h.brought = vec!["local.json".into()];
    put(&w.wt, "local.json", "{\"a\": 1}\n");
    put(&w.wt, "total.txt", MINE);
    assert_eq!(look(&w.h).files, 1);
    git_in(&w.wt, &["add", "local.json"]);
    git_in(&w.wt, &["commit", "-q", "-m", "with it"]);
    let s = w.give().unwrap_err();
    assert!(
        s.why.contains("local.json is one of your local files"),
        "{}",
        s.why
    );
    assert!(w.branch().is_empty());
}

#[test]
fn what_isnt_finished_stays_with_the_person() {
    let mut w = world("give-unfinished");
    let marks = "<<<<<<< HEAD\nmine\n=======\ntheirs\n>>>>>>> other\n";
    put(&w.wt, "total.txt", marks);
    let s = w.give().unwrap_err();
    assert_eq!(s.why, "Conflict markers are left in total.txt.");
    assert!(!s.ask.is_empty());
    put(&w.wt, "total.txt", MINE);
    let own = git_in(&w.wt, &["rev-parse", "--absolute-git-dir"]);
    std::fs::write(Path::new(own.trim()).join("MERGE_HEAD"), &w.h.tip).unwrap();
    let s = w.give().unwrap_err();
    assert_eq!(s.why, "A merge isn't finished in your copy.");
    assert!(w.branch().is_empty() && w.told().is_empty());
}

#[test]
fn nothing_changed_goes_back_as_it_is_and_its_note_is_said() {
    let mut w = world("give-empty");
    // Taken over with nothing written yet, and no branch to push to.
    w.heard.push_to.lock().unwrap().clear();
    git_in(&w.wt, &["reset", "-q", "--hard", &w.h.base_sha]);
    w.h.tip = w.h.base_sha.clone();
    let said = w.give().unwrap();
    assert!(said.contains("Nothing had changed"), "{said}");
    assert!(w.branch().is_empty());
    let told = w.told();
    assert!(told[0].get("pushed").is_none(), "{}", told[0]);
    let posts = w.heard.posts.lock().unwrap().clone();
    let (path, body) = posts.last().unwrap();
    assert!(path.ends_with("/say"), "{path}");
    assert_eq!(body["text"], "Keep the icon");
}

#[test]
fn a_given_back_copy_goes_after_a_week_unless_something_is_new_in_it() {
    let mut w = world("give-sweep");
    put(&w.wt, "total.txt", MINE);
    w.give().unwrap();
    assert_eq!(sweep(), 0, "just given back");
    w.h.given_at = (chrono::Utc::now() - chrono::Duration::days(8)).to_rfc3339();
    handover::save(&w.h);
    put(&w.wt, "late.txt", "saved while it was sent\n");
    assert_eq!(sweep(), 0, "something is new in it");
    std::fs::remove_file(w.wt.join("late.txt")).unwrap();
    {
        let _open = crate::take_session::guard("run_1").unwrap();
        assert!(crate::take_session::guard("run_1").is_none());
        assert_eq!(sweep(), 0, "it is open");
    }
    assert_eq!(sweep(), 1);
    assert!(!w.wt.exists() && handover::all().is_empty());
}

#[test]
fn what_github_says_in_plain_words() {
    for (err, says) in [
        (
            "fatal: could not read Username for 'https://github.com': terminal prompts disabled",
            "didn't accept this computer's git sign-in",
        ),
        ("ERROR: Repository not found.", "can't open larkspur/checkout"),
        (
            "fatal: unable to access 'x': Could not resolve host: github.com",
            "can't be reached",
        ),
        ("remote: error: GH001: Large files detected.", "for its size"),
        (
            "remote: error: GH013: Repository rule violations found\nremote: - Push cannot contain secrets",
            "looks like a secret",
        ),
    ] {
        let w = github_words(REPO, err);
        assert!(w.contains(says), "{err}: {w}");
    }
    assert!(plain_ref(BRANCH));
    for b in ["", "main", "-x", "a b", "a..b", "x.lock"] {
        assert!(!plain_ref(b), "{b}");
    }
}
