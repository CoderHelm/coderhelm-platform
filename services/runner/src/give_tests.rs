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
    /// Whose the run is, when not the person's; `older` can't say.
    whose: Mutex<String>,
    /// Which takeover it is; `none` doesn't say.
    taken_at: Mutex<String>,
    /// Why there is no branch, from a server that says so.
    no_push: Mutex<Option<Value>>,
    /// Somebody asked whose it is.
    asked: std::sync::atomic::AtomicBool,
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
            let whose = heard.whose.lock().unwrap().clone();
            let (status, a) = if path.ends_with("/takeover") && whose == "older" {
                (404, json!({}))
            } else if path.ends_with("/takeover") {
                heard.asked.store(true, std::sync::atomic::Ordering::SeqCst);
                let to = heard.push_to.lock().unwrap().clone();
                let why = heard.no_push.lock().unwrap().clone();
                let at = match heard.taken_at.lock().unwrap().as_str() {
                    "" => "the first".to_string(),
                    "none" => String::new(),
                    at => at.to_string(),
                };
                (
                    200,
                    json!({"taken_at": at, "whose": if whose.is_empty() { "yours" } else { &whose }, "push_to": to,
                        "no_push": why, "message": "What the server says"}),
                )
            } else {
                let mut next = heard.answers.lock().unwrap();
                let ways = ["/handed", "/events", "/upload", "/finish"];
                let one = ways.iter().any(|w| path.ends_with(w));
                if one && !next.is_empty() {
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
    // The person's own clone: their name in its settings.
    git_in(&clone, &["config", "user.name", "Priya Raman"]);
    git_in(&clone, &["config", "user.email", "priya@larkspur.example"]);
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
    let mut h = handover::keep("run_1", "SHOP-412", REPO, 1, &base, &wt, "", false);
    h.taken_at = "the first".into();
    handover::save(&h);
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
    /// What was given back: not the word that a press on the page did nothing.
    fn given(&self) -> Vec<Value> {
        let mut told = self.told();
        told.retain(|b| b["kind"] != "stays");
        told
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
    assert!(
        said.contains(&format!("CoderHelm goes on from {BRANCH}.")),
        "{said}"
    );
    assert!(said.contains("coderhelm takeover SHOP-412"), "{said}");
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
    assert!(
        s.why.contains("because the branch is protected"),
        "{}",
        s.why
    );
    assert!(s.why.contains("safe in your copy") && s.closed, "{}", s.why);
    assert_eq!(s.said, "GH006: Protected branch update failed");
    w.still_theirs(MINE);
    assert!(w.told().is_empty() && w.branch().is_empty());

    std::fs::remove_file(&hook).unwrap();
    w.give().unwrap();
    assert_eq!(w.file("total.txt"), MINE.trim());
    assert_eq!(w.told().len(), 1);
}

#[test]
fn a_press_on_the_page_that_fails_says_why_there_and_the_next_one_works() {
    use runner_api::open_here::CopyStep;
    let w = world("give-page");
    put(&w.wt, "total.txt", MINE);
    // As the background service does it when the page's press arrives.
    let press = || {
        crate::window::back_heard("run_1");
        handover::give_back_from_dashboard(&w.api, "dev_maple", "run_1");
        crate::window::back_done("run_1");
    };
    let page = || crate::window::copies(&handover::waiting());
    let mut hook = PathBuf::new();
    for (github, says, again) in [
        (
            "GH013: Repository rule violations found",
            "a rule of the repository",
            true,
        ),
        (
            "GH006: Protected branch update failed",
            "the branch is protected",
            false,
        ),
    ] {
        hook = w.hook("pre-receive", &format!("echo '{github}' >&2; exit 1"));
        press();
        let c = page().remove(0);
        assert_eq!(c.step, CopyStep::Kept);
        assert!(c.back_failed.contains(says), "{}", c.back_failed);
        assert_eq!(c.back_again, again, "{github}");
        w.still_theirs(MINE);
        assert!(w.given().is_empty() && w.branch().is_empty());
    }

    std::fs::remove_file(&hook).unwrap();
    press();
    assert!(page().is_empty(), "it went back");
    assert_eq!(w.file("total.txt"), MINE.trim());
    assert_eq!(w.given().len(), 1);
}

#[test]
fn a_window_opens_only_while_the_server_says_the_run_is_theirs() {
    let w = world("give-window");
    for (whose, opens) in [
        ("", true),
        ("older", true),
        ("given_back", false),
        ("someone_else", false),
        ("ended", false),
    ] {
        *w.heard.whose.lock().unwrap() = whose.into();
        let r = crate::window::went_back(&w.api, "dev_maple", &w.h);
        assert_eq!(r.is_ok(), opens, "{whose}: {r:?}");
        // Asking takes nothing over.
        assert!(w.told().is_empty());
    }
    // A later takeover of theirs: the run went on without this copy, and it
    // isn't what a window opens.
    w.heard.whose.lock().unwrap().clear();
    *w.heard.taken_at.lock().unwrap() = "the second".into();
    let r = crate::window::went_back(&w.api, "dev_maple", &w.h);
    assert!(r.unwrap_err().contains("went on without"));
    assert!(handover::waiting().is_empty());
    // Given back while the server was asked: that stays written down.
    drop(w); // one home at a time
    let w = world("give-window-given");
    let mut given = w.h.clone();
    given.given = true;
    handover::save(&given);
    assert!(crate::window::went_back(&w.api, "dev_maple", &w.h).is_err());
    assert!(handover::load("run_1").unwrap().given);
}

#[test]
fn a_press_on_the_page_for_a_run_somebody_else_has_sends_nothing() {
    let w = world("give-page-other");
    put(&w.wt, "total.txt", MINE);
    *w.heard.whose.lock().unwrap() = "someone_else".into();
    handover::give_back_from_dashboard(&w.api, "dev_maple", "run_1");
    assert!(w.given().is_empty() && w.branch().is_empty());
    let now = std::fs::read_to_string(w.wt.join("total.txt")).unwrap();
    assert_eq!(now, MINE);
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

/// What was pushed is an earlier state of this copy; what a teammate put on
/// top of it isn't, however often the give back is tried.
#[test]
fn a_teammates_commit_stays_however_often_it_is_tried() {
    let mut w = world("give-thrice");
    let later = || (503, json!({"code": "unavailable", "message": "Later"}));
    *w.heard.answers.lock().unwrap() = vec![later(), later()];
    put(&w.wt, "total.txt", MINE);
    w.give().unwrap_err();
    let other = w.other_push(&w.branch(), "team.txt", "theirs\n");
    w.give().unwrap_err();
    put(&w.wt, "more.txt", "more\n");
    w.give().unwrap();
    assert_eq!(w.file("team.txt"), "theirs", "a teammate's work was undone");
    assert_eq!(w.file("more.txt"), "more");
    git_in(&w.hub, &["merge-base", "--is-ancestor", &other, BRANCH]);
    // The same work is named by the same commit, so a repeated one is known.
    let told = w.told();
    assert_eq!(told[0]["pushed"]["head"], told[1]["pushed"]["head"]);
}

/// The person threw CoderHelm's last commit away, and wrote nothing.
#[test]
fn a_plain_reset_is_taken_as_it_is() {
    for all in [false, true] {
        let mut w = world(if all { "give-reset" } else { "give-reset1" });
        put(&w.wt, "second.txt", "CoderHelm\n");
        w.h.tip = commit(&w.wt, "CoderHelm's second");
        handover::save(&w.h);
        w.coderhelm_pushed();
        let to = if all { "HEAD~2" } else { "HEAD~1" };
        git_in(&w.wt, &["reset", "-q", "--hard", to]);
        w.give().unwrap();
        let kept = if all {
            ".gitignore\ntotal.txt"
        } else {
            ".gitignore\nsaved.txt\ntotal.txt"
        };
        assert_eq!(w.on_hub(&["ls-tree", "--name-only", BRANCH]), kept);
        assert_eq!(w.told()[0]["pushed"]["head"], json!(w.branch()));
    }
}

/// The same with a teammate's commit on top: git can't tell what of it
/// should go, so nothing is pushed.
#[test]
fn a_reset_below_newer_commits_stops() {
    let mut w = world("give-reset2");
    let tip = w.coderhelm_pushed();
    let other = w.other_push(&tip, "team.txt", "theirs\n");
    git_in(&w.wt, &["reset", "-q", "--hard", "HEAD~1"]);
    put(&w.wt, "total.txt", MINE);
    let s = w.give().unwrap_err();
    assert!(s.why.contains("history was rewritten"), "{}", s.why);
    assert_eq!(w.branch(), other);
    assert!(w.told().is_empty());
}

/// A run fetched from its branch, with nothing changed: the branch is named
/// as it is.
#[test]
fn a_fetched_run_goes_back_unchanged_by_its_branch() {
    let mut w = world("give-asis");
    let tip = w.coderhelm_pushed();
    w.h.base_sha.clone_from(&tip);
    w.h.push_to = BRANCH.into();
    handover::save(&w.h);
    let said = w.give().unwrap();
    assert!(said.contains("Nothing had changed"), "{said}");
    assert_eq!(w.branch(), tip);
    let head = json!({"repo": REPO, "branch": BRANCH, "head": tip});
    assert_eq!(w.told()[0]["pushed"], head);
}

/// Anybody can read a public repository. The way that is used is one that
/// can also push.
#[test]
fn a_way_that_only_reads_isnt_used_to_push() {
    let mut w = world("give-public");
    put(&w.wt, "total.txt", MINE);
    git::stand_in::more(&[
        format!("url.file:///nowhere/.pushInsteadOf={URL}"),
        format!(
            "url.file://{}.insteadOf=git@github.com:{REPO}.git",
            w.hub.display()
        ),
    ]);
    let r = w.give();
    git::stand_in::more(&[]);
    r.unwrap();
    assert_eq!(w.file("total.txt"), MINE.trim());
}

/// Before anything is pushed the server is asked whose the run is.
#[test]
fn a_run_that_isnt_theirs_any_more_gets_nothing_pushed() {
    let mut w = world("give-whose");
    put(&w.wt, "total.txt", MINE);
    // It can't say: the run stays with them, and so does the work.
    *w.heard.whose.lock().unwrap() = "older".into();
    assert_eq!(w.give().unwrap_err().why, NOT_YET);
    *w.heard.whose.lock().unwrap() = "something new".into();
    assert!(w.give().unwrap_err().closed);
    w.still_theirs(MINE);
    for gone in ["ended", "someone_else", "given_back"] {
        *w.heard.whose.lock().unwrap() = gone.into();
        let s = w.give().unwrap_err();
        assert!(s.why.starts_with("What the server says. "), "{}", s.why);
        assert!(s.closed && w.branch().is_empty() && w.told().is_empty());
        // Not under With you any more, and the copy is whole.
        assert!(handover::waiting().is_empty() && handover::keeps(&w.wt));
        assert!(handover::load("run_1").is_some_and(|h| !h.given));
    }
    let now = std::fs::read_to_string(w.wt.join("total.txt")).unwrap();
    assert_eq!(now, MINE);
}

/// CoderHelm took it and its yes got lost: the next try says so.
#[test]
fn a_lost_yes_is_found_again() {
    let mut w = world("give-lost");
    *w.heard.answers.lock().unwrap() = vec![(502, json!({}))];
    put(&w.wt, "total.txt", MINE);
    w.give().unwrap_err();
    *w.heard.whose.lock().unwrap() = "given_back".into();
    assert!(w.give().unwrap().contains("is back with CoderHelm"));
    assert_eq!(w.told().len(), 1);
    assert!(handover::load("run_1").unwrap().given);
}

/// Somebody whose git has no name: it is what GitHub has, or what they say,
/// and never one git makes up. Their settings stay as they are.
#[test]
fn work_is_never_by_a_name_nobody_gave() {
    let by = |w: &World| w.on_hub(&["log", "--format=%an <%ae> %cn", "-2", BRANCH]);
    for (how, says) in [
        (
            "github",
            "Priya R <4127+priya-r@users.noreply.github.com> Priya R",
        ),
        ("said", "Priya Raman <priya@larkspur.example> Priya Raman"),
    ] {
        let mut w = world(&format!("give-by-{how}"));
        ON_GITHUB.with(|g| g.borrow_mut().clear());
        let clone = home::clone_dir(REPO);
        for k in ["user.name", "user.email"] {
            git_in(&clone, &["config", "--unset", k]);
        }
        let tip = w.coderhelm_pushed();
        w.other_push(&tip, "team.txt", "theirs\n");
        put(&w.wt, "total.txt", MINE);
        let s = w.give().unwrap_err();
        assert!(s.who && w.told().is_empty(), "{}", s.why);
        w.still_theirs(MINE);
        if how == "github" {
            ON_GITHUB.with(|g| *g.borrow_mut() = "4127\tpriya-r\tPriya R\n".into());
        } else {
            assert!(save_who("", "priya@larkspur.example").is_err());
            assert!(save_who("Priya Raman", "priya").is_err());
            save_who("Priya Raman", "priya@larkspur.example").unwrap();
        }
        w.give().unwrap();
        ON_GITHUB.with(|g| g.borrow_mut().clear());
        // The merge with the teammate's commit, and the work itself.
        assert_eq!(by(&w).lines().next(), Some(says));
        let own = w.on_hub(&[
            "log",
            "-1",
            "--format=%an <%ae> %cn",
            &format!("{BRANCH}^1"),
        ]);
        assert_eq!(own, says);
        let set = std::fs::read_to_string(clone.join(".git/config")).unwrap();
        assert!(!set.to_lowercase().contains("priya"), "{set}");
    }
}

/// What can run something is named, Claude's settings for this computer
/// never leave, and what is only here holds the copy.
#[test]
fn what_is_sent_is_named_and_what_is_only_here_keeps_the_copy() {
    let mut w = world("give-names");
    w.h.at = (chrono::Utc::now() - chrono::Duration::hours(1)).to_rfc3339();
    handover::save(&w.h);
    for d in [".github/workflows", ".claude"] {
        std::fs::create_dir_all(w.wt.join(d)).unwrap();
    }
    put(&w.wt, ".github/workflows/ci.yml", "on: push\n");
    put(&w.wt, ".claude/settings.json", "{}\n");
    put(&w.wt, ".claude/settings.local.json", "{\"mine\": 1}\n");
    put(&w.wt, "new.txt", "new\n");
    put(&w.wt, "total.txt", MINE);
    std::fs::remove_file(w.wt.join("saved.txt")).unwrap();
    assert_eq!(
        look(&w.h).sends(),
        [
            "Look twice, these can run something: .claude/settings.json, .github/workflows/ci.yml",
            "New: new.txt",
            "Changed: total.txt",
            "Deleted: saved.txt"
        ]
    );
    // Written here, and in no commit.
    put(&w.wt, ".env", "A=1\n");
    // Copied with its old time, as `mv` and `cp -p` do.
    let long_ago = std::time::SystemTime::now() - Duration::from_secs(90 * 86_400);
    let env = std::fs::File::options()
        .write(true)
        .open(w.wt.join(".env"))
        .unwrap();
    env.set_modified(long_ago).unwrap();
    let said = w.give().unwrap();
    assert!(
        said.contains("Only in your copy") && said.contains(".env"),
        "{said}"
    );
    let there = w.on_hub(&["ls-tree", "-r", "--name-only", BRANCH]);
    assert!(there.contains(".claude/settings.json"), "{there}");
    assert!(!there.contains("local"), "{there}");
    w.h.given_at = (chrono::Utc::now() - chrono::Duration::days(8)).to_rfc3339();
    handover::save(&w.h);
    assert_eq!(sweep(), 0, "its .env is nowhere else");
    assert_eq!(handover::load("run_1").unwrap().held, ".env");
    std::fs::remove_file(w.wt.join(".env")).unwrap();
    let nested = w.wt.join("tool");
    std::fs::create_dir_all(&nested).unwrap();
    git_in(&nested, &["init", "-q"]);
    put(&nested, "a.txt", "a\n");
    assert_eq!(sweep(), 0, "a repository inside it");
    std::fs::remove_dir_all(&nested).unwrap();
    assert_eq!(sweep(), 1);
}

/// What is on GitHub already isn't read again file by file.
#[test]
fn a_merge_of_the_main_branch_reads_only_what_is_new() {
    let mut w = world("give-main");
    let clone = home::clone_dir(REPO);
    put(&clone, "big.txt", &format!("AKIA{}\n", "Q3EGZ7XHTBNW5KPD"));
    let main = commit(&clone, "on main already");
    git_in(&clone, &["update-ref", "refs/remotes/origin/main", &main]);
    git_in(&w.wt, &["merge", "-q", "--no-edit", "origin/main"]);
    put(&w.wt, "total.txt", MINE);
    w.give().unwrap();
    assert_eq!(w.file("total.txt"), MINE.trim());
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

/// What a repository the run made left out goes nowhere, and the person hears
/// that it is only here.
#[test]
fn what_the_run_left_out_is_named_and_stays() {
    let mut w = world("give-left-out");
    w.h.left_out = vec!["app/.env".into(), "app/notes/".into()];
    std::fs::create_dir_all(w.wt.join("app/notes")).unwrap();
    put(&w.wt, "app/.env", "KEY=x\n");
    put(&w.wt, "app/notes/a.txt", "x\n");
    put(&w.wt, "total.txt", MINE);
    let l = look(&w.h);
    assert_eq!(l.files, 1);
    let says = |n: &String| n.contains("is in no commit") && n.contains("app/.env");
    assert!(l.notes.iter().any(says), "{:?}", l.notes);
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

/// A change that leaves a file as long as it was, written in the same second
/// as git's own list of the files, goes back too.
#[test]
fn what_was_written_as_the_index_was_goes_back_too() {
    use std::os::unix::fs::MetadataExt;
    let w = world("give-same-second");
    let own = git_in(&w.wt, &["rev-parse", "--absolute-git-dir"]);
    let index = Path::new(own.trim()).join("index");
    let second = |p: &Path| std::fs::metadata(p).unwrap().mtime();
    let file = w.wt.join("cart.txt");
    let same = (0..20).any(|n| {
        put(&w.wt, "cart.txt", &format!("one {n:02}\n"));
        commit(&w.wt, "theirs");
        let listed = second(&file);
        put(&w.wt, "cart.txt", &format!("two {n:02}\n"));
        listed == second(&file) && listed == second(&index)
    });
    assert!(same, "never within one second");
    std::thread::sleep(Duration::from_millis(1100));
    let made = snapshot(&w.h).unwrap();
    let has = git_in(&w.wt, &["show", &format!("{made}:cart.txt")]);
    assert!(has.starts_with("two"), "{has}");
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

/// The run went on, and what the round did here never left: a person who
/// changed nothing isn't told it was taken.
#[test]
fn work_that_was_never_sent_isnt_called_given_back() {
    let mut w = world("give-unsent");
    *w.heard.whose.lock().unwrap() = "given_back".into();
    let s = w.give().unwrap_err();
    assert!(s.closed && s.why.contains("stays there"), "{}", s.why);
    assert!(!handover::load("run_1").unwrap().given);
    assert!(w.wt.join("saved.txt").is_file());
}

/// The daemon sends what a round left here while its person has the run:
/// the copy is theirs, and never comes before the one they work in.
#[test]
fn a_kept_round_of_a_run_its_person_has_becomes_theirs() {
    use crate::checkpoint::{salvage, Next};
    for works_in_another in [false, true] {
        let w = world("give-kept");
        let clone = home::clone_dir(REPO);
        let mut j: crate::run::Journal = serde_json::from_value(json!({
            "run_id": "run_1", "round": 1, "epoch": 1, "repo": REPO, "worktree": w.wt,
            "base_sha": w.h.base_sha, "ticket_key": "SHOP-412",
            "written": chrono::Utc::now().timestamp(),
            "pending": {"kind": "final", "outcome": "done", "code": ""}
        }))
        .unwrap();
        let theirs = w.wt.clone();
        if works_in_another {
            // They have the first copy; the round's is beside it.
            let left = home::work_dir().join("run_1.2");
            git::add_worktree(&clone, &left, "coderhelm/run_1.2", &w.h.base_sha).unwrap();
            j.worktree = left.to_string_lossy().to_string();
            put(&left, "left.txt", "nowhere else\n");
        } else {
            std::fs::remove_file(handover::path("run_1")).unwrap();
            put(&w.wt, "left.txt", "nowhere else\n");
        }
        let no = || (503, json!({"code": "unavailable", "message": "Try again"}));
        *w.heard.answers.lock().unwrap() = vec![no(), no(), no(), no()];
        assert!(salvage(&w.api, "dev_maple", &j, Some(rand::random())) == Next::Leave);
        let left = PathBuf::from(&j.worktree);
        assert!(handover::keeps(&left), "it has a record");
        let text = std::fs::read_to_string(left.join("left.txt")).unwrap();
        assert_eq!(text, "nowhere else\n");
        // And again, as after a restart: nothing is sent from it.
        w.heard.posts.lock().unwrap().clear();
        assert!(salvage(&w.api, "dev_maple", &j, Some(rand::random())) == Next::Leave);
        assert!(w.heard.posts.lock().unwrap().is_empty());
        let mine = handover::mine("run_1").unwrap();
        assert_eq!(Path::new(&mine.worktree), theirs);
        assert_eq!(handover::waiting().len(), 1);
        assert_eq!(mine.taken_at, "the first");
    }
}

/// Never noted as ended: the run was started over on another machine and
/// taken over again there. The copy is put aside when that is heard, by the
/// list or by a give back, and nothing of it is sent.
#[test]
fn a_copy_of_an_earlier_takeover_is_never_sent() {
    for by_the_list in [true, false] {
        let mut w = world("give-earlier");
        put(&w.wt, "total.txt", MINE);
        *w.heard.taken_at.lock().unwrap() = "the second".into();
        if by_the_list {
            handover::refresh_from(&w.api, "dev_maple").unwrap();
        } else {
            let s = w.give().unwrap_err();
            assert!(s.closed && s.why.contains("went on without"), "{}", s.why);
        }
        assert!(handover::waiting().is_empty());
        assert_eq!((w.branch().as_str(), w.told().len()), ("", 0));
        let text = std::fs::read_to_string(w.wt.join("total.txt")).unwrap();
        assert_eq!(text, MINE);
    }
}

/// A new round began here while Claude was open in the copy: nothing offers
/// to give that copy back any more, also when its record was read before.
#[test]
fn a_copy_put_aside_while_it_is_open_cant_be_given_back() {
    let mut w = world("give-open-aside");
    put(&w.wt, "total.txt", MINE);
    handover::went_on("run_1");
    let s = w.give().unwrap_err();
    assert!(s.closed && s.why.contains("went on without"), "{}", s.why);
    let l = look(&w.h);
    assert_eq!(l.files, 1);
    assert!(l.stuck.is_some_and(|s| s.closed));
    assert_eq!((w.branch().as_str(), w.told().len()), ("", 0));
    let text = std::fs::read_to_string(w.wt.join("total.txt")).unwrap();
    assert_eq!(text, MINE);
}

/// A copy that wasn't told its takeover when it was kept takes none later:
/// that may be another one's. It stays aside once its run had ended.
#[test]
fn a_takeover_heard_later_is_not_taken_for_the_copys_own() {
    let mut w = world("give-late");
    w.h.taken_at.clear();
    handover::save(&w.h);
    let says = |s: &str| *w.heard.whose.lock().unwrap() = s.into();
    for word in ["", "ended", ""] {
        says(word);
        handover::refresh_all(&w.api, "dev_maple", &["run_1".into()]);
        assert_eq!(handover::load("run_1").unwrap().taken_at, "");
    }
    assert!(handover::waiting().is_empty());
    // Just kept, it is told.
    w.h.over.clear();
    handover::save(&w.h);
    handover::note_takeover(&w.api, "dev_maple", &w.h);
    assert_eq!(handover::mine("run_1").unwrap().taken_at, "the first");
}

/// Closed on its page, noted as ended here, and opened again: the same copy
/// is with them again, also for a give back from the page.
#[test]
fn a_run_opened_again_comes_back_with_the_same_copy() {
    let w = world("give-again");
    put(&w.wt, "total.txt", MINE);
    let says = |s: &str| *w.heard.whose.lock().unwrap() = s.into();
    says("ended");
    handover::refresh_from(&w.api, "dev_maple").unwrap();
    assert!(handover::mine("run_1").is_none());
    assert!(handover::with_me(&w.api, "dev_maple", "run_1").is_none());
    assert_eq!(
        handover::known_runs(|_| false),
        ["run_1"],
        "the page can still ask"
    );
    says("");
    let (title, body) = handover::give_back_asked(&w.api, "dev_maple", "run_1");
    assert_eq!(title, "SHOP-412 is back with CoderHelm", "{body}");
    assert_eq!(w.file("total.txt"), MINE.trim());
    let told = w.told();
    assert_eq!(told.len(), 1);
    assert_eq!(told[0]["pushed"]["head"], json!(w.branch()));
}

/// Closed, then started over: that round is another takeover's. The copy
/// that had ended stays aside for good, and so it does while a server can't
/// say which takeover it is.
#[test]
fn an_ended_copy_stays_aside_once_the_run_started_over() {
    for at in ["none", "the second"] {
        let w = world("give-over");
        put(&w.wt, "total.txt", MINE);
        *w.heard.whose.lock().unwrap() = "ended".into();
        handover::refresh_from(&w.api, "dev_maple").unwrap();
        w.heard.whose.lock().unwrap().clear();
        *w.heard.taken_at.lock().unwrap() = at.into();
        handover::refresh_all(&w.api, "dev_maple", &["run_1".into()]);
        assert!(handover::waiting().is_empty(), "{at}");
        let (title, _) = handover::give_back_asked(&w.api, "dev_maple", "run_1");
        assert_eq!(title, "SHOP-412 is still yours", "{at}");
        assert_eq!(w.branch(), "", "{at}: nothing was pushed");
        let text = std::fs::read_to_string(w.wt.join("total.txt")).unwrap();
        assert_eq!(text, MINE, "{at}");
        // Known to be another one's, it isn't asked about again.
        if at == "the second" {
            w.heard.taken_at.lock().unwrap().clear();
            assert!(handover::with_me(&w.api, "dev_maple", "run_1").is_none());
        }
    }
}

/// Given back somewhere else, with somebody else, with nobody: written down
/// when a copy whose run had ended hears it, and never theirs after that.
#[test]
fn an_ended_copy_that_hears_it_went_on_stays_aside() {
    for word in ["given_back", "someone_else", "not_taken"] {
        let mut w = world("give-heard");
        w.h.over = "ended".into();
        w.h.taken_at = "the first".into();
        handover::save(&w.h);
        *w.heard.whose.lock().unwrap() = word.into();
        assert!(handover::with_me(&w.api, "dev_maple", "run_1").is_none());
        assert_eq!(handover::load("run_1").unwrap().over, word);
        w.heard.whose.lock().unwrap().clear();
        assert!(handover::with_me(&w.api, "dev_maple", "run_1").is_none());
    }
}

/// Started over, taken over again and given back on the page while the new
/// round still stops: the machine isn't asked before that round's copy is
/// kept, and that copy is the one it sends.
#[test]
fn a_give_back_asked_while_a_round_stops_waits_for_its_copy() {
    let mut w = world("give-stopping");
    put(&w.wt, "total.txt", "the older copy\n");
    w.h.over = "ended".into();
    w.h.taken_at = "the first".into();
    handover::save(&w.h);
    let journal = crate::run::journal_path("run_1");
    let known = || handover::known_runs(|id| crate::run::journal_path(id).exists());
    assert_eq!(known(), ["run_1"]);
    handover::went_on("run_1");
    std::fs::create_dir_all(journal.parent().unwrap()).unwrap();
    std::fs::write(&journal, "{}").unwrap();
    assert!(known().is_empty(), "the round still stops");
    assert_eq!(handover::known_runs(|id| id == "run_1").len(), 0, "held");

    let wt = home::work_dir().join("run_1.2");
    let clone = home::clone_dir(REPO);
    git::add_worktree(&clone, &wt, "coderhelm/run_1.2", &w.h.base_sha).unwrap();
    put(&wt, "total.txt", MINE);
    let mut now = handover::keep("run_1", "SHOP-412", REPO, 2, &w.h.base_sha, &wt, "", false);
    now.push_to = BRANCH.into();
    handover::save(&now);
    assert_eq!(known(), ["run_1"], "its copy is kept");
    handover::forget_round("run_1");
    let (title, body) = handover::give_back_asked(&w.api, "dev_maple", "run_1");
    assert_eq!(title, "SHOP-412 is back with CoderHelm", "{body}");
    assert_eq!(w.file("total.txt"), MINE.trim());
    let older = std::fs::read_to_string(w.wt.join("total.txt")).unwrap();
    assert_eq!(older, "the older copy\n");
}

/// Offline, the list asks once and not about every run.
#[test]
fn the_list_stops_asking_when_coderhelm_cant_be_reached() {
    let mut w = world("give-offline");
    w.h.run_id = "run_2".into();
    w.h.worktree = home::work_dir().join("run_2").to_string_lossy().into();
    std::fs::create_dir_all(&w.h.worktree).unwrap();
    handover::save(&w.h);
    // Takes the question and closes without an answer.
    let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let api = Api::signed_in(&format!("http://{}", l.local_addr().unwrap()));
    let asked = Arc::new(Mutex::new(std::collections::BTreeSet::new()));
    let seen = asked.clone();
    std::thread::spawn(move || {
        for s in l.incoming().flatten() {
            let mut first = String::new();
            let _ = BufReader::new(s).read_line(&mut first);
            let run = first.split('/').nth(4).unwrap_or("").to_string();
            seen.lock().unwrap().insert(run);
        }
    });
    handover::refresh_all(&api, "dev_maple", &["run_3".into()]);
    assert_eq!(asked.lock().unwrap().len(), 1);
    assert_eq!(handover::waiting().len(), 2, "both stay theirs");
}

/// The page asks for a run, never for a copy: with one they work in, the
/// ended one beside it is never the one that is sent.
#[test]
fn an_ended_copy_is_never_sent_while_they_work_in_another() {
    let mut w = world("give-two");
    put(&w.wt, "total.txt", "the older copy\n");
    let clone = home::clone_dir(REPO);
    let wt = home::work_dir().join("run_1.2");
    git::add_worktree(&clone, &wt, "coderhelm/run_1.2", &w.h.base_sha).unwrap();
    let mut now = handover::keep("run_1", "SHOP-412", REPO, 1, &w.h.base_sha, &wt, "", false);
    now.push_to = BRANCH.into();
    handover::save(&now);
    put(&wt, "total.txt", MINE);
    // The ended one's record is the newer of the two.
    w.h.over = "ended".into();
    w.h.at = "2999-01-01T00:00:00+00:00".into();
    handover::save(&w.h);
    assert_eq!(handover::known_runs(|_| false), ["run_1"]);
    let (title, body) = handover::give_back_asked(&w.api, "dev_maple", "run_1");
    assert_eq!(title, "SHOP-412 is back with CoderHelm", "{body}");
    assert_eq!(w.file("total.txt"), MINE.trim());
    let older = std::fs::read_to_string(w.wt.join("total.txt")).unwrap();
    assert_eq!(older, "the older copy\n");
}

/// A server from before the word refuses it: the person still hears why,
/// after one try, and the copy is as it was.
#[test]
fn an_older_server_that_doesnt_know_the_word_changes_nothing() {
    let w = world("give-old");
    put(&w.wt, "total.txt", MINE);
    *w.heard.answers.lock().unwrap() = vec![(422, json!("unknown variant `stays`"))];
    let _open = crate::take_session::guard("run_1").unwrap();
    let (title, body) = handover::give_back_asked(&w.api, "dev_maple", "run_1");
    assert_eq!(title, "SHOP-412 is still yours");
    assert!(body.contains("open in Claude"), "{body}");
    assert_eq!(w.told().len(), 1, "said once");
    w.still_theirs(MINE);
}

/// Somebody else had it in between: that copy stays aside, and a give back
/// from the page says so instead of nothing.
#[test]
fn a_copy_the_run_went_on_without_stays_aside_and_the_page_hears_it() {
    let w = world("give-aside");
    put(&w.wt, "total.txt", MINE);
    *w.heard.whose.lock().unwrap() = "someone_else".into();
    handover::refresh_from(&w.api, "dev_maple").unwrap();
    w.heard.whose.lock().unwrap().clear();
    let (title, body) = handover::give_back_asked(&w.api, "dev_maple", "run_1");
    assert_eq!(title, "SHOP-412 is still yours");
    assert!(body.contains("went on without the copy"), "{body}");
    assert!(handover::mine("run_1").is_none());
    assert_eq!(w.branch(), "", "nothing was pushed");
    let told = w.told();
    assert_eq!(told.len(), 1);
    assert_eq!(told[0]["kind"], "stays");
    assert_eq!(told[0]["note"], json!(body));
    let text = std::fs::read_to_string(w.wt.join("total.txt")).unwrap();
    assert_eq!(text, MINE);
}

/// The list asks whose each run is while the person presses keys: a run is
/// never "open in another terminal" because of that.
#[test]
fn asking_whose_it_is_never_keeps_the_person_out() {
    let w = world("give-refresh");
    *w.heard.whose.lock().unwrap() = "ended".into();
    let slow = w.heard.no_push.lock().unwrap();
    std::thread::scope(|s| {
        let asks = s.spawn(|| handover::refresh_from(&w.api, "dev_maple"));
        // The question is with the server, which doesn't answer yet.
        while !w.heard.asked.load(std::sync::atomic::Ordering::SeqCst) {
            assert!(!asks.is_finished());
            std::thread::sleep(std::time::Duration::from_millis(10));
        }
        assert!(!asks.is_finished());
        assert!(crate::take_session::guard("run_1").is_some());
        drop(slow);
        asks.join().unwrap().unwrap();
    });
    assert!(handover::mine("run_1").is_none(), "it ended");
    assert!(w.wt.exists());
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
        ("remote: error: GH001: Large files detected.", "too large"),
        (
            "remote: error: GH013: Repository rule violations found\nremote: - Push cannot contain secrets",
            "looks like a secret",
        ),
    ] {
        let w = github(REPO, err).why;
        assert!(w.contains(says), "{err}: {w}");
    }
    assert!(plain_ref(BRANCH));
    for b in ["", "main", "-x", "a b", "a..b", "x.lock"] {
        assert!(!plain_ref(b), "{b}");
    }
}

/// A run's work never goes to the repository's default branch, nor anywhere
/// while GitHub doesn't say which one that is.
#[test]
fn the_default_branch_never_takes_a_push() {
    let mut w = world("give-default");
    *w.heard.push_to.lock().unwrap() = "trunk".into();
    w.on_hub(&["branch", "trunk", "main"]);
    std::fs::write(w.hub.join("HEAD"), "ref: refs/heads/trunk\n").unwrap();
    let was = w.on_hub(&["rev-parse", "refs/heads/trunk"]);
    let said = w.give().unwrap_err();
    assert!(said.why.contains("default branch"), "{}", said.why);
    assert_eq!(w.on_hub(&["rev-parse", "refs/heads/trunk"]), was);
    *w.heard.push_to.lock().unwrap() = BRANCH.into();
    std::fs::write(w.hub.join("HEAD"), "ref: refs/heads/gone\n").unwrap();
    assert!(w.give().is_err());
    assert_eq!(w.branch(), "");
    w.still_theirs("1\n2\n3\n4\n5\n6\n7\n8\n");
}
