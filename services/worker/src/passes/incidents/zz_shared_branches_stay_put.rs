//! zz. Keeping a pull request up to date merges its base into its head. A
//! head can be a branch others work from: `main` into a feature branch,
//! `develop` into `main`.
//!
//! Guarantee: CoderHelm never updates a shared branch, nor one it can't tell
//! from it, and says that a person does. Its own and people's feature
//! branches are updated as before, and a pull request from a shared branch
//! still merges. No write reaches a repository's default branch.

use std::sync::{Arc, Mutex};

use serde_json::{json, Value};

use crate::agent::provider::ModelProvider;
use crate::clients::github::{FileOp, GitHubClient, NotToDefault};
use crate::clients::sandbox::SandboxClient;
use crate::models::AwaitMergeMessage;
use crate::passes::generators::{self, Ran};
use crate::passes::incidents::fixture::fn_src;
use crate::passes::restack::{self, Repo as _};
use crate::passes::resume::start_conflict_round;
use crate::passes::shared_branch;
use crate::replay_git::{Git, Pull};
use crate::replay_local::{self, deep};
use crate::WorkerState;

const TEAM: &str = "TEAM#fernway";
const REPO: &str = "/repos/fernway/shop";
const FILE: &str = "notes.txt";

/// The pull request, and what GitHub says about its branches.
#[derive(Clone)]
struct Pr {
    head: &'static str,
    base: &'static str,
    /// GitHub's word for it: `dirty`, `behind` or `clean`.
    is: &'static str,
    by_coderhelm: bool,
    /// A classic rule on the head: its pattern, or `?` where the app may
    /// not read it.
    classic: &'static str,
    /// A ruleset on every branch it is asked for: its pattern.
    ruleset: &'static str,
    /// Its rule: `non_fast_forward`, or `pull_request`.
    rule: &'static str,
    /// What another open pull request merges into.
    other_into: &'static str,
    /// That one is opened only once the base was tried and conflicted.
    meanwhile: bool,
    /// The branch the team's settings release from.
    releases: &'static str,
    /// A read GitHub doesn't answer: how its path ends, or its query.
    unread: &'static str,
    /// GitHub fails there, where it else says no.
    down: bool,
    /// It answers when asked again.
    recovers: bool,
}

fn pr(head: &'static str, base: &'static str, is: &'static str) -> Pr {
    Pr {
        head,
        base,
        is,
        by_coderhelm: false,
        classic: "",
        ruleset: "",
        rule: "non_fast_forward",
        other_into: "",
        meanwhile: false,
        releases: "",
        unread: "",
        down: false,
        recovers: false,
    }
}

struct World {
    aws: crate::fake_aws::Fake,
    state: WorkerState,
    git: Arc<Mutex<Git>>,
    said: Arc<Mutex<Vec<String>>>,
    asked: Arc<Mutex<Vec<String>>>,
    pr: Pr,
}

/// Twenty lines, with line `n` changed.
fn lines(n: usize) -> String {
    (1..=20)
        .map(|i| match i == n {
            true => format!("line {i}, changed\n"),
            false => format!("line {i}\n"),
        })
        .collect()
}

fn as_github_has_it(pr: &Pr, git: &Git, v: &mut Value) {
    let repo = v["head"]["repo"].clone();
    let sha = git.refs.get(&format!("heads/{}", pr.base));
    v["base"] = json!({"ref": pr.base, "sha": sha, "repo": repo});
    v["mergeable_state"] = json!(pr.is);
    v["mergeable"] = json!(pr.is != "dirty");
    if !pr.by_coderhelm {
        v["user"] = json!({"login": "dana", "type": "User", "id": 9});
    }
}

async fn world(pr: Pr) -> World {
    let aws = crate::fake_aws::start().await;
    let mut git = Git::new();
    git.somebody_writes("main", FILE, &lines(0));
    // Both sides have work of their own. On a conflict it is in one file.
    let mut sides = [(pr.head, 2, "mine.txt"), (pr.base, 18, "theirs.txt")];
    sides.sort_by_key(|s| s.0 == "main");
    for (branch, line, own) in sides {
        match pr.is {
            "dirty" => git.somebody_writes(branch, FILE, &lines(line)),
            "clean" if branch == pr.base => continue,
            _ => git.somebody_writes(branch, own, "new\n"),
        };
    }
    git.pull = Some(Pull {
        title: "Bring it over".into(),
        body: "What changed.".into(),
        branch: pr.head.into(),
        draft: false,
        merged: false,
    });
    git.ci = Some("success");
    git.approved_by = vec!["devon-li"];
    let git = Arc::new(Mutex::new(git));
    let said: Arc<Mutex<Vec<String>>> = Default::default();
    let asked: Arc<Mutex<Vec<String>>> = Default::default();
    let http = replay_local::github({
        let (git, said, asked, pr) = (git.clone(), said.clone(), asked.clone(), pr.clone());
        Arc::new(move |method, path, body| {
            let line = format!("{method} {path}");
            let before = asked.lock().unwrap().contains(&line);
            asked.lock().unwrap().push(line);
            let (bare, query) = path.split_once('?').unwrap_or((path, ""));
            let unread = |u: &str| bare.ends_with(u) || query.split('&').any(|q| q == u);
            if method == "GET"
                && !pr.unread.is_empty()
                && unread(pr.unread)
                && !(pr.recovers && before)
            {
                return (if pr.down { 502 } else { 400 }, json!({"message": "No"}));
            }
            if bare.contains("/issues/") && bare.contains("comments") {
                if method == "GET" {
                    return (200, json!([]));
                }
                let sent: Value = serde_json::from_slice(body).unwrap_or(Value::Null);
                let text = sent["body"].as_str().unwrap_or("").to_string();
                said.lock().unwrap().push(text);
                return (201, json!({"id": 5}));
            }
            let sent = String::from_utf8_lossy(body);
            if bare == "/graphql" && sent.contains("branchProtectionRule") {
                let rule = json!({"pattern": pr.classic, "requiresApprovingReviews": false,
                    "restrictsPushes": false, "lockBranch": false});
                let no = json!([{"message": "Resource not accessible by integration"}]);
                return match pr.classic {
                    "?" if pr.down => (502, json!({"message": "No"})),
                    "?" => (
                        200,
                        json!({"data": {"repository": {"ref": null}}, "errors": no}),
                    ),
                    _ => (
                        200,
                        json!({"data": {"repository": {"ref": {"branchProtectionRule": rule}}}}),
                    ),
                };
            }
            if !pr.ruleset.is_empty() && bare.starts_with(&format!("{REPO}/rules/branches/")) {
                return (200, json!([{"type": pr.rule, "ruleset_id": 3}]));
            }
            if bare == format!("{REPO}/rulesets/3") {
                let names = json!({"include": [pr.ruleset], "exclude": []});
                return (200, json!({"id": 3, "conditions": {"ref_name": names}}));
            }
            let mut git = git.lock().unwrap();
            let (status, mut v) = git.answer(method, path, body);
            if method == "GET" && bare == format!("{REPO}/pulls/1") {
                as_github_has_it(&pr, &git, &mut v);
            }
            if method == "GET" && bare == format!("{REPO}/pulls") {
                let mut open = v.as_array().cloned().unwrap_or_default();
                for p in &mut open {
                    as_github_has_it(&pr, &git, p);
                }
                let tried = format!("POST {REPO}/merges");
                let there = !pr.meanwhile || asked.lock().unwrap().contains(&tried);
                if query.contains("base=") && !pr.other_into.is_empty() && there {
                    open.push(json!({"number": 9, "base": {"ref": pr.other_into}}));
                }
                v = json!(open);
            }
            let head = pr.head.replace('/', "%2F");
            if !pr.classic.is_empty() && bare == format!("{REPO}/branches/{head}") {
                v["protected"] = json!(true);
                v["protection"] = json!({"enabled": true});
            }
            (status, v)
        })
    })
    .await;
    let state = crate::fake_aws_state::state_with(&aws.url, http, &replay_local::self_signed().0);
    let head = git.lock().unwrap().head();
    aws.store.put(
        "settings",
        &[
            ("pk", json!(TEAM)),
            ("sk", json!("SETTINGS#MODEL_PROVIDER")),
            ("api_key", json!("no-model-is-asked")),
        ],
    );
    aws.store.put(
        "settings",
        &[
            ("pk", json!(TEAM)),
            ("sk", json!("REVIEW_CONFIG#REPO#fernway/shop")),
            ("auto_merge", json!(true)),
            ("review_every_pr", json!(true)),
            ("release_notes_branch", json!(pr.releases)),
        ],
    );
    aws.store.put(
        "settings",
        &[
            ("pk", json!(TEAM)),
            ("sk", json!("REVIEW#fernway/shop#000001#1")),
            ("verdict", json!("APPROVE")),
            ("head_sha", json!(head)),
        ],
    );
    World {
        aws,
        state,
        git,
        said,
        asked,
        pr,
    }
}

impl World {
    fn at(&self, branch: &str) -> String {
        let git = self.git.lock().unwrap();
        let at = git.refs.get(&format!("heads/{branch}"));
        at.cloned().unwrap_or_default()
    }

    async fn gate(&self) {
        let msg = AwaitMergeMessage {
            team_id: TEAM.into(),
            installation_id: 7,
            repo_owner: "fernway".into(),
            repo_name: "shop".into(),
            pr_number: 1,
            head_sha: self.at(self.pr.head),
            base_branch: self.pr.base.into(),
            self_authored: self.pr.by_coderhelm,
            ..Default::default()
        };
        let ran = crate::passes::await_merge::run(&self.state, msg).await;
        ran.unwrap();
    }

    fn story(&self) -> String {
        format!(
            "said: {:#?}\nasked: {:#?}",
            self.said.lock().unwrap(),
            self.asked.lock().unwrap()
        )
    }

    /// What the gate tells people: its record, which the comment shows. (A
    /// comment is not posted twice in one process, so not every world here
    /// sees its own.)
    fn told(&self) -> String {
        let all = self.aws.store.rows("settings");
        let line = |r: &Value| r["detail"].as_str().map(String::from);
        all.iter().filter_map(line).collect()
    }

    fn github(&self) -> GitHubClient {
        let s = &self.state.secrets;
        GitHubClient::new(&s.github_app_id, &s.github_private_key, 7, &self.state.http).unwrap()
    }

    /// The team's own pattern for CoderHelm's branches.
    fn names_branches(&self, pattern: &str) {
        self.aws.store.put(
            "settings",
            &[
                ("pk", json!(TEAM)),
                ("sk", json!(common::git_conventions::SETTINGS_SK)),
                ("branch", json!(pattern)),
            ],
        );
    }

    /// The run of the pull request, at rest.
    fn has_a_run(&self) {
        let now = chrono::Utc::now().to_rfc3339();
        self.aws.store.put(
            "runs",
            &[
                ("team_id", json!(TEAM)),
                ("run_id", json!("01KTESTSHAREDBRANCH0000000")),
                ("team_repo", json!(format!("{TEAM}#fernway/shop"))),
                ("status", json!("completed")),
                ("repo", json!("fernway/shop")),
                ("branch", json!(self.pr.head)),
                ("base_branch", json!(self.pr.base)),
                ("pr_number", json!(1)),
                ("created_at", json!(now)),
                ("updated_at", json!(now)),
            ],
        );
    }
}

/// The gate runs: no branch moved.
async fn nothing_moves(pr: Pr) -> World {
    let w = world(pr).await;
    let before = w.git.lock().unwrap().refs.clone();
    w.gate().await;
    assert_eq!(w.git.lock().unwrap().refs, before, "{}", w.story());
    w
}

/// The same, and the pull request says who brings the base in.
async fn a_person_does_it(pr: Pr, because: &str) {
    let (head, base) = (pr.head, pr.base);
    let w = nothing_moves(pr).await;
    let whole = format!(
        "`{head}` is {because}, and CoderHelm doesn't update a shared branch: a person merges \
         `{base}` into it"
    );
    assert!(w.told().contains(&whole), "{}\n{}", w.told(), w.story());
}

/// The base is brought in: the head has both sides' work.
async fn updated(pr: Pr) {
    let (head, is) = (pr.head, pr.is);
    let w = world(pr).await;
    let (before, main) = (w.at(head), w.at("main"));
    w.gate().await;
    let now = w.at(head);
    assert_ne!(now, before, "not updated\n{}", w.story());
    assert_eq!(w.at("main"), main, "{}", w.story());
    let git = w.git.lock().unwrap();
    assert_eq!(git.parents(&now), vec![before, main]);
    let text = git.read(head, FILE).unwrap();
    if is == "dirty" {
        assert!(text.contains("line 2, changed") && text.contains("line 18, changed"));
    } else {
        assert!(git.read(head, "theirs.txt").is_some());
    }
}

#[test]
fn main_into_a_feature_branch_that_conflicts() {
    deep(|| async {
        let pr = pr("main", "feature", "dirty");
        a_person_does_it(pr, "the repository's default branch").await;
    });
}

#[test]
fn main_into_a_feature_branch_that_is_ahead() {
    deep(|| async {
        let pr = pr("main", "feature", "behind");
        a_person_does_it(pr, "the repository's default branch").await;
    });
}

#[test]
fn main_into_production() {
    deep(|| async {
        for is in ["dirty", "behind"] {
            let pr = pr("main", "production", is);
            a_person_does_it(pr, "the repository's default branch").await;
        }
    });
}

/// By its name or a pattern for some branches, by a rule that takes no push,
/// and by one CoderHelm may not read.
#[test]
fn a_protected_branch() {
    deep(|| async {
        for (classic, ruleset, rule) in [
            ("wave-7", "", ""),
            ("wave-*", "", ""),
            ("?", "", ""),
            ("", "refs/heads/wave-7", "non_fast_forward"),
            ("", "refs/heads/wave-*", "deletion"),
            ("", "~ALL", "pull_request"),
        ] {
            let mut pr = pr("wave-7", "main", "dirty");
            (pr.classic, pr.ruleset, pr.rule) = (classic, ruleset, rule);
            a_person_does_it(pr, "protected on GitHub").await;
        }
        let mut pr = pr("release-7", "main", "dirty");
        pr.classic = "release-7";
        a_person_does_it(pr, "a branch teams release or work from").await;
    });
}

/// A rule for every branch makes none of them shared.
#[test]
fn a_feature_branch_under_a_rule_for_every_branch() {
    deep(|| async {
        for (classic, ruleset) in [("*", ""), ("", "~ALL"), ("", "refs/heads/**/*")] {
            let mut pr = pr("notes", "main", "dirty");
            (pr.classic, pr.ruleset) = (classic, ruleset);
            updated(pr).await;
        }
        let mut pr = pr("feature/notes", "main", "dirty");
        pr.ruleset = "refs/heads/feature/*";
        updated(pr).await;
    });
}

/// The team names CoderHelm's branches its own way, protects them all and
/// has its next work stacked on one.
fn by_the_teams_name(head: &'static str) -> Pr {
    let mut own = pr(head, "main", "dirty");
    (own.classic, own.ruleset, own.rule) = ("*", "refs/heads/work/*", "pull_request");
    own.other_into = head;
    own
}

const THEIRS: &str = "work/shop-7-notes";

/// CoderHelm's pull request says whose branch it is, also under a name like
/// a release's.
#[test]
fn a_teams_own_name_with_coderhelms_pull_request() {
    deep(|| async {
        a_person_does_it(by_the_teams_name(THEIRS), "protected on GitHub").await;
        for head in [THEIRS, "release/shop-7"] {
            let mut own = by_the_teams_name(head);
            own.by_coderhelm = true;
            updated(own).await;
        }
    });
}

/// The run that made it says so, and a conflict round starts.
#[test]
fn a_teams_own_name_with_a_run() {
    deep(|| async {
        let mut own = by_the_teams_name(THEIRS);
        own.by_coderhelm = true;
        let w = world(own).await;
        let g = w.github();
        w.has_a_run();
        let open = w.git.lock().unwrap().pull.take();
        for (branch, own) in [(THEIRS, true), ("work/another", false)] {
            let said = shared_branch::check(&w.state, &g, TEAM, "fernway", "shop", branch).await;
            assert_eq!(said.is_ok(), own, "{said:?}\n{}", w.story());
        }
        w.git.lock().unwrap().pull = open;
        let _ = start_conflict_round(&w.state, TEAM, 7, "fernway", "shop", 1).await;
        let run = w.aws.store.rows("runs").remove(0);
        assert_eq!(run["status"], "awaiting_ci", "{run:#}\n{}", w.story());
        w.git.lock().unwrap().pull = None;
        // One that keeps a person's pull request ready doesn't own its branch.
        let mut kept: Vec<(&str, Value)> = vec![("kept_pr", json!("fernway/shop#1"))];
        let row = run.as_object().unwrap();
        kept.extend(row.iter().map(|(k, v)| (k.as_str(), v.clone())));
        w.aws.store.put("runs", &kept);
        let said = shared_branch::check(&w.state, &g, TEAM, "fernway", "shop", THEIRS).await;
        assert!(said.is_err(), "{}", w.story());
    });
}

/// A run told to work on a person's pull request has its branch, and the
/// team's name for the ticket can be the person's too: the pull request says
/// whose it is.
#[test]
fn a_persons_pull_request_a_run_works_on() {
    deep(|| async {
        let mut theirs = pr("wave-7", "main", "dirty");
        theirs.other_into = "wave-7";
        let w = world(theirs).await;
        w.has_a_run();
        w.names_branches("{ticket_lower}");
        let before = w.git.lock().unwrap().refs.clone();
        let g = w.github();
        for said in [
            shared_branch::check(&w.state, &g, TEAM, "fernway", "shop", "wave-7").await,
            shared_branch::check_for(&w.state, &g, &ticket("WAVE-7"), "wave-7").await,
        ] {
            let said = said.unwrap_err().to_string();
            assert!(said.contains("the base of pull request #9"), "{said}");
        }
        w.gate().await;
        assert_eq!(w.git.lock().unwrap().refs, before, "{}", w.story());
    });
}

fn ticket(id: &str) -> crate::models::TicketMessage {
    serde_json::from_value(json!({
        "team_id": TEAM, "installation_id": 7, "source": "jira", "ticket_id": id,
        "title": "Notes", "body": "", "repo_owner": "fernway", "repo_name": "shop",
        "issue_number": 0, "sender": "", "base_branch": "main"
    }))
    .unwrap()
}

/// Before there is a pull request or a record: the ticket's own name, also
/// where its branch is rebuilt on another's.
#[test]
fn a_teams_own_name_for_the_ticket() {
    deep(|| async {
        let w = world(by_the_teams_name(THEIRS)).await;
        w.git.lock().unwrap().pull = None;
        w.names_branches("work/{ticket_lower}");
        let g = w.github();
        let known = Default::default();
        let (at, to) = (w.at(THEIRS), w.at("main"));
        for (id, own) in [("SHOP-70", false), ("", false), ("SHOP-7", true)] {
            let t = ticket(id);
            let said = shared_branch::check_for(&w.state, &g, &t, THEIRS).await;
            assert_eq!(said.is_ok(), own, "{id}: {said:?}\n{}", w.story());
            let gh = restack::Gh {
                state: &w.state,
                team: TEAM,
                ticket: Some(&t),
                github: &g,
                owner: "fernway",
                repo: "shop",
                known: &known,
            };
            let moved = gh.move_branch(THEIRS, &at, &to).await;
            assert_eq!(moved.is_ok(), own, "{id}: {moved:?}\n{}", w.story());
        }
    });
}

/// These stay refused, whatever a pull request or a run says.
#[test]
fn no_record_makes_the_default_or_a_kept_branch_coderhelms() {
    deep(|| async {
        for (head, releases) in [("main", ""), ("staging", ""), ("notes", "notes")] {
            let mut pr = pr(head, "feature", "dirty");
            (pr.releases, pr.by_coderhelm) = (releases, true);
            let w = world(pr).await;
            w.has_a_run();
            let g = w.github();
            let said = shared_branch::check(&w.state, &g, TEAM, "fernway", "shop", head).await;
            assert!(said.unwrap_err().is::<shared_branch::SharedBranch>());
        }
    });
}

#[test]
fn the_base_of_another_pull_request() {
    deep(|| async {
        let mut pr = pr("notes", "main", "dirty");
        pr.other_into = "notes";
        a_person_does_it(pr, "the base of pull request #9").await;
    });
}

/// Settling a conflict can take minutes: a branch that others came to work
/// from meanwhile is not written to.
#[test]
fn the_base_of_another_pull_request_opened_meanwhile() {
    deep(|| async {
        let mut pr = pr("notes", "main", "dirty");
        (pr.other_into, pr.meanwhile) = ("notes", true);
        let w = nothing_moves(pr).await;
        let asked = w.asked.lock().unwrap().clone();
        let place = |what: &str| asked.iter().position(|a| a.contains(what));
        let (looked, tried) = (place("base=notes"), place(&format!("POST {REPO}/merges")));
        // It was nobody's base at the first look, and the merge was tried.
        assert!(looked.is_some() && looked < tried, "{}", w.story());
        // The gate's next look says who does it.
        let before = w.git.lock().unwrap().refs.clone();
        w.gate().await;
        assert!(
            w.told().contains("the base of pull request #9"),
            "{}",
            w.told()
        );
        assert_eq!(w.git.lock().unwrap().refs, before, "{}", w.story());
    });
}

/// After the merge a tool writes the lockfiles and generated files again, for
/// minutes. A branch others came to work from meanwhile gets nothing more.
/// Says what the run's page then tells, and whether it was committed.
async fn a_tool_wrote(file: &str, pr: Pr) -> (bool, String) {
    let w = world(pr).await;
    let (github, msg, state) = (w.github(), ticket("SHOP-7"), &w.state);
    let table = &state.config.settings_table_name;
    let provider = ModelProvider::load_for_team(&state.dynamo, table, TEAM);
    let provider = provider.await.unwrap();
    let work = generators::LockWork {
        state,
        msg: &msg,
        github: &github,
        branch: "notes",
        run_id: "R1",
        deadline: None,
        provider: &provider,
    };
    let before = w.git.lock().unwrap().refs.clone();
    let files = vec![(file.to_string(), "written again\n".to_string())];
    let (none, its) = (Default::default(), [file.to_string()]);
    let mut done = generators::Rewritten::default();
    if common::lockfile_sync::lock_manager(file).is_some() {
        let (builds, s3, logs) = (&state.codebuild, &state.s3, &state.logs);
        let job = generators::LockJob {
            github: &github,
            owner: "fernway",
            repo: "shop",
            branch: "notes",
            run_id: "R1",
            sandbox: &SandboxClient::new(builds, s3, logs, "", ""),
            node: None,
            deadline: None,
            build_no: 0,
            message: "Write the lockfile again",
        };
        let built = generators::LockRepair {
            written: its.to_vec(),
            ..Default::default()
        };
        let rep = generators::commit_locks(&job, files, &none, built, Some(&work)).await;
        done.locks(&its, &rep);
    } else {
        let by = ("typegen", "npm run typegen");
        match generators::commit_generated(&work, by, files, &none, None, true).await {
            Ran::Regenerated(changed) => done.ran(&its, &changed),
            Ran::Held(held) => done.hold(&its, held),
            other => panic!("{other:?}"),
        }
    }
    let moved = w.git.lock().unwrap().refs != before;
    assert_eq!(done.written.contains(&its[0]), moved, "{done:?}");
    (moved, done.note("main"))
}

#[test]
fn a_file_a_tool_wrote_after_the_merge() {
    deep(|| async {
        for (file, tool) in [
            ("pnpm-lock.yaml", "its package manager"),
            ("src/types.ts", "its own tool"),
        ] {
            let plain = pr("notes", "main", "dirty");
            let (moved, note) = a_tool_wrote(file, plain.clone()).await;
            assert!(moved && note.contains("and committed"), "{note}");

            let mut shared = plain.clone();
            shared.other_into = "notes";
            let (moved, note) = a_tool_wrote(file, shared).await;
            assert!(!moved, "{note}");
            assert_eq!(
                note,
                format!(
                    "The merge of `main` took `main`'s version of the files a tool writes, \
                     never a model's merge of them. CoderHelm didn't write `{file}` again, \
                     because the branch is now the base of pull request #9. If the checks fail \
                     on it, write it with {tool}."
                )
            );

            // GitHub fails: asked once more, then nothing is written.
            let mut down = plain;
            (down.unread, down.down) = ("base=notes", true);
            let (moved, note) = a_tool_wrote(file, down.clone()).await;
            assert!(!moved, "{note}");
            let why = "because it couldn't read whether others work from this branch. If";
            assert!(note.contains(why) && !note.contains("502"), "{note}");
            down.recovers = true;
            let (moved, note) = a_tool_wrote(file, down).await;
            assert!(moved, "{note}");
        }
    });
    // Asked only after a merge, for both kinds of file. A shared branch ends
    // it: no generator is started, and the files left are named with it.
    let src = include_str!("../generators.rs");
    let after = fn_src(src, "async fn rewrite_after_merge(");
    for part in [
        "MERGE_BUILD, true)",
        "after_merge: true",
        "if out.stopped().is_none() && gens",
        "Some(held) if !unsaid.is_empty() => out.hold(&unsaid, held)",
    ] {
        assert!(after.contains(part), "{part}");
    }
}

/// CoderHelm's own prefixes say whose branch it is before there is a pull
/// request, a run's record or a ticket.
#[test]
fn coderhelms_own_prefixes() {
    deep(|| async {
        for (head, own) in [
            ("coderhelm/notes", true),
            ("coderhelm-notes", true),
            ("coderhelmet", false),
            ("notes", false),
        ] {
            let mut pr = pr(head, "main", "dirty");
            (pr.classic, pr.other_into) = (head, head);
            let w = world(pr).await;
            w.git.lock().unwrap().pull = None;
            let g = w.github();
            let said = shared_branch::check(&w.state, &g, TEAM, "fernway", "shop", head).await;
            assert_eq!(said.is_ok(), own, "{head}: {said:?}\n{}", w.story());
        }
    });
}

#[test]
fn the_branch_the_team_releases_from() {
    deep(|| async {
        let mut pr = pr("notes", "main", "behind");
        pr.releases = "notes";
        a_person_does_it(pr, "the branch the team releases from").await;
    });
}

#[test]
fn a_long_lived_branch_nothing_else_tells_apart() {
    deep(|| async {
        for head in [
            "develop",
            "staging",
            "release/1.4",
            "v1.x",
            "hotfix/cart",
            "deploy/eu",
        ] {
            let pr = pr(head, "main", "behind");
            a_person_does_it(pr, "a branch teams release or work from").await;
        }
    });
}

/// Where GitHub says no, a person does it.
#[test]
fn an_answer_github_doesnt_give() {
    deep(|| async {
        let mut hidden = pr("notes", "main", "dirty");
        // The gate itself can't go on without the repository.
        hidden.unread = REPO;
        let w = nothing_moves(hidden).await;
        let g = w.github();
        let said = shared_branch::check(&w.state, &g, TEAM, "fernway", "shop", "notes").await;
        assert!(said.unwrap_err().is::<shared_branch::SharedBranch>());
        for unread in ["/branches/notes", "base=notes"] {
            let mut pr = pr("notes", "main", "dirty");
            pr.unread = unread;
            a_person_does_it(pr, "a branch whose rules CoderHelm can't read").await;
        }
    });
}

/// Where the read fails, nothing moves, and the gate reads again.
#[test]
fn a_read_that_fails() {
    deep(|| async {
        let mut pr = pr("notes", "main", "dirty");
        (pr.unread, pr.down) = ("base=notes", true);
        let w = nothing_moves(pr.clone()).await;
        assert!(!w.told().contains("shared branch"), "{}", w.story());
        // The rule that covers it.
        pr.unread = "";
        pr.classic = "?";
        let w = nothing_moves(pr.clone()).await;
        assert!(!w.told().contains("shared branch"), "{}", w.story());
        // The team's settings.
        pr.classic = "";
        let w = world(pr).await;
        let head = w.at("notes");
        w.aws
            .store
            .fail_field_reads("settings", TEAM, "release_notes_branch");
        w.gate().await;
        assert_eq!(w.at("notes"), head, "{}", w.story());
    });
}

#[test]
fn an_ordinary_branch_is_still_updated() {
    deep(|| async {
        updated(pr("notes", "main", "dirty")).await;
        updated(pr("notes", "main", "behind")).await;
        // CoderHelm's own, also with its next one stacked on it.
        let head = "coderhelm/shop-7-notes";
        let mut own = pr(head, "main", "dirty");
        own.by_coderhelm = true;
        own.other_into = head;
        updated(own).await;
    });
}

/// `develop` into `main`, up to date, green and approved: merged as before.
#[test]
fn a_pull_request_from_a_long_lived_branch_still_merges() {
    deep(|| async {
        for head in ["develop", "staging"] {
            let w = world(pr(head, "main", "clean")).await;
            let tip = w.at(head);
            w.gate().await;
            let merged = w.git.lock().unwrap().pull.as_ref().unwrap().merged;
            assert!(merged, "{}", w.story());
            assert_eq!(w.at(head), tip, "{}", w.story());
            assert_eq!(w.at("main"), tip, "{}", w.story());
        }
    });
}

#[test]
fn no_conflict_round_starts_on_a_shared_branch() {
    deep(|| async {
        for (head, base, starts) in [
            ("main", "feature", false),
            ("develop", "main", false),
            ("coderhelm/shop-7-notes", "main", true),
        ] {
            let mut own = pr(head, base, "dirty");
            own.by_coderhelm = true;
            let w = world(own).await;
            w.has_a_run();
            let started = start_conflict_round(&w.state, TEAM, 7, "fernway", "shop", 1).await;
            // The queue it goes on by isn't set up here; the run says it.
            let run = w.aws.store.rows("runs").remove(0);
            let waits = run["status"] == "awaiting_ci";
            assert_eq!(waits, starts, "{head}\n{run:#}\n{}", w.story());
            assert!(!started || starts, "{head}");
        }
    });
}

/// Every write of the client, on the default branch.
#[test]
fn no_write_goes_to_the_default_branch() {
    deep(|| async {
        let w = world(pr("notes", "main", "dirty")).await;
        let g = w.github();
        let (o, r) = ("fernway", "shop");
        let (main, notes) = (w.at("main"), w.at("notes"));
        let on_top = {
            let mut git = w.git.lock().unwrap();
            let sha = git.somebody_writes("main", "next.txt", "next\n");
            git.refs.insert("heads/main".into(), main.clone());
            sha
        };
        let op = [FileOp::Write {
            path: "a.txt".into(),
            content: "a\n".into(),
        }];
        let tried = [
            (
                "merge_branch",
                g.merge_branch(o, r, "main", "notes", "m").await.err(),
            ),
            (
                "merge_commit",
                g.merge_commit(o, r, "main", &on_top, "m").await.err(),
            ),
            (
                "move_forward",
                g.move_forward(o, r, "main", &on_top).await.err(),
            ),
            (
                "fast_forward",
                g.fast_forward(o, r, "main", &main, &on_top).await.err(),
            ),
            (
                "move_with_lease",
                g.move_with_lease(o, r, "main", &main, &notes).await.err(),
            ),
            (
                "start_branch",
                g.start_branch(o, r, "main", "notes").await.err(),
            ),
            (
                "new_branch_at",
                g.new_branch_at(o, r, "main", &notes).await.err(),
            ),
            (
                "squash_branch",
                g.squash_branch(o, r, "main", "notes", "m").await.err(),
            ),
            (
                "write_file",
                g.write_file(o, r, "a.txt", "a\n", "main", "m", None)
                    .await
                    .err(),
            ),
            (
                "batch_write",
                g.batch_write(o, r, "main", "m", &op).await.err(),
            ),
            (
                "create_merge_commit",
                g.create_merge_commit(o, r, "main", &main, &notes, "m", &[])
                    .await
                    .err(),
            ),
            (
                "rebase_branch",
                g.rebase_branch(o, r, "main", "notes", &main).await.err(),
            ),
            ("delete_branch", g.delete_branch(o, r, "main").await.err()),
            (
                "delete_branch_at",
                g.delete_branch_at(o, r, "main", &main).await.err(),
            ),
        ];
        for (name, err) in &tried {
            // A rebase that isn't clean, or a squash of somebody's commits,
            // has nothing to write.
            if !["rebase_branch", "squash_branch"].contains(name) {
                let err = err.as_ref().unwrap_or_else(|| panic!("{name} went on"));
                assert!(err.is::<NotToDefault>(), "{name}: {err}");
            }
        }
        assert_eq!(w.at("main"), main, "{}", w.story());
        // Asked once, however many writes there were.
        let repo_read = format!("GET {REPO}");
        let reads = |w: &World| {
            let asked = w.asked.lock().unwrap();
            asked.iter().filter(|a| **a == repo_read).count()
        };
        assert_eq!(reads(&w), 1, "{}", w.story());
        // Another branch takes its writes.
        assert!(g.move_forward(o, r, "notes", &notes).await.unwrap());
        assert!(g.new_branch_at(o, r, "spare", &notes).await.unwrap());
        assert_eq!((w.at("spare"), reads(&w)), (notes, 1));
    });
}

/// A repository whose default branch can't be read takes no write at all.
#[test]
fn no_write_goes_where_the_default_branch_isnt_known() {
    deep(|| async {
        let mut pr = pr("notes", "main", "dirty");
        pr.unread = REPO;
        let w = world(pr).await;
        let before = w.git.lock().unwrap().refs.clone();
        let (g, main) = (w.github(), w.at("main"));
        assert!(g
            .move_forward("fernway", "shop", "notes", &main)
            .await
            .is_err());
        assert!(g
            .merge_branch("fernway", "shop", "notes", "main", "m")
            .await
            .is_err());
        assert_eq!(w.git.lock().unwrap().refs, before, "{}", w.story());
    });
}

/// Every pass that merges into, or rebases, a branch asks first.
#[test]
fn every_way_that_brings_a_base_in_asks_first() {
    let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src/passes");
    let mut seen = 0;
    for f in std::fs::read_dir(dir).unwrap().flatten() {
        let path = f.path();
        if path.extension().is_none_or(|x| x != "rs") {
            continue;
        }
        let text = std::fs::read_to_string(&path).unwrap();
        let code = &text[..text.find("#[cfg(test)]").unwrap_or(text.len())];
        if [".merge_branch(", ".rebase_branch(", ".move_with_lease("]
            .iter()
            .any(|c| code.contains(c))
        {
            seen += 1;
            assert!(
                code.contains("shared_branch::check"),
                "{} brings a base in without asking whose branch it is",
                path.display()
            );
        }
    }
    assert!(seen >= 5, "{seen}");
}
