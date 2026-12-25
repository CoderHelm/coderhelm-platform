//! xn. Pull request B was stacked on pull request A: its base was A's
//! branch. CoderHelm's merge gate squash-merged A into `main`. A's branch
//! was left in place, so GitHub never moved B, and the gate then merged B
//! into A's branch, which nothing read any more. B said "merged", and none
//! of its change reached `main`.
//!
//! Why: GitHub moves a stacked pull request to the merged one's base only
//! when the merged branch is deleted, and CoderHelm never deleted it nor
//! moved B itself. The gate merged into whatever base the pull request
//! named, with no look at whether that base was a branch whose own pull
//! request had already merged.
//!
//! Guarantee: when a pull request merges (CoderHelm's, or a person's where
//! the repository's `retarget_stacked` setting says so), every open pull
//! request based on its branch moves to its base, the new base is merged
//! into it (GitHub's merge, a signed commit; a conflict goes to the gate's
//! own conflict path), and it is reviewed there; CoderHelm's branch goes
//! once nothing is based on it. The gate never merges into a base that is
//! not the default (or release) branch and is a merged pull request's
//! branch nothing reads any more: it moves the pull request and waits for
//! the review, or holds it for a person where the merged pull request was a
//! person's and the setting is off. A branch an open pull request comes
//! from, a protected one, or one merged from more than once (a long-lived
//! `develop`) is still read. The watch
//! sweep moves what is still based on such a branch, and for a change
//! CoderHelm merged into one in the last 30 days opens one
//! "Land #N on main" pull request, claimed once and capped per sweep, and
//! none when `main` already holds the change; a landing that fails gives
//! its claim back and is tried again next sweep.
//!
//! The replays run the stack's own code against an invented repository:
//! branches are sets of changes, a squash merge adds the head's changes to
//! the base, and a pick is what the head adds past the branch it was
//! stacked on.

use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::sync::Mutex;

use serde_json::{json, Value};

use super::fixture::fn_src;
use crate::passes::dead_base::{self, BaseIn, Error, Gate, Lost, Picked, Repo};

const BOT: &str = "coderhelm[bot]";
const PERSON: &str = "river-dev";
const FULL: &str = "acme/widgets";
const DAY: i64 = 86_400;
const NOW: i64 = 1_800_000_000;

#[derive(Default)]
struct World {
    /// Commit sha to the changes it holds.
    commits: BTreeMap<String, BTreeSet<String>>,
    branches: BTreeMap<String, String>,
    prs: Vec<Value>,
    seq: u64,
    reviewed: Vec<(u64, String)>,
    claims: HashSet<String>,
    deleted: Vec<String>,
    retarget_setting: bool,
    protected: BTreeSet<String>,
    /// Picks and pull request openings that fail (a GitHub 5xx), in turn.
    fail_picks: usize,
    fail_opens: usize,
}

struct Fake(Mutex<World>);

fn iso(t: i64) -> String {
    chrono::DateTime::from_timestamp(t, 0)
        .unwrap()
        .to_rfc3339_opts(chrono::SecondsFormat::Secs, true)
}

impl World {
    fn commit(&mut self, content: BTreeSet<String>) -> String {
        self.seq += 1;
        let sha = format!("{:040x}", self.seq);
        self.commits.insert(sha.clone(), content);
        sha
    }

    fn content(&self, branch: &str) -> BTreeSet<String> {
        self.branches
            .get(branch)
            .and_then(|s| self.commits.get(s))
            .cloned()
            .unwrap_or_default()
    }

    fn branch_with(&mut self, branch: &str, from: &str, changes: &[&str]) {
        let mut c = self.content(from);
        c.extend(changes.iter().map(|s| s.to_string()));
        let sha = self.commit(c);
        self.branches.insert(branch.to_string(), sha);
    }

    fn open_pr(&mut self, n: u64, head: &str, base: &str, author: &str) {
        let pr = json!({
            "number": n,
            "title": format!("Change {n}"),
            "state": "open",
            "merged": false,
            "merged_at": null,
            "user": {"login": author},
            "head": {"ref": head, "sha": self.branches[head], "repo": {"full_name": FULL}},
            "base": {"ref": base, "repo": {"full_name": FULL, "default_branch": "main"}},
        });
        self.prs.push(pr);
    }

    fn pr(&self, n: u64) -> &Value {
        self.prs.iter().find(|p| p["number"] == n).unwrap()
    }

    fn pr_mut(&mut self, n: u64) -> &mut Value {
        self.prs.iter_mut().find(|p| p["number"] == n).unwrap()
    }

    /// A squash merge, as GitHub does it: the base gets the head's changes.
    /// The branch stays, as CoderHelm's merge leaves it.
    fn squash(&mut self, n: u64, by: &str, at: i64) {
        let (head, base) = {
            let p = self.pr(n);
            (
                p["head"]["ref"].as_str().unwrap().to_string(),
                p["base"]["ref"].as_str().unwrap().to_string(),
            )
        };
        let mut c = self.content(&base);
        c.extend(self.content(&head));
        let sha = self.commit(c);
        self.branches.insert(base, sha.clone());
        let head_sha = self.branches[&head].clone();
        let p = self.pr_mut(n);
        p["state"] = json!("closed");
        p["merged"] = json!(true);
        p["merged_at"] = json!(iso(at));
        p["merged_by"] = json!({"login": by});
        p["merge_commit_sha"] = json!(sha);
        p["head"]["sha"] = json!(head_sha);
    }
}

#[async_trait::async_trait]
impl Repo for Fake {
    async fn default_branch(&self) -> Result<String, Error> {
        Ok("main".to_string())
    }
    async fn release_branch(&self) -> Option<String> {
        None
    }
    async fn pull(&self, n: u64) -> Result<Value, Error> {
        Ok(self.0.lock().unwrap().pr(n).clone())
    }
    async fn open_pulls(&self) -> Result<Vec<Value>, Error> {
        let w = self.0.lock().unwrap();
        Ok(w.prs
            .iter()
            .filter(|p| p["state"] == "open")
            .cloned()
            .collect())
    }
    async fn closed_pulls(&self) -> Result<Vec<Value>, Error> {
        let w = self.0.lock().unwrap();
        Ok(w.prs
            .iter()
            .filter(|p| p["state"] == "closed")
            .map(|p| {
                // The list endpoint has no `merged_by`.
                let mut p = p.clone();
                p.as_object_mut().unwrap().remove("merged_by");
                p
            })
            .collect())
    }
    async fn closed_from(&self, branch: &str) -> Result<Vec<Value>, Error> {
        let w = self.0.lock().unwrap();
        Ok(w.prs
            .iter()
            .filter(|p| p["state"] == "closed" && p["head"]["ref"] == branch)
            .cloned()
            .collect())
    }
    async fn set_base(&self, n: u64, base: &str) -> Result<(), Error> {
        self.0.lock().unwrap().pr_mut(n)["base"]["ref"] = json!(base);
        Ok(())
    }
    async fn bring_base_in(&self, pr: &Value, base: &str) -> BaseIn {
        let mut w = self.0.lock().unwrap();
        let head = pr["head"]["ref"].as_str().unwrap().to_string();
        let mut c = w.content(&head);
        c.extend(w.content(base));
        let sha = w.commit(c);
        w.branches.insert(head, sha.clone());
        let n = pr["number"].as_u64().unwrap();
        w.pr_mut(n)["head"]["sha"] = json!(sha);
        BaseIn::Merged(sha)
    }
    async fn review(&self, pr: &Value, head: &str) {
        let n = pr["number"].as_u64().unwrap();
        self.0.lock().unwrap().reviewed.push((n, head.to_string()));
    }
    async fn delete_branch(&self, branch: &str, at: Option<&str>) -> Result<(), Error> {
        let mut w = self.0.lock().unwrap();
        if at.is_some_and(|at| w.branches[branch] != at) {
            return Err("somebody pushed since".into());
        }
        w.branches.remove(branch);
        w.deleted.push(branch.to_string());
        Ok(())
    }
    async fn pick(&self, l: &Lost, branch: &str, _message: &str) -> Result<Picked, Error> {
        let mut w = self.0.lock().unwrap();
        if w.fail_picks > 0 {
            w.fail_picks -= 1;
            return Err("502 Bad Gateway".into());
        }
        let own: BTreeSet<String> = w.commits[&l.pr.head_sha]
            .difference(&w.commits[&l.under.head_sha])
            .cloned()
            .collect();
        let onto = w.content(&l.target);
        if own.is_subset(&onto) {
            return Ok(Picked::Already);
        }
        let mut c = onto;
        c.extend(own);
        let sha = w.commit(c);
        w.branches.insert(branch.to_string(), sha);
        Ok(Picked::Branch(branch.to_string()))
    }
    async fn open_pr(&self, title: &str, body: &str, head: &str, base: &str) -> Result<u64, Error> {
        let mut w = self.0.lock().unwrap();
        if w.fail_opens > 0 {
            w.fail_opens -= 1;
            return Err("502 Bad Gateway".into());
        }
        let n = 100 + w.prs.len() as u64;
        w.open_pr(n, head, base, BOT);
        let p = w.pr_mut(n);
        p["title"] = json!(title);
        p["body"] = json!(body);
        Ok(n)
    }
    async fn protected(&self, branch: &str) -> bool {
        self.0.lock().unwrap().protected.contains(branch)
    }
    async fn claim(&self, key: &str) -> bool {
        self.0.lock().unwrap().claims.insert(key.to_string())
    }
    async fn release(&self, key: &str) {
        self.0.lock().unwrap().claims.remove(key);
    }
    fn retarget_setting(&self) -> bool {
        self.0.lock().unwrap().retarget_setting
    }
}

/// `main` with one change; A (`coderhelm/feature-a`, one change) on it; B
/// (`coderhelm/feature-b`) stacked on A with its own change.
fn stacked(author: &str) -> Fake {
    let mut w = World::default();
    let root = w.commit(["m0".to_string()].into());
    w.branches.insert("main".to_string(), root);
    w.branch_with("coderhelm/feature-a", "main", &["a1"]);
    w.branch_with("coderhelm/feature-b", "coderhelm/feature-a", &["b1"]);
    w.open_pr(1, "coderhelm/feature-a", "main", author);
    w.open_pr(2, "coderhelm/feature-b", "coderhelm/feature-a", BOT);
    Fake(Mutex::new(w))
}

/// The gate's last word before merging: it merges only into a live base,
/// as `await_merge::evaluate` does (checked below in its source).
async fn gate_merges(f: &Fake, n: u64, at: i64) -> bool {
    let pr = f.0.lock().unwrap().pr(n).clone();
    match dead_base::gate(f, &pr).await.unwrap() {
        Gate::Live => {
            f.0.lock().unwrap().squash(n, BOT, at);
            true
        }
        Gate::Moved { .. } | Gate::Held { .. } => false,
    }
}

fn main_has(f: &Fake, change: &str) -> bool {
    f.0.lock().unwrap().content("main").contains(change)
}

/// A commit pushed to the branch after its merge is nowhere else.
#[tokio::test]
async fn a_merged_branch_somebody_pushed_to_since_stays() {
    let f = stacked(BOT);
    assert!(gate_merges(&f, 1, NOW - 2 * DAY).await);
    let merged = f.0.lock().unwrap().pr(1).clone();
    let branch = "coderhelm/feature-a".to_string();
    f.0.lock().unwrap().branches.insert(branch, "later".into());
    let done = dead_base::on_merged(&f, &merged).await.unwrap();
    assert_eq!(done.moved.len(), 1);
    assert!(!done.deleted);
    assert!(f.0.lock().unwrap().deleted.is_empty());
}

#[tokio::test]
async fn a_squash_merge_moves_the_stacked_pull_request_and_it_reaches_main() {
    let f = stacked(BOT);
    assert!(gate_merges(&f, 1, NOW - 2 * DAY).await);
    let merged = f.0.lock().unwrap().pr(1).clone();
    let done = dead_base::on_merged(&f, &merged).await.unwrap();

    assert_eq!(done.moved.len(), 1);
    assert_eq!(done.moved[0].pr, 2);
    assert_eq!(done.moved[0].to, "main");
    assert!(matches!(done.moved[0].base_in, BaseIn::Merged(_)));
    assert!(done.deleted, "CoderHelm's merged branch goes");
    {
        let w = f.0.lock().unwrap();
        assert_eq!(w.pr(2)["base"]["ref"], "main");
        assert_eq!(w.deleted, vec!["coderhelm/feature-a".to_string()]);
        assert_eq!(w.reviewed.len(), 1, "reviewed again on its new base");
        assert!(w
            .content("coderhelm/feature-b")
            .is_superset(&w.content("main")));
    }

    // The review clears; the gate merges B, and B's change is on main.
    assert!(gate_merges(&f, 2, NOW - DAY).await);
    assert!(main_has(&f, "a1") && main_has(&f, "b1"));
}

#[tokio::test]
async fn a_persons_merge_moves_its_stack_only_where_the_repository_says_so() {
    let f = stacked(PERSON);
    f.0.lock().unwrap().squash(1, PERSON, NOW - DAY);
    let merged = f.0.lock().unwrap().pr(1).clone();
    let done = dead_base::on_merged(&f, &merged).await.unwrap();
    assert!(done.moved.is_empty() && !done.deleted);

    f.0.lock().unwrap().retarget_setting = true;
    let done = dead_base::on_merged(&f, &merged).await.unwrap();
    assert_eq!(done.moved.len(), 1);
    assert!(
        !done.deleted,
        "a person's branch is never CoderHelm's to delete"
    );
}

#[tokio::test]
async fn the_gate_refuses_a_base_that_already_merged() {
    let f = stacked(BOT);
    // A merged, and no event moved B (the webhook was missed).
    f.0.lock().unwrap().squash(1, BOT, NOW - 2 * DAY);

    assert!(
        !gate_merges(&f, 2, NOW - DAY).await,
        "never merged into a dead branch"
    );
    {
        let w = f.0.lock().unwrap();
        assert_eq!(w.pr(2)["state"], "open");
        assert_eq!(w.pr(2)["base"]["ref"], "main", "moved first");
        assert_eq!(w.reviewed.len(), 1, "and it waits for the review there");
        assert!(!w.content("main").contains("b1"));
    }
    // The review clears and the gate goes on: B reaches main.
    assert!(gate_merges(&f, 2, NOW).await);
    assert!(main_has(&f, "b1"));
}

#[tokio::test]
async fn the_default_branch_is_never_looked_up() {
    let f = stacked(BOT);
    let a = f.0.lock().unwrap().pr(1).clone();
    assert_eq!(dead_base::gate(&f, &a).await.unwrap(), Gate::Live);
    assert!(dead_base::live_by_name(
        "release/2",
        "main",
        Some("release/2")
    ));
}

#[tokio::test]
async fn the_sweep_moves_what_still_sits_on_a_merged_branch() {
    let f = stacked(BOT);
    f.0.lock().unwrap().squash(1, BOT, NOW - 2 * DAY);

    let done = dead_base::sweep_repo(&f, NOW).await.unwrap();
    assert_eq!(done.moved.len(), 1);
    assert_eq!(done.moved[0].pr, 2);
    assert_eq!(done.moved[0].from, "coderhelm/feature-a");
    assert_eq!(done.moved[0].to, "main");
    assert!(done.landed.is_empty());
    assert_eq!(f.0.lock().unwrap().pr(2)["base"]["ref"], "main");
    // A second sweep finds nothing left to move.
    let again = dead_base::sweep_repo(&f, NOW).await.unwrap();
    assert!(again.moved.is_empty());
}

/// The incident as it happened: A merged, then the gate merged B into A's
/// branch.
fn lost_merge() -> Fake {
    let f = stacked(BOT);
    let mut w = f.0.lock().unwrap();
    w.squash(1, BOT, NOW - 3 * DAY);
    w.squash(2, BOT, NOW - 2 * DAY);
    drop(w);
    f
}

#[tokio::test]
async fn a_lost_merge_gets_one_landing_pull_request() {
    let f = lost_merge();
    assert!(!main_has(&f, "b1"), "the incident: B never reached main");

    let done = dead_base::sweep_repo(&f, NOW).await.unwrap();
    assert_eq!(done.landed.len(), 1);
    let (lost, landing) = done.landed[0];
    assert_eq!(lost, 2);
    {
        let w = f.0.lock().unwrap();
        let p = w.pr(landing);
        assert_eq!(p["title"], "Land #2 on main");
        assert_eq!(p["base"]["ref"], "main");
        assert_eq!(p["head"]["ref"], "coderhelm/land-2");
        let body = p["body"].as_str().unwrap();
        assert!(body.contains("## Summary") && body.contains("## Verification"));
        let branch = w.content("coderhelm/land-2");
        assert!(branch.contains("b1") && branch.is_superset(&w.content("main")));
    }
    // Claimed: the next sweep opens nothing more.
    let again = dead_base::sweep_repo(&f, NOW).await.unwrap();
    assert!(again.landed.is_empty());
    // Merging the landing pull request puts B's change on main.
    f.0.lock().unwrap().squash(landing, BOT, NOW);
    assert!(main_has(&f, "b1"));
}

#[tokio::test]
async fn a_change_already_on_main_gets_no_landing_pull_request() {
    let f = lost_merge();
    // Someone landed B's change on main by hand already.
    {
        let mut w = f.0.lock().unwrap();
        w.branch_with("main", "main", &["b1"]);
    }
    let done = dead_base::sweep_repo(&f, NOW).await.unwrap();
    assert!(done.landed.is_empty());
    assert_eq!(done.already, vec![2]);
    let w = f.0.lock().unwrap();
    assert!(!w
        .prs
        .iter()
        .any(|p| p["title"].as_str().is_some_and(|t| t.starts_with("Land #"))));
}

#[tokio::test]
async fn landings_are_only_coderhelms_merges_inside_the_window_and_capped() {
    // B merged into A's branch BEFORE A merged: A carried it to main.
    let f = stacked(BOT);
    {
        let mut w = f.0.lock().unwrap();
        w.squash(2, BOT, NOW - 3 * DAY);
        w.squash(1, BOT, NOW - 2 * DAY);
    }
    assert!(main_has(&f, "b1"));
    let done = dead_base::sweep_repo(&f, NOW).await.unwrap();
    assert!(done.landed.is_empty() && done.already.is_empty());

    // A person's merge into a dead branch is theirs.
    let f = stacked(BOT);
    {
        let mut w = f.0.lock().unwrap();
        w.squash(1, BOT, NOW - 3 * DAY);
        w.squash(2, PERSON, NOW - 2 * DAY);
    }
    assert!(dead_base::sweep_repo(&f, NOW)
        .await
        .unwrap()
        .landed
        .is_empty());

    // Older than the window.
    let f = stacked(BOT);
    {
        let mut w = f.0.lock().unwrap();
        w.squash(1, BOT, NOW - 40 * DAY);
        w.squash(2, BOT, NOW - 35 * DAY);
    }
    assert!(dead_base::sweep_repo(&f, NOW)
        .await
        .unwrap()
        .landed
        .is_empty());

    // Many lost merges: one sweep opens at most the cap.
    let f = stacked(BOT);
    {
        let mut w = f.0.lock().unwrap();
        w.squash(1, BOT, NOW - 10 * DAY);
        for i in 0..5u64 {
            let b = format!("coderhelm/extra-{i}");
            w.branch_with(&b, "coderhelm/feature-a", &[&format!("x{i}")]);
            w.open_pr(10 + i, &b, "coderhelm/feature-a", BOT);
            w.squash(10 + i, BOT, NOW - 5 * DAY + i as i64);
        }
    }
    let first = dead_base::sweep_repo(&f, NOW).await.unwrap();
    assert_eq!(first.landed.len(), dead_base::MAX_LANDINGS);
    let second = dead_base::sweep_repo(&f, NOW).await.unwrap();
    assert_eq!(second.landed.len(), 5 - dead_base::MAX_LANDINGS);
}

#[tokio::test]
async fn the_gate_holds_a_persons_merged_base_until_the_setting_says_move() {
    let f = stacked(PERSON);
    f.0.lock().unwrap().squash(1, PERSON, NOW - 2 * DAY);

    let pr = f.0.lock().unwrap().pr(2).clone();
    match dead_base::gate(&f, &pr).await.unwrap() {
        Gate::Held { under, to } => assert_eq!((under, to.as_str()), (1, "main")),
        other => panic!("held, not {other:?}"),
    }
    {
        let w = f.0.lock().unwrap();
        assert_eq!(
            w.pr(2)["state"],
            "open",
            "never merged into the dead branch"
        );
        assert_eq!(
            w.pr(2)["base"]["ref"],
            "coderhelm/feature-a",
            "and not moved: a person's stack is theirs"
        );
        assert!(w.reviewed.is_empty());
    }
    // The sweep leaves it too.
    assert!(dead_base::sweep_repo(&f, NOW)
        .await
        .unwrap()
        .moved
        .is_empty());

    f.0.lock().unwrap().retarget_setting = true;
    let pr = f.0.lock().unwrap().pr(2).clone();
    assert!(matches!(
        dead_base::gate(&f, &pr).await.unwrap(),
        Gate::Moved { under: 1, .. }
    ));
    assert_eq!(f.0.lock().unwrap().pr(2)["base"]["ref"], "main");
}

/// `develop` is released into `main` by a person's pull request, and
/// CoderHelm's feature pull requests keep targeting `develop`.
fn released_develop() -> Fake {
    let mut w = World::default();
    let root = w.commit(["m0".to_string()].into());
    w.branches.insert("main".to_string(), root);
    w.branch_with("develop", "main", &["d1"]);
    w.open_pr(1, "develop", "main", PERSON);
    w.squash(1, PERSON, NOW - 5 * DAY);
    w.branch_with("coderhelm/feature-x", "develop", &["x1"]);
    w.open_pr(2, "coderhelm/feature-x", "develop", BOT);
    w.retarget_setting = true;
    Fake(Mutex::new(w))
}

async fn develop_stays(f: &Fake) {
    assert!(
        gate_merges(f, 2, NOW - DAY).await,
        "merged into develop as asked"
    );
    {
        let w = f.0.lock().unwrap();
        assert_eq!(w.pr(2)["base"]["ref"], "develop");
        assert!(w.content("develop").contains("x1"));
    }
    let done = dead_base::sweep_repo(f, NOW).await.unwrap();
    assert!(done.moved.is_empty(), "nothing moved off develop");
    assert!(
        done.landed.is_empty() && done.already.is_empty() && done.failed.is_empty(),
        "a merge into develop is not lost"
    );
}

#[tokio::test]
async fn a_protected_long_lived_base_is_still_read() {
    let f = released_develop();
    f.0.lock().unwrap().protected.insert("develop".to_string());
    develop_stays(&f).await;
}

#[tokio::test]
async fn a_base_an_open_pull_request_carries_on_is_still_read() {
    let f = released_develop();
    // The next release is already open from develop.
    f.0.lock().unwrap().open_pr(3, "develop", "main", PERSON);
    develop_stays(&f).await;
}

#[tokio::test]
async fn a_branch_merged_from_more_than_once_is_long_lived() {
    let f = released_develop();
    {
        let mut w = f.0.lock().unwrap();
        w.branch_with("develop", "develop", &["d2"]);
        w.open_pr(3, "develop", "main", PERSON);
        w.squash(3, PERSON, NOW - 3 * DAY);
    }
    develop_stays(&f).await;
}

#[tokio::test]
async fn a_long_lived_release_merging_moves_nothing_based_on_it() {
    // Protected develop released: what targets develop stays there.
    let f = released_develop();
    f.0.lock().unwrap().protected.insert("develop".to_string());
    let release = f.0.lock().unwrap().pr(1).clone();
    let done = dead_base::on_merged(&f, &release).await.unwrap();
    assert!(done.moved.is_empty() && !done.deleted);
    assert_eq!(f.0.lock().unwrap().pr(2)["base"]["ref"], "develop");

    // Unprotected, but released a second time: long-lived all the same.
    let f = released_develop();
    {
        let mut w = f.0.lock().unwrap();
        w.branch_with("develop", "develop", &["d2"]);
        w.open_pr(3, "develop", "main", PERSON);
        w.squash(3, PERSON, NOW - DAY);
    }
    let release = f.0.lock().unwrap().pr(3).clone();
    let done = dead_base::on_merged(&f, &release).await.unwrap();
    assert!(done.moved.is_empty());
    assert_eq!(f.0.lock().unwrap().pr(2)["base"]["ref"], "develop");
}

#[tokio::test]
async fn a_failed_landing_gives_its_claim_back_and_lands_next_sweep() {
    // Opening the landing pull request fails once.
    let f = lost_merge();
    f.0.lock().unwrap().fail_opens = 1;
    let first = dead_base::sweep_repo(&f, NOW).await.unwrap();
    assert!(first.landed.is_empty());
    assert_eq!(first.failed, vec![2]);
    {
        let w = f.0.lock().unwrap();
        assert!(w.claims.is_empty(), "the claim goes back");
        assert!(
            !w.branches.contains_key("coderhelm/land-2"),
            "no landing branch left without a pull request"
        );
    }
    let second = dead_base::sweep_repo(&f, NOW).await.unwrap();
    assert_eq!(second.landed.len(), 1);
    assert_eq!(second.landed[0].0, 2);

    // The pick fails once, for the first of two lost merges: the other
    // still lands in the same sweep, and the first one next sweep.
    let f = lost_merge();
    {
        let mut w = f.0.lock().unwrap();
        w.branch_with("coderhelm/extra", "coderhelm/feature-a", &["e1"]);
        w.open_pr(3, "coderhelm/extra", "coderhelm/feature-a", BOT);
        w.squash(3, BOT, NOW - DAY);
        w.fail_picks = 1;
    }
    let first = dead_base::sweep_repo(&f, NOW).await.unwrap();
    assert_eq!(first.failed, vec![2]);
    assert_eq!(
        first.landed.iter().map(|l| l.0).collect::<Vec<_>>(),
        vec![3]
    );
    let second = dead_base::sweep_repo(&f, NOW).await.unwrap();
    assert_eq!(
        second.landed.iter().map(|l| l.0).collect::<Vec<_>>(),
        vec![2]
    );
    let third = dead_base::sweep_repo(&f, NOW).await.unwrap();
    assert!(third.landed.is_empty(), "each landing once");
}

#[test]
fn the_pipeline_calls_the_stack_code_where_it_matters() {
    let gate = fn_src(include_str!("../await_merge.rs"), "async fn evaluate(");
    let check = gate
        .find("dead_base::gate(")
        .expect("the gate checks the base");
    let merge = gate.find("merge(\n").expect("the gate merges");
    assert!(check < merge, "the base is checked before any merge");

    let hook = include_str!("../../../../gateway/src/routes/github_webhook.rs");
    assert!(hook.contains("WorkerMessage::StackMerged("));
    let main = include_str!("../../main.rs");
    assert!(main.contains("dead_base::after_merge("));
    let watch = fn_src(include_str!("../pr_watch.rs"), "pub async fn sweep(");
    assert!(watch.contains("dead_base::sweep("));
}
