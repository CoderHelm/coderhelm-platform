//! One repository on GitHub's stand-in, for whole runs replayed in tests
//! (`replay_local`): commits, trees, blobs and refs written through the Git
//! Data API are kept and read back, with one pull request, its CI and its
//! reviews. What it doesn't know is a 404, and named in `unknown`.

use std::collections::{BTreeMap, HashMap};

use base64::Engine;
use serde_json::{json, Value};

pub(crate) const FILES: &[(&str, &str)] = &[
    (
        "src/cart/summary.ts",
        "export function summary(cart: Cart): string[] {\n  return cart.lines.map((l) => l.name);\n}\n",
    ),
    (
        "src/cart/summary.test.ts",
        "import { summary } from \"./summary\";\ntest(\"names\", () => {});\n",
    ),
    ("package.json", "{\"name\":\"shop\",\"scripts\":{\"test\":\"vitest run\"}}\n"),
    ("package-lock.json", "{\"name\":\"shop\",\"lockfileVersion\":3,\"packages\":{}}\n"),
    (
        ".github/workflows/ci.yml",
        "name: ci\non:\n  pull_request:\njobs:\n  tests:\n    runs-on: ubuntu-latest\n    steps:\n      - uses: actions/checkout@v4\n      - run: npm ci\n      - run: npm test\n",
    ),
];

type Files = BTreeMap<String, (String, String)>;

/// What a folder holds, as GitHub lists it.
fn in_folder(files: &Files, folder: &str) -> Vec<Value> {
    let folder = folder.trim_matches('/');
    let start = if folder.is_empty() {
        String::new()
    } else {
        format!("{folder}/")
    };
    let mut out: BTreeMap<&str, &str> = BTreeMap::new();
    for rest in files.keys().filter_map(|p| p.strip_prefix(&start)) {
        match rest.split_once('/') {
            Some((dir, _)) => out.insert(dir, "dir"),
            None => out.insert(rest, "file"),
        };
    }
    out.iter()
        .map(|(name, kind)| json!({"name": name, "path": format!("{start}{name}"), "type": kind}))
        .collect()
}

#[derive(Debug, Clone)]
struct Commit {
    tree: String,
    parents: Vec<String>,
    message: String,
    author: Value,
    /// The author too, when the commit names none.
    committer: Value,
}

#[derive(Debug, Clone)]
pub(crate) struct Pull {
    pub title: String,
    pub body: String,
    pub branch: String,
    pub draft: bool,
    pub merged: bool,
}

pub(crate) struct Git {
    /// The repository's name: `shop`.
    name: &'static str,
    /// The ticket's second repository, when it has one.
    pub mail: Option<Box<Git>>,
    /// The commit the default branch starts on: its own id in every
    /// stand-in, as the client keeps what it read by id ([`Git::sha`]).
    pub base: String,
    commits: HashMap<String, Commit>,
    trees: HashMap<String, Files>,
    blobs: HashMap<String, Vec<u8>>,
    pub refs: BTreeMap<String, String>,
    made: u64,
    /// Which stand-in of this process it is.
    nth: u64,
    pub pull: Option<Pull>,
    /// Another pull request, as GitHub answers it.
    pub other: Option<Value>,
    /// More of them, each with its commits.
    pub others: BTreeMap<u64, (Value, Vec<Value>)>,
    /// `main` has a merge queue, and whether the pull request is in it.
    pub queue: Option<bool>,
    /// The last comment written on the pull request.
    pub on_the_pull: String,
    /// What was said on issue 7.
    pub said: Vec<String>,
    /// The `tests` check on the pull request's head: `None` while it runs.
    pub ci: Option<&'static str>,
    /// CoderHelm's own review of an older commit.
    pub own_review: Option<String>,
    /// Who approved the head.
    pub approved_by: Vec<&'static str>,
    /// Who approved an earlier commit, and which.
    pub approved_before: Vec<(&'static str, String)>,
    /// After so many more reads of the reviews, only this person approves.
    pub approvals_change: Option<(u32, &'static str)>,
    /// People who may only read the repository.
    pub only_read: Vec<&'static str>,
    /// The pull request has more commits than GitHub lists.
    pub endless_commits: bool,
    /// Commits that are on `main` besides those here.
    pub on_main: Vec<String>,
    /// Who asks for changes, after every approval.
    pub objects: Option<&'static str>,
    /// The person who opened the pull request and wrote its commits.
    pub opened_by: Option<&'static str>,
    pub fails_reading_the_pulls_commits: bool,
    /// So many more comparisons show no file, as of a branch GitHub can't
    /// show yet.
    pub shows_no_files: u32,
    pub unknown: Vec<String>,
    /// GitHub answers every request for a path that ends so with an error.
    pub refuses: Option<&'static str>,
    /// The same, for the next such request only.
    pub refuses_once: Option<&'static str>,
    /// Done once, before the next change to a path that ends so, or the next
    /// read of one given as `GET <end>`.
    pub meanwhile: Option<(String, Box<dyn FnOnce() + Send>)>,
    /// A sandbox build gets the repository's files, for a test that runs
    /// builds.
    pub gives_source: bool,
    /// Somebody's push right before the next change to a path that ends so:
    /// the path's end, the branch and its new commit.
    pub pushed_before: Option<(&'static str, String, String)>,
    /// Runs once, when the next commit is written.
    pub at_commit: Option<Box<dyn FnOnce() + Send>>,
    /// The pull request's head has 101 checks, and the last one failed.
    pub failed_late: bool,
    /// Runs once, when the pull request is added to the merge queue.
    pub at_queue: Option<Box<dyn FnOnce() + Send>>,
    /// What the public npm registry publishes: `zod/3.0.0` and its hash.
    pub published: BTreeMap<&'static str, &'static str>,
}

fn b64(bytes: &[u8]) -> String {
    base64::engine::general_purpose::STANDARD.encode(bytes)
}

impl Git {
    pub fn new() -> Git {
        Git::named("shop")
    }

    pub fn named(name: &'static str) -> Git {
        static MADE: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
        let mut g = Git {
            name,
            nth: MADE.fetch_add(1, std::sync::atomic::Ordering::Relaxed),
            mail: None,
            base: String::new(),
            commits: HashMap::new(),
            trees: HashMap::new(),
            blobs: HashMap::new(),
            refs: BTreeMap::new(),
            made: 0,
            pull: None,
            own_review: None,
            other: None,
            others: BTreeMap::new(),
            queue: None,
            on_the_pull: String::new(),
            said: vec![],
            ci: None,
            approved_by: vec![],
            approved_before: vec![],
            approvals_change: None,
            only_read: vec![],
            endless_commits: false,
            on_main: vec![],
            objects: None,
            opened_by: None,
            fails_reading_the_pulls_commits: false,
            shows_no_files: 0,
            unknown: vec![],
            refuses: None,
            refuses_once: None,
            meanwhile: None,
            gives_source: false,
            pushed_before: None,
            at_commit: None,
            at_queue: None,
            failed_late: false,
            published: BTreeMap::new(),
        };
        g.base = format!("1111111{:09x}{:024x}", g.nth, 0);
        let base = g.base.clone();
        let mut files = Files::new();
        for (p, t) in FILES {
            let sha = g.blob(t.as_bytes().to_vec());
            files.insert(p.to_string(), (crate::clients::git_mode::FILE.into(), sha));
        }
        let tree = g.tree(files);
        g.commits.insert(
            base.clone(),
            Commit {
                tree,
                parents: vec![],
                message: "Base".into(),
                author: json!({"name": "Devon Li", "email": "devon@fernway.example", "date": "2030-01-01T00:00:00Z"}),
                committer: json!({"name": "Devon Li", "date": "2030-01-01T00:00:00Z"}),
            },
        );
        g.refs.insert("heads/main".into(), base);
        g
    }

    fn sha(&mut self) -> String {
        self.made += 1;
        // The first seven characters tell two apart, as GitHub's do. No other
        // stand-in gives the same id: the client keeps what it read by id
        // (`clients::github_cache`) for every test of the process.
        format!(
            "{:07x}{:09x}{:024x}",
            self.made * 0x10_35,
            self.nth,
            self.made
        )
    }

    fn blob(&mut self, bytes: Vec<u8>) -> String {
        let sha = self.sha();
        self.blobs.insert(sha.clone(), bytes);
        sha
    }

    fn tree(&mut self, files: Files) -> String {
        // One tree, one id: a commit that changes nothing says so.
        if let Some((sha, _)) = self.trees.iter().find(|(_, f)| **f == files) {
            return sha.clone();
        }
        let sha = self.sha();
        self.trees.insert(sha.clone(), files);
        sha
    }

    /// The commit a ref, branch or commit id names.
    fn commit_of(&self, name: &str) -> Option<String> {
        let name = urlencoding::decode(name).ok()?.to_string();
        if self.commits.contains_key(&name) {
            return Some(name);
        }
        let short = name
            .trim_start_matches("refs/")
            .trim_start_matches("heads/");
        self.refs
            .get(&format!("heads/{short}"))
            .or_else(|| self.refs.get(short))
            .cloned()
    }

    fn files(&self, name: &str) -> Option<&Files> {
        let c = self.commits.get(&self.commit_of(name)?)?;
        self.trees.get(&c.tree)
    }

    fn text(&self, sha: &str) -> String {
        String::from_utf8_lossy(self.blobs.get(sha).map_or(&[][..], |b| b)).to_string()
    }

    /// The pull request's head commit.
    pub fn head(&self) -> String {
        self.pull
            .as_ref()
            .and_then(|p| self.commit_of(&p.branch))
            // GitHub keeps it when the branch is deleted.
            .or_else(|| self.refs.get("pull/1/head").cloned())
            .unwrap_or_default()
    }

    /// What a branch's file says.
    pub fn read(&self, branch: &str, path: &str) -> Option<String> {
        let (_, sha) = self.files(branch)?.get(path)?;
        Some(self.text(sha))
    }

    /// The message of a commit.
    pub fn message(&self, sha: &str) -> String {
        self.commits[sha].message.clone()
    }

    /// Every commit's message, also of those no branch has any more.
    pub fn messages(&self) -> impl Iterator<Item = &String> {
        self.commits.values().map(|c| &c.message)
    }

    /// The author's name of a commit.
    pub fn author(&self, sha: &str) -> String {
        self.commits
            .get(sha)
            .and_then(|c| c.author["name"].as_str())
            .unwrap_or("")
            .to_string()
    }

    fn commit_json(&self, sha: &str) -> Value {
        let c = &self.commits[sha];
        // As GitHub does, each with its account.
        let account = |who: &Value| {
            let mut a = who.clone();
            // The app writes a person's commit with the address of theirs.
            let of = |e: &str| Some(e.split_once('+')?.1.split_once('@')?.0.to_string());
            let login = who["email"].as_str().and_then(of);
            a["login"] = login.map_or(who["name"].clone(), Value::from);
            a
        };
        let parents: Vec<Value> = c.parents.iter().map(|p| json!({"sha": p})).collect();
        json!({
            "sha": sha, "tree": {"sha": c.tree}, "parents": parents, "message": c.message,
            "author": account(&c.author), "committer": account(&c.committer), "files": [],
            "commit": {"message": c.message, "tree": {"sha": c.tree}, "author": c.author, "committer": c.committer}
        })
    }

    fn changed(&self, base: &str, head: &str) -> Vec<Value> {
        let (Some(a), Some(b)) = (self.files(base), self.files(head)) else {
            return vec![];
        };
        let mut paths: Vec<&String> = a.keys().chain(b.keys()).collect();
        paths.sort();
        paths.dedup();
        let mut out = vec![];
        for p in paths {
            let (old, new) = (a.get(p), b.get(p));
            if old == new {
                continue;
            }
            let o = old.map(|(_, s)| self.text(s)).unwrap_or_default();
            let n = new.map(|(_, s)| self.text(s)).unwrap_or_default();
            let (ol, nl) = (o.lines().count(), n.lines().count());
            let mut patch = format!("@@ -{},{ol} +{},{nl} @@\n", ol.min(1), nl.min(1));
            for l in o.lines() {
                patch.push_str(&format!("-{l}\n"));
            }
            for l in n.lines() {
                patch.push_str(&format!("+{l}\n"));
            }
            let status = match (old, new) {
                (None, _) => "added",
                (_, None) => "removed",
                _ => "modified",
            };
            out.push(json!({
                "filename": p, "status": status, "additions": nl, "deletions": ol,
                "changes": nl + ol, "patch": patch.trim_end(),
                "sha": new.or(old).map(|(_, s)| s.clone())
            }));
        }
        out
    }

    /// A commit and everything before it, nearest first.
    fn history(&self, of: &str) -> Vec<String> {
        let mut out = vec![of.to_string()];
        let mut i = 0;
        while i < out.len() {
            for p in self
                .commits
                .get(&out[i])
                .into_iter()
                .flat_map(|c| &c.parents)
            {
                if !out.contains(p) {
                    out.push(p.clone());
                }
            }
            i += 1;
        }
        out
    }

    /// Where two commits' histories meet.
    fn meet(&self, a: &str, b: &str) -> String {
        let of_a = self.history(a);
        self.history(b)
            .into_iter()
            .find(|c| of_a.contains(c))
            .unwrap_or_default()
    }

    /// The files of `from` brought into `into`, and those both changed.
    fn merged_files(&self, into: &str, from: &str) -> (Files, Vec<String>) {
        let none = Files::new();
        let sha = |r: &str| self.commit_of(r).unwrap_or_default();
        let (into, from) = (&sha(into), &sha(from));
        let base = self.meet(into, from);
        let old = self.files(&base).unwrap_or(&none);
        let (ours, theirs) = (
            self.files(into).unwrap_or(&none),
            self.files(from).unwrap_or(&none),
        );
        let (mut out, mut both) = (ours.clone(), vec![]);
        for p in old.keys().chain(theirs.keys()) {
            let (o, a, b) = (old.get(p), ours.get(p), theirs.get(p));
            if o == b || a == b {
                continue;
            }
            if o != a {
                both.push(p.clone());
            }
            match b {
                Some(f) => out.insert(p.clone(), f.clone()),
                None => out.remove(p),
            };
        }
        both.sort();
        both.dedup();
        (out, both)
    }

    fn commit_files(
        &mut self,
        files: Files,
        parents: Vec<String>,
        message: &str,
        author: &str,
    ) -> String {
        let tree = self.tree(files);
        let sha = self.sha();
        self.commits.insert(
            sha.clone(),
            Commit {
                tree,
                parents,
                message: message.into(),
                author: json!({"name": author, "date": "2030-01-01T00:00:00Z"}),
                committer: json!({"name": author, "date": "2030-01-01T00:00:00Z"}),
            },
        );
        sha
    }

    /// CoderHelm commits one file on `branch`.
    pub fn coderhelm_writes(&mut self, branch: &str, (path, text): (&str, &str), said: &str) {
        self.coderhelm_puts(branch, (path, text.as_bytes()), said);
    }

    /// The same, with a file that may not be text.
    pub fn coderhelm_puts(&mut self, branch: &str, (path, bytes): (&str, &[u8]), said: &str) {
        let name = format!("heads/{branch}");
        let at = self.refs.get(&name).unwrap_or(&self.refs["heads/main"]);
        let at = at.clone();
        let mut files = self.files(&at).cloned().unwrap_or_default();
        let blob = self.blob(bytes.to_vec());
        files.insert(path.into(), (crate::clients::git_mode::FILE.into(), blob));
        let sha = self.commit_files(files, vec![at], said, "coderhelm[bot]");
        self.refs.insert(name, sha);
    }

    /// What `from` holds comes on `branch` as one commit, and `from` stays.
    pub fn lands(&mut self, from: &str, branch: &str) {
        let name = format!("heads/{branch}");
        let files = self.files(from).cloned().unwrap_or_default();
        let on = vec![self.refs[&name].clone()];
        let sha = self.commit_files(files, on, "SHOP-42: Landed", "coderhelm[bot]");
        self.refs.insert(name, sha);
    }

    /// CoderHelm takes one file out on `branch`.
    pub fn coderhelm_removes(&mut self, branch: &str, path: &str, said: &str) {
        let name = format!("heads/{branch}");
        let at = self.refs[&name].clone();
        let mut files = self.files(&at).cloned().unwrap_or_default();
        files.remove(path);
        let sha = self.commit_files(files, vec![at], said, "coderhelm[bot]");
        self.refs.insert(name, sha);
    }

    /// Who made each commit.
    pub fn authors(&self) -> HashMap<String, (Value, Value)> {
        let of =
            |(sha, c): (&String, &Commit)| (sha.clone(), (c.author.clone(), c.committer.clone()));
        self.commits.iter().map(of).collect()
    }

    pub fn has_authors(&mut self, all: HashMap<String, (Value, Value)>) {
        for (sha, by) in all {
            if let Some(c) = self.commits.get_mut(&sha) {
                (c.author, c.committer) = by;
            }
        }
    }

    /// Every commit is CoderHelm's alone, as after a squash of its own.
    pub fn squashed_by_coderhelm(&mut self) {
        for c in self.commits.values_mut() {
            let app = json!({"name": "coderhelm[bot]", "date": "2030-01-01T00:00:00Z"});
            (c.author, c.committer) = (app.clone(), app);
        }
    }

    /// Somebody commits one file on `branch`, or makes it with that commit.
    pub fn somebody_writes(&mut self, branch: &str, path: &str, text: &str) -> String {
        let name = format!("heads/{branch}");
        let at = self.refs.get(&name).unwrap_or(&self.refs["heads/main"]);
        let at = at.clone();
        let mut files = self.files(&at).cloned().unwrap_or_default();
        let blob = self.blob(text.as_bytes().to_vec());
        files.insert(path.into(), (crate::clients::git_mode::FILE.into(), blob));
        let sha = self.commit_files(files, vec![at], "Change by hand", "sam");
        self.refs.insert(name, sha.clone());
        sha
    }

    /// Someone else merges a change of one file into the base branch.
    pub fn main_moves(&mut self, path: &str, text: &str) -> String {
        let at = self.refs["heads/main"].clone();
        let mut files = self.files(&at).cloned().unwrap_or_default();
        let blob = self.blob(text.as_bytes().to_vec());
        files.insert(path.into(), (crate::clients::git_mode::FILE.into(), blob));
        let sha = self.commit_files(files, vec![at], "Move main on", "Devon Li");
        self.refs.insert("heads/main".into(), sha.clone());
        sha
    }

    /// The parents of a commit.
    pub fn parents(&self, sha: &str) -> Vec<String> {
        self.commits
            .get(sha)
            .map(|c| c.parents.clone())
            .unwrap_or_default()
    }

    /// The commits on `head` that aren't on `base`, oldest first.
    fn between(&self, base: &str, head: &str) -> Vec<String> {
        let on_base = self.history(base);
        let mut out = vec![];
        let mut at = head.to_string();
        while !on_base.contains(&at) {
            let Some(c) = self.commits.get(&at) else {
                break;
            };
            out.push(at.clone());
            let Some(p) = c.parents.first() else { break };
            at = p.clone();
        }
        out.reverse();
        out
    }

    fn compare(&self, base: &str, head: &str) -> (u16, Value) {
        let (Some(b), Some(h)) = (self.commit_of(base), self.commit_of(head)) else {
            return missing();
        };
        let ahead = self.between(&b, &h);
        let behind = self.between(&h, &b).len();
        let met = self.meet(&b, &h);
        let status = if b == h {
            "identical"
        } else if behind > 0 && !ahead.is_empty() {
            "diverged"
        } else if behind > 0 {
            "behind"
        } else {
            "ahead"
        };
        let commits: Vec<Value> = ahead.iter().map(|s| self.commit_json(s)).collect();
        let mut files = self.changed(&met, &h);
        files.truncate(crate::clients::github::COMPARE_FILES_PAGE);
        (
            200,
            json!({
                "status": status, "ahead_by": ahead.len(), "behind_by": behind,
                "total_commits": ahead.len(), "commits": commits,
                "base_commit": self.commit_json(&b), "merge_base_commit": self.commit_json(&met),
                "files": files
            }),
        )
    }

    fn pull_json(&self) -> Value {
        let p = self.pull.as_ref().expect("a pull request");
        let name = self.name;
        let repo = json!({"full_name": format!("fernway/{name}"), "name": name, "id": 5});
        let clean = self.merged_files(&self.head(), "main").1.is_empty();
        json!({
            "number": 1, "id": 11, "node_id": "PR_1", "title": p.title, "body": p.body,
            "state": if p.merged { "closed" } else { "open" }, "draft": p.draft,
            "merged": p.merged, "merged_at": p.merged.then_some("2030-01-02T00:00:00Z"),
            "mergeable": clean, "mergeable_state": if clean { "clean" } else { "dirty" }, "rebaseable": true,
            "html_url": format!("https://github.com/fernway/{name}/pull/1"),
            "user": self.opened_by.map_or(json!({"login": "coderhelm[bot]", "type": "Bot", "id": 7}),
                |l| json!({"login": l, "type": "User", "id": 9})),
            "head": {"ref": p.branch, "sha": self.head(), "repo": repo},
            "base": {"ref": "main", "sha": self.refs["heads/main"], "repo": repo},
            "labels": [], "assignees": [], "requested_reviewers": [], "requested_teams": [],
            "changed_files": self.changed("main", &p.branch).len(),
            "additions": 1, "deletions": 1, "commits": 1,
            "created_at": "2030-01-01T00:00:00Z", "updated_at": "2030-01-01T00:00:00Z"
        })
    }

    /// The files of `at` as GitHub packs them, in base64 (`replay_local::
    /// github` sends the bytes).
    fn packed(&self, at: &str) -> String {
        let gz = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
        let mut tar = tar::Builder::new(gz);
        for (path, (_, blob)) in self.files(at).into_iter().flatten() {
            let bytes = self.blobs.get(blob).map_or(&[][..], |b| b);
            let mut h = tar::Header::new_gnu();
            h.set_size(bytes.len() as u64);
            h.set_mode(0o644);
            tar.append_data(&mut h, format!("fernway-shop/{path}"), bytes)
                .unwrap();
        }
        b64(&tar.into_inner().unwrap().finish().unwrap())
    }

    /// Every version of a file any commit holds.
    pub fn every_text(&self, path: &str) -> Vec<String> {
        self.commits
            .values()
            .filter_map(|c| self.trees.get(&c.tree)?.get(path))
            .map(|(_, blob)| self.text(blob))
            .collect()
    }

    pub fn answer(&mut self, method: &str, path: &str, body: &[u8]) -> (u16, Value) {
        if let Some(mail) = self.mail.as_mut() {
            if path.starts_with("/repos/fernway/mail") {
                return mail.answer(method, path, body);
            }
        }
        let now = |(p, _): &mut (String, _)| match p.strip_prefix("GET ") {
            Some(p) => method == "GET" && path.ends_with(p),
            None => method != "GET" && path.ends_with(p.as_str()),
        };
        if let Some((_, happens)) = self.meanwhile.take_if(now) {
            happens();
        }
        let push = |(p, ..): &mut (&str, String, String)| method != "GET" && path.ends_with(*p);
        if let Some((_, branch, sha)) = self.pushed_before.take_if(push) {
            self.refs.insert(format!("heads/{branch}"), sha);
        }
        let once = self.refuses_once.take_if(|r| path.ends_with(*r));
        if once.is_some() || self.refuses.is_some_and(|r| path.ends_with(r)) {
            return (400, json!({"message": "Bad request"}));
        }
        let (p, query) = path.split_once('?').unwrap_or((path, ""));
        let sent: Value = serde_json::from_slice(body).unwrap_or(Value::Null);
        let found = self.known(method, p, query, &sent);
        match found {
            Some(r) => r,
            None => {
                self.unknown.push(format!("{method} {path}"));
                missing()
            }
        }
    }

    fn known(&mut self, method: &str, p: &str, query: &str, sent: &Value) -> Option<(u16, Value)> {
        // The source a sandbox build is handed; no build runs here.
        if method == "GET" && p.contains("/tarball/") {
            let source = match self.gives_source {
                true => json!(self.packed(p.rsplit('/').next().unwrap_or_default())),
                false => json!("source"),
            };
            return Some((200, source));
        }
        let s = |k: &str| sent[k].as_str().unwrap_or("").to_string();
        if p.ends_with("/access_tokens") {
            let expires = (chrono::Utc::now() + chrono::Duration::hours(1)).to_rfc3339();
            return Some((201, json!({"token": "t", "expires_at": expires})));
        }
        if let Some(hash) = self.published.get(p.trim_start_matches('/')) {
            let (name, version) = p.trim_start_matches('/').rsplit_once('/')?;
            return Some((
                200,
                json!({"name": name, "version": version, "dist": {
                    "integrity": hash,
                    "tarball": format!("https://registry.npmjs.org/{name}/-/{name}-{version}.tgz"),
                }}),
            ));
        }
        if p == "/app" {
            return Some((200, json!({"slug": "coderhelm", "id": 1})));
        }
        if let Some(login) = p.strip_prefix("/users/") {
            return Some((200, json!({"id": 7, "login": login})));
        }
        if p.starts_with("/search/") {
            return Some((200, json!({"total_count": 0, "items": []})));
        }
        if p == "/graphql" {
            let q = s("query");
            if q.contains("markPullRequestReadyForReview") {
                if let Some(pull) = self.pull.as_mut() {
                    pull.draft = false;
                }
                return Some((
                    200,
                    json!({"data": {"markPullRequestReadyForReview": {"pullRequest": {"isDraft": false}}}}),
                ));
            }
            if q.contains("enqueuePullRequest") {
                self.queue = Some(true);
                if let Some(happens) = self.at_queue.take() {
                    happens();
                }
                return Some((
                    200,
                    json!({"data": {"enqueuePullRequest": {"mergeQueueEntry": {"state": "QUEUED"}}}}),
                ));
            }
            if q.contains("dequeuePullRequest") {
                self.queue = Some(false);
                return Some((200, json!({"data": {"dequeuePullRequest": {}}})));
            }
            if q.contains("mergeQueueEntry") {
                let entry =
                    (self.queue == Some(true)).then(|| json!({"state": "QUEUED", "position": 1}));
                return Some((
                    200,
                    json!({"data": {"repository": {"pullRequest": {
                        "id": "PR_1", "merged": false, "headRefOid": self.head(),
                        "mergeQueueEntry": entry,
                        "timelineItems": {"nodes": []}
                    }}}}),
                ));
            }
            return Some((
                200,
                json!({"data": {"repository": {"pullRequest": {
                    "reviewThreads": {"nodes": [], "pageInfo": {"hasNextPage": false}},
                    "closingIssuesReferences": {"nodes": []}
                }}}}),
            ));
        }
        let rest = p.strip_prefix(&format!("/repos/fernway/{}", self.name))?;
        let parts: Vec<&str> = rest.split('/').skip(1).collect();
        match (method, parts.as_slice()) {
            ("GET", []) => Some((
                200,
                json!({"id": 5, "name": self.name, "full_name": format!("fernway/{}", self.name), "default_branch": "main",
                       "language": "TypeScript", "description": "The shop", "private": true,
                       "allow_squash_merge": true, "allow_merge_commit": true, "allow_rebase_merge": true}),
            )),
            // A branch's commits, newest first.
            ("GET", ["commits"]) if query.starts_with("sha=") && !query.contains("&since=") => {
                let of = query["sha=".len()..].split('&').next()?;
                let Some(mut at) = self.commit_of(of) else {
                    return Some(missing());
                };
                let mut out = vec![self.commit_json(&at)];
                while let Some(up) = self.parents(&at).first().cloned() {
                    if !self.commits.contains_key(&up) || out.len() == 100 {
                        break;
                    }
                    out.push(self.commit_json(&up));
                    at = up;
                }
                Some((200, json!(out)))
            }
            ("POST", ["git", "blobs"]) => {
                let c = s("content");
                let bytes = if s("encoding") == "base64" {
                    base64::engine::general_purpose::STANDARD
                        .decode(c.replace('\n', ""))
                        .unwrap_or_default()
                } else {
                    c.into_bytes()
                };
                Some((201, json!({"sha": self.blob(bytes)})))
            }
            ("GET", ["git", "blobs", sha]) => self.blobs.get(*sha).map(|b| {
                (
                    200,
                    json!({"sha": sha, "encoding": "base64", "size": b.len(), "content": b64(b)}),
                )
            }),
            ("POST", ["git", "trees"]) => {
                // The base is a tree, or a commit that stands for its tree.
                let base = s("base_tree");
                let known = self.trees.get(&base).or_else(|| self.files(&base));
                let mut files = known.cloned().unwrap_or_default();
                for e in sent["tree"].as_array().into_iter().flatten() {
                    let path = e["path"].as_str().unwrap_or("").to_string();
                    let mode = e["mode"]
                        .as_str()
                        .unwrap_or(crate::clients::git_mode::FILE)
                        .to_string();
                    let sha = match (e["sha"].as_str(), e["content"].as_str()) {
                        (Some(sha), _) => sha.to_string(),
                        (None, Some(text)) => self.blob(text.as_bytes().to_vec()),
                        (None, None) => {
                            files.remove(&path);
                            continue;
                        }
                    };
                    files.insert(path, (mode, sha));
                }
                Some((201, json!({"sha": self.tree(files)})))
            }
            ("GET", ["git", "trees", name @ ..]) => {
                let name = name.join("/");
                // A folder's tree is named by its root tree and its path.
                let (name, folder) = match name.split_once('~') {
                    Some((root, dir)) => (root.to_string(), format!("{}/", dir.replace('~', "/"))),
                    None => (name, String::new()),
                };
                let sha = match self.trees.contains_key(&name) {
                    true => name,
                    false => self.commits.get(&self.commit_of(&name)?)?.tree.clone(),
                };
                if !query.contains("recursive") {
                    let mut level = BTreeMap::new();
                    for (p, (mode, b)) in &self.trees[&sha] {
                        let Some(rest) = p.strip_prefix(&folder) else {
                            continue;
                        };
                        let entry = match rest.split_once('/') {
                            Some((dir, _)) => json!({"path": dir, "type": "tree", "mode": "040000",
                                "sha": format!("{sha}~{}", format!("{folder}{dir}").replace('/', "~"))}),
                            None => json!({"path": rest, "type": "blob", "mode": mode, "sha": b}),
                        };
                        level.insert(entry["path"].to_string(), entry);
                    }
                    let tree: Vec<Value> = level.into_values().collect();
                    return Some((200, json!({"sha": sha, "tree": tree, "truncated": false})));
                }
                let tree: Vec<Value> = self.trees[&sha]
                    .iter()
                    .map(|(p, (mode, b))| {
                        json!({"path": p, "type": "blob", "mode": mode, "sha": b, "size": self.blobs[b].len()})
                    })
                    .collect();
                Some((200, json!({"sha": sha, "tree": tree, "truncated": false})))
            }
            ("POST", ["git", "commits"]) => {
                if let Some(then) = self.at_commit.take() {
                    then();
                }
                let sha = self.sha();
                let parents = sent["parents"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .filter_map(|p| p.as_str().map(str::to_string))
                    .collect();
                let author = match &sent["author"] {
                    Value::Null => {
                        json!({"name": "coderhelm[bot]", "date": "2030-01-01T00:00:00Z"})
                    }
                    a => a.clone(),
                };
                let committer = match &sent["committer"] {
                    Value::Null => author.clone(),
                    c => c.clone(),
                };
                self.commits.insert(
                    sha.clone(),
                    Commit {
                        tree: s("tree"),
                        parents,
                        message: s("message"),
                        author,
                        committer,
                    },
                );
                Some((201, self.commit_json(&sha)))
            }
            ("GET", ["git", "commits", sha]) => self
                .commits
                .contains_key(*sha)
                .then(|| (200, self.commit_json(sha))),
            ("POST", ["git", "refs"]) => {
                let name = s("ref").trim_start_matches("refs/").to_string();
                if self.refs.contains_key(&name) {
                    return Some((422, json!({"message": "Reference already exists"})));
                }
                self.refs.insert(name.clone(), s("sha"));
                Some((
                    201,
                    json!({"ref": format!("refs/{name}"), "object": {"sha": s("sha")}}),
                ))
            }
            ("PATCH", ["git", "refs", name @ ..]) => {
                let name = urlencoding::decode(&name.join("/")).ok()?.to_string();
                let Some(at) = self.refs.get(&name) else {
                    return Some((422, json!({"message": "Reference does not exist"})));
                };
                let forward = self.history(&s("sha")).contains(at);
                if sent["force"].as_bool() == Some(false) && !forward {
                    return Some((422, json!({"message": "Update is not a fast forward"})));
                }
                self.refs.insert(name.clone(), s("sha"));
                Some((
                    200,
                    json!({"ref": format!("refs/{name}"), "object": {"sha": s("sha")}}),
                ))
            }
            ("DELETE", ["git", "refs", name @ ..]) => {
                self.refs.remove(&name.join("/"));
                Some((204, Value::Null))
            }
            ("GET", ["git", "ref" | "refs", name @ ..]) => {
                let name = urlencoding::decode(&name.join("/")).ok()?.to_string();
                let sha = self.refs.get(&name)?;
                Some((
                    200,
                    json!({"ref": format!("refs/{name}"), "object": {"sha": sha, "type": "commit"}}),
                ))
            }
            ("GET", ["contents", file @ ..]) => {
                let at = query
                    .split('&')
                    .find_map(|q| q.strip_prefix("ref="))
                    .unwrap_or("main");
                let file = urlencoding::decode(&file.join("/")).ok()?.to_string();
                let Some((_, sha)) = self.files(at).and_then(|f| f.get(&file)) else {
                    let listed = self.files(at).map(|f| in_folder(f, &file));
                    return Some(match listed.filter(|l| !l.is_empty()) {
                        Some(l) => (200, Value::Array(l)),
                        None => missing(),
                    });
                };
                let b = &self.blobs[sha];
                Some((
                    200,
                    json!({"path": file, "type": "file", "encoding": "base64", "size": b.len(), "sha": sha, "content": b64(b)}),
                ))
            }
            ("PUT", ["contents", file @ ..]) => {
                let file = urlencoding::decode(&file.join("/")).ok()?.to_string();
                let text = base64::engine::general_purpose::STANDARD
                    .decode(s("content"))
                    .ok()?;
                let name = format!("heads/{}", s("branch"));
                let at = self.refs.get(&name)?.clone();
                let mut files = self.files(&at).cloned().unwrap_or_default();
                let blob = self.blob(text);
                files.insert(file, (crate::clients::git_mode::FILE.into(), blob.clone()));
                let sha = self.commit_files(files, vec![at], &s("message"), "coderhelm[bot]");
                self.refs.insert(name, sha.clone());
                Some((
                    200,
                    json!({"content": {"sha": blob}, "commit": self.commit_json(&sha)}),
                ))
            }
            ("POST", ["merges"]) => {
                // Only what a branch has is merged.
                if !self.refs.contains_key(&format!("heads/{}", s("head")))
                    && !self
                        .refs
                        .values()
                        .any(|r| self.history(r).contains(&s("head")))
                {
                    return Some(missing());
                }
                let (into, from) = (self.commit_of(&s("base"))?, self.commit_of(&s("head"))?);
                if self.history(&into).contains(&from) {
                    return Some((204, Value::Null));
                }
                let (files, both) = self.merged_files(&into, &from);
                if !both.is_empty() {
                    return Some((409, json!({"message": "Merge conflict"})));
                }
                let message = s("commit_message");
                let sha = self.commit_files(files, vec![into, from], &message, "coderhelm[bot]");
                self.refs
                    .insert(format!("heads/{}", s("base")), sha.clone());
                Some((201, self.commit_json(&sha)))
            }
            ("GET", ["compare", span @ ..]) => {
                let span = span.join("/");
                let (a, b) = span.split_once("...")?;
                let (status, mut shown) = self.compare(a, b);
                if self.shows_no_files > 0 {
                    self.shows_no_files -= 1;
                    shown["files"] = json!([]);
                }
                Some((status, shown))
            }
            ("GET", ["branches"]) => Some((200, json!([]))),
            // Merges need the `tests` check, as the repository's rule says.
            ("GET", ["rules", "branches", name]) if *name != "main" => Some((200, json!([]))),
            ("GET", ["rules", "branches", ..]) if self.queue.is_some() => {
                Some((200, json!([{"type": "merge_queue", "parameters": {}}])))
            }
            ("GET", ["rules", "branches", ..]) => Some((
                200,
                json!([{"type": "required_status_checks", "parameters": {"required_status_checks": [{"context": "tests"}]}}]),
            )),
            ("GET", ["branches", name]) => {
                let sha = self.commit_of(name)?;
                Some((
                    200,
                    json!({"name": name, "commit": {"sha": sha}, "protected": false}),
                ))
            }
            ("GET", ["branches", _, "protection", ..]) => Some(missing()),
            ("GET", ["collaborators", who, "permission"]) if self.only_read.contains(who) => {
                Some((200, json!({"permission": "read", "role_name": "read"})))
            }
            ("GET", ["collaborators", _, "permission"]) => {
                Some((200, json!({"permission": "write", "role_name": "write"})))
            }
            ("POST", ["pulls"]) => {
                self.pull = Some(Pull {
                    title: s("title"),
                    body: s("body"),
                    branch: s("head"),
                    draft: sent["draft"].as_bool().unwrap_or(false),
                    merged: false,
                });
                Some((201, self.pull_json()))
            }
            ("GET", ["commits"]) if query.contains("sha=main&since=") => {
                let all = self.on_main.iter().map(|c| json!({"sha": c}));
                Some((200, json!(all.collect::<Vec<_>>())))
            }
            ("GET", ["pulls"]) if query.contains("&base=") => {
                let into = query.split('&').find_map(|q| q.strip_prefix("base="))?;
                let into = into.replace("%2F", "/");
                let others = self.others.values().map(|(pr, _)| pr);
                let list: Vec<&Value> = others
                    .filter(|p| p["base"]["ref"] == into.as_str())
                    .filter(|p| p["state"] != "closed" || !query.contains("state=open"))
                    .collect();
                Some((200, json!(list)))
            }
            ("GET", ["pulls", n]) if self.others.contains_key(&n.parse().ok()?) => {
                Some((200, self.others[&n.parse().ok()?].0.clone()))
            }
            ("GET", ["pulls", n, "commits"]) if *n != "1" => {
                let of = self.others.get(&n.parse().ok()?);
                Some((200, json!(of.map(|(_, c)| c.clone()).unwrap_or_default())))
            }
            ("GET", ["pulls"]) => {
                let closed = query.contains("state=closed");
                let from = query.split('&').find_map(|q| q.strip_prefix("head="));
                let asked = |p: &Pull| match from {
                    Some(h) => h.replace("%2F", "/").ends_with(&format!(":{}", p.branch)),
                    None => true,
                };
                let list = match &self.pull {
                    Some(p) if (p.merged == closed || query.contains("state=all")) && asked(p) => {
                        vec![self.pull_json()]
                    }
                    _ => vec![],
                };
                Some((200, json!(list)))
            }
            ("PATCH", ["pulls", "1"]) => {
                let pull = self.pull.as_mut()?;
                if let Some(b) = sent["body"].as_str() {
                    pull.body = b.into();
                }
                if let Some(t) = sent["title"].as_str() {
                    pull.title = t.into();
                }
                Some((200, self.pull_json()))
            }
            ("PUT", ["pulls", "1", "merge"]) => {
                let head = self.head();
                self.pull.as_mut()?.merged = true;
                self.refs.insert("heads/main".into(), head.clone());
                Some((200, json!({"merged": true, "sha": head})))
            }
            ("GET", ["pulls", "1"]) => {
                self.pull.as_ref()?;
                Some((200, self.pull_json()))
            }
            ("GET", ["pulls", n])
                if self
                    .other
                    .as_ref()
                    .is_some_and(|o| o["number"].as_u64() == n.parse().ok()) =>
            {
                Some((200, self.other.clone()?))
            }
            ("POST", ["issues", "1", "comments"]) | ("PATCH", ["issues", "comments", _]) => {
                self.on_the_pull = s("body");
                Some((201, json!({"id": 1})))
            }
            ("POST", ["issues", "7", "comments"]) => {
                self.said.push(s("body"));
                Some((201, json!({"id": self.said.len(), "body": s("body")})))
            }
            ("GET", ["pulls", "1", "comments"]) => Some((200, json!([]))),
            ("GET", ["issues", "7", "comments"]) => {
                let list = self.said.iter().enumerate().map(|(i, body)| {
                    json!({"id": i + 1, "body": body, "created_at": "2026-12-01T10:00:00Z",
                        "user": {"login": "coderhelm[bot]", "type": "Bot"}})
                });
                Some((200, json!(list.collect::<Vec<_>>())))
            }
            ("GET", ["pulls", "1", "files"]) => {
                let head = self.head();
                Some((200, json!(self.changed(&self.base, &head))))
            }
            ("GET", ["pulls", "1", "commits"]) if self.fails_reading_the_pulls_commits => {
                Some((422, json!({"message": "Not now"})))
            }
            ("GET", ["pulls", "1", "commits"]) if self.endless_commits => {
                let one = self.commit_json(&self.head());
                Some((200, json!(vec![one; 100])))
            }
            ("GET", ["pulls", "1", "commits"]) if self.opened_by.is_some() => {
                let by = json!({"login": self.opened_by, "type": "User"});
                let who = json!({"name": self.opened_by, "email": "someone@example.com"});
                Some((
                    200,
                    json!([{"sha": self.head(), "author": by, "committer": by, "parents": [],
                        "commit": {"message": "Mine", "author": who, "committer": who}}]),
                ))
            }
            ("GET", ["pulls", "1", "commits"]) => {
                let of = self.between(&self.base, &self.head());
                Some((
                    200,
                    json!(of.iter().map(|c| self.commit_json(c)).collect::<Vec<_>>()),
                ))
            }
            ("GET", ["pulls", "1", "reviews"]) => {
                match &mut self.approvals_change {
                    Some((0, who)) => self.approved_by = vec![*who],
                    Some((left, _)) => *left -= 1,
                    None => {}
                }
                let head = self.head();
                let before = self.approved_before.iter().map(|(l, at)| (l, at));
                let all: Vec<Value> = before
                    .chain(self.approved_by.iter().map(|l| (l, &head)))
                    .map(|(l, at)| (l, at, "APPROVED"))
                    .chain(self.objects.iter().map(|l| (l, &head, "CHANGES_REQUESTED")))
                    .map(|(l, at, state)| {
                        json!({"id": 3, "state": state, "commit_id": at, "body": "",
                               "submitted_at": "2030-01-02T00:00:00Z", "author_association": "MEMBER",
                               "user": {"login": l, "type": "User", "id": 8}})
                    })
                    .chain(self.own_review.iter().map(|body| {
                        json!({"id": 4, "state": "COMMENTED", "commit_id": "0ld", "body": body,
                               "submitted_at": "2030-01-01T00:00:00Z", "author_association": "NONE",
                               "user": {"login": "coderhelm[bot]", "type": "Bot", "id": 9}})
                    }))
                    .collect();
                Some((200, json!(all)))
            }
            ("PUT", ["pulls", "1", "reviews", "4"]) => {
                self.own_review = Some(s("body"));
                Some((200, json!({"id": 4, "body": s("body")})))
            }
            // By its id or by its branch, whose name may have a slash.
            ("GET", ["commits", at @ .., "check-runs"]) => {
                let sha = self.commit_of(&at.join("/"))?;
                let runs = match (self.pull.is_some() && sha == self.head(), self.ci) {
                    (false, _) => vec![],
                    (true, None) => vec![
                        json!({"id": 21, "name": "tests", "status": "in_progress", "conclusion": null, "head_sha": sha,
                               "html_url": "", "app": {"slug": "github-actions", "id": 15368}, "output": {}}),
                    ],
                    (true, Some(c)) => vec![
                        json!({"id": 21, "name": "tests", "status": "completed", "conclusion": c, "head_sha": sha,
                               "started_at": "2030-01-01T00:00:00Z", "completed_at": "2030-01-01T00:01:00Z",
                               "html_url": "", "app": {"slug": "github-actions", "id": 15368}, "output": {}}),
                    ],
                };
                // One that failed after a hundred that passed.
                if let (true, Some(run)) = (self.failed_late, runs.first()) {
                    let named = |n: usize, conclusion: &str| {
                        let mut run = run.clone();
                        run["name"] = json!(format!("part {n}"));
                        run["conclusion"] = json!(conclusion);
                        run
                    };
                    let second = query.contains("&page=2");
                    let runs: Vec<Value> = match second {
                        true => vec![named(100, "failure")],
                        false => (0..100).map(|n| named(n, "success")).collect(),
                    };
                    return Some((200, json!({"total_count": 101, "check_runs": runs})));
                }
                Some((200, json!({"total_count": runs.len(), "check_runs": runs})))
            }
            ("GET", ["commits", .., "status"]) => Some((
                200,
                json!({"state": "pending", "total_count": 0, "statuses": []}),
            )),
            ("GET", ["commits", _, "pulls"]) => Some((200, json!([]))),
            ("GET", ["commits"]) => Some((200, json!([]))),
            ("GET", ["commits", at]) => {
                let sha = self.commit_of(at)?;
                let mut commit = self.commit_json(&sha);
                if let Some(parent) = self.parents(&sha).first() {
                    commit["files"] = json!(self.changed(parent, &sha));
                }
                Some((200, commit))
            }
            ("GET", ["actions", "runs"]) | ("GET", ["actions", "workflows", _, "runs"]) => {
                Some((200, json!({"total_count": 0, "workflow_runs": []})))
            }
            ("GET", ["deployments"]) | ("GET", ["issues"]) | ("GET", ["labels"]) => {
                Some((200, json!([])))
            }
            ("GET", ["issues", "1"]) => {
                self.pull.as_ref()?;
                Some((200, self.pull_json()))
            }
            ("GET", ["issues" | "pulls", "1", _]) => Some((200, json!([]))),
            ("GET", _) => None,
            _ => Some((201, json!({"id": 1, "number": 1}))),
        }
    }
}

fn missing() -> (u16, Value) {
    (404, json!({"message": "Not Found"}))
}

#[test]
fn two_stand_ins_never_give_the_same_id() {
    let ids = |mut g: Git| -> Vec<String> { (0..20).map(|_| g.sha()).collect() };
    let (one, other) = (ids(Git::new()), ids(Git::new()));
    assert!(one.iter().all(|id| id.len() == 40 && !other.contains(id)));
}
