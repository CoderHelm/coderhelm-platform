//! The GitHub side of a voyage's tickets, over the REST API with the team's
//! installation token (Issues: write, already granted).
//!
//! - Issues are made **without** the team's trigger label: the voyage
//!   decides when an item starts, and [`release_item`] adds the label when
//!   its order is met.
//! - The voyage's parent issue lists each item as a sub-issue
//!   (`POST /repos/{o}/{r}/issues/{n}/sub_issues`).
//! - The order is "blocked by" dependencies
//!   (`POST /repos/{o}/{r}/issues/{n}/dependencies/blocked_by`).
//! - An optional milestone and labels. Comments go through the
//!   conversation layer ([`Github::thread`]).

use std::sync::Arc;

use serde_json::{json, Value};

use super::{Req, Resp, TrackerError, Transport};
use crate::voyage::{parse_github_key, Item};

pub const API: &str = "https://api.github.com";

/// One issue as the voyage needs it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Issue {
    /// `acme/web`.
    pub repo: String,
    pub number: u64,
    /// The database id the sub-issue and dependency calls take.
    pub id: u64,
    pub url: String,
    pub title: String,
    /// `open` or `closed`.
    pub state: String,
    pub labels: Vec<String>,
}

impl Issue {
    fn of(repo: &str, v: &Value) -> Option<Issue> {
        Some(Issue {
            repo: repo.to_ascii_lowercase(),
            number: v["number"].as_u64()?,
            id: v["id"].as_u64()?,
            url: v["html_url"].as_str().unwrap_or("").to_string(),
            title: v["title"].as_str().unwrap_or("").to_string(),
            state: v["state"].as_str().unwrap_or("open").to_string(),
            labels: v["labels"]
                .as_array()
                .map(|a| {
                    a.iter()
                        .filter_map(|l| l["name"].as_str().or(l.as_str()))
                        .map(str::to_string)
                        .collect()
                })
                .unwrap_or_default(),
        })
    }
    /// `acme/web#12`.
    pub fn key(&self) -> String {
        crate::voyage::github_key(&self.repo, self.number).unwrap_or_default()
    }
}

/// What a new issue carries.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct NewIssue {
    pub repo: String,
    pub title: String,
    pub body: String,
    pub labels: Vec<String>,
    pub milestone: Option<u64>,
}

/// GitHub through one installation token.
#[derive(Clone)]
pub struct Github {
    t: Arc<dyn Transport>,
    token: String,
    base: String,
}

impl std::fmt::Debug for Github {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Github")
            .field("base", &self.base)
            .finish_non_exhaustive()
    }
}

fn ok_repo(repo: &str) -> Result<(String, String), TrackerError> {
    let k = crate::voyage::github_key(repo, 1)
        .ok_or_else(|| TrackerError::new(400, format!("\"{repo}\" isn't a repository name")))?;
    let (r, _) = k.rsplit_once('#').unwrap_or_default();
    let (o, n) = r.split_once('/').unwrap_or_default();
    Ok((o.to_string(), n.to_string()))
}

/// GitHub's own reason from an error answer.
pub fn reason(r: &Resp) -> String {
    let msg = r.body["message"].as_str().unwrap_or("").trim().to_string();
    let errs: Vec<String> = r.body["errors"]
        .as_array()
        .map(|a| {
            a.iter()
                .filter_map(|e| e["message"].as_str().or(e.as_str()).map(str::to_string))
                .collect()
        })
        .unwrap_or_default();
    let mut out = match (msg.is_empty(), errs.is_empty()) {
        (false, true) => msg,
        (false, false) => format!("{msg}: {}", errs.join("; ")),
        (true, false) => errs.join("; "),
        (true, true) => format!("GitHub answered {}", r.status),
    };
    if r.status == 429 || (r.status == 403 && out.to_ascii_lowercase().contains("rate limit")) {
        out = match r.retry_after {
            Some(s) => format!("rate limit, try again in {s} s."),
            None => "rate limit, try again in a minute.".into(),
        };
    }
    super::cut(&out, 300)
}

impl Github {
    pub fn new(t: Arc<dyn Transport>, token: &str) -> Self {
        Github {
            t,
            token: token.to_string(),
            base: API.to_string(),
        }
    }

    /// Another API root (GitHub Enterprise, tests).
    pub fn with_base(mut self, base: &str) -> Self {
        self.base = base.trim_end_matches('/').to_string();
        self
    }

    /// The request for `path` (`/repos/...`), as sent.
    pub fn request(&self, method: &'static str, path: &str, body: Option<Value>) -> Req {
        Req {
            method,
            url: format!("{}{path}", self.base),
            headers: vec![
                ("Authorization".into(), format!("Bearer {}", self.token)),
                ("Accept".into(), "application/vnd.github+json".into()),
                ("X-GitHub-Api-Version".into(), "2022-11-28".into()),
                ("User-Agent".into(), "Coderhelm-bot".into()),
            ],
            body,
        }
    }

    async fn send(
        &self,
        method: &'static str,
        path: &str,
        body: Option<Value>,
    ) -> Result<Value, TrackerError> {
        let r = self
            .t
            .call(self.request(method, path, body.as_ref().map(crate::left_out::clean)))
            .await
            .map_err(|e| TrackerError::new(0, format!("GitHub couldn't be reached: {e}")))?;
        if (200..300).contains(&r.status) {
            Ok(r.body)
        } else {
            let why = reason(&r);
            Err(TrackerError::new(
                if r.status == 403 && why.starts_with("rate limit") {
                    429
                } else {
                    r.status
                },
                why,
            ))
        }
    }

    /// Whether the repository is private (`false`: public), and its id.
    pub async fn is_private(&self, repo: &str) -> Result<bool, TrackerError> {
        let (o, n) = ok_repo(repo)?;
        let v = self.send("GET", &format!("/repos/{o}/{n}"), None).await?;
        Ok(v["private"].as_bool().unwrap_or(false) || v["visibility"].as_str() == Some("internal"))
    }

    /// A person's permission on the repository: `admin`, `maintain`,
    /// `write`, `triage`, `read` or `none`.
    pub async fn permission(&self, repo: &str, login: &str) -> Result<String, TrackerError> {
        let (o, n) = ok_repo(repo)?;
        let login = login.trim();
        if login.is_empty() || !login.chars().all(|c| c.is_ascii_alphanumeric() || c == '-') {
            return Err(TrackerError::new(400, "no GitHub account is linked to you"));
        }
        let v = self
            .send(
                "GET",
                &format!("/repos/{o}/{n}/collaborators/{login}/permission"),
                None,
            )
            .await?;
        Ok(v["role_name"]
            .as_str()
            .or(v["permission"].as_str())
            .unwrap_or("none")
            .to_string())
    }

    pub async fn get_issue(&self, repo: &str, number: u64) -> Result<Issue, TrackerError> {
        let (o, n) = ok_repo(repo)?;
        let v = self
            .send("GET", &format!("/repos/{o}/{n}/issues/{number}"), None)
            .await?;
        Issue::of(repo, &v)
            .ok_or_else(|| TrackerError::new(502, "GitHub sent an issue without a number"))
    }

    pub async fn create_issue(&self, new: &NewIssue) -> Result<Issue, TrackerError> {
        let (o, n) = ok_repo(&new.repo)?;
        let mut body = json!({
            "title": super::cut(&new.title, 250),
            "body": new.body,
        });
        if !new.labels.is_empty() {
            body["labels"] = json!(new.labels);
        }
        if let Some(m) = new.milestone {
            body["milestone"] = json!(m);
        }
        let v = self
            .send("POST", &format!("/repos/{o}/{n}/issues"), Some(body))
            .await?;
        Issue::of(&new.repo, &v)
            .ok_or_else(|| TrackerError::new(502, "GitHub sent an issue without a number"))
    }

    /// The issue that carries `marker` in its body, if one was made (a
    /// claim left in flight is settled by this, never by a second issue).
    pub async fn find_marker(
        &self,
        repo: &str,
        marker: &str,
    ) -> Result<Option<Issue>, TrackerError> {
        let (o, n) = ok_repo(repo)?;
        let q = format!("repo:{o}/{n} is:issue \"{marker}\" in:body");
        let path = format!(
            "/search/issues?q={}&per_page=5",
            url::form_urlencoded::byte_serialize(q.as_bytes()).collect::<String>()
        );
        let v = self.send("GET", &path, None).await?;
        Ok(v["items"]
            .as_array()
            .into_iter()
            .flatten()
            .find(|i| i["body"].as_str().unwrap_or("").contains(marker))
            .and_then(|i| Issue::of(repo, i)))
    }

    /// Open issues whose title matches one of `titles` (compared loosely).
    pub async fn find_titles(
        &self,
        repo: &str,
        titles: &[String],
    ) -> Result<Vec<Issue>, TrackerError> {
        let (o, n) = ok_repo(repo)?;
        let want: std::collections::HashSet<String> =
            titles.iter().map(|t| super::loose(t)).collect();
        let v = self
            .send(
                "GET",
                &format!("/repos/{o}/{n}/issues?state=open&per_page=100"),
                None,
            )
            .await?;
        Ok(v.as_array()
            .into_iter()
            .flatten()
            .filter(|i| i["pull_request"].is_null())
            .filter_map(|i| Issue::of(repo, i))
            .filter(|i| want.contains(&super::loose(&i.title)))
            .collect())
    }

    /// Lists `child` (another issue's database id) under `parent`.
    pub async fn add_sub_issue(&self, parent: &Issue, child_id: u64) -> Result<(), TrackerError> {
        let (o, n) = ok_repo(&parent.repo)?;
        match self
            .send(
                "POST",
                &format!("/repos/{o}/{n}/issues/{}/sub_issues", parent.number),
                Some(json!({ "sub_issue_id": child_id })),
            )
            .await
        {
            Ok(_) => Ok(()),
            // Already its sub-issue: done.
            Err(e) if e.status == 422 && e.reason.to_ascii_lowercase().contains("already") => {
                Ok(())
            }
            Err(e) => Err(e),
        }
    }

    /// `issue` is blocked by `blocker` (database id).
    pub async fn add_blocked_by(&self, issue: &Issue, blocker_id: u64) -> Result<(), TrackerError> {
        let (o, n) = ok_repo(&issue.repo)?;
        match self
            .send(
                "POST",
                &format!(
                    "/repos/{o}/{n}/issues/{}/dependencies/blocked_by",
                    issue.number
                ),
                Some(json!({ "issue_id": blocker_id })),
            )
            .await
        {
            Ok(_) => Ok(()),
            Err(e) if e.status == 422 && e.reason.to_ascii_lowercase().contains("already") => {
                Ok(())
            }
            Err(e) => Err(e),
        }
    }

    /// The open milestone titled `title`, made when there is none.
    pub async fn milestone(&self, repo: &str, title: &str) -> Result<u64, TrackerError> {
        let (o, n) = ok_repo(repo)?;
        let v = self
            .send(
                "GET",
                &format!("/repos/{o}/{n}/milestones?state=open&per_page=100"),
                None,
            )
            .await?;
        if let Some(m) = v
            .as_array()
            .into_iter()
            .flatten()
            .find(|m| super::loose(m["title"].as_str().unwrap_or("")) == super::loose(title))
        {
            return m["number"]
                .as_u64()
                .ok_or_else(|| TrackerError::new(502, "a milestone without a number"));
        }
        let v = self
            .send(
                "POST",
                &format!("/repos/{o}/{n}/milestones"),
                Some(json!({ "title": title })),
            )
            .await?;
        v["number"]
            .as_u64()
            .ok_or_else(|| TrackerError::new(502, "a milestone without a number"))
    }

    pub async fn add_labels(
        &self,
        repo: &str,
        number: u64,
        labels: &[String],
    ) -> Result<(), TrackerError> {
        let (o, n) = ok_repo(repo)?;
        self.send(
            "POST",
            &format!("/repos/{o}/{n}/issues/{number}/labels"),
            Some(json!({ "labels": labels })),
        )
        .await
        .map(|_| ())
    }

    pub async fn remove_label(
        &self,
        repo: &str,
        number: u64,
        label: &str,
    ) -> Result<(), TrackerError> {
        let (o, n) = ok_repo(repo)?;
        let l: String = url::form_urlencoded::byte_serialize(label.as_bytes()).collect();
        match self
            .send(
                "DELETE",
                &format!("/repos/{o}/{n}/issues/{number}/labels/{l}"),
                None,
            )
            .await
        {
            Ok(_) => Ok(()),
            Err(e) if e.status == 404 => Ok(()),
            Err(e) => Err(e),
        }
    }

    /// The issue's conversation, for `conversation::speak`: every
    /// comment the voyage writes on an issue goes through that layer.
    pub fn thread<'a>(&'a self, repo: &str, number: u64) -> Result<IssueThread<'a>, TrackerError> {
        let (o, n) = ok_repo(repo)?;
        Ok(IssueThread {
            g: self,
            owner: o.to_string(),
            repo: n.to_string(),
            number,
        })
    }

    /// Makes `login` the issue's only assignee (or clears them with `None`).
    /// GitHub leaves out a person who can't be assigned without an error,
    /// so the answer says whether they were.
    pub async fn set_assignee(
        &self,
        repo: &str,
        number: u64,
        login: Option<&str>,
    ) -> Result<bool, TrackerError> {
        let (o, n) = ok_repo(repo)?;
        let want: Vec<&str> = login
            .into_iter()
            .map(str::trim)
            .filter(|l| !l.is_empty())
            .collect();
        if want
            .iter()
            .any(|l| !l.chars().all(|c| c.is_ascii_alphanumeric() || c == '-'))
        {
            return Err(TrackerError::new(400, "not a GitHub login"));
        }
        let v = self
            .send(
                "PATCH",
                &format!("/repos/{o}/{n}/issues/{number}"),
                Some(json!({ "assignees": want })),
            )
            .await?;
        let set: Vec<&str> = v["assignees"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|a| a["login"].as_str())
            .collect();
        Ok(want
            .iter()
            .all(|w| set.iter().any(|s| s.eq_ignore_ascii_case(w))))
    }

    /// Closes the issue as done (`completed`).
    pub async fn close(&self, repo: &str, number: u64) -> Result<(), TrackerError> {
        let (o, n) = ok_repo(repo)?;
        self.send(
            "PATCH",
            &format!("/repos/{o}/{n}/issues/{number}"),
            Some(json!({ "state": "closed", "state_reason": "completed" })),
        )
        .await
        .map(|_| ())
    }
}

/// What [`release_item`] did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Released {
    /// The trigger label was added: the issue's run starts from its event.
    Labelled { key: String },
    /// The issue had the label already (a person added it while its order
    /// was not met and the voyage held it, or a retried release).
    AlreadyLabelled { key: String },
    /// The item has no GitHub issue: the run builder starts it itself.
    NoIssue,
}

/// Releases an item's GitHub issue when its order is met: adds the team's
/// trigger label (`coderhelm` unless the team set another), which starts its
/// run through the usual issue event. The run builder calls this once an
/// item's order rules hold; nothing else adds the label to a voyage's issue.
///
/// `key` is the issue's repo-qualified key (`acme/web#12`): the item's own
/// key when GitHub is its tracker, or its GitHub link when it has both.
pub async fn release_item(
    gh: &Github,
    item: &Item,
    key: Option<&str>,
    trigger_label: &str,
) -> Result<Released, TrackerError> {
    let key = key
        .map(str::to_string)
        .or_else(|| {
            item.ticket
                .as_ref()
                .filter(|t| t.tracker == super::GITHUB)
                .map(|t| t.key.clone())
        })
        .or_else(|| parse_github_key(&item.key).map(|_| item.key.clone()));
    let Some((repo, number)) = key.as_deref().and_then(parse_github_key) else {
        return Ok(Released::NoIssue);
    };
    let key = crate::voyage::github_key(&repo, number).unwrap_or_default();
    let label = if trigger_label.trim().is_empty() {
        "coderhelm"
    } else {
        trigger_label.trim()
    };
    let issue = gh.get_issue(&repo, number).await?;
    if issue.labels.iter().any(|l| l.eq_ignore_ascii_case(label)) {
        return Ok(Released::AlreadyLabelled { key });
    }
    gh.add_labels(&repo, number, &[label.to_string()]).await?;
    Ok(Released::Labelled { key })
}

#[doc(hidden)]
pub mod fake {
    //! A GitHub stand-in that keeps issues, sub-issues, dependencies,
    //! milestones, labels and comments, and can refuse chosen titles.

    use super::*;
    use std::collections::{BTreeMap, HashMap};
    use std::sync::Mutex;

    #[derive(Default)]
    pub struct State {
        pub issues: BTreeMap<(String, u64), Value>,
        pub next: u64,
        pub sub_issues: Vec<(String, u64, u64)>,
        pub blocked_by: Vec<(String, u64, u64)>,
        pub milestones: HashMap<String, Vec<(u64, String)>>,
        pub comments: Vec<(String, u64, u64, String)>,
        pub private: HashMap<String, bool>,
        pub permission: HashMap<String, String>,
        /// Titles refused with (status, message), once each.
        pub refuse: HashMap<String, (u16, String)>,
        pub calls: Vec<String>,
    }

    #[derive(Default)]
    pub struct FakeGithub(pub Mutex<State>);

    fn ok(v: Value) -> Result<Resp, String> {
        Ok(Resp {
            status: 200,
            body: v,
            retry_after: None,
        })
    }
    fn status(s: u16, msg: &str) -> Result<Resp, String> {
        Ok(Resp {
            status: s,
            body: json!({ "message": msg }),
            retry_after: None,
        })
    }

    #[async_trait::async_trait]
    impl Transport for FakeGithub {
        async fn call(&self, req: Req) -> Result<Resp, String> {
            let mut s = self.0.lock().unwrap();
            assert!(req
                .headers
                .iter()
                .any(|(k, v)| k == "Authorization" && v.starts_with("Bearer ")));
            let path = req.url.split_once("://").map(|x| x.1).unwrap_or(&req.url);
            let path = &path[path.find('/').unwrap_or(0)..];
            s.calls.push(format!("{} {path}", req.method));
            let (p, query) = path.split_once('?').unwrap_or((path, ""));
            let parts: Vec<&str> = p.trim_matches('/').split('/').collect();
            let body = req.body.clone().unwrap_or(Value::Null);
            match (req.method, parts.as_slice()) {
                ("GET", ["search", "issues"]) => {
                    let q: String = url::form_urlencoded::parse(query.as_bytes())
                        .find(|(k, _)| k == "q")
                        .map(|(_, v)| v.into_owned())
                        .unwrap_or_default();
                    let items: Vec<Value> = s
                        .issues
                        .values()
                        .filter(|i| {
                            let b = i["body"].as_str().unwrap_or("");
                            q.split('"').nth(1).is_some_and(|m| b.contains(m))
                        })
                        .cloned()
                        .collect();
                    ok(json!({ "items": items }))
                }
                ("GET", ["repos", o, n]) => {
                    let r = format!("{o}/{n}");
                    ok(json!({ "private": s.private.get(&r).copied().unwrap_or(true) }))
                }
                ("GET", ["repos", _, _, "collaborators", login, "permission"]) => {
                    let p = s.permission.get(*login).cloned().unwrap_or("none".into());
                    ok(json!({ "permission": p }))
                }
                ("POST", ["repos", o, n, "issues"]) => {
                    let r = format!("{o}/{n}");
                    let title = body["title"].as_str().unwrap_or("").to_string();
                    if let Some((st, msg)) = s.refuse.remove(&title) {
                        return status(st, &msg);
                    }
                    s.next += 1;
                    let num = s.next;
                    let labels: Vec<Value> = body["labels"]
                        .as_array()
                        .cloned()
                        .unwrap_or_default()
                        .into_iter()
                        .map(|l| json!({ "name": l }))
                        .collect();
                    let issue = json!({
                        "number": num, "id": 1000 + num, "title": title,
                        "body": body["body"], "state": "open", "labels": labels,
                        "milestone": body["milestone"],
                        "html_url": format!("https://github.com/{r}/issues/{num}"),
                    });
                    s.issues.insert((r, num), issue.clone());
                    Ok(Resp {
                        status: 201,
                        body: issue,
                        retry_after: None,
                    })
                }
                ("GET", ["repos", o, n, "issues"]) => {
                    let r = format!("{o}/{n}");
                    let v: Vec<Value> = s
                        .issues
                        .iter()
                        .filter(|((rr, _), i)| *rr == r && i["state"] == "open")
                        .map(|(_, i)| i.clone())
                        .collect();
                    ok(json!(v))
                }
                ("GET", ["repos", o, n, "issues", num]) => {
                    let k = (format!("{o}/{n}"), num.parse().unwrap_or(0));
                    match s.issues.get(&k) {
                        Some(i) => ok(i.clone()),
                        None => status(404, "Not Found"),
                    }
                }
                ("PATCH", ["repos", o, n, "issues", num]) => {
                    let k = (format!("{o}/{n}"), num.parse().unwrap_or(0));
                    match s.issues.get_mut(&k) {
                        Some(i) => {
                            if let Some(a) = body["assignees"].as_array() {
                                let who: Vec<Value> =
                                    a.iter().map(|l| json!({ "login": l })).collect();
                                i["assignees"] = json!(who);
                            } else {
                                i["state"] = body["state"].clone();
                            }
                            ok(i.clone())
                        }
                        None => status(404, "Not Found"),
                    }
                }
                ("POST", ["repos", o, n, "issues", num, "sub_issues"]) => {
                    let r = format!("{o}/{n}");
                    let parent = num.parse().unwrap_or(0);
                    let child = body["sub_issue_id"].as_u64().unwrap_or(0);
                    s.sub_issues.push((r, parent, child));
                    ok(json!({}))
                }
                ("POST", ["repos", o, n, "issues", num, "dependencies", "blocked_by"]) => {
                    let r = format!("{o}/{n}");
                    let issue = num.parse().unwrap_or(0);
                    let blocker = body["issue_id"].as_u64().unwrap_or(0);
                    s.blocked_by.push((r, issue, blocker));
                    ok(json!({}))
                }
                ("POST", ["repos", o, n, "issues", num, "labels"]) => {
                    let k = (format!("{o}/{n}"), num.parse().unwrap_or(0));
                    let Some(i) = s.issues.get_mut(&k) else {
                        return status(404, "Not Found");
                    };
                    let mut labels = i["labels"].as_array().cloned().unwrap_or_default();
                    for l in body["labels"].as_array().cloned().unwrap_or_default() {
                        labels.push(json!({ "name": l }));
                    }
                    i["labels"] = json!(labels);
                    ok(json!(labels))
                }
                ("DELETE", ["repos", o, n, "issues", num, "labels", l]) => {
                    let k = (format!("{o}/{n}"), num.parse().unwrap_or(0));
                    let Some(i) = s.issues.get_mut(&k) else {
                        return status(404, "Not Found");
                    };
                    let labels: Vec<Value> = i["labels"]
                        .as_array()
                        .cloned()
                        .unwrap_or_default()
                        .into_iter()
                        .filter(|x| x["name"].as_str() != Some(l))
                        .collect();
                    i["labels"] = json!(labels);
                    ok(json!(labels))
                }
                ("POST", ["repos", o, n, "issues", num, "comments"]) => {
                    let r = format!("{o}/{n}");
                    let id = 5000 + s.comments.len() as u64;
                    let num = num.parse().unwrap_or(0);
                    s.comments
                        .push((r, num, id, body["body"].as_str().unwrap_or("").into()));
                    ok(json!({ "id": id }))
                }
                ("GET", ["repos", o, n, "issues", num, "comments"]) => {
                    let r = format!("{o}/{n}");
                    let num: u64 = num.parse().unwrap_or(0);
                    let v: Vec<Value> = s
                        .comments
                        .iter()
                        .filter(|c| c.0 == r && c.1 == num)
                        .map(|c| json!({ "id": c.2, "body": c.3, "user": { "type": "Bot" } }))
                        .collect();
                    ok(json!(v))
                }
                ("PATCH", ["repos", _, _, "issues", "comments", id]) => {
                    let id: u64 = id.parse().unwrap_or(0);
                    if let Some(c) = s.comments.iter_mut().find(|c| c.2 == id) {
                        c.3 = body["body"].as_str().unwrap_or("").into();
                    }
                    ok(json!({ "id": id }))
                }
                ("GET", ["repos", o, n, "milestones"]) => {
                    let r = format!("{o}/{n}");
                    let v: Vec<Value> = s
                        .milestones
                        .get(&r)
                        .into_iter()
                        .flatten()
                        .map(|(num, t)| json!({ "number": num, "title": t }))
                        .collect();
                    ok(json!(v))
                }
                ("POST", ["repos", o, n, "milestones"]) => {
                    let r = format!("{o}/{n}");
                    let list = s.milestones.entry(r).or_default();
                    let num = list.len() as u64 + 1;
                    list.push((num, body["title"].as_str().unwrap_or("").into()));
                    ok(json!({ "number": num }))
                }
                _ => status(404, &format!("no route {} {path}", req.method)),
            }
        }
    }
}

/// One issue's conversation through the voyage's GitHub client: the
/// conversation layer's channel (it reads the thread, decides and writes
/// at most one comment, marked as CoderHelm's).
pub struct IssueThread<'a> {
    g: &'a Github,
    owner: String,
    repo: String,
    number: u64,
}

impl IssueThread<'_> {
    fn base(&self) -> String {
        format!("/repos/{}/{}/issues", self.owner, self.repo)
    }
}

#[async_trait::async_trait]
impl crate::conversation::Channel for IssueThread<'_> {
    fn place(&self) -> crate::conversation::Place {
        crate::conversation::Place::github(&self.owner, &self.repo, self.number)
    }

    async fn read(&self) -> Result<crate::conversation::View, String> {
        let path = format!("{}/{}/comments?per_page=100", self.base(), self.number);
        let v = self
            .g
            .send("GET", &path, None)
            .await
            .map_err(|e| e.reason)?;
        Ok(crate::conversation_io::view_from_github(
            v.as_array().map(Vec::as_slice).unwrap_or_default(),
        ))
    }

    async fn create(&self, body: &str, meta: &crate::conversation::Meta) -> Result<String, String> {
        let path = format!("{}/{}/comments", self.base(), self.number);
        let body = json!({ "body": crate::conversation::with_marker(body, meta) });
        let v = self
            .g
            .send(
                "POST",
                &path,
                Some(crate::outbound_text::scrub_payload(&body)),
            )
            .await
            .map_err(|e| e.reason)?;
        Ok(comment_id(&v))
    }

    async fn edit(
        &self,
        id: &str,
        body: &str,
        meta: &crate::conversation::Meta,
    ) -> Result<String, String> {
        let path = format!("{}/comments/{id}", self.base());
        let body = json!({ "body": crate::conversation::with_marker(body, meta) });
        self.g
            .send(
                "PATCH",
                &path,
                Some(crate::outbound_text::scrub_payload(&body)),
            )
            .await
            .map_err(|e| e.reason)?;
        Ok(id.to_string())
    }
}

fn comment_id(v: &Value) -> String {
    match &v["id"] {
        Value::Number(n) => n.to_string(),
        Value::String(s) => s.clone(),
        _ => String::new(),
    }
}

#[cfg(test)]
mod tests {
    use super::fake::FakeGithub;
    use super::*;

    fn gh() -> (Arc<FakeGithub>, Github) {
        let f = Arc::new(FakeGithub::default());
        (f.clone(), Github::new(f, "tok"))
    }

    fn item(key: &str) -> Item {
        serde_json::from_value(json!({
            "id": "i1", "n": "1.1", "key": key, "milestone_id": "m1",
            "title": "Add the saved_addresses table", "repo": "acme/web"
        }))
        .unwrap()
    }

    #[test]
    fn requests_carry_the_token_and_api_version() {
        let (_, g) = gh();
        let r = g.request("POST", "/repos/acme/web/issues", Some(json!({})));
        assert_eq!(r.url, "https://api.github.com/repos/acme/web/issues");
        assert!(r
            .headers
            .contains(&("X-GitHub-Api-Version".into(), "2022-11-28".into())));
        assert!(r
            .headers
            .contains(&("Authorization".into(), "Bearer tok".into())));
        assert!(!format!("{r:?}").contains("tok"));
    }

    #[test]
    fn reasons_are_github_own_words() {
        let r = Resp {
            status: 422,
            body: json!({ "message": "Validation Failed", "errors": [{ "message": "title is too long" }] }),
            retry_after: None,
        };
        assert_eq!(reason(&r), "Validation Failed: title is too long");
        let r = Resp {
            status: 429,
            body: Value::Null,
            retry_after: Some(40),
        };
        assert_eq!(reason(&r), "rate limit, try again in 40 s.");
    }

    #[tokio::test]
    async fn issues_sub_issues_and_dependencies() {
        let (f, g) = gh();
        let parent = g
            .create_issue(&NewIssue {
                repo: "acme/web".into(),
                title: "Saved addresses".into(),
                ..Default::default()
            })
            .await
            .unwrap();
        let a = g
            .create_issue(&NewIssue {
                repo: "acme/api".into(),
                title: "Addresses API".into(),
                ..Default::default()
            })
            .await
            .unwrap();
        let b = g
            .create_issue(&NewIssue {
                repo: "acme/web".into(),
                title: "Pick an address".into(),
                ..Default::default()
            })
            .await
            .unwrap();
        g.add_sub_issue(&parent, a.id).await.unwrap();
        g.add_blocked_by(&b, a.id).await.unwrap();
        assert_eq!(a.key(), "acme/api#2");
        let s = f.0.lock().unwrap();
        assert_eq!(s.sub_issues, vec![("acme/web".into(), 1, a.id)]);
        assert_eq!(s.blocked_by, vec![("acme/web".into(), 3, a.id)]);
        assert!(s
            .calls
            .contains(&"POST /repos/acme/web/issues/1/sub_issues".to_string()));
        assert!(s
            .calls
            .contains(&"POST /repos/acme/web/issues/3/dependencies/blocked_by".to_string()));
    }

    #[tokio::test]
    async fn milestone_is_found_or_made_once() {
        let (_, g) = gh();
        assert_eq!(g.milestone("acme/web", "Checkout Q1").await.unwrap(), 1);
        assert_eq!(g.milestone("acme/web", "checkout  q1").await.unwrap(), 1);
    }

    #[tokio::test]
    async fn the_status_comment_is_one_comment_kept_up_to_date() {
        use crate::conversation::{speak, Say};
        let (f, g) = gh();
        let i = g
            .create_issue(&NewIssue {
                repo: "acme/web".into(),
                title: "x".into(),
                ..Default::default()
            })
            .await
            .unwrap();
        let t = g.thread("acme/web", i.number).unwrap();
        speak(
            &t,
            None,
            &Say::status("voyage", "Started on the checkout form."),
            1_000,
        )
        .await
        .unwrap();
        speak(
            &t,
            None,
            &Say::status("voyage", "The pull request is open for review."),
            2_000,
        )
        .await
        .unwrap();
        let s = f.0.lock().unwrap();
        assert_eq!(s.comments.len(), 1, "{:?}", s.comments);
        assert!(
            s.comments[0].3.contains("pull request is open"),
            "{:?}",
            s.comments
        );
    }

    #[tokio::test]
    async fn release_adds_the_trigger_label_once() {
        let (f, g) = gh();
        let i = g
            .create_issue(&NewIssue {
                repo: "acme/web".into(),
                title: "x".into(),
                ..Default::default()
            })
            .await
            .unwrap();
        let it = item(&i.key());
        assert_eq!(
            release_item(&g, &it, None, "coderhelm").await.unwrap(),
            Released::Labelled {
                key: "acme/web#1".into()
            }
        );
        assert_eq!(
            release_item(&g, &it, None, "").await.unwrap(),
            Released::AlreadyLabelled {
                key: "acme/web#1".into()
            }
        );
        assert_eq!(
            release_item(&g, &item("HELM-3"), None, "coderhelm")
                .await
                .unwrap(),
            Released::NoIssue
        );
        // With both trackers the item's key is the Jira one; the GitHub key is passed.
        assert_eq!(
            release_item(&g, &item("ACME-512"), Some("acme/web#1"), "coderhelm")
                .await
                .unwrap(),
            Released::AlreadyLabelled {
                key: "acme/web#1".into()
            }
        );
        let n =
            f.0.lock()
                .unwrap()
                .calls
                .iter()
                .filter(|c| c.ends_with("/labels"))
                .count();
        assert_eq!(n, 1);
    }

    #[tokio::test]
    async fn marker_finds_the_issue_a_crash_left_unrecorded() {
        let (_, g) = gh();
        let m = super::super::marker("v1", "i1", "github");
        g.create_issue(&NewIssue {
            repo: "acme/web".into(),
            title: "x".into(),
            body: format!("text\n\n<!-- {m} -->"),
            ..Default::default()
        })
        .await
        .unwrap();
        assert_eq!(
            g.find_marker("acme/web", &m)
                .await
                .unwrap()
                .map(|i| i.number),
            Some(1)
        );
        let other = super::super::marker("v1", "i2", "github");
        assert_eq!(g.find_marker("acme/web", &other).await.unwrap(), None);
    }
}
