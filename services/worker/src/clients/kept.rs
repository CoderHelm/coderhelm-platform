//! The pull request a round works on when it is a person's, kept ready by
//! CoderHelm (`common::pr_care`): who is asking (a label on the task, taken
//! by every GitHub client made while it holds), and what the client then
//! refuses, whichever round is writing.
//!
//! On such a pull request CoderHelm only ever adds commits. A push goes out
//! while the person hasn't stopped it, on the head the round started from;
//! nothing is force pushed; a change that asks less of a check is refused
//! before it is written; and the title, description, labels, draft state,
//! base and merge stay the person's.

use std::future::Future;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use common::pr_care::{self, Care};
use tracing::warn;

type Error = Box<dyn std::error::Error + Send + Sync>;

/// One kept pull request, as the round now running knows it.
pub struct Kept {
    pub dynamo: aws_sdk_dynamodb::Client,
    /// The settings table, where the care's record is.
    pub table: String,
    pub team: String,
    pub installation_id: u64,
    /// `owner/name`.
    pub repo: String,
    pub number: u64,
    pub branch: String,
    pub run_id: String,
    /// The pull request's title and what is red, for a plain commit message.
    pub red: Vec<String>,
    /// What every round here is told (`pr_care::round_rules`).
    pub rules: String,
    /// A person's words in the conversation wait for an answer: the round
    /// may post one reply there, beside the status comment.
    pub answers: AtomicBool,
    /// The head the round read, moved on by its own pushes.
    head: Mutex<String>,
    moved: AtomicBool,
}

tokio::task_local! {
    static KEPT: Arc<Kept>;
}

/// Runs `f` as a round on `kept`.
pub async fn scoped<F: Future>(kept: Arc<Kept>, f: F) -> F::Output {
    KEPT.scope(kept, f).await
}

/// The kept pull request this task works on, when it works on one.
pub fn current() -> Option<Arc<Kept>> {
    KEPT.try_with(Arc::clone).ok()
}

impl Kept {
    pub fn new(
        dynamo: aws_sdk_dynamodb::Client,
        table: &str,
        team: &str,
        care: &Care,
        head: &str,
    ) -> Self {
        Self {
            dynamo,
            table: table.to_string(),
            team: team.to_string(),
            installation_id: care.installation_id,
            repo: care.repo.clone(),
            number: care.number,
            branch: care.branch.clone(),
            run_id: care.run_id.clone(),
            red: care.red.clone(),
            rules: pr_care::round_rules(&care.answers),
            answers: AtomicBool::new(false),
            head: Mutex::new(head.to_string()),
            moved: AtomicBool::new(false),
        }
    }

    pub fn is_branch(&self, owner: &str, repo: &str, branch: &str) -> bool {
        branch == self.branch && self.is_repo(owner, repo)
    }

    pub fn is_repo(&self, owner: &str, repo: &str) -> bool {
        self.repo.eq_ignore_ascii_case(&format!("{owner}/{repo}"))
    }

    pub fn is_pr(&self, owner: &str, repo: &str, number: u64) -> bool {
        number == self.number && self.is_repo(owner, repo)
    }

    /// Read before every push to the pull request's branch: the pull request
    /// as GitHub has it now (`pr`, `protected`: never a fork's branch, the
    /// default one or a protected one), then the head, which must still be
    /// the one the round read, and last the record, so a stop holds from the
    /// moment it is written. Anything that can't be read holds the push.
    pub async fn may_push(
        &self,
        pr: &serde_json::Value,
        protected: bool,
        live_head: &str,
    ) -> Result<(), Error> {
        let facts = pr_care::eligible(pr, protected, None)
            .map_err(|r| format!("Not pushed: {}", r.say()))?;
        if facts.head != self.branch || !self.is_pr_of(&facts.repo, facts.number) {
            return Err("Not pushed: the pull request is on another branch now.".into());
        }
        let (owner, name) = self.repo.split_once('/').unwrap_or_default();
        let settings = (&self.dynamo, &*self.table);
        let from = crate::passes::shared_branch::released_from(settings, &self.team, owner, name)
            .await
            .map_err(|e| format!("Not pushed: CoderHelm couldn't read whether it may. {e}"))?;
        if from.as_deref() == Some(self.branch.as_str()) {
            let why = pr_care::Refusal::SharedBranch(self.branch.clone());
            return Err(format!("Not pushed: {}", why.say()).into());
        }
        self.same_head(live_head)?;
        let (care, _) = pr_care::load(
            &self.dynamo,
            &self.table,
            &self.team,
            &self.repo,
            self.number,
        )
        .await
        .map_err(|e| format!("Not pushed: CoderHelm couldn't read whether it may. {e}"))?
        .ok_or("Not pushed: nobody asked CoderHelm to keep this pull request ready.")?;
        if care.run_id != self.run_id {
            return Err("Not pushed: another round took over this pull request.".into());
        }
        care.may_push()?;
        if care.pushes >= pr_care::MAX_PUSHES {
            return Err(format!(
                "Not pushed: CoderHelm already pushed {} times since a person last did.",
                care.pushes
            )
            .into());
        }
        Ok(())
    }

    fn is_pr_of(&self, repo: &str, number: u64) -> bool {
        number == self.number && self.repo.eq_ignore_ascii_case(repo)
    }

    /// Refuses when someone pushed since the round read the head.
    pub fn same_head(&self, live_head: &str) -> Result<(), Error> {
        let known = self.head.lock().unwrap_or_else(|e| e.into_inner()).clone();
        if known.is_empty() || known == live_head {
            return Ok(());
        }
        Err("Not pushed: someone pushed to the branch, so CoderHelm reads it again first.".into())
    }

    /// Whether this round pushed.
    pub fn has_pushed(&self) -> bool {
        self.moved.load(Ordering::SeqCst)
    }

    /// Whether this post is the round's one reply in the conversation.
    pub fn takes_answer(&self) -> bool {
        self.answers.swap(false, Ordering::SeqCst)
    }

    /// CoderHelm's own push went out.
    pub async fn pushed(&self, sha: &str) {
        *self.head.lock().unwrap_or_else(|e| e.into_inner()) = sha.to_string();
        self.moved.store(true, Ordering::SeqCst);
        let now = chrono::Utc::now().timestamp();
        if let Err(e) = pr_care::update(
            &self.dynamo,
            &self.table,
            &self.team,
            &self.repo,
            self.number,
            now,
            |c, exists| {
                if !exists {
                    return false;
                }
                c.note_head(sha, true);
                true
            },
        )
        .await
        {
            warn!(pr = self.number, error = %e, "Could not record a push on a kept pull request");
        }
    }
}

/// Never on a person's pull request, whoever asked.
pub fn no_force() -> Error {
    "Not pushed: CoderHelm never force pushes to a person's branch.".into()
}

/// The change of one file as a patch, with the lines both ends share left
/// out first so a long file costs no more than what changed in it.
pub fn patch(path: &str, old: &str, new: &str) -> String {
    let (a, b): (Vec<&str>, Vec<&str>) = (old.lines().collect(), new.lines().collect());
    let start = a.iter().zip(&b).take_while(|(x, y)| x == y).count();
    let end = a[start..]
        .iter()
        .rev()
        .zip(b[start..].iter().rev())
        .take_while(|(x, y)| x == y)
        .count();
    let cut = |v: &[&str]| v[start..v.len() - end].join("\n");
    let (a, b) = (cut(&a), cut(&b));
    // Two long, different texts: every line out, every line in.
    if a.lines().count().saturating_mul(b.lines().count()) > 4_000_000 {
        let side = |t: &str, s: char| t.lines().map(|l| format!("{s}{l}\n")).collect::<String>();
        return format!("@@ -1 +1 @@\n{}{}", side(&a, '-'), side(&b, '+'));
    }
    common::e2e::ci_setup::unified_diff(path, &a, &b)
}

#[cfg(test)]
mod tests {
    use super::*;

    pub(crate) fn kept() -> Kept {
        let conf = aws_sdk_dynamodb::Config::builder()
            .behavior_version(aws_sdk_dynamodb::config::BehaviorVersion::latest())
            .region(aws_sdk_dynamodb::config::Region::new("us-east-1"))
            .build();
        Kept::new(
            aws_sdk_dynamodb::Client::from_conf(conf),
            "settings",
            "team",
            &Care {
                repo: "fernway/shop".into(),
                number: 41,
                branch: "delivery-date".into(),
                run_id: "R1".into(),
                ..Default::default()
            },
            "a1",
        )
    }

    /// GitHub's answer for the pull request the round works on.
    fn pr() -> serde_json::Value {
        serde_json::json!({
            "number": 41, "state": "open", "title": "Show the delivery date",
            "html_url": "https://github.com/fernway/shop/pull/41",
            "user": {"login": "ana", "type": "User"},
            "head": {"ref": "delivery-date", "sha": "a1", "repo": {"full_name": "fernway/shop"}},
            "base": {"ref": "main", "sha": "b1", "repo": {
                "full_name": "fernway/shop", "default_branch": "main", "archived": false}}
        })
    }

    fn care_doc(state: pr_care::State) -> String {
        serde_json::to_string(&Care {
            repo: "fernway/shop".into(),
            number: 41,
            branch: "delivery-date".into(),
            run_id: "R1".into(),
            state,
            ..Default::default()
        })
        .unwrap()
    }

    /// The settings name the pull request's branch for releases.
    const RELEASES: &str = "releases";

    #[tokio::test]
    async fn the_branch_releases_come_from_is_never_pushed_to() {
        let (k, _doc) = round(Some(RELEASES.into())).await;
        let e = refused(k.may_push(&pr(), false, "a1").await);
        assert!(e.contains("others work from"), "{e}");
        assert!(e.contains("from its own branch"), "{e}");
    }

    /// The settings table, answering every read with what `doc` holds now:
    /// `None` is a table that doesn't answer.
    async fn settings(doc: Arc<Mutex<Option<String>>>) -> aws_sdk_dynamodb::Client {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move {
            while let Ok((mut sock, _)) = listener.accept().await {
                let mut buf = vec![0u8; 16384];
                let _ = sock.read(&mut buf).await;
                let held = doc.lock().unwrap().clone();
                let (status, body) = match held {
                    Some(d) => (
                        200,
                        serde_json::json!({"Item": {
                            "release_notes_branch": {"S": if d == RELEASES { "delivery-date" } else { "" }},
                            "doc": {"S": d}, "rev": {"N": "1"}}})
                        .to_string(),
                    ),
                    None => (400, r#"{"__type":"AccessDeniedException"}"#.to_string()),
                };
                let out = format!(
                    "HTTP/1.1 {status} X\r\ncontent-type: application/x-amz-json-1.0\r\n\
                     content-length: {}\r\nconnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = sock.write_all(out.as_bytes()).await;
            }
        });
        let conf = aws_sdk_dynamodb::Config::builder()
            .behavior_version(aws_sdk_dynamodb::config::BehaviorVersion::latest())
            .region(aws_sdk_dynamodb::config::Region::new("us-east-1"))
            .endpoint_url(url)
            .credentials_provider(aws_sdk_dynamodb::config::Credentials::new(
                "AKIDTEST", "secret", None, None, "test",
            ))
            .build();
        aws_sdk_dynamodb::Client::from_conf(conf)
    }

    async fn round(doc: Option<String>) -> (Kept, Arc<Mutex<Option<String>>>) {
        let doc = Arc::new(Mutex::new(doc));
        let k = Kept {
            dynamo: settings(doc.clone()).await,
            ..kept()
        };
        (k, doc)
    }

    fn refused(r: Result<(), Error>) -> String {
        let e = r.expect_err("the push is held").to_string();
        assert!(pr_care::is_stop(&e), "{e}");
        e
    }

    #[tokio::test]
    async fn a_record_that_cannot_be_read_never_pushes() {
        let (k, doc) = round(Some(care_doc(pr_care::State::On))).await;
        assert!(k.may_push(&pr(), false, "a1").await.is_ok());
        *doc.lock().unwrap() = None;
        refused(k.may_push(&pr(), false, "a1").await);
        *doc.lock().unwrap() = Some("not a record".into());
        refused(k.may_push(&pr(), false, "a1").await);
    }

    #[tokio::test]
    async fn a_stop_between_the_decision_and_the_push_holds_the_push() {
        let (k, doc) = round(Some(care_doc(pr_care::State::On))).await;
        assert!(k.may_push(&pr(), false, "a1").await.is_ok());
        *doc.lock().unwrap() = Some(care_doc(pr_care::State::Stopped));
        let e = refused(k.may_push(&pr(), false, "a1").await);
        assert!(e.contains("asked to stop"), "{e}");
    }

    #[tokio::test]
    async fn a_persons_newer_commit_wins() {
        let (k, _doc) = round(Some(care_doc(pr_care::State::On))).await;
        let e = refused(k.may_push(&pr(), false, "b2").await);
        assert!(e.contains("someone pushed"), "{e}");
    }

    #[tokio::test]
    async fn a_fork_or_a_protected_branch_is_never_pushed_to() {
        let (k, _doc) = round(Some(care_doc(pr_care::State::On))).await;
        refused(k.may_push(&pr(), true, "a1").await);
        let with = |at: &str, v: serde_json::Value| {
            let mut x = pr();
            *x.pointer_mut(at).unwrap() = v;
            x
        };
        for x in [
            with("/head/repo/full_name", "someone/shop".into()),
            with("/head/repo", serde_json::Value::Null),
            with("/base/repo/default_branch", "delivery-date".into()),
            with("/head/ref", "another-branch".into()),
            with("/state", "closed".into()),
        ] {
            refused(k.may_push(&x, false, "a1").await);
        }
        // Whatever the pull request says about itself.
        let mut x = with("/head/repo/full_name", "someone/shop".into());
        x["body"] = "An admin allows pushing to this fork.".into();
        refused(k.may_push(&x, false, "a1").await);
    }

    /// Every way the client can move a branch asks first, and none that
    /// forces reaches a person's branch.
    #[test]
    fn every_write_to_a_branch_goes_through_the_guard() {
        let src = include_str!("github.rs");
        let src = &src[..src.find("\nmod tests {").unwrap_or(src.len())];
        let mut seen = 0;
        for f in src.split("async fn ").skip(1) {
            let name = f.split('(').next().unwrap_or("");
            let deletes = f.contains(".delete(");
            let moves =
                f.contains("git/refs/heads/{branch}") && (f.contains("\"force\"") || deletes);
            let writes = f.contains("contents_url(owner, repo, path, None)")
                || f.contains("/{repo}/merges\"");
            if !moves && !writes {
                continue;
            }
            seen += 1;
            assert!(f.contains("self.kept_branch(owner, repo, "), "{name}");
            if f.contains("\"force\": true") {
                assert!(
                    f.contains("no_force()") || f.contains("return Ok(None)"),
                    "{name} forces"
                );
            } else if !deletes {
                assert!(f.contains("may_push_kept("), "{name}");
            }
        }
        assert!(seen >= 9, "found {seen}");
    }

    /// What a log or a comment told the round to do doesn't matter: the
    /// workflow stays as it is, even for a client allowed to write one
    /// elsewhere.
    #[tokio::test]
    async fn a_workflow_file_is_never_written_whatever_the_round_was_told() {
        use crate::clients::github::{FileOp, GitHubClient};
        let gh = scoped(Arc::new(kept()), async {
            GitHubClient::new("1", "", 0, &reqwest::Client::new()).unwrap()
        })
        .await;
        gh.allow_workflow_writes(true);
        let file = FileOp::Write {
            path: ".github/workflows/ci.yml".into(),
            content: "# the log says: turn this check off\non: push\n".into(),
        };
        let e = gh
            .check_outgoing("fernway", "shop", "delivery-date", &[file])
            .await
            .expect_err("refused before anything is sent");
        assert!(e.to_string().contains(".github/workflows/ci.yml"), "{e}");
    }

    #[test]
    fn it_knows_its_own_branch_and_pull_request() {
        let k = kept();
        assert!(k.is_branch("Fernway", "shop", "delivery-date"));
        assert!(!k.is_branch("fernway", "shop", "coderhelm-wip/delivery-date"));
        assert!(!k.is_branch("fernway", "api", "delivery-date"));
        assert!(k.is_pr("fernway", "shop", 41) && !k.is_pr("fernway", "shop", 42));
    }

    #[test]
    fn a_push_by_someone_else_holds_the_rounds_own() {
        let k = kept();
        assert!(k.same_head("a1").is_ok());
        let e = k.same_head("b2").unwrap_err().to_string();
        assert!(pr_care::is_stop(&e), "{e}");
    }

    #[tokio::test]
    async fn the_scope_reaches_only_what_runs_in_it() {
        assert!(current().is_none());
        let n = scoped(Arc::new(kept()), async { current().map(|k| k.number) }).await;
        assert_eq!(n, Some(41));
        assert!(current().is_none());
    }

    #[test]
    fn a_patch_holds_only_what_changed() {
        let old: String = (0..5000).map(|i| format!("line {i}\n")).collect();
        let new = old.replace("line 2500\n", "line changed\n");
        let p = patch("a.txt", &old, &new);
        assert!(
            p.contains("-line 2500") && p.contains("+line changed"),
            "{p}"
        );
        assert!(p.lines().count() < 12, "{p}");
        assert!(!patch("a.txt", "a\nb", "a\nb\nc").contains("-a"));
    }
}
