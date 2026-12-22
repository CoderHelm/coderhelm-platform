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

    /// Read before a push to the pull request's branch: the record (a stop
    /// holds from the moment it is written) and the head, which must still
    /// be the one the round read.
    pub async fn may_push(&self, live_head: &str) -> Result<(), Error> {
        let (care, _) = pr_care::load(
            &self.dynamo,
            &self.table,
            &self.team,
            &self.repo,
            self.number,
        )
        .await?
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
        self.same_head(live_head)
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
