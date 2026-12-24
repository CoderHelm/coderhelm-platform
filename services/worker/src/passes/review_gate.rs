//! Which review jobs may start, before any model work: one review of a pull
//! request at a time, never two of one commit, and a burst of triggers for
//! one pull request folded into one review of its newest commit.
//!
//! Before, each trigger was deduplicated only by its own key (a comment, a
//! label event, a push), so two triggers for the same commit seconds apart
//! both paid for a full review, and every push of a burst was reviewed in
//! turn. Now a job, before it is reviewed:
//!
//! 1. Never runs for a description edit: the description is read by the
//!    next review a push or a person's ask starts ([`decide`]).
//! 2. Never runs on CoderHelm's own pull request while the run that owns it
//!    is still active: the run's own review and proof cover it, and the run
//!    asks for one full review when it hands the pull request over, when
//!    the pull request is marked ready, or when it reaches the merge gate
//!    ([`OWN_RUN_REVIEWS`]).
//! 3. Takes the pull request's lease ([`running_sk`]). A lease held for the
//!    same commit means that commit is already being reviewed: the job
//!    ends, saying so. A lease held for another commit, or a review of the
//!    pull request started less than [`COLLAPSE_SECS`] ago, folds the job
//!    into one review queued for the end of that window ([`pending_sk`]),
//!    which reads the pull request's newest commit when it runs.
//!
//! The run's own review (`review_pr::TRIGGER_RUN`), its hand-off, a
//! reconcile that follows a reply, a review going on from its checkpoint and
//! a person's ask (which has its own wait, `review_policy::deferred_ask`)
//! are never folded: someone is waiting on each of them.

use async_trait::async_trait;

/// How long after a review of a pull request starts further triggers for
/// it wait, to be reviewed together at the newest commit.
pub const COLLAPSE_SECS: i64 = 600;

/// The shortest wait a folded review is queued with.
pub const MIN_COLLAPSE_DELAY_SECS: u64 = 60;

/// How long the pull request's lease lasts without being released: past a
/// review's budget plus the queue's visibility timeout, like the job claim.
pub const RUNNING_LEASE_SECS: u64 = 17 * 60;

/// How many times a folded review waits again for a review that is still
/// running; after the last it runs.
pub const MAX_COLLAPSE_HOPS: u32 = 3;

/// The dedup key prefix of a folded review (`collapsed#<hop>#<pr>`).
pub const COLLAPSED_PREFIX: &str = "collapsed#";

/// The triggers that review CoderHelm's own pull request while its run is
/// still active: the run's own review, its hand-off (also the ready gate's
/// ask), and the pull request marked ready for review.
pub const OWN_RUN_REVIEWS: &[&str] = &["run", "handoff", "ready_for_review"];

/// The lease one review of a pull request holds while it runs.
pub fn running_sk(owner: &str, name: &str, pr: u64) -> String {
    format!("REVIEWRUNNING#{owner}/{name}#{pr:06}")
}

/// The window opened when a review of a pull request starts.
pub fn window_sk(owner: &str, name: &str, pr: u64) -> String {
    format!("REVIEWWINDOW#{owner}/{name}#{pr:06}")
}

/// The one review queued for a pull request's folded triggers.
pub fn pending_sk(owner: &str, name: &str, pr: u64) -> String {
    format!("REVIEWPENDING#{owner}/{name}#{pr:06}")
}

/// Who holds a pull request's lease.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Holder {
    pub head: String,
    pub owner: String,
}

/// What taking the lease found.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Take {
    /// The lease is this job's now; `fresh` when it wasn't already.
    Taken { fresh: bool },
    /// Another job holds it.
    Held(Holder),
}

/// The store the gate's claims live in (DynamoDB in the worker, memory in
/// tests). Every method fails open: an error lets the review run.
#[async_trait]
pub trait GateStore: Send + Sync {
    /// Take `sk` for `owner` reviewing `head`, until `now + ttl`. A lease
    /// that expired, or one `owner` already holds, is taken.
    async fn take(
        &self,
        team: &str,
        sk: &str,
        head: &str,
        owner: &str,
        now: i64,
        ttl: u64,
    ) -> Result<Take, String>;
    /// Give `sk` up when `owner` holds it, or the holder reviews `head`
    /// (a review going on from its checkpoint ends the lease its first
    /// invocation took).
    async fn give_up(&self, team: &str, sk: &str, owner: &str, head: &str);
    /// Take a plain claim: true when won (or the write failed).
    async fn claim(&self, team: &str, sk: &str, now: i64, ttl: u64) -> bool;
    /// When the live claim `sk` was taken (epoch seconds).
    async fn claimed_at(&self, team: &str, sk: &str, now: i64) -> Option<i64>;
    /// Drop a plain claim.
    async fn release(&self, team: &str, sk: &str);
}

/// Why a job was not reviewed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Skip {
    /// A description edit: not a review trigger.
    DescriptionOnly,
    /// CoderHelm's own pull request while its run is active.
    OwnRunActive,
    /// The same commit is being reviewed by another job.
    SameHeadRunning { head: String },
    /// A review of the pull request's newest commit is already queued.
    Folded,
}

impl Skip {
    /// The reason recorded on the job and its check.
    pub fn reason(&self) -> String {
        match self {
            Skip::DescriptionOnly => "Not reviewed: an edit of the description alone doesn't \
                 start a review; the next review reads the description as it is then."
                .into(),
            Skip::OwnRunActive => "Not reviewed now: CoderHelm's run on this pull request is \
                 still active, and its own review and proof cover it. One full review runs when \
                 the run hands it over, when it is marked ready, or at the merge gate."
                .into(),
            Skip::SameHeadRunning { head } => format!(
                "Not reviewed again: a review of {} is already running; its verdict is the \
                 answer.",
                common::review_check::short(head)
            ),
            Skip::Folded => "Not reviewed separately: a review of this pull request's newest \
                 commit is already queued and covers this."
                .into(),
        }
    }
}

/// What the gate decided.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Admission {
    /// Review now. `leased`: this job holds the pull request's lease and
    /// gives it up when it ends.
    Run { leased: bool },
    /// Don't review; say why.
    Skip(Skip),
    /// Queue one review of the newest commit after `delay_secs` (this job
    /// won the pending claim), then end.
    Collapse { delay_secs: u64, hop: u32 },
}

/// One job as the gate sees it.
#[derive(Debug, Clone, Default)]
pub struct Job<'a> {
    pub team: &'a str,
    pub owner: &'a str,
    pub name: &'a str,
    pub pr: u64,
    pub head: &'a str,
    pub trigger: &'a str,
    pub dedup_key: &'a str,
    /// The job's own id (`LiveJob::id`).
    pub job_id: &'a str,
    /// A person asked (a question, a re-review ask, a reply).
    pub person_ask: bool,
    /// A review going on from its checkpoint.
    pub resuming: bool,
    /// The pull request is CoderHelm's own and its run is active.
    pub own_run_active: bool,
}

/// The hop of a folded review (0 for any other job).
pub fn collapsed_hop(dedup_key: &str) -> Option<u32> {
    let rest = dedup_key.strip_prefix(COLLAPSED_PREFIX)?;
    rest.split('#').next()?.parse().ok()
}

/// The dedup key of the folded review queued at `hop`.
pub fn collapsed_key(hop: u32, pr: u64, now: i64) -> String {
    format!("{COLLAPSED_PREFIX}{hop}#{pr}#{now}")
}

/// Pure: what a job is before any claim is looked at. `None`: the claims
/// decide.
pub fn decide(job: &Job<'_>) -> Option<Admission> {
    if job.trigger == common::review_description::TRIGGER {
        return Some(Admission::Skip(Skip::DescriptionOnly));
    }
    if job.own_run_active && !job.person_ask && !OWN_RUN_REVIEWS.contains(&job.trigger) {
        return Some(Admission::Skip(Skip::OwnRunActive));
    }
    if exempt(job) {
        return Some(Admission::Run { leased: false });
    }
    None
}

/// Jobs someone waits on: never folded or skipped for another review.
fn exempt(job: &Job<'_>) -> bool {
    job.person_ask
        || job.resuming
        || job.head.is_empty()
        || matches!(job.trigger, "run" | "handoff" | "reconcile")
}

/// Pure: how long a folded review waits: to the end of the window a review
/// opened at `window_started`, at least [`MIN_COLLAPSE_DELAY_SECS`].
pub fn collapse_delay(window_started: Option<i64>, now: i64) -> u64 {
    let left = window_started
        .map(|s| COLLAPSE_SECS - (now - s))
        .unwrap_or(0);
    (left.max(0) as u64).max(MIN_COLLAPSE_DELAY_SECS)
}

/// The gate: [`decide`], then the pull request's lease, its window and its
/// pending review.
pub async fn admit(store: &dyn GateStore, job: &Job<'_>, now: i64) -> Admission {
    if let Some(a) = decide(job) {
        return a;
    }
    let hop = collapsed_hop(job.dedup_key);
    let pending = pending_sk(job.owner, job.name, job.pr);
    // The folded review runs now: later triggers may queue the next one.
    if hop.is_some() {
        store.release(job.team, &pending).await;
    }
    let running = running_sk(job.owner, job.name, job.pr);
    let window = window_sk(job.owner, job.name, job.pr);
    let take = store
        .take(
            job.team,
            &running,
            job.head,
            job.job_id,
            now,
            RUNNING_LEASE_SECS,
        )
        .await;
    let pending_sk_ref: &str = &pending;
    let fold = |delay: u64, next_hop: u32| async move {
        if store
            .claim(job.team, pending_sk_ref, now, delay + RUNNING_LEASE_SECS)
            .await
        {
            Admission::Collapse {
                delay_secs: delay,
                hop: next_hop,
            }
        } else {
            Admission::Skip(Skip::Folded)
        }
    };
    match take {
        // The store couldn't answer: review (a duplicate beats a lost one).
        Err(_) => Admission::Run { leased: false },
        Ok(Take::Held(h)) if h.head == job.head => {
            Admission::Skip(Skip::SameHeadRunning { head: h.head })
        }
        Ok(Take::Held(_)) => match hop {
            Some(n) if n >= MAX_COLLAPSE_HOPS => Admission::Run { leased: false },
            Some(n) => fold(MIN_COLLAPSE_DELAY_SECS * 2, n + 1).await,
            None => {
                let started = store.claimed_at(job.team, &window, now).await;
                fold(collapse_delay(started, now), 1).await
            }
        },
        Ok(Take::Taken { fresh: false }) => Admission::Run { leased: true },
        Ok(Take::Taken { fresh: true }) => {
            if hop.is_none() {
                if let Some(started) = store.claimed_at(job.team, &window, now).await {
                    if now - started < COLLAPSE_SECS {
                        store.give_up(job.team, &running, job.job_id, "").await;
                        return fold(collapse_delay(Some(started), now), 1).await;
                    }
                }
            }
            store
                .claim(job.team, &window, now, COLLAPSE_SECS as u64)
                .await;
            Admission::Run { leased: true }
        }
    }
}

/// The folded review queued for a job: the newest commit, read when it runs.
/// It keeps the job's attempt count: a retry that folds is still that retry,
/// so a review that keeps failing reaches its last try. A push's own job
/// starts at none.
pub fn collapsed_message(
    msg: &crate::models::ReviewMessage,
    hop: u32,
    now: i64,
) -> crate::models::ReviewMessage {
    let mut next = msg.clone();
    next.head_sha = String::new();
    next.check_head = String::new();
    next.dedup_key = collapsed_key(hop, msg.pr_number, now);
    next.wait_secs = 0;
    next.review_checkpoint = None;
    next.ack = None;
    next
}

/// The gate's claims in the worker's settings table.
pub struct DynamoGate<'a> {
    pub dynamo: &'a aws_sdk_dynamodb::Client,
    pub table: &'a str,
}

#[async_trait]
impl GateStore for DynamoGate<'_> {
    async fn take(
        &self,
        team: &str,
        sk: &str,
        head: &str,
        owner: &str,
        now: i64,
        ttl: u64,
    ) -> Result<Take, String> {
        use aws_sdk_dynamodb::types::AttributeValue as A;
        let put = self
            .dynamo
            .put_item()
            .table_name(self.table)
            .item("pk", A::S(team.to_string()))
            .item("sk", A::S(sk.to_string()))
            .item("ttl", A::N((now + ttl as i64).to_string()))
            .item("head", A::S(head.to_string()))
            .item("owner", A::S(owner.to_string()))
            .item("claimed_at", A::S(chrono::Utc::now().to_rfc3339()))
            .condition_expression(format!(
                "{} OR #owner = :owner",
                common::claim::CLAIM_CONDITION
            ))
            .expression_attribute_names("#ttl", "ttl")
            .expression_attribute_names("#owner", "owner")
            .expression_attribute_values(":now", A::N(now.to_string()))
            .expression_attribute_values(":owner", A::S(owner.to_string()))
            .return_values_on_condition_check_failure(
                aws_sdk_dynamodb::types::ReturnValuesOnConditionCheckFailure::AllOld,
            )
            .return_values(aws_sdk_dynamodb::types::ReturnValue::AllOld)
            .send()
            .await;
        let s = |i: Option<&std::collections::HashMap<String, A>>, k: &str| {
            i.and_then(|i| i.get(k))
                .and_then(|v| v.as_s().ok())
                .cloned()
                .unwrap_or_default()
        };
        match put {
            Ok(out) => Ok(Take::Taken {
                fresh: s(out.attributes(), "owner") != owner,
            }),
            Err(e) => match e.as_service_error() {
                Some(aws_sdk_dynamodb::operation::put_item::PutItemError::ConditionalCheckFailedException(c)) => {
                    Ok(Take::Held(Holder {
                        head: s(c.item(), "head"),
                        owner: s(c.item(), "owner"),
                    }))
                }
                _ => Err(e.to_string()),
            },
        }
    }

    async fn give_up(&self, team: &str, sk: &str, owner: &str, head: &str) {
        use aws_sdk_dynamodb::types::AttributeValue as A;
        let mut del = self
            .dynamo
            .delete_item()
            .table_name(self.table)
            .key("pk", A::S(team.to_string()))
            .key("sk", A::S(sk.to_string()))
            .expression_attribute_names("#owner", "owner")
            .expression_attribute_values(":owner", A::S(owner.to_string()));
        del = if head.is_empty() {
            del.condition_expression("#owner = :owner")
        } else {
            del.condition_expression("#owner = :owner OR #head = :head")
                .expression_attribute_names("#head", "head")
                .expression_attribute_values(":head", A::S(head.to_string()))
        };
        let _ = del.send().await;
    }

    async fn claim(&self, team: &str, sk: &str, _now: i64, ttl: u64) -> bool {
        common::claim::claim(self.dynamo, self.table, team, sk, ttl)
            .await
            .won_or_failed_open()
    }

    async fn claimed_at(&self, team: &str, sk: &str, _now: i64) -> Option<i64> {
        common::claim::claimed_at(self.dynamo, self.table, team, sk)
            .await
            .and_then(|t| chrono::DateTime::parse_from_rfc3339(&t).ok())
            .map(|t| t.timestamp())
    }

    async fn release(&self, team: &str, sk: &str) {
        common::claim::release(self.dynamo, self.table, team, sk).await;
    }
}

/// The gate's claims in memory, for tests and replays.
#[cfg(test)]
#[derive(Default)]
pub struct MemoryGate {
    /// sk -> (ttl, claimed_at, head, owner)
    items: std::sync::Mutex<std::collections::HashMap<String, (i64, i64, String, String)>>,
}

#[cfg(test)]
#[async_trait]
impl GateStore for MemoryGate {
    async fn take(
        &self,
        _team: &str,
        sk: &str,
        head: &str,
        owner: &str,
        now: i64,
        ttl: u64,
    ) -> Result<Take, String> {
        let mut items = self.items.lock().unwrap();
        if let Some((until, _, h, o)) = items.get(sk) {
            if *until >= now && o != owner {
                return Ok(Take::Held(Holder {
                    head: h.clone(),
                    owner: o.clone(),
                }));
            }
        }
        let fresh = items.get(sk).is_none_or(|(_, _, _, o)| o != owner);
        items.insert(
            sk.to_string(),
            (now + ttl as i64, now, head.to_string(), owner.to_string()),
        );
        Ok(Take::Taken { fresh })
    }

    async fn give_up(&self, _team: &str, sk: &str, owner: &str, head: &str) {
        let mut items = self.items.lock().unwrap();
        if items
            .get(sk)
            .is_some_and(|(_, _, h, o)| o == owner || (!head.is_empty() && h == head))
        {
            items.remove(sk);
        }
    }

    async fn claim(&self, _team: &str, sk: &str, now: i64, ttl: u64) -> bool {
        let mut items = self.items.lock().unwrap();
        if items.get(sk).is_some_and(|(until, ..)| *until >= now) {
            return false;
        }
        items.insert(
            sk.to_string(),
            (now + ttl as i64, now, String::new(), String::new()),
        );
        true
    }

    async fn claimed_at(&self, _team: &str, sk: &str, now: i64) -> Option<i64> {
        let items = self.items.lock().unwrap();
        items
            .get(sk)
            .filter(|(until, ..)| *until >= now)
            .map(|(_, at, ..)| *at)
    }

    async fn release(&self, _team: &str, sk: &str) {
        self.items.lock().unwrap().remove(sk);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn job<'a>(trigger: &'a str, head: &'a str, id: &'a str) -> Job<'a> {
        Job {
            team: "t1",
            owner: "acme",
            name: "web",
            pr: 7,
            head,
            trigger,
            dedup_key: "",
            job_id: id,
            ..Default::default()
        }
    }

    const A: &str = "aaaaaaa1111111111111111111111111111111111";
    const B: &str = "bbbbbbb2222222222222222222222222222222222";

    #[tokio::test]
    async fn two_triggers_one_second_apart_on_one_head_make_one_review() {
        let store = MemoryGate::default();
        let first = admit(&store, &job("labeled", A, "job-1"), 1_000).await;
        let second = admit(&store, &job("synchronize", A, "job-2"), 1_001).await;
        assert_eq!(first, Admission::Run { leased: true });
        assert_eq!(
            second,
            Admission::Skip(Skip::SameHeadRunning { head: A.into() })
        );
    }

    #[tokio::test]
    async fn a_burst_of_pushes_folds_into_one_review_of_the_newest_head() {
        let store = MemoryGate::default();
        assert_eq!(
            admit(&store, &job("synchronize", A, "j1"), 1_000).await,
            Admission::Run { leased: true }
        );
        // B while A is still being reviewed: one review queued for the end
        // of the window, at the newest head.
        let b = admit(&store, &job("synchronize", B, "j2"), 1_120).await;
        assert_eq!(
            b,
            Admission::Collapse {
                delay_secs: 480,
                hop: 1
            }
        );
        // A third push: already covered by the queued one.
        let c = admit(&store, &job("synchronize", "ccc", "j3"), 1_180).await;
        assert_eq!(c, Admission::Skip(Skip::Folded));
        // A's review ends; a push inside the window still folds.
        store
            .give_up("t1", &running_sk("acme", "web", 7), "j1", A)
            .await;
        let d = admit(&store, &job("synchronize", "ddd", "j4"), 1_300).await;
        assert_eq!(d, Admission::Skip(Skip::Folded));
        // The queued review runs at the window's end and reviews.
        let mut folded = job("synchronize", "ddd", "j5");
        let key = collapsed_key(1, 7, 1_120);
        folded.dedup_key = &key;
        assert_eq!(
            admit(&store, &folded, 1_600).await,
            Admission::Run { leased: true }
        );
    }

    #[tokio::test]
    async fn after_the_window_a_push_is_reviewed_at_once() {
        let store = MemoryGate::default();
        admit(&store, &job("synchronize", A, "j1"), 1_000).await;
        store
            .give_up("t1", &running_sk("acme", "web", 7), "j1", A)
            .await;
        assert_eq!(
            admit(
                &store,
                &job("synchronize", B, "j2"),
                1_000 + COLLAPSE_SECS + 1
            )
            .await,
            Admission::Run { leased: true }
        );
    }

    #[tokio::test]
    async fn a_folded_review_waits_again_for_a_long_review_then_runs() {
        let store = MemoryGate::default();
        admit(&store, &job("synchronize", A, "j1"), 1_000).await;
        let mut folded = job("synchronize", B, "j2");
        let k1 = collapsed_key(1, 7, 1_000);
        folded.dedup_key = &k1;
        assert_eq!(
            admit(&store, &folded, 1_600).await,
            Admission::Collapse {
                delay_secs: 120,
                hop: 2
            }
        );
        let k3 = collapsed_key(MAX_COLLAPSE_HOPS, 7, 1_000);
        folded.dedup_key = &k3;
        assert_eq!(
            admit(&store, &folded, 1_900).await,
            Admission::Run { leased: false }
        );
    }

    #[tokio::test]
    async fn the_same_job_keeps_its_lease_for_a_second_pass() {
        let store = MemoryGate::default();
        admit(&store, &job("synchronize", A, "j1"), 1_000).await;
        assert_eq!(
            admit(&store, &job("synchronize", A, "j1"), 1_200).await,
            Admission::Run { leased: true }
        );
    }

    #[test]
    fn description_edits_and_own_active_runs_never_review() {
        assert_eq!(
            decide(&job("description", A, "j")),
            Some(Admission::Skip(Skip::DescriptionOnly))
        );
        let mut own = job("synchronize", A, "j");
        own.own_run_active = true;
        assert_eq!(decide(&own), Some(Admission::Skip(Skip::OwnRunActive)));
        for t in ["labeled", "opened", "sweep", "reopened"] {
            own.trigger = t;
            assert_eq!(decide(&own), Some(Admission::Skip(Skip::OwnRunActive)));
        }
        // Marked ready, the hand-off and the run's own review run.
        for t in OWN_RUN_REVIEWS {
            own.trigger = t;
            assert_ne!(decide(&own), Some(Admission::Skip(Skip::OwnRunActive)));
        }
        // A person's ask on it is answered.
        own.trigger = "synchronize";
        own.person_ask = true;
        assert_eq!(decide(&own), Some(Admission::Run { leased: false }));
    }

    #[test]
    fn jobs_someone_waits_on_are_never_folded() {
        for t in ["run", "handoff", "reconcile"] {
            assert_eq!(
                decide(&job(t, A, "j")),
                Some(Admission::Run { leased: false })
            );
        }
        let mut resuming = job("synchronize", A, "j");
        resuming.resuming = true;
        assert_eq!(decide(&resuming), Some(Admission::Run { leased: false }));
        assert_eq!(decide(&job("synchronize", A, "j")), None);
    }

    #[test]
    fn the_delay_runs_to_the_end_of_the_window() {
        assert_eq!(collapse_delay(Some(1_000), 1_100), 500);
        assert_eq!(collapse_delay(Some(1_000), 1_590), MIN_COLLAPSE_DELAY_SECS);
        assert_eq!(collapse_delay(None, 1_000), MIN_COLLAPSE_DELAY_SECS);
        assert_eq!(collapsed_hop(&collapsed_key(2, 7, 5)), Some(2));
        assert_eq!(collapsed_hop("head#abc"), None);
    }
}
