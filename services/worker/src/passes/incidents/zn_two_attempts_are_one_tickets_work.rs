//! zn. Two attempts at a risky ticket were decided and priced, and nothing
//! ever started the second one. Left as it was, the first way to finish it
//! is the way the one-run-per-ticket guard already reads two runs on one
//! ticket: the second attempt is a duplicate to drop, or, worse, it finds the
//! first attempt's open pull request, "continues" on it, and the two become
//! one branch with two budgets. The same ticket would also hear from two
//! runs, and two pull requests would both leave draft.
//!
//! Guarantee: a pair is one ticket's work. The second attempt starts as its
//! own run on its own branch with its own half of the budget and a different
//! strategy, and the guards admit it exactly once; a third attempt is never
//! started. Both pull requests are drafts labelled as attempts and only the
//! kept one is marked ready. Once both have settled CI (or hit their limits,
//! or the pair times out) the one CI and people prefer is kept, the other is
//! closed with one short line, its branch is deleted and its run ends as a
//! sibling-lost handback that counts against no strategy. If one attempt
//! stops the other goes on alone; if both stop the ticket hears one outcome.
//! The ticket gets one comment, never two. An admin's off switch stops new
//! pairs and never one in flight. Nothing passes the earned budget, the
//! caps or token-watch's ceiling.

use crate::passes::two_attempts::{begin, select, Began, Facts, Settlement, World};
use common::one_run::{self, Claim, Holder};
use common::rewards::attempts::{AttemptSettings, Ci, Why};
use common::rewards::earned::{Caps, Stats};
use common::two_attempts::{
    self as ta, Link, Outcome, PairRecord, PairState, SideView, Step, SECOND_SUFFIX,
};
use std::collections::HashMap;
use std::sync::Mutex;

fn src(name: &str) -> String {
    let p = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
    std::fs::read_to_string(p.join(name)).unwrap_or_default()
}

fn record(n: usize, value: f64, cost: f64) -> Stats {
    let mut s = Stats::default();
    for i in 0..n {
        s.add(value + if i % 2 == 0 { 0.1 } else { -0.1 }, cost, false);
    }
    s
}

fn open_caps() -> Caps {
    Caps {
        lifetime_left: Some(4_000_000),
        daily_left: Some(2_000_000),
        feature_ceiling: None,
    }
}

/// Everything the pair did to the outside world, in one place.
#[derive(Default)]
struct State {
    pairs: Vec<PairRecord>,
    spawned: Vec<(String, Link)>,
    refuse_spawn: bool,
    rebudgeted: Vec<(String, Link)>,
    views: HashMap<String, SideView>,
    judged: usize,
    judge_says: Option<usize>,
    settled: Vec<Settlement>,
    closed: Vec<(u64, String)>,
    ended: Vec<(String, u64)>,
    kept: Vec<(u64, String)>,
    said: Vec<String>,
    reasons: HashMap<String, String>,
}

#[derive(Default)]
struct Fake(Mutex<State>);

impl Fake {
    fn set(&self, run: &str, status: &str, pr: u64, ci: Ci) {
        let mut v = SideView::blank(run);
        v.status = status.into();
        v.pr = pr;
        v.ci = ci;
        v.branch = format!("coderhelm/abc-1-{run}");
        v.cost_usd = 1.0;
        self.0.lock().unwrap().views.insert(run.into(), v);
    }
}

impl World for Fake {
    async fn create_pair(&self, rec: &PairRecord) -> bool {
        let mut s = self.0.lock().unwrap();
        if s.pairs
            .iter()
            .any(|p| p.key == rec.key && p.state == PairState::Open)
        {
            return false;
        }
        s.pairs.push(rec.clone());
        true
    }
    async fn spawn_second(&self, rec: &PairRecord, link: &Link) -> bool {
        let mut s = self.0.lock().unwrap();
        if s.refuse_spawn {
            return false;
        }
        s.spawned.push((rec.second.clone(), link.clone()));
        true
    }
    async fn drop_pair(&self, rec: &PairRecord) {
        self.0.lock().unwrap().pairs.retain(|p| p.key != rec.key);
    }
    async fn rebudget_first(&self, rec: &PairRecord, link: &Link) {
        self.0
            .lock()
            .unwrap()
            .rebudgeted
            .push((rec.first.clone(), link.clone()));
    }
    async fn view(&self, run_id: &str) -> SideView {
        self.0
            .lock()
            .unwrap()
            .views
            .get(run_id)
            .cloned()
            .unwrap_or_else(|| SideView::blank(run_id))
    }
    async fn changes(&self, side: &SideView) -> String {
        format!("+let {} = 1;", side.run_id)
    }
    async fn judge(&self, _a: &str, _b: &str) -> Option<usize> {
        let mut s = self.0.lock().unwrap();
        s.judged += 1;
        s.judge_says
    }
    async fn settle(&self, rec: &PairRecord, st: &Settlement) -> bool {
        let mut s = self.0.lock().unwrap();
        let Some(p) = s
            .pairs
            .iter_mut()
            .find(|p| p.key == rec.key && p.state == PairState::Open)
        else {
            return false;
        };
        p.state = PairState::Settled;
        p.outcome = Some(st.outcome);
        p.speaker = st.speaker.clone();
        p.winner = if st.outcome == Outcome::BothFailed {
            String::new()
        } else {
            st.speaker.clone()
        };
        p.prs = st.prs;
        s.settled.push(st.clone());
        true
    }
    async fn close_loser(&self, _rec: &PairRecord, loser: &SideView, line: &str) {
        self.0
            .lock()
            .unwrap()
            .closed
            .push((loser.pr, line.to_string()));
    }
    async fn end_run(&self, _rec: &PairRecord, run: &SideView, kept: Option<&SideView>) {
        self.0
            .lock()
            .unwrap()
            .ended
            .push((run.run_id.clone(), kept.map_or(0, |k| k.pr)));
    }
    async fn keep_winner(&self, _rec: &PairRecord, winner: &SideView, note: &str) {
        self.0
            .lock()
            .unwrap()
            .kept
            .push((winner.pr, note.to_string()));
    }
    async fn reason_of(&self, run_id: &str) -> String {
        self.0
            .lock()
            .unwrap()
            .reasons
            .get(run_id)
            .cloned()
            .unwrap_or_default()
    }
    async fn say(&self, _rec: &PairRecord, text: &str) {
        self.0.lock().unwrap().said.push(text.to_string());
    }
}

fn pair(key: &str) -> PairRecord {
    PairRecord::new(
        "team",
        key,
        "ABC-1",
        "acme/web",
        "r1",
        "r2",
        0,
        "2026-12-09T12:00:00Z",
    )
}

async fn started(w: &Fake, earned: u64, settings: AttemptSettings) -> (Began, PairRecord) {
    let (light, strong) = (record(30, 1.0, 1.0), record(30, 1.0, 12.0));
    let caps = open_caps();
    let f = Facts {
        settings,
        work: "complex",
        lighter: &light,
        stronger: &strong,
        earned_tokens: earned,
        caps: &caps,
    };
    let rec = pair("ticket:ABC-1");
    (begin(w, &f, rec.clone()).await, rec)
}

/// The settled pair as the record holds it, for the guards.
fn settled(w: &Fake) -> PairRecord {
    w.0.lock().unwrap().pairs[0].clone()
}

#[tokio::test]
async fn the_pipeline_with_two_attempts_end_to_end() {
    let w = Fake::default();
    let (began, rec) = started(&w, 900_000, AttemptSettings::default()).await;
    assert_eq!(
        began,
        Began::Paired {
            each_tokens: 450_000
        }
    );
    {
        let s = w.0.lock().unwrap();
        // The second attempt is its own run, linked to the first, with the
        // pair's half; the first keeps the other half.
        assert_eq!(s.spawned.len(), 1);
        let (run, link) = &s.spawned[0];
        assert_eq!(
            (run.as_str(), link.attempt, link.parent.as_str()),
            ("r2", 2, "r1")
        );
        assert_eq!(link.each_tokens, 450_000);
        assert_eq!(s.rebudgeted[0].1.attempt, 1);
        assert_eq!(s.rebudgeted[0].1.each_tokens, 450_000);
        assert!(link.each_tokens * 2 <= 900_000);
    }
    // While the pair is open, both are quiet and neither is ready.
    let open = settled(&w);
    assert!(open.muted("r1") && open.muted("r2"));
    assert!(open.holds_ready("r1") && open.holds_ready("r2"));

    // Both open draft pull requests; the first's checks pass, the second's fail.
    w.set("r1", "awaiting_ci", 11, Ci::Passed);
    w.set("r2", "completed", 12, Ci::Failed);
    let step = select(&w, &rec, 600).await;
    assert_eq!(
        step,
        Step::Select {
            winner: 0,
            why: Why::Ci
        }
    );
    {
        let s = w.0.lock().unwrap();
        // The loser: one short line, closed, its run handed back.
        assert_eq!(s.closed.len(), 1);
        assert_eq!(s.closed[0].0, 12);
        assert!(s.closed[0].1.starts_with("Closed: the other attempt (#11)"));
        assert_eq!(s.ended, vec![("r2".to_string(), 11)]);
        // The winner goes on through the normal ready decision.
        assert_eq!(s.kept.len(), 1);
        assert_eq!(s.kept[0].0, 11);
        // One comment on the ticket, never two.
        assert_eq!(s.said.len(), 1);
        assert!(s.said[0].contains("#11") && s.said[0].contains("#12"));
        // The judge is never asked when CI tells them apart.
        assert_eq!(s.judged, 0);
    }
    let done = settled(&w);
    assert_eq!(done.outcome, Some(Outcome::Picked));
    assert!(!done.holds_ready("r1") && done.holds_ready("r2"));
    assert!(!done.muted("r1") && done.muted("r2"));
    // A repeated wake settles nothing twice.
    assert_eq!(select(&w, &rec, 700).await, Step::Wait);
    let s = w.0.lock().unwrap();
    assert_eq!((s.closed.len(), s.said.len(), s.kept.len()), (1, 1, 1));
}

#[tokio::test]
async fn the_judge_only_breaks_a_tie_ci_cannot_and_a_tie_after_it_goes_to_the_cheaper() {
    let w = Fake::default();
    let (_, rec) = started(&w, 900_000, AttemptSettings::default()).await;
    w.set("r1", "completed", 11, Ci::Passed);
    w.set("r2", "completed", 12, Ci::Passed);
    w.0.lock().unwrap().judge_says = Some(1);
    assert_eq!(
        select(&w, &rec, 60).await,
        Step::Select {
            winner: 1,
            why: Why::Judge
        }
    );
    {
        let s = w.0.lock().unwrap();
        assert_eq!(s.judged, 1);
        assert!(s.closed[0].1.contains("(#12)"));
    }

    let w = Fake::default();
    let (_, rec) = started(&w, 900_000, AttemptSettings::default()).await;
    w.set("r1", "completed", 11, Ci::Passed);
    w.set("r2", "completed", 12, Ci::Passed);
    w.0.lock().unwrap().views.get_mut("r1").unwrap().cost_usd = 3.0;
    // No judge answer: the cheaper attempt.
    assert_eq!(
        select(&w, &rec, 60).await,
        Step::Select {
            winner: 1,
            why: Why::Cheaper
        }
    );
}

#[tokio::test]
async fn one_attempt_failing_leaves_the_other_to_go_on_alone() {
    let w = Fake::default();
    let (_, rec) = started(&w, 900_000, AttemptSettings::default()).await;
    w.set("r1", "running", 0, Ci::Pending);
    w.set("r2", "failed", 0, Ci::Pending);
    assert_eq!(select(&w, &rec, 300).await, Step::Alone { winner: 0 });
    let s = w.0.lock().unwrap();
    // Nothing to close, nothing ended twice, no pull request to keep yet.
    assert!(s.closed.is_empty() && s.ended.is_empty() && s.kept.is_empty());
    assert_eq!(s.said.len(), 1);
    drop(s);
    let done = settled(&w);
    assert_eq!(done.outcome, Some(Outcome::Alone));
    // The survivor speaks and may be marked ready; the failed one is quiet.
    assert!(!done.muted("r1") && done.muted("r2"));
    assert!(!done.holds_ready("r1"));
}

#[tokio::test]
async fn one_attempt_that_stopped_after_its_pull_request_loses_to_the_other_alone() {
    let w = Fake::default();
    let (_, rec) = started(&w, 900_000, AttemptSettings::default()).await;
    // The first's pull request exists; the second stops with nothing.
    w.set("r1", "awaiting_ci", 11, Ci::Pending);
    w.set("r2", "cancelled", 0, Ci::Pending);
    assert_eq!(select(&w, &rec, 300).await, Step::Alone { winner: 0 });
    let s = w.0.lock().unwrap();
    assert_eq!(s.kept.len(), 1);
    assert!(s.said[0].contains("#11"));
}

#[tokio::test]
async fn both_failing_hands_back_as_one_ticket_outcome() {
    let w = Fake::default();
    let (_, rec) = started(&w, 900_000, AttemptSettings::default()).await;
    w.set("r1", "failed", 0, Ci::Pending);
    w.set("r2", "needs_input", 0, Ci::Pending);
    {
        let mut s = w.0.lock().unwrap();
        s.reasons.insert(
            "r1".into(),
            "The first stopped: its checks stayed red.".into(),
        );
        s.reasons.insert(
            "r2".into(),
            "The second stopped: it needs an answer.".into(),
        );
    }
    assert_eq!(select(&w, &rec, 300).await, Step::BothFailed);
    let s = w.0.lock().unwrap();
    assert_eq!(s.said.len(), 1, "one comment for the ticket, never two");
    assert!(s.said[0].contains("neither attempt") && s.said[0].contains("stayed red"));
    assert!(s.closed.is_empty() && s.kept.is_empty());
    drop(s);
    let done = settled(&w);
    assert_eq!(done.outcome, Some(Outcome::BothFailed));
    // The first run speaks for the ticket afterwards.
    assert!(!done.muted("r1") && done.muted("r2"));
}

#[tokio::test]
async fn the_off_switch_stops_new_pairs_and_an_in_flight_pair_finishes() {
    let w = Fake::default();
    let (began, rec) = started(&w, 900_000, AttemptSettings::default()).await;
    assert!(matches!(began, Began::Paired { .. }));
    // An admin turns it off mid-flight.
    let off = AttemptSettings { off: true };
    let other = Fake::default();
    let (began, _) = started(&other, 900_000, off).await;
    assert_eq!(
        began,
        Began::Single("an admin turned two attempts off".into())
    );
    assert!(other.0.lock().unwrap().spawned.is_empty());
    // The pair already running still admits its second attempt, selects
    // and settles: the selection never reads the switch.
    let open = settled(&w);
    assert!(ta::admits(
        Some(&Link::second("r1", 450_000, "ticket:ABC-1")),
        "r1",
        Some(&open),
        "r2"
    ));
    w.set("r1", "completed", 11, Ci::Failed);
    w.set("r2", "completed", 12, Ci::Passed);
    assert_eq!(
        select(&w, &rec, 60).await,
        Step::Select {
            winner: 1,
            why: Why::Ci
        }
    );
    assert_eq!(settled(&w).outcome, Some(Outcome::Picked));
}

#[tokio::test]
async fn a_second_attempt_that_cannot_start_leaves_one_attempt_and_no_pair() {
    let w = Fake::default();
    w.0.lock().unwrap().refuse_spawn = true;
    let (began, _) = started(&w, 900_000, AttemptSettings::default()).await;
    assert_eq!(
        began,
        Began::Single("the second attempt could not be started".into())
    );
    let s = w.0.lock().unwrap();
    assert!(s.pairs.is_empty(), "no half pair is left");
    assert!(s.rebudgeted.is_empty(), "the first keeps its whole budget");
}

#[tokio::test]
async fn a_ticket_is_never_given_a_second_pair_or_a_third_attempt() {
    let w = Fake::default();
    let (began, _) = started(&w, 900_000, AttemptSettings::default()).await;
    assert!(matches!(began, Began::Paired { .. }));
    // The same ticket again while its pair is open: one attempt, nothing sent.
    let (again, _) = started(&w, 900_000, AttemptSettings::default()).await;
    assert_eq!(
        again,
        Began::Single("a pair is already open for this ticket".into())
    );
    assert_eq!(w.0.lock().unwrap().spawned.len(), 1);
    // A third run is never admitted as the second.
    let open = settled(&w);
    let link = Link::second("r1", 450_000, "ticket:ABC-1");
    assert!(!ta::admits(Some(&link), "r1", Some(&open), "r3"));
    assert!(!PairRecord::may_start(Some(&open)));
}

#[test]
fn the_one_run_guards_never_cancel_the_sibling() {
    // The old guard: the second run finds the first live and is dropped.
    let live = Holder {
        run_id: "r1".into(),
        status: Some("running".into()),
        idle_hours: 0,
        claim_secs: 30,
        person: None,
    };
    assert_eq!(one_run::decide("r2", Some(&live)), Claim::Held("r1".into()));
    // The pair's second attempt does not take that path: it is admitted by
    // the pair record naming it, beside the live holder.
    let mut p = pair("ticket:ABC-1");
    p.each_tokens = 450_000;
    let link = Link::second("r1", 450_000, "ticket:ABC-1");
    assert!(ta::admits(Some(&link), &live.run_id, Some(&p), "r2"));
    // And a run that only claims to be a sibling, for a ticket with no pair
    // or another holder, is the ordinary duplicate.
    assert!(!ta::admits(Some(&link), &live.run_id, None, "r2"));
    assert!(!ta::admits(Some(&link), "rX", Some(&p), "r2"));
    // The pipeline asks that question before it asks the claim.
    let m = src("passes/mod.rs");
    assert!(m.contains("two_attempts::admit(state, &msg, &run_id)"));
    // The records two attempts are read from are kept per kind of work: the
    // run notes its kind once triage has read it.
    assert!(m.contains("earned::note_work(state, &msg.team_id, run_id"));
    assert!(m.contains(
        "!is_continuation && !second_attempt {\n        if let Some(live) = run_already_on("
    ));
}

#[test]
fn each_attempt_has_its_own_branch_and_never_the_others_pull_request() {
    let conv = common::git_conventions::GitConventions::default();
    let tokens = common::git_conventions::Tokens::new("ABC-1", "ABC-1", "Fix the export");
    let [a, b] = ta::pair_branches(&conv, &tokens, "");
    assert_eq!(
        (a.as_str(), b.as_str()),
        ("coderhelm/abc-1", "coderhelm/abc-1-a2")
    );
    assert!(b.ends_with(SECOND_SUFFIX));
    let (l1, l2) = (Link::first("r1", 1, "k"), Link::second("r1", 1, "k"));
    assert!(ta::is_pair_branch(&b, &conv, &tokens, "", Some(&l1)));
    assert!(ta::is_pair_branch(&a, &conv, &tokens, "", Some(&l2)));
    assert!(!ta::is_pair_branch(&a, &conv, &tokens, "", Some(&l1)));
    // The branch the run resolves, the history it reads and the duplicate
    // check all know the pair.
    let m = src("passes/mod.rs");
    assert!(m.contains("common::two_attempts::suffix_for(attempt, suffix)"));
    assert!(m.contains("common::two_attempts::is_pair_branch(&p.branch"));
    assert!(m.contains("!siblings.iter().any(|s| s == head)"));
    // And the strategies differ: the first is the lighter model's, the
    // second a prompt arm that is not the standard one.
    let arms = ["standard", "read_first", "smallest_change"];
    assert_ne!(ta::second_arm(&arms, &[], "standard"), "standard");
}

#[test]
fn nothing_passes_the_earned_budget_the_caps_or_the_ceiling() {
    let tight = Caps {
        lifetime_left: Some(900_000),
        daily_left: Some(600_000),
        feature_ceiling: Some(500_000),
    };
    for earned in (0..=60).map(|i| i * 50_000u64) {
        for caps in [open_caps(), tight] {
            let (light, strong) = (record(30, 1.0, 1.0), record(30, 1.0, 12.0));
            let d = common::rewards::attempts::decide(
                &AttemptSettings::default(),
                "complex",
                &light,
                &strong,
                earned,
                &caps,
            );
            if let common::rewards::attempts::Decision::Two { each_tokens } = d {
                assert!(each_tokens * 2 <= earned, "{earned}");
                assert!(each_tokens * 2 <= caps.lowest().unwrap_or(u64::MAX));
                // What an attempt may spend when it starts is never more than
                // its half, even if the caps moved or its own pick is larger.
                let link = Link::second("r1", each_tokens, "k");
                for picked in [0, each_tokens / 2, each_tokens, each_tokens * 3] {
                    let b = ta::attempt_budget(&link, picked, caps.lowest());
                    assert!(b <= each_tokens);
                    assert!(b * 2 <= caps.lowest().unwrap_or(u64::MAX));
                }
            }
        }
    }
    // The run's own limit, its ceiling and the team's caps are the ones every
    // attempt is held to: the second attempt takes the first's code path.
    let r = src("passes/rewards.rs");
    assert!(r.contains("two_attempts::attempt_budget(link, picked.budget_tokens"));
    assert!(r.contains("bind_build_budget(picked.budget_tokens"));
}

#[test]
fn only_the_kept_attempt_is_marked_ready_and_the_ticket_hears_one_voice() {
    let ready = src("passes/ready.rs");
    assert!(ready.contains("two_attempts::ready_hold(ctx.state, ctx.team_id, &run_id)"));
    assert!(ready.contains("if let Some(why) = &f.pair_hold"));
    assert!(ready.contains("&& f.pair_hold.is_none()"));
    let mod_rs = src("passes/mod.rs");
    assert!(
        mod_rs.contains("two_attempts::label_pr(state, &github, msg, run_id, pr_result.pr_number)")
    );
    assert!(mod_rs.contains("two_attempts::muted(state, &msg.team_id, &link.pair, run_id)"));
    let conv = src("passes/conversation.rs");
    assert!(conv.contains("super::two_attempts::muted("));
    // The selection runs on the sweep tick.
    let main = src("main.rs");
    assert!(main.contains("passes::two_attempts::sweep(&state)"));
}

#[test]
fn a_lost_attempt_is_a_handback_never_a_failure_of_its_strategy() {
    // Its ending is the typed one: `retried`, never `failed`.
    let end = common::run_ending::sibling_lost("r1", 11);
    let w = common::run_ending::gate("r2", &end);
    assert_eq!(w.status_attr().as_s().unwrap(), common::run_status::RETRIED);
    let e = src("passes/earned.rs");
    assert!(e.contains("attribute_exists(sibling_lost_at)"));
    assert!(e.contains("The other attempt at the ticket was kept; this attempt is handed back"));
    // Handed back counts for no strategy, for or against.
    assert_eq!(
        common::rewards::score::default_weight(common::rewards::event::RewardKind::HandedBack),
        0.0
    );
}

#[test]
fn the_board_line_says_on_or_off_and_the_last_pair_results() {
    let mut p = pair("ticket:ABC-1");
    p.state = PairState::Settled;
    p.outcome = Some(Outcome::Picked);
    p.winner = "r1".into();
    p.prs = [11, 12];
    let on = ta::board_line(false, true, std::slice::from_ref(&p));
    assert_eq!(on, "Two attempts: on. Last pairs: ABC-1 kept #11.");
    let off = ta::board_line(true, true, &[p]);
    assert!(off.starts_with("Two attempts: off, turned off by an admin."));
    let gw = src("../../gateway/src/routes/learning.rs");
    assert!(gw.contains("common::two_attempts::board_line("));
}
