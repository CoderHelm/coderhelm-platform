//! The pull requests view: every open pull request of one team, each with
//! its one state from [`crate::pr_needs::decide`], filtered, counted and
//! paged for `GET /api/prs`.
//!
//! Everything here is pure: the gateway reads the team's records
//! ([`crate::pr_record`]), its runs on them and its reviewer's records, and
//! hands them in. [`rows`] keeps only the records whose key names the team
//! asking, so a record of another team never reaches a row, whatever the
//! read returned.

use std::collections::{BTreeMap, HashMap};

use serde::Serialize;

use crate::merge_standing::Standing;
use crate::pr_needs::{self, Facts, Needs, Own, OwnStanding, State, Status, Stop, Turn};
use crate::pr_record::{self, Item, Link, PrRecord};

/// CoderHelm's run on a pull request, as the runs table has it.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RunJoin {
    pub run_id: String,
    pub status: String,
    pub title: String,
    pub sender: String,
    pub current_pass: String,
    pub created_at: String,
    pub updated_at: String,
    pub round: u32,
    /// The standing the watch stored (`merge_standing::FIELD`).
    pub standing: Option<Standing>,
    /// `needs_input`: the hand-off's code and line.
    pub stop: Option<Stop>,
    /// A limit of CoderHelm's own, its line.
    pub own_problem: Option<String>,
    /// The run's other pull requests, in merge order (`owner/repo#n`).
    pub plan: Vec<String>,
    /// Pull requests this one merges after (from `repo_ci`).
    pub after: Vec<String>,
}

/// The reviewer's records on a pull request.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ReviewJoin {
    /// A review of the head is queued or running.
    pub reviewing: bool,
    pub session_id: String,
    /// CoderHelm's auto-merge gate is armed (waiting, not stopped).
    pub gate_armed: bool,
}

/// Everything joined to the records.
#[derive(Debug, Clone, Default)]
pub struct Joins {
    pub runs: HashMap<String, RunJoin>,
    /// By `owner/repo#n`.
    pub reviews: HashMap<String, ReviewJoin>,
}

/// One person on the pull request.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Person {
    pub login: String,
    pub roles: Vec<String>,
    pub coderhelm: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Author {
    pub login: String,
    pub coderhelm: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct NextOut {
    pub code: String,
    pub text: String,
    pub from: Vec<String>,
    pub since: Option<String>,
    pub rule: Option<String>,
    /// The kind of cause a check waits on outside the code: `permission` or
    /// `outside`. Null for every other code.
    pub class: Option<String>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub struct ChecksOut {
    pub total: u32,
    pub passed: u32,
    pub failed: u32,
    pub running: u32,
    pub required_failed: Vec<String>,
    pub known: bool,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub struct ReviewsOut {
    pub approvals: u32,
    pub required: u32,
    pub changes_requested_by: Vec<String>,
    pub requested: Vec<String>,
    pub coderhelm_verdict: Option<String>,
}

/// Who stands behind it: said beside "Ready to merge", so that never reads
/// as approved when nobody approved it.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub struct Approval {
    /// `people`, `coderhelm`, `github` (GitHub counts it approved and the
    /// record names nobody), `reviewed` (looked at, not approved),
    /// `nobody`, or `unknown` (GitHub didn't give the reviews).
    pub by: String,
    pub text: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct SizeOut {
    pub additions: u32,
    pub deletions: u32,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct LastAction {
    pub actor: String,
    pub text: String,
    pub at: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct CoderHelmOut {
    pub run_id: Option<String>,
    pub session_id: Option<String>,
    pub round: u32,
    pub working: bool,
    pub what: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct LinkOut {
    pub kind: String,
    pub repo: String,
    pub number: u64,
    pub url: String,
    pub state: Option<String>,
}

/// One row of the list.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Row {
    pub key: String,
    pub org: String,
    pub repo: String,
    pub number: u64,
    pub title: String,
    pub url: String,
    pub author: Author,
    /// For CoderHelm's pull request: the person it works for.
    #[serde(rename = "for")]
    pub for_person: Option<String>,
    pub draft: bool,
    pub base: String,
    pub head: String,
    pub created_at: Option<String>,
    pub updated_at: Option<String>,
    /// The exact state the decision is in (`common::pr_needs::State`).
    pub state: String,
    /// Where it is, in plain words (`common::pr_needs::Status`): the code,
    /// null once merged or closed, and the one label shown everywhere.
    pub status: Option<String>,
    pub state_label: String,
    /// Ready for review (every age is measured from here).
    pub ready_at: Option<String>,
    pub turn: String,
    pub next: NextOut,
    pub modifiers: Vec<String>,
    pub people: Vec<Person>,
    pub checks: ChecksOut,
    pub reviews: ReviewsOut,
    pub approval: Approval,
    pub conflict: Option<bool>,
    pub open_threads: u32,
    pub labels: Vec<String>,
    pub size: Option<SizeOut>,
    pub last_action: Option<LastAction>,
    pub coderhelm: Option<CoderHelmOut>,
    pub links: Vec<LinkOut>,
    pub waiting_since: Option<String>,
    /// Sort and filter keys, not sent.
    #[serde(skip)]
    pub rank: (u8, u8, i64),
    #[serde(skip)]
    pub involves: Vec<String>,
}

pub fn rfc3339(secs: i64) -> Option<String> {
    (secs > 0)
        .then(|| chrono::DateTime::from_timestamp(secs, 0))
        .flatten()
        .map(|d| d.to_rfc3339_opts(chrono::SecondsFormat::Secs, true))
}

fn parse_time(s: &str) -> i64 {
    chrono::DateTime::parse_from_rfc3339(s)
        .map(|d| d.timestamp())
        .unwrap_or(0)
}

/// What CoderHelm does now, from the run's step.
pub fn what_of(current_pass: &str) -> &'static str {
    match current_pass {
        "triage" => "reading the ticket",
        "plan" => "planning the change",
        "implement" => "writing the change",
        "review" | "self_review" => "reviewing its own change",
        "pr" => "opening the pull request",
        "ci" | "ci_fix" | "fix_ci" => "fixing CI",
        "feedback" | "fix_round" => "addressing review comments",
        "conflict" | "conflicts" | "resolve_conflicts" => "resolving conflicts",
        _ => "working on it",
    }
}

/// Run statuses in which CoderHelm works on the pull request now.
pub const RUN_ACTIVE: &[&str] = &[
    crate::run_status::PENDING,
    crate::run_status::QUEUED,
    crate::run_status::RUNNING,
];

fn run_active(status: &str) -> bool {
    RUN_ACTIVE.contains(&status)
}

/// The team's records out of the read: only items whose key is the team's.
pub fn records_of(team_id: &str, items: &[Item]) -> Vec<PrRecord> {
    items
        .iter()
        .filter(|i| i.get("pk").and_then(|v| v.as_s().ok()).map(String::as_str) == Some(team_id))
        .filter(|i| {
            i.get("sk")
                .and_then(|v| v.as_s().ok())
                .is_some_and(|s| s.starts_with(pr_record::SK_PREFIX))
        })
        .filter_map(|i| pr_record::from_item(i).map(|(r, _)| r))
        .collect()
}

/// The facts of one record with its joins.
pub fn facts_of(
    rec: &PrRecord,
    run: Option<&RunJoin>,
    review: Option<&ReviewJoin>,
    open_keys: &BTreeMap<String, String>,
) -> Facts {
    let mut f = rec.facts();
    if let Some(r) = review {
        f.reviewing = r.reviewing;
        f.coderhelm_merges = r.gate_armed;
        // The gate merges no app's pull request without a person.
        f.team_requires_approval = r.gate_armed && pr_record::is_bot(&f.author);
    }
    if let Some(run) = run {
        f.own = Some(Own {
            run_id: run.run_id.clone(),
            requester: if run.sender.is_empty() {
                rec.requester.clone()
            } else {
                run.sender.clone()
            },
            active: run_active(&run.status),
            what: what_of(&run.current_pass).to_string(),
            round: run.round,
            stopped: run.stop.clone(),
            own_problem: run.own_problem.clone(),
            standing: rec
                .author_is_coderhelm()
                .then(|| run.standing.clone().map(OwnStanding::Decided))
                .flatten(),
        });
    }
    // Pull requests it merges after that are still open.
    for l in &rec.links {
        let key = format!("{}#{}", l.repo, l.number);
        if matches!(l.kind.as_str(), "stack_base" | "depends") && open_keys.contains_key(&key) {
            f.waits_on.push(key);
        }
    }
    if let Some(run) = run {
        for k in &run.after {
            if open_keys.contains_key(k) && !f.waits_on.contains(k) {
                f.waits_on.push(k.clone());
            }
        }
    }
    f
}

/// Links between the team's own records: a pull request based on another's
/// branch is stacked on it; the run's plan links its pull requests.
pub fn link_records(recs: &mut [PrRecord], joins: &Joins) {
    // A branch is a base other pull requests stack on only when it lives in
    // the same repository: a fork's `main` is not the repository's `main`.
    // A head whose repository isn't known stacks nothing.
    let heads: HashMap<(String, String), u64> = recs
        .iter()
        .filter(|r| {
            r.is_open() && !r.head_ref.is_empty() && r.head_repo.eq_ignore_ascii_case(&r.repo)
        })
        .map(|r| ((r.repo.clone(), r.head_ref.clone()), r.number))
        .collect();
    let mut children: HashMap<(String, u64), Vec<u64>> = HashMap::new();
    for r in recs.iter_mut() {
        r.links.retain(|l| {
            !matches!(
                l.kind.as_str(),
                "stack_base" | "stack_child" | "plan" | "depends"
            )
        });
        if let Some(n) = heads.get(&(r.repo.clone(), r.base_ref.clone())) {
            if *n != r.number {
                r.links.push(Link {
                    kind: "stack_base".into(),
                    repo: r.repo.clone(),
                    number: *n,
                });
                children
                    .entry((r.repo.clone(), *n))
                    .or_default()
                    .push(r.number);
            }
        }
        if let Some(run) = joins.runs.get(&r.coderhelm.run_id) {
            let me = format!("{}#{}", r.repo, r.number);
            for k in run.plan.iter().filter(|k| **k != me) {
                if let Some((repo, n)) = k.rsplit_once('#') {
                    if let Ok(n) = n.parse() {
                        let kind = if run.after.contains(k) {
                            "depends"
                        } else {
                            "plan"
                        };
                        r.links.push(Link {
                            kind: kind.into(),
                            repo: repo.into(),
                            number: n,
                        });
                    }
                }
            }
        }
    }
    for r in recs.iter_mut() {
        if let Some(kids) = children.get(&(r.repo.clone(), r.number)) {
            for k in kids {
                r.links.push(Link {
                    kind: "stack_child".into(),
                    repo: r.repo.clone(),
                    number: *k,
                });
            }
        }
    }
}

fn turn_rank(turn: &str) -> u8 {
    match turn {
        "you" => 0,
        "coderhelm" => 1,
        "person" => 2,
        "machines" => 3,
        _ => 4,
    }
}

/// The turn as the viewer sees it: theirs when they are among who acts.
pub fn viewer_turn(n: &Needs, viewer: Option<&str>) -> String {
    if n.turn == Turn::Person {
        if let Some(v) = viewer.filter(|v| !v.is_empty()) {
            let me = pr_needs::person(v);
            if n.next.from.iter().any(|f| f.eq_ignore_ascii_case(&me)) {
                return "you".into();
            }
        }
    }
    n.turn.code().to_string()
}

/// One row per record of the team, each with its one state.
pub fn rows(
    team_id: &str,
    items: &[Item],
    joins: &Joins,
    viewer: Option<&str>,
    now: i64,
) -> Vec<Row> {
    decided(team_id, items, joins, viewer, now)
        .into_iter()
        .map(|d| d.row)
        .collect()
}

/// One pull request as the list and the detail both read it: its linked
/// record (stack and plan links in), the facts, the decision and the row.
#[derive(Debug, Clone)]
pub struct Decided {
    pub record: PrRecord,
    pub facts: Facts,
    pub needs: Needs,
    pub row: Row,
}

/// The one input builder of the list and the detail: every record of the
/// team linked to the others, decided once.
pub fn decided(
    team_id: &str,
    items: &[Item],
    joins: &Joins,
    viewer: Option<&str>,
    now: i64,
) -> Vec<Decided> {
    let mut recs = records_of(team_id, items);
    link_records(&mut recs, joins);
    let mut decided: Vec<(PrRecord, Needs, Facts)> = Vec::new();
    let open_keys: BTreeMap<String, String> = recs
        .iter()
        .filter(|r| r.is_open())
        .map(|r| (format!("{}#{}", r.repo, r.number), String::new()))
        .collect();
    for r in recs {
        let key = format!("{}#{}", r.repo, r.number);
        let run = joins.runs.get(&r.coderhelm.run_id);
        let review = joins.reviews.get(&key);
        let f = facts_of(&r, run, review, &open_keys);
        let n = pr_needs::decide(&r.repo, &f);
        decided.push((r, n, f));
    }
    let states: HashMap<String, String> = decided
        .iter()
        .map(|(r, n, _)| {
            (
                format!("{}#{}", r.repo, r.number),
                n.state.code().to_string(),
            )
        })
        .collect();
    decided
        .into_iter()
        .map(|(r, n, f)| {
            let since = waiting_since(&r);
            let status = status_of_record(&r, &n, &f, now);
            let since = if status == Some(Status::Forgotten) {
                r.last_touched_at()
            } else {
                since
            };
            let row = row(&r, &n, &f, joins, &states, viewer, since, status);
            Decided {
                record: r,
                facts: f,
                needs: n,
                row,
            }
        })
        .collect()
}

/// One pull request of the team, decided exactly as the list decides it.
pub fn detail_of(
    team_id: &str,
    items: &[Item],
    joins: &Joins,
    viewer: Option<&str>,
    now: i64,
    repo: &str,
    number: u64,
) -> Option<Decided> {
    decided(team_id, items, joins, viewer, now)
        .into_iter()
        .find(|d| d.record.repo.eq_ignore_ascii_case(repo) && d.record.number == number)
}

/// A flip to another state and back within this long is not a new wait.
const FLIP_SECS: i64 = 3_600;
/// Untouched this long, a pull request nothing is moving is forgotten. The
/// one line between waiting and forgotten, wherever either is said.
pub const FORGOTTEN_SECS: i64 = 30 * 86_400;

/// When the current wait began: the change log's last step, seen through
/// the short flips a new commit or a slow read makes (checks run for a few
/// minutes, then it waits on the same person for the same thing again).
fn waiting_since(r: &PrRecord) -> i64 {
    let Some(last) = r.spans.last() else {
        return r.created_at;
    };
    let mut from = last.from;
    let mut away = 0;
    for (i, s) in r.spans.iter().enumerate().rev().skip(1) {
        if s.who == last.who && s.state == last.state {
            from = s.from;
            away = 0;
        } else {
            away += r.spans[i + 1].from - s.from;
            if away >= FLIP_SECS {
                break;
            }
        }
    }
    if from > 0 {
        from
    } else {
        r.created_at
    }
}

/// The plain status of one open pull request: its decision's, or forgotten
/// when nobody has touched it for [`FORGOTTEN_SECS`] and nothing is moving
/// it. One that can be merged is never forgotten, however old, and one
/// GitHub wasn't read for says that instead.
pub fn status_of_record(r: &PrRecord, n: &Needs, f: &Facts, now: i64) -> Option<Status> {
    let status = n.status(f)?;
    let keeps = status == Status::Ready || status == Status::Unknown || status.is_moving();
    Some(if !keeps && r.quiet_for(FORGOTTEN_SECS, now) {
        Status::Forgotten
    } else {
        status
    })
}

/// Who approved it, and what to say when nobody did.
pub fn approval_of(r: &PrRecord, f: &Facts) -> Approval {
    let verdict = f.coderhelm_verdict.as_ref();
    // Each reviewer's latest review that took a side, from the review log:
    // the record's own map of reviews can be empty when the sync didn't
    // read them, and the log still holds who approved.
    let mut latest: BTreeMap<&str, (&str, bool)> = BTreeMap::new();
    for e in &r.review_log {
        if matches!(
            e.state.as_str(),
            "APPROVED" | "CHANGES_REQUESTED" | "DISMISSED"
        ) {
            latest.insert(e.who.as_str(), (e.state.as_str(), e.human));
        }
    }
    let people = if f.approved_by.is_empty() {
        latest
            .values()
            .filter(|(s, human)| *human && *s == "APPROVED")
            .count()
    } else {
        f.approved_by.len()
    };
    let coderhelm_approved = latest
        .iter()
        .any(|(who, (s, _))| pr_record::is_coderhelm(who) && *s == "APPROVED");
    let (by, text) = match people {
        1 => ("people", "Approved by a person".to_string()),
        n if n > 1 => ("people", format!("Approved by {n} people")),
        _ => match verdict {
            Some((v, sha))
                if v == "APPROVE" && (sha == &f.head || (sha.is_empty() && coderhelm_approved)) =>
            {
                ("coderhelm", "Approved by CoderHelm's review".into())
            }
            _ if coderhelm_approved && f.review_decision.as_deref() == Some("APPROVED") => {
                ("coderhelm", "Approved by CoderHelm's review".into())
            }
            _ if f.review_decision.as_deref() == Some("APPROVED") => {
                ("github", "Approved on GitHub".into())
            }
            Some((v, _)) if v == "APPROVE" => (
                "reviewed",
                "CoderHelm approved an earlier commit".to_string(),
            ),
            _ if r.is_unread("reviews") => {
                ("unknown", "GitHub didn't say who reviewed it".to_string())
            }
            _ if verdict.is_some() || r.first_human_review_at().is_some() => {
                ("reviewed", "Reviewed, not approved".into())
            }
            _ => ("nobody", "Nobody has reviewed it".into()),
        },
    };
    Approval {
        by: by.into(),
        text,
    }
}

#[allow(clippy::too_many_arguments)]
fn row(
    r: &PrRecord,
    n: &Needs,
    f: &Facts,
    joins: &Joins,
    states: &HashMap<String, String>,
    viewer: Option<&str>,
    since: i64,
    status: Option<Status>,
) -> Row {
    let key = format!("{}#{}", r.repo, r.number);
    let run = joins.runs.get(&r.coderhelm.run_id);
    let review = joins.reviews.get(&key);
    let turn = viewer_turn(n, viewer);
    let for_person = r
        .author_is_coderhelm()
        .then(|| {
            run.map(|x| x.sender.clone())
                .filter(|s| !s.is_empty())
                .or_else(|| (!r.requester.is_empty()).then(|| r.requester.clone()))
        })
        .flatten();
    let mut people: Vec<Person> = r
        .people
        .iter()
        .map(|(login, roles)| Person {
            login: login.clone(),
            roles: roles.clone(),
            coderhelm: login == "coderhelm",
        })
        .collect();
    if let Some(p) = &for_person {
        match people.iter_mut().find(|x| &x.login == p) {
            Some(x) if !x.roles.iter().any(|r| r == "requester") => {
                x.roles.push("requester".into())
            }
            Some(_) => {}
            None => people.push(Person {
                login: p.clone(),
                roles: vec!["requester".into()],
                coderhelm: false,
            }),
        }
    }
    if (run.is_some() || review.is_some()) && !people.iter().any(|p| p.coderhelm) {
        people.push(Person {
            login: "coderhelm".into(),
            roles: vec![if run.is_some() { "worker" } else { "reviewer" }.into()],
            coderhelm: true,
        });
    }
    // Author first.
    people.sort_by_key(|p| (!p.roles.iter().any(|r| r == "author"), p.login.clone()));
    let (blocking, _) = f.checks.blocking();
    let mut modifiers = Vec::new();
    if r.links
        .iter()
        .any(|l| matches!(l.kind.as_str(), "stack_base" | "stack_child"))
    {
        modifiers.push("stacked".into());
    }
    if r.author_is_coderhelm() {
        modifiers.push("agent_authored".into());
    }
    if r.additions + r.deletions >= 1000 {
        modifiers.push("large".into());
    }
    let last = r.events.last().map(|e| LastAction {
        actor: e.actor.clone(),
        text: e.text.clone(),
        at: rfc3339(e.at).unwrap_or_default(),
    });
    let coderhelm = (run.is_some()
        || review.is_some_and(|v| !v.session_id.is_empty() || v.reviewing))
    .then(|| CoderHelmOut {
        run_id: run.map(|x| x.run_id.clone()),
        session_id: review
            .map(|v| v.session_id.clone())
            .filter(|s| !s.is_empty()),
        round: run.map(|x| x.round).unwrap_or(0),
        working: n.state == State::CoderHelmWorking,
        what: if review.is_some_and(|v| v.reviewing) && !run.is_some_and(|x| run_active(&x.status))
        {
            "reviewing".into()
        } else {
            run.map(|x| what_of(&x.current_pass).to_string())
                .unwrap_or_default()
        },
    });
    let links = r
        .links
        .iter()
        .map(|l| {
            let k = format!("{}#{}", l.repo, l.number);
            LinkOut {
                kind: l.kind.clone(),
                repo: l.repo.clone(),
                number: l.number,
                url: format!("https://github.com/{}/pull/{}", l.repo, l.number),
                state: states.get(&k).cloned(),
            }
        })
        .collect();
    let mut involves: Vec<String> = r.people.keys().map(|k| k.to_ascii_lowercase()).collect();
    if let Some(p) = &for_person {
        involves.push(p.to_ascii_lowercase());
    }
    let blocks_others = r.links.iter().any(|l| l.kind == "stack_child")
        || r.labels.iter().any(|l| l.eq_ignore_ascii_case("hotfix"));
    Row {
        key,
        org: r.org().to_string(),
        repo: r.repo.clone(),
        number: r.number,
        title: r.title.clone(),
        url: if r.url.is_empty() {
            format!("https://github.com/{}/pull/{}", r.repo, r.number)
        } else {
            r.url.clone()
        },
        author: Author {
            login: r.author.clone(),
            coderhelm: r.author_is_coderhelm(),
        },
        for_person,
        draft: r.draft,
        base: r.base_ref.clone(),
        head: r.head_ref.clone(),
        created_at: rfc3339(r.created_at),
        updated_at: rfc3339(r.updated_at.max(r.event_at)),
        state: n.state.code().into(),
        status: status.map(|s| s.code().to_string()),
        state_label: status
            .map(Status::label)
            .unwrap_or_else(|| n.state.label())
            .into(),
        ready_at: rfc3339(r.ready_or_created()),
        turn: turn.clone(),
        next: NextOut {
            code: n.next.code.clone(),
            text: n.next.text.clone(),
            from: n.next.from.clone(),
            since: rfc3339(since),
            rule: n.next.rule.map(|r| {
                serde_json::to_value(r)
                    .ok()
                    .and_then(|v| v.as_str().map(str::to_string))
                    .unwrap_or_default()
            }),
            class: n
                .standing
                .as_ref()
                .filter(|s| s.code == n.next.code)
                .and_then(|s| s.outside.as_ref())
                .map(|c| c.class.as_str().to_string()),
        },
        modifiers,
        people,
        checks: ChecksOut {
            total: f.checks.total,
            passed: f.checks.passed,
            failed: f.checks.failed.len() as u32,
            running: f.checks.running.len() as u32,
            required_failed: if f.checks.required.is_empty() {
                vec![]
            } else {
                blocking
            },
            known: f.checks.known,
        },
        reviews: ReviewsOut {
            approvals: f.approved_by.len() as u32,
            required: f.approvals_required,
            changes_requested_by: f.changes_requested_by.clone(),
            requested: f
                .requested
                .iter()
                .cloned()
                .chain(f.requested_teams.iter().cloned())
                .collect(),
            coderhelm_verdict: f.coderhelm_verdict.as_ref().map(|(v, _)| v.clone()),
        },
        approval: approval_of(r, f),
        conflict: f.conflict,
        open_threads: f.open_threads,
        labels: r.labels.clone(),
        size: (r.additions + r.deletions > 0).then_some(SizeOut {
            additions: r.additions,
            deletions: r.deletions,
        }),
        last_action: last,
        coderhelm,
        links,
        waiting_since: rfc3339(since),
        rank: (
            turn_rank(&turn),
            if n.state == State::NeedsDecision {
                0
            } else if blocks_others {
                1
            } else {
                2
            },
            since,
        ),
        involves,
    }
}

/// The list's filters.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Query {
    pub org: Option<String>,
    pub repo: Option<String>,
    pub turn: Option<String>,
    pub states: Vec<String>,
    /// Plain statuses (`pr_needs::Status` codes), any of them.
    pub statuses: Vec<String>,
    pub person: Option<String>,
    pub q: Option<String>,
    pub view: Option<String>,
}

/// The saved views, by code.
pub const VIEWS: &[&str] = &[
    "my_turn",
    "coderhelm_working",
    "needs_decision",
    "ready",
    "stale",
];

fn in_view(row: &Row, view: &str) -> bool {
    match view {
        "my_turn" => row.turn == "you",
        "coderhelm_working" => row.status.as_deref() == Some("coderhelm"),
        "needs_decision" => row.status.as_deref() == Some("needs_answer"),
        "ready" => row.status.as_deref() == Some("ready"),
        "stale" => row.status.as_deref() == Some("forgotten"),
        _ => true,
    }
}

fn in_scope(row: &Row, q: &Query) -> bool {
    q.org
        .as_deref()
        .is_none_or(|o| row.org.eq_ignore_ascii_case(o))
        && q.repo
            .as_deref()
            .is_none_or(|r| row.repo.eq_ignore_ascii_case(r))
}

fn matches(row: &Row, q: &Query) -> bool {
    if let Some(t) = q.turn.as_deref() {
        if row.turn != t {
            return false;
        }
    }
    if !q.states.is_empty() && !q.states.iter().any(|s| s == &row.state) {
        return false;
    }
    if !q.statuses.is_empty()
        && !row
            .status
            .as_ref()
            .is_some_and(|s| q.statuses.iter().any(|x| x == s))
    {
        return false;
    }
    if let Some(p) = q.person.as_deref() {
        let p = p.trim_start_matches('@').to_ascii_lowercase();
        if !row.involves.contains(&p) {
            return false;
        }
    }
    if let Some(v) = q.view.as_deref() {
        if !in_view(row, v) {
            return false;
        }
    }
    if let Some(text) = q.q.as_deref().map(str::trim).filter(|t| !t.is_empty()) {
        let t = text.to_ascii_lowercase();
        let hay = format!(
            "{} {}#{} #{} {} {} {}",
            row.title, row.repo, row.number, row.number, row.author.login, row.head, row.next.text
        )
        .to_ascii_lowercase();
        if !t.split_whitespace().all(|w| hay.contains(w)) {
            return false;
        }
    }
    true
}

/// Counts over the scope, before the other filters: the strip and the
/// saved views always show their totals.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub struct Counts {
    pub turn: BTreeMap<String, u32>,
    pub state: BTreeMap<String, u32>,
    /// Every open pull request once, by plain status.
    pub status: BTreeMap<String, u32>,
    pub repo: BTreeMap<String, u32>,
    pub org: BTreeMap<String, u32>,
    pub views: BTreeMap<String, u32>,
}

/// One page.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Page {
    pub rows: Vec<Row>,
    pub total: usize,
    pub next: Option<String>,
    pub counts: Counts,
}

/// Filter, count, order and page the rows. The cursor is the offset into
/// the ordered, filtered list (`o:<n>`).
pub fn page(mut all: Vec<Row>, q: &Query, limit: usize, cursor: Option<&str>) -> Page {
    let mut counts = Counts::default();
    for r in all.iter() {
        *counts.org.entry(r.org.clone()).or_default() += 1;
        if q.org
            .as_deref()
            .is_none_or(|o| r.org.eq_ignore_ascii_case(o))
        {
            *counts.repo.entry(r.repo.clone()).or_default() += 1;
        }
    }
    all.retain(|r| in_scope(r, q));
    for r in &all {
        *counts.turn.entry(r.turn.clone()).or_default() += 1;
        *counts.state.entry(r.state.clone()).or_default() += 1;
        if let Some(s) = &r.status {
            *counts.status.entry(s.clone()).or_default() += 1;
        }
        for v in VIEWS {
            if in_view(r, v) {
                *counts.views.entry(v.to_string()).or_default() += 1;
            }
        }
    }
    for v in VIEWS {
        counts.views.entry(v.to_string()).or_default();
    }
    all.retain(|r| matches(r, q));
    all.sort_by(|a, b| a.rank.cmp(&b.rank).then_with(|| a.key.cmp(&b.key)));
    let total = all.len();
    let start = cursor
        .and_then(|c| c.strip_prefix("o:"))
        .and_then(|n| n.parse::<usize>().ok())
        .unwrap_or(0)
        .min(total);
    let limit = limit.clamp(1, 200);
    let end = (start + limit).min(total);
    let next = (end < total).then(|| format!("o:{end}"));
    let rows = all.drain(start..end).collect();
    Page {
        rows,
        total,
        next,
        counts,
    }
}

/// The wait ledger of one record, up to `now` (or when it closed).
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct LedgerSpan {
    pub who: String,
    pub state: String,
    pub from: Option<String>,
    pub to: Option<String>,
    pub secs: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct LedgerTotal {
    pub who: String,
    pub secs: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Ledger {
    pub open_secs: i64,
    pub spans: Vec<LedgerSpan>,
    pub totals: Vec<LedgerTotal>,
}

/// The ledger, with the current decision as its live last span when it
/// differs from the stored one (the run or the reviewer moved since the
/// last event).
pub fn ledger(r: &PrRecord, n: &Needs, now: i64) -> Ledger {
    let mut rec = r.clone();
    rec.note_needs(n, now);
    let end = if r.is_open() { now } else { r.closed_at.max(1) };
    let spans: Vec<LedgerSpan> = rec
        .spans
        .iter()
        .enumerate()
        .map(|(i, s)| {
            let to = rec.spans.get(i + 1).map(|x| x.from);
            LedgerSpan {
                who: s.who.clone(),
                state: s.state.clone(),
                from: rfc3339(s.from),
                to: to.and_then(rfc3339),
                secs: (to.unwrap_or(end) - s.from).max(0),
            }
        })
        .collect();
    let totals = pr_record::ledger_totals(&rec.spans, end)
        .into_iter()
        .map(|(who, secs)| LedgerTotal { who, secs })
        .collect();
    Ledger {
        open_secs: (end
            - rec
                .created_at
                .max(rec.spans.first().map(|s| s.from).unwrap_or(end)))
        .max(0),
        spans,
        totals,
    }
}

/// One timeline event out.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct TimelineEvent {
    pub at: String,
    pub actor: String,
    pub coderhelm: bool,
    pub kind: String,
    pub text: String,
    pub run_id: Option<String>,
}

/// The timeline, oldest first: the record's events, and CoderHelm's runs
/// as one event each (the dashboard folds a run's events under it).
pub fn timeline(r: &PrRecord, runs: &[RunJoin]) -> Vec<TimelineEvent> {
    let mut out: Vec<(i64, TimelineEvent)> = r
        .events
        .iter()
        .map(|e| {
            (
                e.at,
                TimelineEvent {
                    at: rfc3339(e.at).unwrap_or_default(),
                    actor: e.actor.clone(),
                    coderhelm: e.actor == "coderhelm",
                    kind: e.kind.clone(),
                    text: e.text.clone(),
                    run_id: None,
                },
            )
        })
        .collect();
    for run in runs {
        let start = parse_time(&run.created_at);
        let end = parse_time(&run.updated_at).max(start);
        // CoderHelm's own events inside the run's time are the run's.
        for (t, e) in out.iter_mut() {
            if e.coderhelm && *t >= start && *t <= end && e.run_id.is_none() {
                e.run_id = Some(run.run_id.clone());
            }
        }
        out.push((
            start,
            TimelineEvent {
                at: rfc3339(start).unwrap_or_default(),
                actor: "coderhelm".into(),
                coderhelm: true,
                kind: "run".into(),
                text: if run.title.is_empty() {
                    format!("run: {}", run.status)
                } else {
                    format!("{} ({})", run.title, run.status)
                },
                run_id: Some(run.run_id.clone()),
            },
        ));
    }
    out.sort_by_key(|(t, _)| *t);
    out.into_iter().map(|(_, e)| e).collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use aws_sdk_dynamodb::types::AttributeValue;

    const NOW: i64 = 1_800_000_000;

    fn item(team: &str, rec: &PrRecord) -> Item {
        let mut i = Item::new();
        i.insert("pk".into(), AttributeValue::S(team.into()));
        i.insert(
            "sk".into(),
            AttributeValue::S(pr_record::record_sk(&rec.repo, rec.number)),
        );
        i.insert(
            "doc".into(),
            AttributeValue::S(serde_json::to_string(rec).unwrap()),
        );
        i
    }

    fn rec(repo: &str, n: u64, author: &str) -> PrRecord {
        let mut r = PrRecord::new(repo, n);
        r.known = true;
        r.title = format!("Bookstore change {n}");
        r.author = author.into();
        r.people.insert(author.into(), vec!["author".into()]);
        r.head_sha = "aaaaaaa1111111".into();
        r.checks_sha = r.head_sha.clone();
        r.checks.insert(
            "unit".into(),
            pr_record::Check {
                status: "completed".into(),
                conclusion: "success".into(),
                at: NOW,
            },
        );
        r.conflict = Some(false);
        r.created_at = NOW - 3600;
        r
    }

    #[test]
    fn another_teams_record_never_becomes_a_row() {
        let mine = rec("acme/web", 1, "octocat");
        let theirs = rec("acme/web", 2, "octocat");
        let items = vec![item("TEAM#a", &mine), item("TEAM#b", &theirs)];
        let rows = rows("TEAM#a", &items, &Joins::default(), None, NOW);
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].number, 1);
    }

    #[test]
    fn the_viewers_turn_is_theirs_and_views_count_before_filters() {
        let mut a = rec("acme/web", 1, "octocat");
        a.requested = vec!["mara".into()];
        a.approvals_required = 1;
        let b = rec("acme/api", 2, "theo");
        let items = vec![item("TEAM#a", &a), item("TEAM#a", &b)];
        let all = rows("TEAM#a", &items, &Joins::default(), Some("mara"), NOW);
        let q = Query {
            view: Some("my_turn".into()),
            ..Default::default()
        };
        let p = page(all.clone(), &q, 50, None);
        assert_eq!(p.total, 1);
        assert_eq!(p.rows[0].turn, "you");
        assert_eq!(p.counts.views["my_turn"], 1);
        assert_eq!(p.counts.org["acme"], 2);
        let q = Query {
            repo: Some("acme/api".into()),
            ..Default::default()
        };
        let p = page(all, &q, 50, None);
        assert_eq!(p.total, 1);
        assert_eq!(p.counts.repo.len(), 2, "repos count across the org");
    }

    #[test]
    fn a_stacked_pull_request_waits_on_its_base() {
        let mut base = rec("acme/web", 1, "octocat");
        base.head_ref = "feature/a".into();
        base.head_repo = "acme/web".into();
        base.base_ref = "main".into();
        let mut top = rec("acme/web", 2, "octocat");
        top.head_ref = "feature/b".into();
        top.base_ref = "feature/a".into();
        let items = vec![item("TEAM#a", &base), item("TEAM#a", &top)];
        let all = rows("TEAM#a", &items, &Joins::default(), None, NOW);
        let top = all.iter().find(|r| r.number == 2).unwrap();
        assert_eq!(top.state, "waiting_on_pr");
        assert!(top.modifiers.contains(&"stacked".to_string()));
        let base = all.iter().find(|r| r.number == 1).unwrap();
        assert!(base.links.iter().any(|l| l.kind == "stack_child"));
    }

    #[test]
    fn paging_is_by_cursor_and_ends() {
        let items: Vec<Item> = (1..=5)
            .map(|n| item("TEAM#a", &rec("acme/web", n, "octocat")))
            .collect();
        let all = rows("TEAM#a", &items, &Joins::default(), None, NOW);
        let p = page(all.clone(), &Query::default(), 2, None);
        assert_eq!(p.rows.len(), 2);
        assert_eq!(p.next.as_deref(), Some("o:2"));
        let p = page(all, &Query::default(), 2, Some("o:4"));
        assert_eq!(p.rows.len(), 1);
        assert_eq!(p.next, None);
    }

    #[test]
    fn a_coderhelm_pull_request_is_for_its_requester_and_folds_its_runs() {
        let mut r = rec("acme/web", 7, "coderhelm[bot]");
        r.coderhelm.run_id = "run-1".into();
        r.events.push(pr_record::Event {
            at: NOW - 100,
            actor: "coderhelm".into(),
            kind: "pushed".into(),
            text: "pushed".into(),
            run_id: String::new(),
        });
        let run = RunJoin {
            run_id: "run-1".into(),
            status: "running".into(),
            sender: "octocat".into(),
            current_pass: "ci_fix".into(),
            round: 2,
            created_at: rfc3339(NOW - 200).unwrap(),
            updated_at: rfc3339(NOW).unwrap(),
            ..Default::default()
        };
        let mut joins = Joins::default();
        joins.runs.insert("run-1".into(), run.clone());
        let all = rows("TEAM#a", &[item("TEAM#a", &r)], &joins, None, NOW);
        assert_eq!(all[0].for_person.as_deref(), Some("octocat"));
        assert_eq!(all[0].state, "coderhelm_working");
        assert!(
            all[0].next.text.contains("fixing CI, round 2"),
            "{}",
            all[0].next.text
        );
        let t = timeline(&r, &[run]);
        assert!(t
            .iter()
            .all(|e| !e.coderhelm || e.run_id.as_deref() == Some("run-1")));
    }

    #[test]
    fn a_forks_branch_never_stacks_the_repositorys_pull_requests() {
        let mut fork = rec("acme/web", 1, "octocat");
        fork.head_ref = "main".into();
        fork.head_repo = "octocat/web".into();
        let mut other = rec("acme/web", 2, "mara");
        other.base_ref = "main".into();
        let items = vec![item("TEAM#a", &fork), item("TEAM#a", &other)];
        let all = rows("TEAM#a", &items, &Joins::default(), None, NOW);
        let other = all.iter().find(|r| r.number == 2).unwrap();
        assert_ne!(other.state, "waiting_on_pr");
        assert!(other.links.is_empty());
    }

    #[test]
    fn the_detail_decides_a_stacked_pull_request_as_the_list_does() {
        let mut base = rec("acme/web", 1, "octocat");
        base.head_ref = "feature/a".into();
        base.head_repo = "acme/web".into();
        let mut top = rec("acme/web", 2, "octocat");
        top.base_ref = "feature/a".into();
        let items = vec![item("TEAM#a", &base), item("TEAM#a", &top)];
        let row = rows("TEAM#a", &items, &Joins::default(), None, NOW)
            .into_iter()
            .find(|r| r.number == 2)
            .unwrap();
        let d = detail_of(
            "TEAM#a",
            &items,
            &Joins::default(),
            None,
            NOW,
            "acme/web",
            2,
        )
        .unwrap();
        assert_eq!(row.state, "waiting_on_pr");
        assert_eq!(d.needs.state.code(), row.state);
        assert_eq!(d.facts.waits_on, vec!["acme/web#1".to_string()]);
    }
}
