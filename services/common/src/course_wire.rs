//! Navigator's brain, wired to the engine.
//!
//! The engine (`course_view`) gathers one team's board. The brain
//! (`course_suggest::Brain`) reads that board joined with what only the
//! gateway can fetch: who the viewer is by a proven Jira link, who each
//! ticket is assigned to, what the fit checklist needs of each ticket, which
//! checks fail on each pull request and whether it is in the merge queue,
//! and what each plan and pull request adds and uses (`course_facts`).
//!
//! Everything here is pure: the gateway reads Jira, DynamoDB and GitHub's
//! records into a [`TeamRead`] and calls [`answer`]. The same call serves the
//! page, the MCP tools, Chat and For you, so they cannot disagree.
//!
//! A team's rows are read through [`team_rows`], which drops any row that is
//! not the asking team's, so nothing of another team reaches the brain.

use std::collections::{BTreeMap, BTreeSet, HashMap};

use aws_sdk_dynamodb::types::AttributeValue;
use serde_json::Value;

use crate::course_facts::{
    self as cf, ChangeFacts, Extras, Person, PrExtra, ReviewerCandidate, RunNote, Source,
    TeamHistory, TicketInfo, Viewer,
};
use crate::course_model::{CourseFacts, Suggestion};
use crate::course_stuck::StuckDetail;
use crate::course_suggest::{parse_action, Accept, Brain};
use crate::course_view::{self, Input, Insight};
use crate::messages::CourseFactsItem;
use crate::pr_history::History;
use crate::pr_record::PrRecord;

/// Items one fact-reading message carries (the worker reads this many).
pub const MESSAGE_ITEMS: usize = 60;

/// Everything one answer is built from.
#[derive(Debug, Clone, Default)]
pub struct TeamRead {
    /// The engine's board (Jira, runs, pull requests, rules, states).
    pub input: Input,
    /// The signed-in person: their GitHub login, and their Jira account when a
    /// signed code proved the link (a match or a pick is not proof).
    pub viewer: Viewer,
    /// What the fit checklist reads of each ticket, by key.
    pub tickets: BTreeMap<String, TicketInfo>,
    /// What each run waits for or failed on, by run id.
    pub run_notes: BTreeMap<String, RunNote>,
    /// The team's pull request records.
    pub records: Vec<PrRecord>,
    /// The team's closed pull requests (the sample every threshold learns from).
    pub history: Vec<History>,
    /// The team's rows of stored change facts, as the table returned them.
    pub fact_rows: Vec<HashMap<String, AttributeValue>>,
    /// The team's app map as the gateway found it (kept per team), read for
    /// order by `course_map`.
    pub app_map: crate::course_map::AppMapState,
}

/// The change facts among `rows` that belong to `team` and were read with the
/// current schema. A row of another team, or one that can't be read, is
/// dropped.
pub fn team_rows(team: &str, rows: &[HashMap<String, AttributeValue>]) -> Vec<ChangeFacts> {
    rows.iter()
        .filter(|r| cf::row_belongs_to(team, r))
        .filter_map(|r| r.get("body").and_then(|b| b.as_s().ok()))
        .filter_map(|b| serde_json::from_str::<ChangeFacts>(b).ok())
        .filter(|f| !f.item.is_empty())
        .collect()
}

/// What each item's plan and pull request add and use, by ticket key: both
/// sources joined (the pull request's facts win over the plan's). Facts read
/// with an older schema are left out: they would be read again.
pub fn changes_of(
    stored: &[ChangeFacts],
    keys: &BTreeSet<String>,
) -> BTreeMap<String, ChangeFacts> {
    let mut by: BTreeMap<String, (Option<&ChangeFacts>, Option<&ChangeFacts>)> = BTreeMap::new();
    for f in stored.iter().filter(|f| f.schema == cf::SCHEMA) {
        let key = f.item.to_ascii_uppercase();
        if !keys.contains(&key) {
            continue;
        }
        let e = by.entry(key).or_default();
        match f.source {
            Source::Plan => e.0 = Some(f),
            Source::Diff => e.1 = Some(f),
        }
    }
    by.into_iter()
        .filter_map(|(k, (plan, diff))| {
            let joined = match (plan, diff) {
                (Some(p), Some(d)) => ChangeFacts::merge(p, d),
                (Some(x), None) | (None, Some(x)) => x.clone(),
                (None, None) => return None,
            };
            let mut joined = joined;
            joined.item = k.clone();
            Some((k, joined))
        })
        .collect()
}

/// Who each ticket is assigned to, by key. The GitHub login is known only for
/// the viewer's own tickets (their proven link); for anyone else it stays
/// empty, and the brain names them by their Jira name.
pub fn people_of(input: &Input, viewer: &Viewer) -> BTreeMap<String, Person> {
    input
        .raw
        .iter()
        .filter(|r| !r.assignee_id.is_empty())
        .map(|r| {
            let mine = viewer
                .jira_account
                .as_deref()
                .is_some_and(|a| !a.is_empty() && a == r.assignee_id);
            (
                r.key.clone(),
                Person {
                    account_id: r.assignee_id.clone(),
                    login: if mine {
                        viewer.login.clone()
                    } else {
                        String::new()
                    },
                },
            )
        })
        .collect()
}

/// The brain's inputs beyond the engine's facts.
pub fn extras_of(r: &TeamRead) -> Extras {
    let keys: BTreeSet<String> = r.input.raw.iter().map(|i| i.key.clone()).collect();
    let stored = team_rows(&r.input.team_id, &r.fact_rows);
    let open: Vec<PrRecord> = r
        .records
        .iter()
        .filter(|p| p.status == "open")
        .cloned()
        .collect();
    let reviewers: Vec<ReviewerCandidate> = cf::reviewers_from(&r.history, &open);
    let changes = changes_of(&stored, &keys);
    let open_items: Vec<(String, String)> = r
        .input
        .raw
        .iter()
        .filter(|i| i.category != "done")
        .map(|i| (i.key.clone(), i.title.clone()))
        .collect();
    let map = crate::course_map::read(&r.app_map, &open_items, &changes, &r.tickets);
    Extras {
        viewer: (!r.viewer.login.is_empty() || r.viewer.jira_account.is_some())
            .then(|| r.viewer.clone()),
        people: people_of(&r.input, &r.viewer),
        tickets: r.tickets.clone(),
        prs: r
            .records
            .iter()
            .map(|p| (format!("{}#{}", p.repo, p.number), PrExtra::from_record(p)))
            .collect(),
        runs: r.run_notes.clone(),
        changes,
        history: TeamHistory::from_histories(&r.history),
        reviewers,
        map: Some(std::sync::Arc::new(map)),
    }
}

/// What "Mine" rests on, so the page can say when it is thin.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum MineBasis {
    /// A Jira link or a match to the viewer's account.
    Linked,
    /// No account is known: only the viewer's own pull requests count, and the
    /// page says so (and may suggest an account to confirm).
    #[default]
    None,
}

impl MineBasis {
    pub fn as_str(self) -> &'static str {
        match self {
            MineBasis::Linked => "linked",
            MineBasis::None => "none",
        }
    }
}

/// A Jira account offered to the viewer to confirm.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SuggestedAccount {
    pub account_id: String,
    pub name: String,
}

/// The viewer's tickets, and what that rests on.
#[derive(Debug, Clone, Default)]
pub struct Mine {
    pub keys: BTreeSet<String>,
    pub basis: MineBasis,
    /// A Jira account the viewer's own pull requests point at, offered as
    /// "Is this you?" and never used for Mine until they confirm it.
    pub suggested: Option<SuggestedAccount>,
}

/// How many of the tickets the viewer's own pull requests, branches and
/// titles name are assigned to each Jira account (account id, count).
pub fn ticket_accounts(r: &TeamRead) -> Vec<(String, usize)> {
    let login = r.viewer.login.to_ascii_lowercase();
    if login.is_empty() {
        return Vec::new();
    }
    let mut keys: BTreeSet<String> = BTreeSet::new();
    for p in &r.records {
        if p.author.eq_ignore_ascii_case(&login) {
            keys.extend(crate::course_state::keys_of_pr(&p.title, &p.head_ref));
        }
    }
    let mut tally: std::collections::BTreeMap<String, usize> = Default::default();
    for i in r
        .input
        .raw
        .iter()
        .filter(|i| keys.contains(&i.key) && !i.assignee_id.is_empty())
    {
        *tally.entry(i.assignee_id.clone()).or_default() += 1;
    }
    tally.into_iter().collect()
}

/// The Jira account that holds most of the tickets the viewer's own pull
/// requests are on: at least two, and more than half of those with an
/// assignee. `None` when no account stands out.
fn account_from_prs(r: &TeamRead) -> Option<(String, String)> {
    let login = r.viewer.login.to_ascii_lowercase();
    if login.is_empty() {
        return None;
    }
    let mut keys: BTreeSet<String> = BTreeSet::new();
    for p in &r.records {
        if p.author.eq_ignore_ascii_case(&login) {
            keys.extend(crate::course_state::keys_of_pr(&p.title, &p.head_ref));
        }
    }
    let mut tally: std::collections::BTreeMap<&str, (usize, &str)> = Default::default();
    let mut total = 0;
    for i in r
        .input
        .raw
        .iter()
        .filter(|i| keys.contains(&i.key) && !i.assignee_id.is_empty())
    {
        total += 1;
        let e = tally.entry(i.assignee_id.as_str()).or_insert((0, ""));
        e.0 += 1;
        e.1 = i.assignee_name.as_str();
    }
    let (id, (n, name)) = tally.into_iter().max_by_key(|(_, (n, _))| *n)?;
    (n >= 2 && n * 2 > total).then(|| (id.to_string(), name.to_string()))
}

/// The tickets of the board that are the viewer's: assigned to them by a link
/// or a match (`account`), given to CoderHelm by them (`given_by`), or with a
/// pull request of theirs, and the tickets waiting on them: a pull request
/// that asks them to review. With no account, the account their own pull
/// requests point at is only suggested (`Mine::suggested`), never used.
pub fn mine_keys(r: &TeamRead, account: Option<&str>, given_by: &BTreeSet<String>) -> Mine {
    let login = r.viewer.login.to_ascii_lowercase();
    let mut accounts: Vec<String> = Vec::new();
    if let Some(a) = account.filter(|a| !a.is_empty()) {
        accounts.push(a.to_string());
    }
    if let Some(a) = r.viewer.jira_account.as_deref().filter(|a| !a.is_empty()) {
        accounts.push(a.to_string());
    }
    let (basis, suggested) = if !accounts.is_empty() {
        (MineBasis::Linked, None)
    } else {
        (
            MineBasis::None,
            account_from_prs(r).map(|(account_id, name)| SuggestedAccount { account_id, name }),
        )
    };
    let mut mine: BTreeSet<String> = r
        .input
        .raw
        .iter()
        .filter(|i| !i.assignee_id.is_empty() && accounts.contains(&i.assignee_id))
        .map(|i| i.key.clone())
        .chain(given_by.iter().cloned())
        .collect();
    if !login.is_empty() {
        for p in &r.records {
            if p.status != "open" && p.status != "draft" {
                continue;
            }
            let theirs = p.author.eq_ignore_ascii_case(&login);
            let asked = p.requested.iter().any(|x| x.eq_ignore_ascii_case(&login));
            if theirs || asked {
                mine.extend(crate::course_state::keys_of_pr(&p.title, &p.head_ref));
            }
        }
    }
    let on_board: BTreeSet<&str> = r.input.raw.iter().map(|i| i.key.as_str()).collect();
    mine.retain(|k| on_board.contains(k.as_str()));
    Mine {
        keys: mine,
        basis,
        suggested,
    }
}

/// The viewer as the forecast of their own view reads them: the accounts and
/// the pull requests their tickets are told by in [`mine_keys`].
pub fn person_of(
    viewer: &Viewer,
    account: Option<&str>,
    given: BTreeSet<String>,
) -> crate::course_pace::Person {
    crate::course_pace::Person {
        accounts: account
            .into_iter()
            .chain(viewer.jira_account.as_deref())
            .filter(|a| !a.is_empty())
            .map(str::to_string)
            .collect(),
        login: viewer.login.clone(),
        given,
    }
}

/// How many of the board's tickets are not finished, by the same stage the
/// page counts with.
pub fn open_tickets(r: &TeamRead) -> usize {
    use crate::course_model::Stage;
    course_view::facts_of(&r.input, &[])
        .items
        .iter()
        .filter(|i| !matches!(i.stage, Stage::Merged | Stage::Deployed | Stage::DoneNoCode))
        .count()
}

/// Narrows the board to `mine` (the forecast, the stuck work, the unplanned
/// list and every count are then the viewer's). Returns how many tickets the
/// board had before.
pub fn narrow_to(r: &mut TeamRead, mine: &BTreeSet<String>) -> usize {
    let all = r.input.raw.len();
    r.input.raw.retain(|i| mine.contains(&i.key));
    all
}

/// The Navigator answer for one team: the page's JSON, and what a caller needs
/// to act on it (the brain, the engine's facts, the stuck items with who they
/// concern).
pub struct Answer {
    pub value: Value,
    pub brain: Brain,
    pub facts: CourseFacts,
    pub stuck: Vec<StuckDetail>,
    /// The suggestions the page shows, with their typed actions.
    pub suggestions: Vec<Suggestion>,
}

/// One call, everything: the inferred rules with their evidence, the stuck
/// items, the suggestions and the forecast, in the shape of `GET /api/navigator`.
pub fn answer(r: &TeamRead, now: i64) -> Answer {
    let brain = Brain::new(extras_of(r));
    let cycle = course_view::cycle_times(&r.input.runs, &r.input.prs);
    let facts = course_view::facts_of(&r.input, &cycle);
    let stuck = brain.stuck_detail(&facts, now);
    let insight = Insight {
        inference: brain.analysis(&facts),
        forecast: Some(brain.forecast(&facts, now)),
        stuck: stuck.clone(),
    };
    let value = course_view::build_with(&r.input, &brain, Some(&insight), now);
    let proposed = {
        use crate::course_model::CourseBrain;
        brain.infer(&facts)
    };
    let suggestions = course_view::visible_suggestions(&r.input, &brain, &facts, &proposed, now);
    Answer {
        value,
        brain,
        facts,
        stuck,
        suggestions,
    }
}

/// What accepting `s` does, and whether the viewer may: the action is read
/// from the suggestion computed now, never from a request, and a ticket's
/// action needs the ticket to be the viewer's by a proven link.
pub fn accept_of(a: &Answer, s: &Suggestion) -> Result<Accept, String> {
    let accept = parse_action(&s.action)?;
    a.brain.authorize(&a.facts, &accept)?;
    Ok(accept)
}

/// The items whose plan or pull request Navigator should read again: the
/// pull request's head changed (or was never read), the plan was never read or
/// was read with an older schema, or a run moved after the plan was read.
/// Finished items are left alone.
pub fn queue_items(r: &TeamRead, repo_of: &BTreeMap<String, String>) -> Vec<CourseFactsItem> {
    let stored = team_rows(&r.input.team_id, &r.fact_rows);
    let find = |key: &str, source: Source| {
        stored
            .iter()
            .find(|f| f.item.eq_ignore_ascii_case(key) && f.source == source)
    };
    let mut out = Vec::new();
    for raw in &r.input.raw {
        if raw.category == "done" {
            continue;
        }
        let key = raw.key.as_str();
        let runs: Vec<&course_view::RunIn> = r
            .input
            .runs
            .iter()
            .filter(|x| x.ticket.eq_ignore_ascii_case(key))
            .collect();
        let plan_facts = find(key, Source::Plan);
        let newest_run = runs
            .iter()
            .map(|x| x.fact.last_event_at.max(x.created_at))
            .max();
        let plan = !runs.is_empty()
            && match plan_facts {
                None => true,
                Some(f) => f.schema != cf::SCHEMA || newest_run.is_some_and(|t| t > f.read_at),
            };
        // The pull request that matters: the newest open one, else the newest
        // merged one. A closed, unmerged one says nothing of the work.
        let pr = r
            .input
            .prs
            .iter()
            .filter(|p| p.tickets.iter().any(|t| t.eq_ignore_ascii_case(key)))
            .filter(|p| matches!(p.fact.state.as_str(), "open" | "draft" | "merged"))
            .max_by_key(|p| (p.fact.state != "merged", p.ready_at.max(p.fact.merged_at)));
        let (mut pr_repo, mut pr_number, mut pr_head) = (String::new(), 0u64, String::new());
        if let Some(p) = pr {
            let head = r
                .records
                .iter()
                .find(|x| x.repo.eq_ignore_ascii_case(&p.fact.repo) && x.number == p.fact.number)
                .map(|x| x.head_sha.clone())
                .filter(|h| !h.is_empty())
                .unwrap_or_else(|| p.fact.head_sha.clone());
            if !head.is_empty() && !cf::is_fresh(find(key, Source::Diff), &head) {
                pr_repo = p.fact.repo.clone();
                pr_number = p.fact.number;
                pr_head = head;
            }
        }
        if !plan && pr_number == 0 {
            continue;
        }
        out.push(CourseFactsItem {
            key: key.to_string(),
            repo: repo_of.get(key).cloned().unwrap_or_default(),
            plan,
            pr_repo,
            pr_number,
            pr_head_sha: pr_head,
        });
    }
    out
}

/// The queued items cut into messages the worker reads one at a time.
pub fn messages(
    team: &str,
    installation_id: u64,
    items: Vec<CourseFactsItem>,
) -> Vec<crate::messages::CourseFactsMessage> {
    items
        .chunks(MESSAGE_ITEMS)
        .map(|c| crate::messages::CourseFactsMessage {
            team_id: team.to_string(),
            installation_id,
            items: c.to_vec(),
        })
        .collect()
}

#[cfg(test)]
mod view_tests {
    use super::*;
    use crate::course_view::RawItem;

    fn raw(key: &str, assignee: &str) -> RawItem {
        RawItem {
            key: key.into(),
            assignee_id: assignee.into(),
            ..RawItem::default()
        }
    }

    fn pr(number: u64, author: &str, title: &str, requested: &[&str]) -> PrRecord {
        PrRecord {
            repo: "acme/api".into(),
            number,
            title: title.into(),
            author: author.into(),
            status: "open".into(),
            requested: requested.iter().map(|s| s.to_string()).collect(),
            ..PrRecord::default()
        }
    }

    fn read() -> TeamRead {
        let mut r = TeamRead {
            viewer: Viewer {
                login: "sam".into(),
                jira_account: Some("acct-sam".into()),
            },
            ..TeamRead::default()
        };
        r.input.raw = vec![
            raw("ACME-1", "acct-sam"),
            raw("ACME-2", "acct-lee"),
            raw("ACME-3", "acct-lee"),
            raw("ACME-4", "acct-lee"),
            raw("ACME-5", ""),
        ];
        r.records = vec![
            pr(10, "sam", "ACME-2 add the list", &[]),
            pr(11, "lee", "ACME-3 fix the page", &["sam"]),
            pr(12, "lee", "ACME-4 rename", &["kim"]),
        ];
        r
    }

    #[test]
    fn mine_is_assigned_by_link_or_match_their_pull_requests_and_what_waits_on_them() {
        let r = read();
        let mine = mine_keys(&r, None, &BTreeSet::new()).keys;
        assert_eq!(
            mine.into_iter().collect::<Vec<_>>(),
            vec!["ACME-1", "ACME-2", "ACME-3"]
        );
        // A matched account (not proven) counts for the tickets assigned to it.
        let mut other = read();
        other.viewer.jira_account = None;
        let mine = mine_keys(&other, Some("acct-lee"), &BTreeSet::new()).keys;
        assert!(mine.contains("ACME-4") && !mine.contains("ACME-5"));
    }

    #[test]
    fn tickets_given_to_coderhelm_by_the_viewer_are_theirs_when_on_the_board() {
        let r = read();
        let given: BTreeSet<String> = ["ACME-5".to_string(), "ACME-99".to_string()].into();
        let mine = mine_keys(&r, None, &given).keys;
        assert!(mine.contains("ACME-5"));
        assert!(!mine.contains("ACME-99"));
    }

    #[test]
    fn a_closed_pull_request_of_theirs_does_not_make_a_ticket_theirs() {
        let mut r = read();
        r.records[0].status = "closed".into();
        let mine = mine_keys(&r, None, &BTreeSet::new()).keys;
        assert!(!mine.contains("ACME-2"));
    }

    #[test]
    fn narrowing_keeps_the_viewers_tickets_and_says_how_many_there_were() {
        let mut r = read();
        let mine = mine_keys(&r, None, &BTreeSet::new()).keys;
        let all = narrow_to(&mut r, &mine);
        assert_eq!(all, 5);
        assert_eq!(r.input.raw.len(), 3);
    }

    // A viewer whose Jira account is unknown, whose own pull requests are on
    // tickets that all belong to one Jira account.
    fn unlinked() -> TeamRead {
        let mut r = TeamRead {
            viewer: Viewer {
                login: "sam".into(),
                jira_account: None,
            },
            ..TeamRead::default()
        };
        let item = |key: &str, id: &str, name: &str| {
            let mut i = raw(key, id);
            i.assignee_name = name.into();
            i
        };
        r.input.raw = vec![
            item("ACME-1", "acct-sam", "Sam Hart"),
            item("ACME-2", "acct-sam", "Sam Hart"),
            item("ACME-3", "acct-sam", "Sam Hart"),
            item("ACME-4", "acct-sam", "Sam Hart"),
            item("ACME-5", "acct-sam", "Sam Hart"),
            item("ACME-6", "acct-lee", "Lee Park"),
            item("ACME-7", "acct-lee", "Lee Park"),
        ];
        r.records = vec![
            pr(10, "sam", "ACME-1 add the list", &[]),
            pr(11, "sam", "ACME-2 fix the page", &[]),
            pr(12, "sam", "ACME-3 rename", &[]),
        ];
        r
    }

    #[test]
    fn with_no_account_mine_is_their_pull_requests_and_the_likely_account_is_only_suggested() {
        let m = mine_keys(&unlinked(), None, &BTreeSet::new());
        assert_eq!(m.basis, MineBasis::None);
        // Only the three tickets their pull requests are on, never the
        // other tickets of the suggested account until they confirm it.
        assert_eq!(m.keys.len(), 3);
        assert!(!m.keys.contains("ACME-4") && !m.keys.contains("ACME-5"));
        let s = m.suggested.expect("suggested");
        assert_eq!(
            (s.account_id.as_str(), s.name.as_str()),
            ("acct-sam", "Sam Hart")
        );
    }

    #[test]
    fn a_linked_account_wins_and_is_not_called_a_guess() {
        let m = mine_keys(&unlinked(), Some("acct-lee"), &BTreeSet::new());
        assert_eq!(m.basis, MineBasis::Linked);
        assert!(m.keys.contains("ACME-6") && m.keys.contains("ACME-7"));
        assert!(!m.keys.contains("ACME-4"));
        assert!(m.suggested.is_none(), "a linked viewer is not asked");
    }

    #[test]
    fn one_pull_request_or_two_accounts_is_not_enough_to_suggest_one() {
        let mut one = unlinked();
        one.records.truncate(1);
        let m = mine_keys(&one, None, &BTreeSet::new());
        assert!(m.suggested.is_none());
        assert_eq!(m.keys.len(), 1, "only the pull request's own ticket");
        let mut split = unlinked();
        split.records = vec![
            pr(10, "sam", "ACME-1 add the list", &[]),
            pr(11, "sam", "ACME-6 other", &[]),
        ];
        assert!(mine_keys(&split, None, &BTreeSet::new())
            .suggested
            .is_none());
    }
}
