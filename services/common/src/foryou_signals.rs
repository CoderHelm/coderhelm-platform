//! For you's signals: what changed that concerns one person, from what the
//! team's records already hold (nothing is read from GitHub here).
//!
//! Every signal is decided for the viewer by [`compute`]: an item is built
//! only when the viewer is one of the people it concerns, so a person never
//! receives an item that is not theirs (nothing is sent to the page and
//! hidden there). The same function is what `POST /api/foryou/act` runs
//! again for the person's own page before it does anything.
//!
//! - `main_red`: the default branch is red now (`pr_ci::MainCi`, the
//!   episodes the overview records). Shown to who merged or pushed the
//!   change that turned it red, the repository's owners, and the code owners
//!   of the files that change touched. Anyone else whose open pull requests
//!   fail the same check gets one line under Waiting on others
//!   ([`Signals::waiting_summary`]), never the task.
//! - `checks_failing`, `needs_merge_main`, `ready_to_merge`,
//!   `approval_dismissed`: the author's own pull requests.
//! - `re_review`: the reviewer whose review is out of date after a push.
//! - `change_worse`: the person who merged a change (its author when a bot
//!   did) after which something got worse in production
//!   (`crate::after_deploy`).
//! - `deploy_failed`: the authors and mergers of the changes in a deploy
//!   that failed, until a later deploy of the same environment succeeds.
//! - `security_sla`: the owners of a repository with an alert or a security
//!   pull request past its deadline, and the person such a pull request
//!   waits on.
//! - `sprint_risk`: the assignee, in the last two days of the sprint.
//! - `update_held` and `merge_blocked`: team admins only.
//!
//! One section only: a pull request one of these items carries is listed in
//! [`Signals::claimed`], and the page drops the pull request's ordinary row.
//! "Someone's on it" ([`OnIt`]) comes from a fix or revert pull request
//! opened after the red, or from what a person already asked CoderHelm to do
//! ([`ActClaim`]).

use std::collections::{BTreeMap, BTreeSet};

use serde_json::{json, Value};

use crate::after_deploy::{self, Notice};
use crate::pr_ci::{blocked_by_main, MainCi};
use crate::pr_overview::{Alert, Sla};
use crate::pr_record::{flaky_checks, PrRecord};
use crate::pr_view::{rfc3339, Row};

/// A sprint ends "soon" when it has fewer than this many seconds left.
pub const SPRINT_SOON_SECS: i64 = 2 * 86_400;
/// A pull request is far behind its base after this many commits that
/// touched files it changes.
pub const FAR_BEHIND_COMMITS: u32 = 10;
/// A failed deploy is shown for this long, unless a later one succeeds.
pub const DEPLOY_KEEP_SECS: i64 = 3 * 86_400;
/// A merge belongs to a deploy when it landed within this long before it.
pub const DEPLOY_LOOKBACK_SECS: i64 = 24 * 3_600;
/// A merge or push turned main red when it landed within this long before.
pub const RED_LOOKBACK_SECS: i64 = 6 * 3_600;
/// A claim (someone asked CoderHelm to fix or revert) is kept this long.
pub const CLAIM_SECS: i64 = 6 * 3_600;

/// The people who own one repository.
#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct RepoFacts {
    /// `owner/name`.
    pub repo: String,
    /// Logins with admin rights on it.
    pub owners: Vec<String>,
    /// Its CODEOWNERS file, when it was read.
    pub codeowners: Option<String>,
}

/// One deploy run of a repository and how it ended.
#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct Deploy {
    pub repo: String,
    pub env: String,
    /// The class `deploy_stats` recorded: `production`, `staging`,
    /// `preview` or `other`. Only production deploys are signals.
    pub env_class: String,
    /// `succeeded` or `failed` (`deploy_stats`).
    pub outcome: String,
    pub head_sha: String,
    pub run_id: u64,
    pub at: i64,
}

/// A sprint ticket of the viewer's, as the sprint risk reads it.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RiskTicket {
    pub key: String,
    pub title: String,
    pub url: String,
    /// Jira's status category: `new`, `indeterminate`.
    pub category: String,
    /// Seconds until the sprint ends.
    pub secs_left: i64,
    /// `good`, `maybe` or `not` (the fit band; empty when none).
    pub fit: String,
}

/// A merge CoderHelm holds, and the reason (`merge_standing` blocked_why).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct BlockedMerge {
    pub repo: String,
    pub number: u64,
    pub title: String,
    pub url: String,
    pub reason: String,
    pub since: i64,
}

/// An install update held for an admin's approval.
#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct HeldUpdate {
    pub version: String,
    pub why: String,
    pub since: i64,
}

/// What a person already asked CoderHelm to do about an item.
#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct ActClaim {
    /// The item's key.
    pub key: String,
    /// `fix`, `revert` or `merge`.
    pub op: String,
    pub by: String,
    pub at: i64,
    /// What was started, as a link (a run or a pull request), when known.
    pub href: String,
    /// What was started, in words ("a fix run is working on it").
    pub what: String,
}

/// What changed on a pull request since a reviewer looked at it.
#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct Changed {
    pub commits: u32,
    pub files: Vec<String>,
}

/// Everything [`compute`] reads, for one viewer.
pub struct Ctx<'a> {
    /// The viewer's GitHub login.
    pub login: &'a str,
    pub is_admin: bool,
    pub now: i64,
    pub rows: &'a [Row],
    pub records: &'a [PrRecord],
    pub mains: &'a [MainCi],
    pub repos: &'a [RepoFacts],
    pub deploys: &'a [Deploy],
    /// Merged changes after which something got worse.
    pub worse: &'a [Notice],
    pub alerts: &'a [Alert],
    pub sla: Sla,
    pub risk: &'a [RiskTicket],
    pub blocked: &'a [BlockedMerge],
    pub held_update: Option<&'a HeldUpdate>,
    pub claims: &'a [ActClaim],
    /// By `owner/name#n`: what changed since the viewer's review.
    pub changed: &'a BTreeMap<String, Changed>,
}

/// The viewer's signal items, by the group they go in, and what they take
/// over from the ordinary rows.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Signals {
    pub fix: Vec<Value>,
    pub reviews: Vec<Value>,
    pub returned: Vec<Value>,
    pub asks: Vec<Value>,
    /// One line per red repository whose failures block the viewer's pull
    /// requests, for a viewer who is not shown the `main_red` task.
    pub waiting_summary: Vec<Value>,
    /// Muted notes by item key (`pr:owner/name#n`), for the page to put on
    /// whichever row the pull request has.
    pub notes: BTreeMap<String, Vec<Value>>,
    /// Pull request keys (`pr:owner/name#n`) a signal item carries: their
    /// ordinary row is dropped.
    pub claimed: BTreeSet<String>,
}

fn is_me(login: &str, who: &str) -> bool {
    !login.is_empty() && who.trim_start_matches('@').eq_ignore_ascii_case(login)
}

fn is_bot(who: &str) -> bool {
    let w = who.to_ascii_lowercase();
    w.is_empty() || w.contains("[bot]") || w.contains("coderhelm") || w == "github-actions"
}

fn lower(s: &str) -> String {
    s.trim_start_matches('@').to_ascii_lowercase()
}

fn key_of(repo: &str, number: u64) -> String {
    format!("{repo}#{number}")
}

fn pr_key(repo: &str, number: u64) -> String {
    format!("pr:{repo}#{number}")
}

fn iso(t: i64) -> Value {
    rfc3339(t).map(Value::from).unwrap_or(Value::Null)
}

fn clock(t: i64) -> String {
    chrono::DateTime::from_timestamp(t, 0)
        .map(|d| d.format("%H:%M UTC").to_string())
        .unwrap_or_default()
}

/// What someone asked for on this item, counting only the ops its kind can
/// start (a claim made for another kind of the same pull request is not it).
fn on_it_of(claims: &[ActClaim], key: &str, ops: &[&str]) -> Option<Value> {
    claims
        .iter()
        .filter(|c| c.key == key && ops.contains(&c.op.as_str()))
        .max_by_key(|c| c.at)
        .map(|c| {
            json!({
                "who": if c.op == "merge" { c.by.clone() } else { "CoderHelm".to_string() },
                "what": c.what,
                "href": c.href,
                "since": iso(c.at),
            })
        })
}

fn on_it_pr(who: &str, what: String, href: &str, since: i64) -> Value {
    json!({"who": who, "what": what, "href": href, "since": iso(since)})
}

/// The one primary action, as `{label, href}` (and `op` when it posts to
/// the act route).
fn action(label: &str, href: &str) -> Value {
    json!({"label": label, "href": href})
}

/// When `on_it` is set the primary action opens their fix.
fn with_on_it(mut item: Value, on_it: Option<Value>) -> Value {
    if let Some(o) = on_it {
        let href = o["href"].as_str().unwrap_or("").to_string();
        if !href.is_empty() {
            let who = o["who"].as_str().unwrap_or("CoderHelm").to_string();
            item["action"] = action(
                &if who == "CoderHelm" {
                    "Open CoderHelm's fix".to_string()
                } else {
                    format!("Open {who}'s fix")
                },
                &href,
            );
        }
        item["more"] = json!([]);
        item["on_it"] = o;
    } else {
        item["on_it"] = Value::Null;
    }
    item
}

fn find_rec<'a>(recs: &'a [PrRecord], repo: &str, number: u64) -> Option<&'a PrRecord> {
    recs.iter()
        .find(|r| r.repo.eq_ignore_ascii_case(repo) && r.number == number)
}

pub fn failing_names(rec: &PrRecord) -> Vec<String> {
    rec.checks
        .iter()
        .filter(|(_, c)| {
            c.status == "completed"
                && matches!(
                    c.conclusion.as_str(),
                    "failure" | "timed_out" | "startup_failure" | "error"
                )
        })
        .map(|(n, _)| n.clone())
        .collect()
}

// ── Main is red ─────────────────────────────────────────────────────────────

/// The change that turned a red episode: the merged pull request on the
/// branch that landed just before it began (the one whose head is the
/// episode's commit when several did).
pub fn culprit<'a>(recs: &'a [PrRecord], m: &MainCi) -> Option<&'a PrRecord> {
    let ep = m.red_now()?;
    let mut near: Vec<&PrRecord> = recs
        .iter()
        .filter(|r| {
            r.repo.eq_ignore_ascii_case(&m.repo)
                && r.status == "merged"
                && (m.branch.is_empty() || r.base_ref == m.branch)
                && r.closed_at <= ep.from + 300
                && r.closed_at >= ep.from - RED_LOOKBACK_SECS
        })
        .collect();
    near.sort_by_key(|r| r.closed_at);
    near.iter()
        .rev()
        .find(|r| commit_is(r, &ep.sha))
        .or_else(|| near.last())
        .copied()
}

/// The merged pull request whose commit on the branch is the red head: the
/// only one a revert is offered for (a pull request matched by time alone
/// would revert the wrong change).
pub fn revert_target<'a>(recs: &'a [PrRecord], m: &MainCi) -> Option<&'a PrRecord> {
    let sha = &m.red_now()?.sha;
    if sha.is_empty() {
        return None;
    }
    let c = culprit(recs, m)?;
    commit_is(c, sha).then_some(c)
}

/// Whether `sha` is the commit this merged pull request made (or, for a
/// fast-forward or rebase merge, its own head).
pub fn commit_is(r: &PrRecord, sha: &str) -> bool {
    !sha.is_empty() && (r.merge_sha == sha || r.head_sha == sha)
}

/// The pull request someone opened after the red to fix it: a revert, or a
/// fix that names a failing check, main, CI or the build.
pub fn fix_pr<'a>(recs: &'a [PrRecord], m: &MainCi) -> Option<&'a PrRecord> {
    let ep = m.red_now()?;
    let failing: Vec<String> = ep.checks.iter().map(|c| lower(c)).collect();
    recs.iter()
        .filter(|r| {
            r.repo.eq_ignore_ascii_case(&m.repo)
                && r.is_open()
                && r.created_at >= ep.from
                && (m.branch.is_empty() || r.base_ref == m.branch)
        })
        .find(|r| {
            let t = r.title.to_ascii_lowercase();
            let h = r.head_ref.to_ascii_lowercase();
            let reverts = t.starts_with("revert") || h.contains("revert");
            let fixes = t.contains("fix")
                && (t.contains("main")
                    || t.contains(" ci")
                    || t.contains("build")
                    || failing
                        .iter()
                        .any(|f| !f.is_empty() && t.contains(f.as_str())));
            reverts || fixes
        })
}

struct RedWhy {
    shown: bool,
    why: String,
}

fn red_why(ctx: &Ctx, m: &MainCi, cul: Option<&PrRecord>, facts: Option<&RepoFacts>) -> RedWhy {
    let me = ctx.login;
    if let Some(c) = cul {
        let merged_by_me = is_me(me, &c.merged_by);
        let author_me = is_me(me, &c.author) && !is_bot(&c.author);
        if merged_by_me {
            return RedWhy {
                shown: true,
                why: format!(
                    "Your merge of #{} started it. You and the code owners of {} see this.",
                    c.number,
                    area_of(&c.files)
                ),
            };
        }
        if author_me {
            return RedWhy {
                shown: true,
                why: format!(
                    "#{}, which you wrote, was the last change merged before it. You and the code owners of {} see this.",
                    c.number,
                    area_of(&c.files)
                ),
            };
        }
    }
    if let Some(f) = facts {
        if f.owners.iter().any(|o| is_me(me, o)) {
            return RedWhy {
                shown: true,
                why: format!("You own {}.", m.repo),
            };
        }
        if let Some(text) = &f.codeowners {
            let paths = cul.map(|c| c.files.clone()).unwrap_or_default();
            if crate::reviewer_prefs::code_owners(text, &paths)
                .iter()
                .any(|o| is_me(me, o))
            {
                return RedWhy {
                    shown: true,
                    why: format!("You are a code owner of {}.", area_of(&paths)),
                };
            }
        }
    }
    RedWhy {
        shown: false,
        why: String::new(),
    }
}

/// The area a change touched, for words: the deepest folder its files share.
pub fn area_of(files: &[String]) -> String {
    let mut common: Option<Vec<&str>> = None;
    for f in files {
        let dirs: Vec<&str> = f.split('/').collect();
        let dirs = &dirs[..dirs.len().saturating_sub(1)];
        common = Some(match common {
            None => dirs.to_vec(),
            Some(c) => c
                .iter()
                .zip(dirs.iter())
                .take_while(|(a, b)| a == b)
                .map(|(a, _)| *a)
                .collect(),
        });
    }
    match common {
        Some(c) if !c.is_empty() => c.join("/"),
        _ => "the repository".to_string(),
    }
}

fn main_red(ctx: &Ctx, out: &mut Signals) {
    // Open pull requests blocked by each red repository, by author.
    let mut blocked: BTreeMap<String, Vec<&PrRecord>> = BTreeMap::new();
    for m in ctx.mains {
        if m.red_now().is_none() {
            continue;
        }
        let facts = ctx
            .repos
            .iter()
            .find(|r| r.repo.eq_ignore_ascii_case(&m.repo));
        let cul = culprit(ctx.records, m);
        let why = red_why(ctx, m, cul, facts);
        let ep = m.red_now().unwrap();
        if !why.shown {
            for r in ctx
                .records
                .iter()
                .filter(|r| r.repo.eq_ignore_ascii_case(&m.repo) && r.is_open())
                .filter(|r| blocked_by_main(r, m))
                .filter(|r| is_me(ctx.login, &r.author))
            {
                blocked.entry(m.repo.clone()).or_default().push(r);
                out.claimed.insert(pr_key(&r.repo, r.number));
            }
            continue;
        }
        let check = ep.checks.first().cloned().unwrap_or_default();
        let after = cul
            .map(|c| {
                format!(
                    " after #{}{}",
                    c.number,
                    if is_me(ctx.login, &c.merged_by) || is_me(ctx.login, &c.author) {
                        " (yours)"
                    } else {
                        ""
                    }
                )
            })
            .unwrap_or_default();
        let title = if check.is_empty() {
            format!("main is red in {} since {}{after}", m.repo, clock(ep.from))
        } else {
            format!(
                "main is red in {} since {}: {check} failing{after}",
                m.repo,
                clock(ep.from)
            )
        };
        let href = if ep.sha.is_empty() {
            format!("https://github.com/{}/actions", m.repo)
        } else {
            format!("https://github.com/{}/commit/{}/checks", m.repo, ep.sha)
        };
        let key = format!("main_red:{}", m.repo);
        let on_it = on_it_of(ctx.claims, &key, &["fix", "revert"]).or_else(|| {
            fix_pr(ctx.records, m).map(|p| {
                let who = if is_bot(&p.author) {
                    "CoderHelm".to_string()
                } else {
                    format!("@{}", p.author)
                };
                on_it_pr(
                    &who,
                    format!("a fix is open: {}#{}", p.repo, p.number),
                    &p.url,
                    p.created_at,
                )
            })
        });
        // CoderHelm fixes the red when it has a pull request of its own to
        // work from; a revert needs the merge commit.
        let mut more: Vec<Value> = Vec::new();
        if !m.repo.is_empty() {
            more.push(json!({"label": "Ask CoderHelm to fix", "op": "fix"}));
        }
        if revert_target(ctx.records, m).is_some() {
            more.push(json!({"label": "Revert", "op": "revert"}));
        }
        let item = json!({
            "key": key,
            "group": "fix",
            "kind": "main_red",
            "label": "Main is red",
            "where": m.repo,
            "title": title,
            "why": why.why,
            "since": iso(ep.from),
            "who": cul.map(|c| c.author.clone()),
            "by_coderhelm": false,
            "action": action("Open failing check", &href),
            "more": more,
            "href": href,
            "files": [],
        });
        out.fix.push(with_on_it(item, on_it));
    }
    for (repo, list) in blocked {
        out.waiting_summary.push(json!({
            "key": format!("red:{repo}"),
            "text": format!(
                "{} of your PRs wait on red main in {repo}",
                list.len()
            ),
            "repo": repo,
            "count": list.len(),
            "href": format!("/prs?repo={repo}"),
        }));
    }
}

// ── The viewer's own pull requests ──────────────────────────────────────────

fn mine(ctx: &Ctx, row: &Row) -> bool {
    is_me(ctx.login, &row.author.login)
        || row
            .for_person
            .as_deref()
            .is_some_and(|p| is_me(ctx.login, p))
}

fn short(sha: &str) -> &str {
    sha.get(..7).unwrap_or(sha)
}

fn own_prs(ctx: &Ctx, out: &mut Signals) {
    // Red repositories: a pull request failing what main fails is blocked
    // by main, not broken by its author.
    for row in ctx.rows {
        if !mine(ctx, row) || row.status.is_none() || row.draft {
            continue;
        }
        let Some(rec) = find_rec(ctx.records, &row.repo, row.number) else {
            continue;
        };
        if !rec.is_open() {
            continue;
        }
        let key = pr_key(&row.repo, row.number);
        let where_ = key_of(&row.repo, row.number);
        let since = rec_since(row, rec);
        let base = |kind: &str, label: &str, why: String, act: Value| -> Value {
            json!({
                "key": key,
                "group": "returned",
                "kind": kind,
                "label": label,
                "where": where_,
                "title": row.title,
                "why": why,
                "since": since,
                "who": Value::Null,
                "by_coderhelm": row.author.coderhelm,
                "action": act,
                "more": [],
                "href": row.url,
                "pr": {"repo": row.repo, "number": row.number},
                "on_it": Value::Null,
            })
        };
        let main = ctx
            .mains
            .iter()
            .find(|m| m.repo.eq_ignore_ascii_case(&row.repo));
        let by_main = main.is_some_and(|m| blocked_by_main(rec, m));

        // A flaky check is a note on the row, never a task.
        let flaky: Vec<String> = flaky_checks(&rec.check_attempts)
            .into_iter()
            .filter(|n| {
                rec.check_attempts
                    .iter()
                    .any(|a| &a.name == n && a.sha == rec.head_sha)
            })
            .collect();
        for f in &flaky {
            out.notes.entry(key.clone()).or_default().push(json!({
                "text": format!("{f} failed then passed on retry; known flaky"),
                "href": format!("{}/checks", row.url),
            }));
        }

        // 2. Checks failed after your last push (the head the checks are for),
        // and not what main fails.
        if row.state == "checks_failing" && !by_main {
            let real: Vec<String> = failing_names(rec)
                .into_iter()
                .filter(|n| !flaky.contains(n))
                .collect();
            let current = rec.checks_sha.is_empty() || rec.checks_sha == rec.head_sha;
            if !real.is_empty() && current {
                let mut item = base(
                    "checks_failing",
                    "Checks failed after your push",
                    format!(
                        "{} failed on {}, your last push.",
                        join_names(&real),
                        short(&rec.head_sha)
                    ),
                    action("Open failing check", &format!("{}/checks", row.url)),
                );
                // Only something outside the code turns it green: the cause
                // and what to do, and no fix to ask for.
                if row.next.code == crate::outside_cause::CODE {
                    item["label"] = json!("A check waits on something outside the code");
                    item["why"] = json!(row.next.text);
                    out.returned.push(item);
                    out.claimed.insert(key.clone());
                    continue;
                }
                let claim = on_it_of(ctx.claims, &key, &["fix"]);
                if row.author.coderhelm && claim.is_none() {
                    item["more"] = json!([{"label": "Ask CoderHelm to fix", "op": "fix"}]);
                }
                out.returned.push(with_on_it(item, claim));
                out.claimed.insert(key.clone());
                continue;
            }
        }

        // 4. Conflicts with main, or far behind with files changed under it.
        let conflicts = row.state == "conflicts" || rec.conflict == Some(true);
        let far_behind = rec.drift_behind >= FAR_BEHIND_COMMITS && !rec.drift_files.is_empty();
        if conflicts || far_behind {
            let files = rec.drift_files.clone();
            let why = if conflicts {
                if files.is_empty() {
                    "It conflicts with main. Merge main into your branch to resolve it.".to_string()
                } else {
                    format!(
                        "It conflicts with main in {}. Merge main into your branch to resolve it.",
                        join_names(&files)
                    )
                }
            } else {
                format!(
                    "Main moved {} commits under it, in {}. Merge main into your branch.",
                    rec.drift_behind,
                    join_names(&files)
                )
            };
            let mut item = base(
                "needs_merge_main",
                "Needs your merge of main",
                why,
                action("Update from main", &row.url),
            );
            item["files"] = json!(files);
            out.returned.push(item);
            out.claimed.insert(key.clone());
            continue;
        }

        // 6. An approval was dismissed: who needs to approve again.
        let dismissed = dismissed_approvers(rec);
        if !dismissed.is_empty() && row.reviews.approvals < row.reviews.required.max(1) {
            let who = dismissed
                .iter()
                .map(|w| format!("@{w}"))
                .collect::<Vec<_>>()
                .join(", ");
            let mut item = base(
                "approval_dismissed",
                "Approval dismissed",
                format!("{who} approved before your push; the approval was dismissed, so {who} needs to approve again."),
                action("Open pull request", &row.url),
            );
            item["who"] = json!(dismissed.first());
            out.returned.push(item);
            out.claimed.insert(key.clone());
            continue;
        }

        // 5. Approved and green, and merging is left to a person.
        if row.state == "ready_to_merge" {
            let claim = on_it_of(ctx.claims, &key, &["merge"]);
            let mut item = base(
                "ready_to_merge",
                "Ready to merge",
                "Approved and green. Merging it is left to a person on this repository."
                    .to_string(),
                action(
                    "Open pull request",
                    &format!(
                        "/foryou/pr?repo={}&number={}",
                        urlencoding::encode(&row.repo),
                        row.number
                    ),
                ),
            );
            item["more"] = json!([{"label": "Merge", "op": "merge"}]);
            if claim.is_some() {
                item = with_on_it(item, claim);
            }
            out.returned.push(item);
            out.claimed.insert(key.clone());
        }
    }

    // Open pull requests blocked by a red main whose repository the viewer
    // is not shown the task for were counted in `main_red`.
}

fn join_names(names: &[String]) -> String {
    let shown: Vec<&str> = names.iter().take(3).map(String::as_str).collect();
    let more = names.len().saturating_sub(shown.len());
    let mut s = shown.join(", ");
    if more > 0 {
        s.push_str(&format!(" and {more} more"));
    }
    s
}

fn rec_since(row: &Row, rec: &PrRecord) -> Value {
    json!(row
        .waiting_since
        .clone()
        .or_else(|| row.next.since.clone())
        .or_else(|| rfc3339(rec.updated_at))
        .unwrap_or_default())
}

/// People who approved and whose latest review was then dismissed.
pub fn dismissed_approvers(rec: &PrRecord) -> Vec<String> {
    let mut events: Vec<&crate::pr_record::ReviewEvent> =
        rec.review_log.iter().filter(|e| e.human).collect();
    events.sort_by_key(|e| e.at);
    let mut state: BTreeMap<String, (bool, &str)> = BTreeMap::new();
    for e in events {
        let k = lower(&e.who);
        let approved = state.get(&k).is_some_and(|(a, _)| *a) || e.state == "APPROVED";
        state.insert(k, (approved, e.state.as_str()));
    }
    state
        .into_iter()
        .filter(|(_, (approved, last))| *approved && *last == "DISMISSED")
        .map(|(who, _)| who)
        .collect()
}

// ── Reviews asked of the viewer ─────────────────────────────────────────────

fn re_reviews(ctx: &Ctx, out: &mut Signals) {
    for row in ctx.rows {
        if row.status.is_none() || row.draft || mine(ctx, row) {
            continue;
        }
        let Some(rec) = find_rec(ctx.records, &row.repo, row.number) else {
            continue;
        };
        if !rec.is_open() {
            continue;
        }
        let Some((_, review)) = rec.reviews.iter().find(|(who, r)| {
            is_me(ctx.login, who) && matches!(r.state.as_str(), "APPROVED" | "CHANGES_REQUESTED")
        }) else {
            continue;
        };
        // The author pushed after the viewer looked.
        let pushed = !rec.head_sha.is_empty()
            && review.sha != rec.head_sha
            && rec.last_author_action_at > review.at;
        if !pushed {
            continue;
        }
        let key = pr_key(&row.repo, row.number);
        let commits = rec
            .events
            .iter()
            .filter(|e| e.kind == "pushed" && e.at > review.at)
            .count() as u32;
        let from_compare = ctx.changed.get(&key_of(&row.repo, row.number));
        let (commits, files) = match from_compare {
            Some(c) => (c.commits.max(commits), c.files.clone()),
            None => (commits.max(1), Vec::new()),
        };
        let why = format!(
            "@{} pushed {} since you {}.",
            row.author.login,
            if commits == 1 {
                "1 commit".to_string()
            } else {
                format!("{commits} commits")
            },
            if review.state == "APPROVED" {
                "approved"
            } else {
                "asked for changes"
            }
        );
        out.reviews.push(json!({
            "key": key,
            "group": "reviews",
            "kind": "re_review",
            "label": "Review again",
            "where": key_of(&row.repo, row.number),
            "title": row.title,
            "why": why,
            "since": iso(rec.last_author_action_at),
            "who": row.author.login,
            "by_coderhelm": row.author.coderhelm,
            "action": action("Review the changes", &row.url),
            "more": [],
            "href": row.url,
            "pr": {"repo": row.repo, "number": row.number},
            "changed": {
                "commits": commits,
                "files": files,
                "since_review_at": iso(review.at),
            },
            "on_it": Value::Null,
        }));
        out.claimed.insert(key);
    }
}

// ── Deploys, security and the sprint ────────────────────────────────────────

fn deploys(ctx: &Ctx, out: &mut Signals) {
    // The latest deploy of each repository and environment.
    let mut latest: BTreeMap<(String, String), Vec<&Deploy>> = BTreeMap::new();
    for d in ctx.deploys {
        latest
            .entry((d.repo.to_ascii_lowercase(), d.env.clone()))
            .or_default()
            .push(d);
    }
    for ((_, env), mut runs) in latest {
        runs.sort_by_key(|d| d.at);
        let Some(last) = runs.last() else { continue };
        if last.outcome != "failed"
            || last.env_class != "production"
            || ctx.now - last.at > DEPLOY_KEEP_SECS
        {
            continue;
        }
        let since_ok = runs
            .iter()
            .rev()
            .find(|d| d.outcome == "succeeded")
            .map(|d| d.at)
            .unwrap_or(last.at - DEPLOY_LOOKBACK_SECS);
        let from = since_ok.max(last.at - DEPLOY_LOOKBACK_SECS);
        let merged: Vec<&PrRecord> = ctx
            .records
            .iter()
            .filter(|r| {
                r.repo.eq_ignore_ascii_case(&last.repo)
                    && r.status == "merged"
                    && r.closed_at > from
                    && r.closed_at <= last.at
            })
            .collect();
        let mine_merged: Vec<&&PrRecord> = merged
            .iter()
            .filter(|r| {
                (is_me(ctx.login, &r.merged_by) && !is_bot(&r.merged_by))
                    || (is_me(ctx.login, &r.author) && !is_bot(&r.author))
            })
            .collect();
        let Some(first) = mine_merged.last() else {
            continue;
        };
        let key = format!("deploy:{}:{}", last.repo, last.run_id);
        let href = format!(
            "https://github.com/{}/actions/runs/{}",
            last.repo, last.run_id
        );
        let on_it = on_it_of(ctx.claims, &key, &["revert"]);
        let mut more: Vec<Value> = Vec::new();
        if merged.len() == 1 && commit_is(merged[0], &last.head_sha) {
            more.push(json!({"label": "Revert", "op": "revert"}));
        }
        let item = json!({
            "key": key,
            "group": "fix",
            "kind": "deploy_failed",
            "label": "Deploy failed",
            "where": last.repo,
            "title": format!("The deploy to {env} failed after your merge of #{}", first.number),
            "why": format!("It started at {}. Your change was in it.", clock(last.at)),
            "since": iso(last.at),
            "who": Value::Null,
            "by_coderhelm": false,
            "action": action("Open failed deploy", &href),
            "more": more,
            "href": href,
            "pr": {"repo": first.repo, "number": first.number},
        });
        out.fix.push(with_on_it(item, on_it));
    }
}

/// A change of yours is in production and something got worse since.
fn worse_changes(ctx: &Ctx, out: &mut Signals) {
    for n in ctx.worse {
        let Some(who) = after_deploy::person(&n.merged_by, &n.author) else {
            continue;
        };
        if !is_me(ctx.login, &who) || ctx.now - n.at > after_deploy::WORSE_KEEP_SECS {
            continue;
        }
        let key = n.key();
        let on_it = on_it_of(ctx.claims, &key, &["fix", "revert"]);
        let item = json!({
            "key": key,
            "group": "fix",
            "kind": "change_worse",
            "label": "Worse after deploy",
            "where": n.repo,
            "title": format!("Something got worse after #{} was deployed", n.pr),
            "why": n.why.replace('`', ""),
            "since": iso(n.at),
            "who": Value::Null,
            "by_coderhelm": false,
            "action": action("Open pull request", &n.url),
            "more": [
                {"label": "Fix with CoderHelm", "op": "fix"},
                {"label": "Revert", "op": "revert"},
            ],
            "href": n.url,
            "pr": {"repo": n.repo, "number": n.pr},
        });
        out.fix.push(with_on_it(item, on_it));
    }
}

fn security(ctx: &Ctx, out: &mut Signals) {
    let day = 86_400;
    let owns = |repo: &str| {
        ctx.repos
            .iter()
            .find(|r| r.repo.eq_ignore_ascii_case(repo))
            .is_some_and(|r| r.owners.iter().any(|o| is_me(ctx.login, o)))
    };
    for row in ctx.rows {
        let Some(rec) = find_rec(ctx.records, &row.repo, row.number) else {
            continue;
        };
        if !rec.is_open() || rec.category != "security" || row.status.is_none() {
            continue;
        }
        let age = ctx.now - rec.created_at.max(1);
        let past = age - ctx.sla.days(&rec.severity) * day;
        // The owners of the repository, and the person the pull request
        // waits on.
        let needs_me = row.turn == "you" && !mine(ctx, row) && row.state != "checks_failing";
        if past <= 0 || !(owns(&row.repo) || needs_me) {
            continue;
        }
        let key = pr_key(&row.repo, row.number);
        // One section only: a pull request another signal already carries
        // for this person stays there.
        if out.claimed.contains(&key) {
            continue;
        }
        out.fix.push(json!({
            "key": key,
            "group": "fix",
            "kind": "security_sla",
            "label": "Security past its deadline",
            "where": key_of(&row.repo, row.number),
            "title": row.title,
            "why": format!(
                "A {} security fix, open {} days; the deadline is {} days. {}",
                if rec.severity.is_empty() { "low" } else { rec.severity.as_str() },
                age / day,
                ctx.sla.days(&rec.severity),
                row.next.text
            ),
            "since": iso(rec.created_at),
            "who": Value::Null,
            "by_coderhelm": row.author.coderhelm,
            "action": action(if needs_me { "Review the fix" } else { "Open pull request" }, &row.url),
            "more": [],
            "href": row.url,
            "pr": {"repo": row.repo, "number": row.number},
            "on_it": Value::Null,
        }));
        out.claimed.insert(key);
    }
    for a in ctx.alerts.iter().filter(|a| !a.has_pr) {
        let past = a.age_secs - ctx.sla.days(&a.severity) * day;
        if past <= 0 || !owns(&a.repo) {
            continue;
        }
        let href = format!("https://github.com/{}/security/dependabot/{}", a.repo, a.id);
        out.fix.push(json!({
            "key": format!("security:{}:{}", a.repo, a.id),
            "group": "fix",
            "kind": "security_sla",
            "label": "Security past its deadline",
            "where": a.repo,
            "title": format!("A {} alert has no fix yet", a.severity),
            "why": format!(
                "Open {} days; the deadline is {} days. No pull request fixes it.",
                a.age_secs / day,
                ctx.sla.days(&a.severity)
            ),
            "since": iso(ctx.now - a.age_secs),
            "who": Value::Null,
            "by_coderhelm": false,
            "action": action("Open alert", &href),
            "more": [],
            "href": href,
            "on_it": Value::Null,
        }));
    }
}

/// Days left when a ticket is at sprint risk: the sprint ends within
/// [`SPRINT_SOON_SECS`], the ticket is not done, and no pull request names
/// it. For you's `sprint_risk` item and Navigator's stuck detection both ask
/// this, so they never disagree about which tickets are at risk.
pub fn sprint_risk_days(t: &RiskTicket, has_pr: bool) -> Option<i64> {
    if t.secs_left >= SPRINT_SOON_SECS || t.secs_left < 0 || t.category == "done" {
        return None;
    }
    if has_pr || !matches!(t.category.as_str(), "new" | "indeterminate") {
        return None;
    }
    Some((t.secs_left as f64 / 86_400.0).ceil().max(1.0) as i64)
}

fn sprint_risk(ctx: &Ctx, out: &mut Signals) {
    for t in ctx.risk {
        // A pull request already names the ticket.
        let has_pr = ctx.rows.iter().any(|r| {
            r.title.to_ascii_uppercase().contains(&t.key)
                || r.head.to_ascii_uppercase().contains(&t.key)
        });
        let Some(days) = sprint_risk_days(t, has_pr) else {
            continue;
        };
        let give = t.category == "new" && matches!(t.fit.as_str(), "good" | "maybe");
        out.fix.push(json!({
            "key": format!("sprint:{}", t.key),
            "group": "fix",
            "kind": "sprint_risk",
            "label": "Sprint at risk",
            "where": t.key,
            "title": t.title,
            "why": format!(
                "The sprint ends in {days} {} and {} has no pull request.",
                if days == 1 { "day" } else { "days" },
                t.key
            ),
            "since": iso(ctx.now),
            "who": Value::Null,
            "by_coderhelm": false,
            "action": if give {
                action("Give to CoderHelm", &format!("/foryou?give={}", t.key))
            } else {
                action("Open ticket", &t.url)
            },
            "more": [],
            "href": t.url,
            "ticket": t.key,
            "on_it": Value::Null,
        }));
    }
}

// ── Admins ──────────────────────────────────────────────────────────────────

fn admin(ctx: &Ctx, out: &mut Signals) {
    if !ctx.is_admin {
        return;
    }
    if let Some(u) = ctx.held_update {
        out.asks.push(json!({
            "key": format!("update:{}", u.version),
            "group": "asks",
            "kind": "update_held",
            "label": "Update held",
            "where": "Settings, System",
            "title": format!("CoderHelm {} waits for your approval", u.version),
            "why": u.why,
            "since": iso(u.since),
            "who": Value::Null,
            "by_coderhelm": true,
            "action": action("Review the update", "/settings/system"),
            "more": [],
            "href": "/settings/system",
            "admin": true,
            "on_it": Value::Null,
        }));
    }
    for b in ctx.blocked {
        out.asks.push(json!({
            "key": format!("blocked:{}#{}", b.repo, b.number),
            "group": "asks",
            "kind": "merge_blocked",
            "label": "Merge blocked",
            "where": key_of(&b.repo, b.number),
            "title": b.title,
            "why": b.reason,
            "since": iso(b.since),
            "who": Value::Null,
            "by_coderhelm": true,
            "action": action("Open pull request", &b.url),
            "more": [],
            "href": b.url,
            "admin": true,
            "pr": {"repo": b.repo, "number": b.number},
            "on_it": Value::Null,
        }));
    }
}

/// Merges CoderHelm holds, with the reason GitHub gives
/// (`merge_standing::Standing::blocked_why`), for the open pull requests of
/// CoderHelm's own runs.
pub fn blocked_merges(
    recs: &[PrRecord],
    runs: &std::collections::HashMap<String, crate::pr_view::RunJoin>,
) -> Vec<BlockedMerge> {
    let mut out: Vec<BlockedMerge> = recs
        .iter()
        .filter(|r| r.is_open() && !r.coderhelm.run_id.is_empty())
        .filter_map(|r| {
            let s = runs.get(&r.coderhelm.run_id)?.standing.as_ref()?;
            let why = s.blocked_why.as_ref()?;
            Some(BlockedMerge {
                repo: r.repo.clone(),
                number: r.number,
                title: r.title.clone(),
                url: r.url.clone(),
                reason: format!("{}.", why.line(&r.head_sha)),
                since: r.updated_at,
            })
        })
        .collect();
    out.sort_by(|a, b| (a.since, &a.repo, a.number).cmp(&(b.since, &b.repo, b.number)));
    out
}

/// An update held for approval, from the updater's status answer: a pending
/// update waiting in review (`pending.status == "review"`).
pub fn held_update_of(status: &Value, now: i64) -> Option<HeldUpdate> {
    let p = &status["pending"];
    if p["status"] != "review" {
        return None;
    }
    let version = p["version"].as_str().unwrap_or("").to_string();
    if version.is_empty() {
        return None;
    }
    let hold = p["hold"].as_str().unwrap_or("").trim();
    Some(HeldUpdate {
        version,
        why: if hold.is_empty() {
            "It changes permissions or data, so an admin confirms it in Settings, System first."
                .into()
        } else {
            hold.to_string()
        },
        since: p["started_at"]
            .as_str()
            .and_then(|s| chrono::DateTime::parse_from_rfc3339(s).ok())
            .map(|d| d.timestamp())
            .unwrap_or(now),
    })
}

/// Navigator's stuck items that concern `login`, as For you items: the
/// person's slice of what Navigator shows the whole team (`navigator_stuck`).
/// An item is built only when the person is one of the people it names, and
/// not for a ticket or link `shown` already carries (the same case is not
/// listed twice).
pub fn course_items(
    login: &str,
    stuck: &[crate::course_stuck::StuckDetail],
    shown: &[Value],
) -> Vec<Value> {
    let seen = |s: &crate::course_stuck::StuckDetail| {
        shown.iter().any(|v| {
            v["ticket"].as_str() == Some(s.key.as_str())
                || v["href"].as_str() == Some(s.url.as_str())
        })
    };
    stuck
        .iter()
        .filter(|s| s.people.iter().any(|p| is_me(login, p)) && !seen(s))
        .map(|s| {
            let label = match s.kind.as_str() {
                "run_stalled" => "Run stalled",
                "needs_input_unanswered" => "Run waiting for you",
                "run_failed" => "Run failed",
                "review_waiting" => "Waiting for review",
                "checks_red" => "Checks red",
                "approved_not_merged" => "Approved, not merged",
                "merge_queue_failed" => "Left the merge queue",
                "no_activity" => "Nothing started",
                "chain_at_risk" => "Unlikely to finish in the sprint",
                "blocked_on_stuck" => "Blocked by stuck work",
                _ => "Stuck",
            };
            let (act_label, href) = match &s.action {
                Some(a) => (a.label.clone(), s.url.clone()),
                None => ("Open".to_string(), s.url.clone()),
            };
            json!({
                "key": format!("course:{}:{}", s.key, s.kind),
                "group": "fix",
                "kind": s.kind,
                "label": label,
                "where": s.key,
                "title": s.key,
                "why": s.reason,
                "since": iso(s.since),
                "who": Value::Null,
                "by_coderhelm": false,
                "action": action(&act_label, &href),
                "more": [],
                "href": href,
                "ticket": s.key,
                "on_it": Value::Null,
            })
        })
        .collect()
}

/// The viewer's signals.
pub fn compute(ctx: &Ctx) -> Signals {
    let mut out = Signals::default();
    main_red(ctx, &mut out);
    own_prs(ctx, &mut out);
    re_reviews(ctx, &mut out);
    deploys(ctx, &mut out);
    worse_changes(ctx, &mut out);
    security(ctx, &mut out);
    sprint_risk(ctx, &mut out);
    admin(ctx, &mut out);
    let by_since = |a: &Value, b: &Value| {
        a["since"]
            .as_str()
            .unwrap_or("")
            .cmp(b["since"].as_str().unwrap_or(""))
    };
    out.fix.sort_by(by_since);
    out.reviews.sort_by(by_since);
    out.returned.sort_by(by_since);
    out.asks.sort_by(by_since);
    out
}

/// The item for `key` among a viewer's signals (`POST /api/foryou/act` reads
/// the item again this way, never from the request).
pub fn find<'a>(s: &'a Signals, key: &str) -> Option<&'a Value> {
    s.fix
        .iter()
        .chain(&s.reviews)
        .chain(&s.returned)
        .chain(&s.asks)
        .find(|i| i["key"] == key)
}

/// Whether `item` offers `op` (as a secondary action or its primary).
pub fn offers(item: &Value, op: &str) -> bool {
    item["more"]
        .as_array()
        .into_iter()
        .flatten()
        .any(|m| m["op"] == op)
        || item["action"]["op"] == op
}

/// Sort-key prefix of what a person asked CoderHelm to do about an item
/// (settings table, `pk` = team id), kept [`CLAIM_SECS`].
pub const CLAIM_PREFIX: &str = "FORYOU#ACT#";

pub fn claim_sk(key: &str, op: &str) -> String {
    format!("{CLAIM_PREFIX}{key}#{op}")
}

fn claim_attr<'a>(item: &'a crate::pr_record::Item, k: &str) -> &'a str {
    item.get(k)
        .and_then(|v| v.as_s().ok())
        .map(String::as_str)
        .unwrap_or("")
}

/// A claim from its item; `None` once it has expired (the table's TTL runs
/// late).
pub fn claim_from_item(item: &crate::pr_record::Item, now: i64) -> Option<ActClaim> {
    let n = |k: &str| {
        item.get(k)
            .and_then(|v| v.as_n().ok())
            .and_then(|n| n.parse::<i64>().ok())
            .unwrap_or(0)
    };
    let at = n("at");
    if at == 0 || now - at > CLAIM_SECS {
        return None;
    }
    Some(ActClaim {
        key: claim_attr(item, "item_key").to_string(),
        op: claim_attr(item, "op").to_string(),
        by: claim_attr(item, "by").to_string(),
        at,
        href: claim_attr(item, "href").to_string(),
        what: claim_attr(item, "what").to_string(),
    })
}

/// Writes the ask of `by` unless the same ask is live (`Ok(false)`).
#[allow(clippy::too_many_arguments)]
pub async fn take_claim(
    dynamo: &aws_sdk_dynamodb::Client,
    table: &str,
    team: &str,
    key: &str,
    op: &str,
    by: &str,
    what: &str,
    t: i64,
) -> Result<bool, String> {
    use aws_sdk_dynamodb::types::AttributeValue;
    let s = |v: &str| AttributeValue::S(v.to_string());
    let n = |v: i64| AttributeValue::N(v.to_string());
    let r = dynamo
        .put_item()
        .table_name(table)
        .item("pk", s(team))
        .item("sk", s(&claim_sk(key, op)))
        .item("item_key", s(key))
        .item("op", s(op))
        .item("by", s(by))
        .item("what", s(what))
        .item("href", s(""))
        .item("at", n(t))
        .item("ttl", n(t + CLAIM_SECS + 3_600))
        .condition_expression("attribute_not_exists(sk) OR #a < :old")
        .expression_attribute_names("#a", "at")
        .expression_attribute_values(":old", n(t - CLAIM_SECS))
        .send()
        .await;
    match r {
        Ok(_) => Ok(true),
        Err(e)
            if e.as_service_error()
                .is_some_and(|x| x.is_conditional_check_failed_exception()) =>
        {
            Ok(false)
        }
        Err(e) => Err(e.to_string()),
    }
}

/// A claim's words, by what was asked.
pub fn claim_words(op: &str) -> &'static str {
    match op {
        "fix" => "a fix run is working on it",
        "revert" => "CoderHelm is opening a revert pull request",
        _ => "merged",
    }
}

#[cfg(test)]
mod tests;
