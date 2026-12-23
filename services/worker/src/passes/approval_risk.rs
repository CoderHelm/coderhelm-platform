//! Rates a pull request at its commit and, where an admin turned that on,
//! approves what the team's policy allows (`common::approval_risk` holds the
//! rules; this reads GitHub for them and posts).
//!
//! The order a look keeps:
//! 1. an approval that no longer fits (a new commit, a new base, the
//!    setting) is taken back before anything else is read;
//! 2. everything the rating rests on is read; a read GitHub fails ends the
//!    look with nothing approved;
//! 3. the rating is written down;
//! 4. in [`Mode::Approve`] only, the head, the base, the policy and the
//!    setting are read once more, and the review is pinned to the commit
//!    that was rated.

use std::collections::BTreeMap;

use common::approval_risk::{
    self as risk, Approval, Changed, Checks, Evidence, Level, Mode, PolicyRead, Rating,
};
use common::e2e::owners::{owners_of, CODEOWNERS_PATHS};
use common::messages::{PrCareMessage, WorkerMessage};
use serde_json::Value;
use tracing::{info, warn};

use super::reviewer_guide::State as CheckState;
use crate::clients::github::GitHubClient;
use crate::WorkerState;

type Error = Box<dyn std::error::Error + Send + Sync>;

/// GitHub lists at most this many files of a pull request.
const MAX_FILES: usize = 3000;
/// GitHub lists at most this many of its commits.
const MAX_COMMITS: usize = 250;

fn now() -> i64 {
    chrono::Utc::now().timestamp()
}

/// One look at a pull request.
pub async fn look(state: &WorkerState, msg: &PrCareMessage) {
    if let Err(e) = look_at(state, msg).await {
        warn!(repo = %msg.repo, pr = msg.number, error = %e, "Risk rating: nothing decided, a read or write failed");
    }
}

fn text(v: &Value, p: &str) -> String {
    v.pointer(p).and_then(Value::as_str).unwrap_or("").into()
}

async fn look_at(state: &WorkerState, msg: &PrCareMessage) -> Result<(), Error> {
    let table = &state.config.settings_table_name;
    let (team, repo, number) = (&msg.team_id, &msg.repo, msg.number);
    let mode = risk::mode(&state.dynamo, table, team, repo).await?;
    let was = risk::load(&state.dynamo, table, team, repo, number)
        .await?
        .map(|(r, _)| r)
        .unwrap_or_default();
    let stands = was.approval.clone().filter(Approval::stands);
    if mode == Mode::Off && stands.is_none() {
        return Ok(());
    }
    let (owner, name) = repo.split_once('/').ok_or("no repository named")?;
    let gh = GitHubClient::new(
        &state.secrets.github_app_id,
        &state.secrets.github_private_key,
        msg.installation_id,
        &state.http,
    )?;
    let pr = gh.get_pull_request(owner, name, number).await?;
    if text(&pr, "/state") != "open" {
        return Ok(());
    }
    // 1. One that no longer fits goes first, whatever else can be read.
    let mut stands = stands;
    if let Some(a) = &stands {
        let is = Rating {
            head: text(&pr, "/head/sha"),
            base_ref: text(&pr, "/base/ref"),
            ..Default::default()
        };
        if let Some(why) = risk::take_back(a, &is, mode) {
            take_back(state, msg, &gh, a, &why).await?;
            stands = None;
        } else {
            let reviews = gh.list_pr_reviews(owner, name, number).await?;
            match on_github(&reviews, &a.head) {
                OnGitHub::Stands(_) => {}
                // It was written down and never posted.
                OnGitHub::Never => stands = None,
                OnGitHub::Dismissed => {
                    ended(state, msg, a, risk::DISMISSED).await?;
                    stands = None;
                }
            }
        }
    }
    if mode == Mode::Off {
        return Ok(());
    }
    // 2. and 3.
    let policy_at = gh.get_ref(owner, name, &text(&pr, "/base/ref")).await?;
    let policy = read_policy(&gh, owner, name, &policy_at).await;
    let e = read(state, msg, &gh, &pr, &policy_at).await?;
    let reasons = risk::reasons(&e);
    let level = risk::rate(&reasons);
    let blocked_by = risk::decide(level, &e, &policy);
    let rated = Rating {
        repo: repo.clone(),
        number,
        head: e.head.clone(),
        base_ref: e.base_ref.clone(),
        level,
        reasons,
        blocked_by,
        policy,
        mode,
        rated_at: now(),
        ..Default::default()
    };
    let saved = risk::update(&state.dynamo, table, team, repo, number, now(), |r| {
        let keep = (r.approval.clone(), r.asked_at);
        let allowed_at = if !rated.allowed() {
            0
        } else if r.head == rated.head && r.allowed_at != 0 {
            r.allowed_at
        } else {
            now()
        };
        *r = Rating {
            approval: keep.0,
            asked_at: keep.1,
            allowed_at,
            ..rated.clone()
        };
        true
    })
    .await?
    .ok_or("the rating wasn't kept")?;
    info!(repo = %repo, pr = number, level = ?saved.level, allowed = saved.allowed(), mode = saved.mode.as_str(), "Risk rated");

    if let Some(a) = &stands {
        if let Some(why) = risk::take_back(a, &saved, mode) {
            take_back(state, msg, &gh, a, &why).await?;
        }
        return Ok(());
    }
    if mode == Mode::Approve && saved.allowed() && !saved.dismissed() {
        approve(state, msg, &gh, &saved).await?;
    }
    Ok(())
}

async fn read_policy(gh: &GitHubClient, owner: &str, name: &str, sha: &str) -> PolicyRead {
    let text = gh
        .read_file_if_exists(owner, name, risk::POLICY_PATH, sha)
        .await
        .map_err(|e| common::truncate_str(&e.to_string(), 200).to_string());
    PolicyRead::of(text, sha)
}

/// The CODEOWNERS file in force on the base: the first of the places GitHub
/// looks. `Err` when one couldn't be read.
async fn read_owners(
    gh: &GitHubClient,
    owner: &str,
    name: &str,
    sha: &str,
) -> Result<Option<String>, Error> {
    for path in CODEOWNERS_PATHS {
        if let Some(t) = gh.read_file_if_exists(owner, name, path, sha).await? {
            return Ok(Some(t));
        }
    }
    Ok(None)
}

/// A pull request's files as GitHub lists them, for the rating.
fn changed(files: &[Value]) -> Vec<Changed> {
    files
        .iter()
        .map(|f| Changed {
            path: text(f, "/filename"),
            from: text(f, "/previous_filename"),
            status: text(f, "/status"),
            additions: f["additions"].as_u64().unwrap_or(0),
            deletions: f["deletions"].as_u64().unwrap_or(0),
            has_patch: f["patch"].is_string(),
        })
        .collect()
}

/// The lowest level the diff allows and why: the floor a description may
/// state, the reviewer's sensitive areas, and checks made to ask less. A
/// file moved away counts under its old path too.
fn floor(
    files: &[Value],
    importers: &std::collections::HashMap<String, usize>,
) -> (Level, Vec<String>) {
    let mut diff: Vec<(String, String, String)> = Vec::new();
    for f in files {
        let (path, from) = (text(f, "/filename"), text(f, "/previous_filename"));
        let (status, patch) = (text(f, "/status"), text(f, "/patch"));
        if !from.is_empty() {
            diff.push((from, status.clone(), patch.clone()));
        }
        diff.push((path, status, patch));
    }
    let f = super::pr_risk::floor(&diff, importers);
    let (mut level, mut why) = (f.level, f.reasons);
    let (score, detail, hard) = super::review_risk::classify_sensitive(&diff);
    // A deletion alone scores 10: the rating says deletions itself.
    if hard.is_none() && score >= 30 {
        level = level.max(Level::Medium);
        why.push(format!(
            "Touches {}",
            detail
                .replace(", file deletion", "")
                .replace(
                    "sensitive-adjacent additions",
                    "code about sign in, secrets or payments"
                )
                .replace("infra/ci", "infrastructure or CI")
        ));
    }
    let weaker = common::pr_care::weakened(&diff);
    if !weaker.is_empty() {
        level = level.max(Level::Medium);
        why.push(format!(
            "Makes a check ask less: {}",
            weaker
                .iter()
                .take(2)
                .cloned()
                .collect::<Vec<_>>()
                .join("; ")
        ));
    }
    (level, why)
}

/// Where the head's checks stand, CoderHelm's own left out.
fn checks(listing: &Value) -> Checks {
    let all: Vec<_> = super::reviewer_guide::checks_of(listing)
        .into_iter()
        .filter(|c| !super::is_own_login(&c.name))
        .collect();
    let any = |s: CheckState| all.iter().any(|c| c.state == s);
    if any(CheckState::Failed) {
        Checks::Red
    } else if any(CheckState::Running) {
        Checks::Running
    } else if any(CheckState::Passed) {
        Checks::Green
    } else {
        Checks::None
    }
}

/// Who asks for changes now: each reviewer's newest review that took a side.
fn changes_asked(reviews: &Value) -> Vec<String> {
    let mut newest: BTreeMap<String, bool> = BTreeMap::new();
    for r in reviews.as_array().into_iter().flatten() {
        let asks = match r["state"].as_str() {
            Some("CHANGES_REQUESTED") => true,
            Some("APPROVED" | "DISMISSED") => false,
            _ => continue,
        };
        newest.insert(text(r, "/user/login"), asks);
    }
    let mut out: Vec<String> = newest
        .into_iter()
        .filter(|(_, asks)| *asks)
        .map(|(who, _)| {
            if super::is_own_login(&who) {
                "CoderHelm's review".to_string()
            } else {
                who
            }
        })
        .collect();
    out.dedup();
    out
}

/// Whether CoderHelm wrote any of its commits, as GitHub credits them.
fn has_own_commit(commits: &[Value]) -> bool {
    commits.iter().any(|c| {
        ["/author/login", "/committer/login"]
            .iter()
            .any(|p| super::is_own_login(&text(c, p)))
    })
}

/// Everything the rating rests on. An answer GitHub didn't give is an error,
/// except for the owners and the history, which the rating says it lacks.
async fn read(
    state: &WorkerState,
    msg: &PrCareMessage,
    gh: &GitHubClient,
    pr: &Value,
    base_sha: &str,
) -> Result<Evidence, Error> {
    let (owner, name) = msg.repo.split_once('/').ok_or("no repository named")?;
    let (head, base_ref) = (text(pr, "/head/sha"), text(pr, "/base/ref"));
    let files = gh.list_pull_files_all(owner, name, msg.number).await?;
    let commits = gh.list_pr_commits_all(owner, name, msg.number).await?;
    let reviews = gh.list_pr_reviews(owner, name, msg.number).await?;
    let ci = gh.list_ci_for_ref(owner, name, &head).await?;
    let default = text(pr, "/base/repo/default_branch");
    let base_guarded =
        base_ref == default || gh.branch_is_protected(owner, name, &base_ref).await?;

    let diff: Vec<(String, String, String)> = files
        .iter()
        .map(|f| (text(f, "/filename"), text(f, "/status"), text(f, "/patch")))
        .collect();
    let importers =
        super::pr_risk::importers(state, &msg.team_id, msg.installation_id, &msg.repo, &diff).await;
    let (floor, floor_reasons) = floor(&files, &importers);
    let files = changed(&files);
    let said = pr["changed_files"].as_u64().unwrap_or(u64::MAX);

    let owners = read_owners(gh, owner, name, base_sha).await;
    let owners_read = owners.is_ok();
    let owned = match owners.ok().flatten() {
        None => BTreeMap::new(),
        Some(t) => files
            .iter()
            .flat_map(|f| [&f.path, &f.from])
            .filter(|p| !p.is_empty())
            .filter_map(|p| Some((p.clone(), owners_of(&t, p)?)))
            .collect(),
    };

    let since = now() - risk::REVERT_DAYS * 86_400;
    let history = common::pr_history::repo_since(
        &state.dynamo,
        &state.config.settings_table_name,
        &msg.team_id,
        &msg.repo,
        since,
    )
    .await;
    let history_read = history.is_ok();
    let reverted = reverted(&history.unwrap_or_default(), &files, msg.number);

    let own = super::is_own_login(&text(pr, "/user/login")) || has_own_commit(&commits);
    Ok(Evidence {
        complete: files.len() as u64 == said
            && files.len() < MAX_FILES
            && commits.len() < MAX_COMMITS,
        head,
        base_ref,
        base_sha: base_sha.to_string(),
        files,
        floor,
        floor_reasons,
        owned,
        owners_read,
        reverted,
        history_read,
        draft: pr["draft"].as_bool().unwrap_or(true),
        fork: pr.pointer("/head/repo/id").and_then(Value::as_u64)
            != pr.pointer("/base/repo/id").and_then(Value::as_u64),
        base_guarded,
        own,
        checks: checks(&ci),
        changes_asked: changes_asked(&reviews),
    })
}

/// Reverted pull requests that touched one of these files.
fn reverted(history: &[common::pr_history::History], files: &[Changed], own: u64) -> Vec<u64> {
    let mut out: Vec<u64> = history
        .iter()
        .filter(|h| h.reverted_by.is_some() && h.number != own)
        .filter(|h| {
            h.files
                .iter()
                .any(|p| files.iter().any(|f| f.path == *p || f.from == *p))
        })
        .map(|h| h.number)
        .collect();
    out.sort_unstable();
    out.dedup();
    out
}

/// Posts the approval, once everything it rests on is read again.
async fn approve(
    state: &WorkerState,
    msg: &PrCareMessage,
    gh: &GitHubClient,
    r: &Rating,
) -> Result<(), Error> {
    let table = &state.config.settings_table_name;
    let (owner, name) = msg.repo.split_once('/').ok_or("no repository named")?;
    // One posted for this commit whose record was lost is taken up, not
    // posted twice.
    let reviews = gh.list_pr_reviews(owner, name, msg.number).await?;
    let mut a = Approval {
        head: r.head.clone(),
        base_ref: r.base_ref.clone(),
        at: now(),
        ..Default::default()
    };
    a.review_id = match on_github(&reviews, &r.head) {
        OnGitHub::Stands(id) => id,
        OnGitHub::Dismissed | OnGitHub::Never => {
            let pr = gh.get_pull_request(owner, name, msg.number).await?;
            let same = text(&pr, "/state") == "open"
                && pr["draft"].as_bool() == Some(false)
                && text(&pr, "/head/sha") == r.head
                && text(&pr, "/base/ref") == r.base_ref;
            let tip = gh.get_ref(owner, name, &r.base_ref).await?;
            let policy = if tip == r.policy.sha {
                r.policy.clone()
            } else {
                read_policy(gh, owner, name, &tip).await
            };
            let mode = risk::mode(&state.dynamo, table, &msg.team_id, &msg.repo).await?;
            if !same || policy.error.is_some() || policy.policy != r.policy.policy {
                info!(repo = %msg.repo, pr = msg.number, "Risk approval: something changed since the rating, looking again");
                again(state, msg).await;
                return Ok(());
            }
            if mode != Mode::Approve || !changes_asked(&reviews).is_empty() {
                return Ok(());
            }
            write_down(state, msg, &a).await?;
            super::review_verdict::approve_by_risk(
                gh,
                owner,
                name,
                msg.number,
                &r.head,
                &risk::approval_body(r),
            )
            .await?
        }
    };
    write_down(state, msg, &a).await?;
    audit(
        state,
        msg,
        "risk_approval",
        &format!("approved as low risk at {}", r.head),
    )
    .await;
    info!(repo = %msg.repo, pr = msg.number, head = %r.head, "Approved as low risk");
    Ok(())
}

async fn write_down(state: &WorkerState, msg: &PrCareMessage, a: &Approval) -> Result<(), Error> {
    risk::update(
        &state.dynamo,
        &state.config.settings_table_name,
        &msg.team_id,
        &msg.repo,
        msg.number,
        now(),
        |x| {
            x.approval = Some(a.clone());
            true
        },
    )
    .await?;
    Ok(())
}

/// What GitHub holds of CoderHelm's approval by risk of one commit.
#[derive(Debug, PartialEq, Eq)]
enum OnGitHub {
    Stands(u64),
    Dismissed,
    Never,
}

fn on_github(reviews: &Value, head: &str) -> OnGitHub {
    let mut out = OnGitHub::Never;
    for r in reviews.as_array().into_iter().flatten() {
        if r["commit_id"].as_str() != Some(head) || !super::review_verdict::by_risk(r) {
            continue;
        }
        match (r["state"].as_str(), r["id"].as_u64()) {
            (Some("APPROVED"), Some(id)) => return OnGitHub::Stands(id),
            (Some("DISMISSED"), _) => out = OnGitHub::Dismissed,
            _ => {}
        }
    }
    out
}

async fn take_back(
    state: &WorkerState,
    msg: &PrCareMessage,
    gh: &GitHubClient,
    a: &Approval,
    why: &str,
) -> Result<(), Error> {
    let (owner, name) = msg.repo.split_once('/').ok_or("no repository named")?;
    // Failing leaves the record as it is, so the next look tries again.
    super::review_verdict::take_back_risk_approvals(gh, owner, name, msg.number, why).await?;
    ended(state, msg, a, why).await
}

/// Writes down that an approval no longer stands, and why.
async fn ended(
    state: &WorkerState,
    msg: &PrCareMessage,
    a: &Approval,
    why: &str,
) -> Result<(), Error> {
    risk::update(
        &state.dynamo,
        &state.config.settings_table_name,
        &msg.team_id,
        &msg.repo,
        msg.number,
        now(),
        |r| match r
            .approval
            .as_mut()
            .filter(|x| x.head == a.head && x.at == a.at)
        {
            Some(x) => {
                x.taken_back_at = now();
                x.taken_back_why = why.to_string();
                true
            }
            None => false,
        },
    )
    .await?;
    audit(
        state,
        msg,
        "risk_approval",
        &format!("approval taken back: {why}"),
    )
    .await;
    info!(repo = %msg.repo, pr = msg.number, why, "Approval by risk taken back");
    Ok(())
}

/// One line in the team's audit log: CoderHelm acted under their setting.
async fn audit(state: &WorkerState, msg: &PrCareMessage, action: &str, detail: &str) {
    let row = common::audit_row::item(&common::audit_row::Row {
        team_id: &msg.team_id,
        actor: "CoderHelm",
        actor_id: "coderhelm",
        action,
        role_id: "",
        role_name: "",
        detail: &format!("{}#{}: {detail}", msg.repo, msg.number),
    });
    if let Err(e) = state
        .dynamo
        .put_item()
        .table_name(&state.config.settings_table_name)
        .set_item(Some(row))
        .send()
        .await
    {
        warn!(repo = %msg.repo, pr = msg.number, action, error = %e, "Audit row not written");
    }
}

async fn again(state: &WorkerState, msg: &PrCareMessage) {
    super::pr_care::queue(
        state,
        &WorkerMessage::ApprovalRisk(msg.clone()),
        risk::SETTLE_SECS as i32,
    )
    .await;
}

/// Pull requests whose approval stands and whose events may never have come:
/// looked at again. Only repositories where approvals are on are read.
pub async fn sweep(state: &WorkerState) -> usize {
    let table = &state.config.settings_table_name;
    let mut asked = 0;
    for team in super::learning_wait::teams(state).await {
        let modes = match risk::modes(&state.dynamo, table, &team).await {
            Ok(m) => m,
            Err(e) => {
                warn!(team_id = %team, error = %e, "Could not read which repositories approve by risk");
                continue;
            }
        };
        for (repo, _) in modes.iter().filter(|(_, m)| **m == Mode::Approve) {
            let rated =
                risk::list_ratings(&state.dynamo, table, &team, &risk::repo_prefix(repo)).await;
            let open: Vec<Rating> = rated
                .unwrap_or_default()
                .into_iter()
                .filter(|r| r.approval.as_ref().is_some_and(Approval::stands))
                .filter(|r| now() - r.rated_at < 14 * 86_400)
                .collect();
            if open.is_empty() {
                continue;
            }
            let Some(installation_id) =
                super::review_reminder::team_installation_id(state, &team).await
            else {
                continue;
            };
            for r in open {
                let msg = PrCareMessage {
                    team_id: team.clone(),
                    installation_id,
                    repo: r.repo,
                    number: r.number,
                };
                let wait = (asked as i32 * 5).min(600);
                if super::pr_care::queue(state, &WorkerMessage::ApprovalRisk(msg), wait).await {
                    asked += 1;
                }
            }
        }
    }
    asked
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use std::collections::HashMap;

    fn f(path: &str, status: &str, patch: &str) -> Value {
        json!({ "filename": path, "status": status, "patch": patch, "additions": 1, "deletions": 0 })
    }

    fn level(files: &[Value]) -> (Level, String) {
        let (l, why) = floor(files, &HashMap::new());
        (l, why.join("; "))
    }

    #[test]
    fn what_the_diff_touches_sets_the_floor() {
        let plain = f(
            "src/cart/total.ts",
            "modified",
            "+const total = sum(lines);",
        );
        assert_eq!(
            level(std::slice::from_ref(&plain)),
            (Level::Low, String::new())
        );
        let (l, why) = level(&[f("src/auth/session.ts", "modified", "+x")]);
        assert_eq!(l, Level::High, "{why}");
        // Moved out of its folder, it is still that file.
        let mut moved = f("src/misc/session.ts", "renamed", "+x");
        moved["previous_filename"] = json!("src/auth/session.ts");
        assert_eq!(level(&[moved]).0, Level::High);
        let (l, why) = level(&[f("src/cart/pay.ts", "modified", "+const token = read();")]);
        assert_eq!(l, Level::Medium);
        assert!(why.contains("sign in, secrets or payments"), "{why}");
        let (l, why) = level(&[
            plain,
            f(
                "src/cart/total.test.ts",
                "modified",
                "-it('adds', () => {\n+it.skip('adds', () => {",
            ),
        ]);
        assert_eq!(l, Level::Medium);
        assert!(why.contains("Makes a check ask less"), "{why}");
    }

    #[test]
    fn checks_are_green_only_when_one_passed_and_none_is_left() {
        let run = |name: &str, status: &str, end: Option<&str>| json!({ "name": name, "status": status, "conclusion": end, "started_at": "2026-01-01T00:00:00Z" });
        let of = |v: &[Value]| checks(&json!({ "check_runs": v }));
        let ok = run("tests", "completed", Some("success"));
        assert_eq!(of(&[]), Checks::None);
        assert_eq!(of(std::slice::from_ref(&ok)), Checks::Green);
        assert_eq!(
            of(&[run("lint", "completed", Some("skipped"))]),
            Checks::None
        );
        assert_eq!(
            of(&[ok.clone(), run("lint", "in_progress", None)]),
            Checks::Running
        );
        assert_eq!(
            of(&[
                ok,
                run("lint", "in_progress", None),
                run("e2e", "completed", Some("failure"))
            ]),
            Checks::Red
        );
        // CoderHelm's own check never counts as one that passed.
        assert_eq!(
            of(&[run("CoderHelm review", "completed", Some("success"))]),
            Checks::None
        );
    }

    fn review(id: u64, who: &str, state: &str, commit: &str, body: &str) -> Value {
        json!({ "id": id, "user": { "login": who, "type": if who.ends_with("[bot]") { "Bot" } else { "User" } }, "state": state, "commit_id": commit, "body": body })
    }

    #[test]
    fn whoever_asks_for_changes_last_stands_in_the_way() {
        let r = json!([
            review(1, "dana", "CHANGES_REQUESTED", "a", "no"),
            review(2, "sam", "CHANGES_REQUESTED", "a", "no"),
            review(3, "dana", "APPROVED", "a", ""),
            review(4, "sam", "COMMENTED", "a", "still thinking"),
            review(5, "coderhelm[bot]", "CHANGES_REQUESTED", "a", "a bug"),
        ]);
        assert_eq!(changes_asked(&r), ["CoderHelm's review", "sam"]);
        assert!(changes_asked(&json!([])).is_empty());
    }

    #[test]
    fn only_its_own_approval_by_risk_at_the_same_commit_is_taken_up() {
        let mark = risk::MARKER;
        let r = json!([
            review(1, "coderhelm[bot]", "APPROVED", "a", "Reviewed the code."),
            review(2, "dana", "APPROVED", "a", mark),
            review(3, "coderhelm[bot]", "DISMISSED", "a", mark),
            review(4, "coderhelm[bot]", "APPROVED", "b", mark),
        ]);
        assert_eq!(on_github(&r, "a"), OnGitHub::Dismissed);
        assert_eq!(on_github(&r, "b"), OnGitHub::Stands(4));
        assert_eq!(on_github(&r, "c"), OnGitHub::Never);
    }

    #[test]
    fn a_commit_of_its_own_and_a_revert_of_the_same_file_are_seen() {
        let by = |who: &str| json!({ "author": { "login": who }, "committer": { "login": "web-flow" }, "commit": { "message": "by coderhelm[bot]" } });
        // GitHub's credit counts, never what a message says.
        assert!(!has_own_commit(&[by("dana")]));
        assert!(has_own_commit(&[by("dana"), by("coderhelm[bot]")]));

        let past = |number: u64, file: &str, undone: bool| common::pr_history::History {
            number,
            files: vec![file.into()],
            reverted_by: undone.then(|| ("fernway/shop".to_string(), 90, 1)),
            ..Default::default()
        };
        let rows = [
            past(41, "src/cart/total.ts", true),
            past(42, "src/cart/total.ts", false),
            past(43, "src/other.ts", true),
            past(50, "src/cart/total.ts", true),
        ];
        let files = changed(&[f("src/cart/total.ts", "modified", "+x")]);
        assert_eq!(reverted(&rows, &files, 50), [41]);
    }
}
