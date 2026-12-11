//! Chat's tools for reading into one pull request and the run behind it.
//! All read only, for any pull request in the team's repositories and any
//! of the team's runs, through the team's GitHub installation:
//!
//! - [`CHANGES`]: what a pull request changed (files, patches, commits) and
//!   why the coder changed it: the run's plan and task notes, its progress
//!   notes and the reasoning the agent logged while it worked.
//! - [`MERGE_STATE`]: why a pull request can or can't merge on GitHub:
//!   mergeable state, checks, required reviews, branch protection and
//!   rulesets, and whether auto-merge is on.
//! - [`RUN_GAPS`]: what a run's plan left open, from the plan reviews the
//!   run kept, the pull request's open items and its notes.
//!
//! Where GitHub refuses a read (branch protection needs the app's
//! Administration permission), the answer names exactly that, never a
//! general "can't tell".

use serde_json::{json, Value};

use super::chat_work::{clip, live_stamp, Ctx};
use super::chat_work_prs::{checks_line, resolve_repo, reviews_line, Client};

pub const CHANGES: &str = "work_pr_changes";
pub const MERGE_STATE: &str = "work_pr_merge_state";
pub const RUN_GAPS: &str = "work_run_gaps";

pub const TOOLS: [&str; 3] = [CHANGES, MERGE_STATE, RUN_GAPS];

/// Most files shown with a patch.
const MAX_PATCH_FILES: usize = 12;
/// Most characters of one file's patch.
const PATCH_CHARS: usize = 1_800;
/// Most characters a call hands the model.
const MAX_BODY: usize = 24_000;
/// Most characters of the "why" evidence.
const WHY_CHARS: usize = 7_000;

pub fn defs(repos: &[String], can_github: bool, may_prs: bool, may_runs: bool) -> Vec<Value> {
    let repo = json!({
        "type": "string",
        "description": format!("One of the team's repositories (owner/name or the short name): {}",
            repos.iter().take(40).cloned().collect::<Vec<_>>().join(", "))
    });
    let mut out = Vec::new();
    if may_prs && can_github {
        out.push(json!({
            "name": CHANGES,
            "description": "Read what one pull request changed and why. Returns its title and description, every changed file with lines added and removed, the patch of the files that matter (all of one file when you name it), its commits, and the reasons behind it: the run that opened it (its plan and task notes, its progress notes, and what the coder wrote while it worked). Use it for \"why did this PR change X\", \"what changed in this PR\", \"why were these files touched\", \"what does this PR do\", and to check a claim about a change against the diff. Give the pull request's number and repository (find the number with work_pull_requests or work_runs first when you only have a ticket or title).",
            "input_schema": {"type": "object", "properties": {
                "number": {"type": "integer", "description": "The pull request's number"},
                "repo": repo,
                "file": {"type": "string", "description": "A file path or part of one: shows that file's whole patch and the reasons that mention it"}
            }, "required": ["number"]}
        }));
        out.push(json!({
            "name": MERGE_STATE,
            "description": "Read why one pull request can or can't merge on GitHub: whether it is a draft or has conflicts, its mergeable state, each check (failed, running, missing), the reviews required and given, requested changes, the branch protection and rulesets on its base branch, and whether auto-merge is on. Returns a list of blockers, each with what would clear it. Use it for \"why is auto-merge blocked\", \"why can't this merge\", \"what's it waiting on\", \"is it ready to merge\". For CoderHelm's own merge decision on a run, read the run too (work_runs).",
            "input_schema": {"type": "object", "properties": {
                "number": {"type": "integer", "description": "The pull request's number"},
                "repo": repo
            }, "required": ["number"]}
        }));
    }
    if may_runs {
        out.push(json!({
            "name": RUN_GAPS,
            "description": "Read what a run's plan left open (its gaps): each one with where it was recorded (the plan reviews, the pull request's open items, the run's notes). Use it for \"what are the open gaps on this run\", \"what is still open in the plan\", \"what's not settled\". Find the run by its id, the ticket, or the pull request.",
            "input_schema": {"type": "object", "properties": {
                "run_id": {"type": "string", "description": "A run's id"},
                "ticket": {"type": "string", "description": "A ticket key"},
                "pr": {"type": "integer", "description": "A pull request number"},
                "repo": repo
            }}
        }));
    }
    out
}

pub fn label(name: &str, input: &Value) -> String {
    let n = input["number"]
        .as_u64()
        .or_else(|| input["pr"].as_u64())
        .map(|n| format!(" #{n}"))
        .unwrap_or_default();
    match name {
        CHANGES => format!("Read what pull request{n} changed and why"),
        MERGE_STATE => format!("Checked what pull request{n} is waiting on to merge"),
        _ => "Read a run's open gaps".into(),
    }
}

fn fail(text: &str) -> (String, String, bool) {
    (format!("Error: {text}"), "Couldn't read".into(), true)
}

/// GitHub through the installation for this question.
async fn client<'a>(
    ctx: &'a Ctx,
    http: &'a dyn common::mcp_remote::http::Http,
) -> Option<Client<'a>> {
    let token = ctx.github_token.as_ref()?;
    let now = chrono::Utc::now().timestamp().max(0) as u64;
    let held = match ctx.installation_id {
        Some(id) => crate::lookups::github_hold(
            ctx.caller,
            super::chat_work::limited_until(&ctx.state, id).await,
            now,
        ),
        None => None,
    };
    Some(Client {
        http,
        auth: format!("Bearer {token}"),
        base: "https://api.github.com".into(),
        sent: 0,
        held,
    })
}

/// The pull request: in the named repository, else probed across the team's.
async fn locate(
    client: &mut Client<'_>,
    input: &Value,
    repos: &[String],
) -> Result<(String, Value), String> {
    let n = input["number"]
        .as_u64()
        .or_else(|| {
            input["number"]
                .as_str()
                .and_then(|s| s.trim_start_matches('#').parse().ok())
        })
        .filter(|n| *n > 0)
        .ok_or("give the pull request's number.")?;
    let scope: Vec<String> = match input["repo"].as_str().filter(|r| !r.trim().is_empty()) {
        Some(r) => vec![resolve_repo(r, repos)
            .ok_or_else(|| format!("{r} isn't one of the team's repositories."))?],
        None => repos
            .iter()
            .take(super::chat_work_prs::MAX_REPO_PROBES)
            .cloned()
            .collect(),
    };
    for r in &scope {
        if let Some(pr) = client.get(&format!("/repos/{r}/pulls/{n}")).await? {
            return Ok((r.clone(), pr));
        }
    }
    Err(format!(
        "pull request #{n} wasn't found in {}.",
        if scope.len() == 1 {
            scope[0].clone()
        } else {
            "the team's repositories".into()
        }
    ))
}

fn register(
    reg: &mut common::knowledge::answer::Registry,
    kind: &str,
    title: String,
    repo: &str,
    url: &str,
    body: String,
    summary: String,
) -> (String, String, bool) {
    let body = common::truncate_str(&body, MAX_BODY).to_string();
    let id = reg.add(common::knowledge::answer::SourceRef {
        kind: kind.into(),
        title,
        loc: repo.into(),
        as_of: live_stamp(),
        passage: body.clone(),
        url: common::knowledge::answer::original_url(url),
        ..Default::default()
    });
    (reg.render_with(&id, &body), summary, false)
}

// ── What a pull request changed ─────────────────────────────────────────────

/// The changed files and commits as text. `focus`: a path (or part) whose
/// whole patch is shown. Pure.
pub fn render_changes(
    repo: &str,
    pr: &Value,
    files: &[Value],
    commits: &[Value],
    focus: Option<&str>,
) -> String {
    let n = pr["number"].as_u64().unwrap_or(0);
    let mut out = vec![format!(
        "Pull request #{n} in {repo}: {}",
        clip(pr["title"].as_str().unwrap_or(""), 200)
    )];
    out.push(format!(
        "State: {}; branch {} into {}; {} files, +{} -{}",
        if pr["merged_at"].as_str().is_some_and(|m| !m.is_empty()) {
            "merged"
        } else {
            pr["state"].as_str().unwrap_or("?")
        },
        pr["head"]["ref"].as_str().unwrap_or("?"),
        pr["base"]["ref"].as_str().unwrap_or("?"),
        pr["changed_files"].as_u64().unwrap_or(files.len() as u64),
        pr["additions"].as_u64().unwrap_or(0),
        pr["deletions"].as_u64().unwrap_or(0),
    ));
    let body = pr["body"].as_str().unwrap_or("").trim();
    if !body.is_empty() {
        out.push(format!("Description:\n{}", clip(body, 1_500)));
    }
    out.push("Files:".into());
    for f in files.iter().take(100) {
        out.push(format!(
            "- {} ({}, +{} -{})",
            f["filename"].as_str().unwrap_or("?"),
            f["status"].as_str().unwrap_or("modified"),
            f["additions"].as_u64().unwrap_or(0),
            f["deletions"].as_u64().unwrap_or(0)
        ));
    }
    if files.len() > 100 {
        out.push(format!("- ... and {} more files", files.len() - 100));
    }
    let matches = |f: &Value| {
        focus.is_some_and(|p| {
            f["filename"]
                .as_str()
                .is_some_and(|n| n.to_lowercase().contains(&p.to_lowercase()))
        })
    };
    let mut shown = 0;
    for f in files {
        let focused = matches(f);
        if focus.is_some() && !focused {
            continue;
        }
        if shown >= MAX_PATCH_FILES {
            break;
        }
        let Some(patch) = f["patch"].as_str().filter(|p| !p.is_empty()) else {
            continue;
        };
        shown += 1;
        let cap = if focused { 9_000 } else { PATCH_CHARS };
        out.push(format!(
            "\nPatch of {}:\n{}{}",
            f["filename"].as_str().unwrap_or("?"),
            common::truncate_str(patch, cap),
            if patch.len() > cap {
                "\n... (patch cut)"
            } else {
                ""
            }
        ));
    }
    if let Some(p) = focus {
        if !files.iter().any(matches) {
            out.push(format!("\nNo changed file matches \"{p}\"."));
        }
    }
    out.push("\nCommits:".into());
    for c in commits.iter().take(60) {
        out.push(format!(
            "- {} {} ({}, {})",
            c["sha"].as_str().unwrap_or("").get(..7).unwrap_or(""),
            clip(
                c["commit"]["message"]
                    .as_str()
                    .unwrap_or("")
                    .lines()
                    .next()
                    .unwrap_or(""),
                120
            ),
            c["commit"]["author"]["name"].as_str().unwrap_or("?"),
            c["commit"]["author"]["date"].as_str().unwrap_or("")
        ));
    }
    out.join("\n")
}

pub async fn changes(
    ctx: &Ctx,
    reg: &mut common::knowledge::answer::Registry,
    input: &Value,
) -> (String, String, bool) {
    let http = common::mcp_remote::http::GuardedHttps;
    let Some(mut gh) = client(ctx, &http).await else {
        return fail("CoderHelm can't reach GitHub for this team right now.");
    };
    let (repo, pr) = match locate(&mut gh, input, &ctx.repos).await {
        Ok(x) => x,
        Err(e) => return fail(&e),
    };
    let n = pr["number"].as_u64().unwrap_or(0);
    let (files, commits) = {
        let files = gh
            .get(&format!("/repos/{repo}/pulls/{n}/files?per_page=100"))
            .await;
        let commits = gh
            .get(&format!("/repos/{repo}/pulls/{n}/commits?per_page=100"))
            .await;
        match (files, commits) {
            (Ok(f), Ok(c)) => (f, c),
            (Err(e), _) | (_, Err(e)) => return fail(&format!("GitHub couldn't be read: {e}.")),
        }
    };
    let focus = input["file"]
        .as_str()
        .map(str::trim)
        .filter(|f| !f.is_empty());
    let files: Vec<Value> = files
        .and_then(|v| v.as_array().cloned())
        .unwrap_or_default();
    let commits: Vec<Value> = commits
        .and_then(|v| v.as_array().cloned())
        .unwrap_or_default();
    let mut text = render_changes(&repo, &pr, &files, &commits, focus);
    text.push_str("\n\nWhy it was changed:\n");
    text.push_str(&why(ctx, &repo, n, focus).await);
    register(
        reg,
        "pull_request",
        format!(
            "#{n} changes: {}",
            clip(pr["title"].as_str().unwrap_or(""), 80)
        ),
        &repo,
        pr["html_url"].as_str().unwrap_or(""),
        text,
        format!("{} files, {} commits", files.len(), commits.len()),
    )
}

/// The reasons behind a pull request: the run that opened it, its plan and
/// task notes, its notes and what the agent logged.
async fn why(ctx: &Ctx, repo: &str, number: u64, focus: Option<&str>) -> String {
    use super::chat_work_runs as runs;
    let team = ctx.claims.team_id.as_str();
    let mut ask = runs::RunAsk::from_input(&json!({}), chrono::Utc::now());
    ask.pr = Some(number);
    ask.repo = Some(repo.to_lowercase());
    let found = match runs::matching(&ctx.state, team, &ask).await {
        Ok(f) => f,
        Err(e) => {
            tracing::warn!(error = %e, "Chat: the run behind a pull request couldn't be read");
            return "The run behind it couldn't be read just now.".into();
        }
    };
    let Some(listed) = found.first() else {
        return "No CoderHelm run opened this pull request, so only its description and commits say why.".into();
    };
    let run_id = runs::st(listed, "run_id").to_string();
    let item = runs::get_run(&ctx.state, team, &run_id)
        .await
        .ok()
        .flatten()
        .unwrap_or_else(|| listed.clone());
    let ticket = runs::st(&item, "ticket_id").to_string();
    let mut out = vec![format!(
        "Run {run_id}{} opened it.",
        if ticket.is_empty() {
            String::new()
        } else {
            format!(" (ticket {ticket})")
        }
    )];
    // The plan and task notes the run wrote.
    for prefix in common::course_facts::openspec_prefixes(team, &ticket, repo) {
        let Ok(list) = ctx
            .state
            .s3
            .list_objects_v2()
            .bucket(&ctx.state.config.bucket_name)
            .prefix(format!("{prefix}/"))
            .max_keys(40)
            .send()
            .await
        else {
            continue;
        };
        let mut keys: Vec<String> = list
            .contents()
            .iter()
            .filter_map(|o| o.key().map(str::to_string))
            .filter(|k| k.ends_with(".md"))
            .collect();
        keys.sort_by_key(|k| {
            ["proposal", "design", "tasks", "plan"]
                .iter()
                .position(|w| k.contains(w))
                .unwrap_or(9)
        });
        for k in keys.into_iter().take(3) {
            if let Some(t) = read_text(ctx, &k, 40_000).await {
                let name = k.rsplit('/').next().unwrap_or(&k);
                out.push(format!("Plan file {name}:\n{}", clip(&t, 2_200)));
            }
        }
        if out.len() > 1 {
            break;
        }
    }
    let notes = runs::notes_of(&item);
    if !notes.is_empty() {
        let start = notes.len().saturating_sub(6);
        out.push(format!("Run notes:\n{}", notes[start..].join("\n")));
    }
    let logged = logged_reasoning(ctx, &run_id, focus).await;
    if !logged.is_empty() {
        out.push(format!("What the agent wrote while it worked:\n{logged}"));
    }
    if out.len() == 1 {
        out.push("The run kept no plan files, notes or agent log for this pull request.".into());
    }
    common::truncate_str(&out.join("\n\n"), WHY_CHARS * 2).to_string()
}

async fn read_text(ctx: &Ctx, key: &str, max: usize) -> Option<String> {
    let o = ctx
        .state
        .s3
        .get_object()
        .bucket(&ctx.state.config.bucket_name)
        .key(key)
        .send()
        .await
        .ok()?;
    if o.content_length().unwrap_or(0) as usize > 4 * 1024 * 1024 {
        return None;
    }
    let bytes = o.body.collect().await.ok()?.into_bytes();
    Some(common::truncate_str(&String::from_utf8_lossy(&bytes), max).to_string())
}

/// The agent's own words from a run's logs, newest passes first: its text
/// blocks, those naming `focus` first.
async fn logged_reasoning(ctx: &Ctx, run_id: &str, focus: Option<&str>) -> String {
    let prefix = common::agent_log::log_prefix(&ctx.claims.team_id, run_id);
    let Ok(list) = ctx
        .state
        .s3
        .list_objects_v2()
        .bucket(&ctx.state.config.bucket_name)
        .prefix(&prefix)
        .max_keys(200)
        .send()
        .await
    else {
        return String::new();
    };
    let mut keys: Vec<String> = list
        .contents()
        .iter()
        .filter_map(|o| o.key().map(str::to_string))
        .collect();
    keys.sort();
    keys.reverse();
    let mut texts: Vec<String> = Vec::new();
    for k in keys.into_iter().take(6) {
        let Some(raw) = read_text(ctx, &k, 3 * 1024 * 1024).await else {
            continue;
        };
        let Ok(body) = serde_json::from_str::<Value>(&raw) else {
            continue;
        };
        let name = k.rsplit('/').next().unwrap_or(&k).to_string();
        if let Some(log) = common::agent_log::parse_file(&name, body, None) {
            texts.extend(assistant_texts(&log.entries));
        }
    }
    pick_reasoning(texts, focus)
}

/// The assistant's text blocks of a log's entries, in order.
pub fn assistant_texts(entries: &Value) -> Vec<String> {
    let mut out = Vec::new();
    for e in entries.as_array().into_iter().flatten() {
        if e["role"] != "assistant" {
            continue;
        }
        for b in e["content"].as_array().into_iter().flatten() {
            if b["type"] == "text" {
                if let Some(t) = b["text"].as_str().map(str::trim).filter(|t| t.len() >= 80) {
                    out.push(t.to_string());
                }
            }
        }
    }
    out
}

/// Which of the agent's words to show: those naming `focus` first, then the
/// latest, up to [`WHY_CHARS`].
pub fn pick_reasoning(texts: Vec<String>, focus: Option<&str>) -> String {
    let mut ranked: Vec<&String> = Vec::new();
    if let Some(f) = focus {
        let base = f.rsplit('/').next().unwrap_or(f).to_lowercase();
        ranked.extend(texts.iter().filter(|t| t.to_lowercase().contains(&base)));
    }
    ranked.extend(
        texts
            .iter()
            .rev()
            .filter(|t| !ranked.contains(t))
            .take(6)
            .collect::<Vec<_>>(),
    );
    let mut out = String::new();
    for t in ranked {
        if out.len() + t.len() > WHY_CHARS {
            break;
        }
        out.push_str(&format!("- {}\n", clip(t, 1_400)));
    }
    out
}

// ── Why a pull request can't merge ──────────────────────────────────────────

/// What GitHub says about the base branch's rules, as far as it was read.
#[derive(Debug, Default, Clone, PartialEq)]
pub struct Rules {
    /// Approving reviews required (0 when none).
    pub approvals: u64,
    /// Check names that must pass.
    pub required_checks: Vec<String>,
    pub merge_queue: bool,
    pub code_owner_review: bool,
    /// Why the rules couldn't be read, when they couldn't.
    pub unread: Option<String>,
    /// A rule was found (protection or a ruleset).
    pub found: bool,
}

/// The rules from the branch protection reply and the rulesets' rules reply.
pub fn read_rules(protection: Option<&Value>, rules: Option<&Value>) -> Rules {
    let mut r = Rules::default();
    if let Some(p) = protection {
        r.found = true;
        r.approvals = p["required_pull_request_reviews"]["required_approving_review_count"]
            .as_u64()
            .unwrap_or(0);
        r.code_owner_review = p["required_pull_request_reviews"]["require_code_owner_reviews"]
            .as_bool()
            .unwrap_or(false);
        for c in p["required_status_checks"]["checks"]
            .as_array()
            .into_iter()
            .flatten()
        {
            if let Some(n) = c["context"].as_str() {
                r.required_checks.push(n.to_string());
            }
        }
        for c in p["required_status_checks"]["contexts"]
            .as_array()
            .into_iter()
            .flatten()
        {
            if let Some(n) = c
                .as_str()
                .filter(|n| !r.required_checks.contains(&n.to_string()))
            {
                r.required_checks.push(n.to_string());
            }
        }
    }
    for rule in rules.and_then(|v| v.as_array()).into_iter().flatten() {
        r.found = true;
        match rule["type"].as_str().unwrap_or("") {
            "pull_request" => {
                r.approvals = r.approvals.max(
                    rule["parameters"]["required_approving_review_count"]
                        .as_u64()
                        .unwrap_or(0),
                );
                r.code_owner_review |= rule["parameters"]["require_code_owner_review"]
                    .as_bool()
                    .unwrap_or(false);
            }
            "required_status_checks" => {
                for c in rule["parameters"]["required_status_checks"]
                    .as_array()
                    .into_iter()
                    .flatten()
                {
                    if let Some(n) = c["context"]
                        .as_str()
                        .filter(|n| !r.required_checks.contains(&n.to_string()))
                    {
                        r.required_checks.push(n.to_string());
                    }
                }
            }
            "merge_queue" => r.merge_queue = true,
            _ => {}
        }
    }
    r
}

/// The blockers for one pull request, each with what clears it, and the
/// facts they came from. Pure.
pub fn merge_report(
    pr: &Value,
    checks: Option<&Value>,
    reviews: Option<&Value>,
    rules: &Rules,
) -> String {
    let mut blockers: Vec<String> = Vec::new();
    let mut facts: Vec<String> = Vec::new();
    let state = pr["state"].as_str().unwrap_or("");
    if pr["merged_at"].as_str().is_some_and(|m| !m.is_empty()) {
        return "Already merged.".into();
    }
    if state == "closed" {
        return "Closed without merging.".into();
    }
    if pr["draft"].as_bool().unwrap_or(false) {
        blockers.push("It is a draft: mark it ready for review.".into());
    }
    let ms = pr["mergeable_state"].as_str().unwrap_or("unknown");
    facts.push(format!(
        "GitHub's mergeable state: {ms} (mergeable: {})",
        pr["mergeable"]
            .as_bool()
            .map(|b| b.to_string())
            .unwrap_or_else(|| "not computed yet".into())
    ));
    match ms {
        "dirty" => blockers.push(
            "It has merge conflicts with the base branch: update the branch and resolve them."
                .into(),
        ),
        "behind" => blockers.push(
            "The branch is behind its base and the rules require it up to date: update the branch."
                .into(),
        ),
        "unstable" => blockers.push(
            "Some checks that aren't required are failing, which GitHub lists as unstable.".into(),
        ),
        "unknown" => facts.push(
            "GitHub hasn't finished computing the merge state; ask again in a minute.".into(),
        ),
        _ => {}
    }
    // Checks.
    let runs = checks
        .and_then(|c| c["check_runs"].as_array().cloned())
        .unwrap_or_default();
    let mut failed: Vec<String> = Vec::new();
    let mut running: Vec<String> = Vec::new();
    let mut passed: Vec<String> = Vec::new();
    for c in &runs {
        let name = c["name"].as_str().unwrap_or("?").to_string();
        match (c["status"].as_str(), c["conclusion"].as_str()) {
            (Some("completed"), Some("success" | "neutral" | "skipped")) => passed.push(name),
            (Some("completed"), _) => failed.push(name),
            _ => running.push(name),
        }
    }
    if let Some(c) = checks {
        facts.push(format!("Checks: {}", checks_line(c)));
    }
    if !failed.is_empty() {
        blockers.push(format!(
            "Failing checks: {}. Fix them or re-run.",
            failed.join(", ")
        ));
    }
    if !running.is_empty() {
        blockers.push(format!("Checks still running: {}.", running.join(", ")));
    }
    let missing: Vec<&String> = rules
        .required_checks
        .iter()
        .filter(|r| !runs.iter().any(|c| c["name"].as_str() == Some(r.as_str())))
        .collect();
    if !missing.is_empty() {
        blockers.push(format!(
            "Required checks that haven't reported: {}. They may not have run for this branch.",
            missing
                .iter()
                .map(|s| s.as_str())
                .collect::<Vec<_>>()
                .join(", ")
        ));
    }
    // Reviews: each reviewer's latest verdict.
    let mut latest: Vec<(String, String)> = Vec::new();
    for r in reviews.and_then(|v| v.as_array()).into_iter().flatten() {
        let who = r["user"]["login"].as_str().unwrap_or("?").to_string();
        let st = r["state"].as_str().unwrap_or("").to_string();
        if matches!(st.as_str(), "APPROVED" | "CHANGES_REQUESTED" | "DISMISSED") {
            latest.retain(|(w, _)| *w != who);
            latest.push((who, st));
        }
    }
    let approvals = latest.iter().filter(|(_, s)| s == "APPROVED").count() as u64;
    let changes: Vec<&str> = latest
        .iter()
        .filter(|(_, s)| s == "CHANGES_REQUESTED")
        .map(|(w, _)| w.as_str())
        .collect();
    if let Some(r) = reviews {
        facts.push(format!("Reviews: {}", reviews_line(r)));
    }
    if !changes.is_empty() {
        blockers.push(format!(
            "{} asked for changes: they need to approve, or dismiss their review.",
            changes.join(", ")
        ));
    }
    if rules.approvals > approvals {
        blockers.push(format!(
            "{} approving review(s) required, {} given.{}",
            rules.approvals,
            approvals,
            if rules.code_owner_review {
                " One must be from a code owner."
            } else {
                ""
            }
        ));
    } else if rules.code_owner_review && ms == "blocked" && blockers.is_empty() {
        blockers.push("A code owner's review is required.".into());
    }
    let requested: Vec<String> = pr["requested_reviewers"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|u| u["login"].as_str().map(str::to_string))
        .collect();
    if !requested.is_empty() {
        facts.push(format!("Review requested from: {}", requested.join(", ")));
    }
    // Rules and auto-merge.
    if rules.merge_queue {
        facts.push("The base branch uses a merge queue: it merges through the queue once everything passes.".into());
    }
    if let Some(why) = &rules.unread {
        facts.push(format!("Branch rules: {why}"));
    } else if !rules.found {
        facts.push("Branch rules: none found on the base branch.".into());
    } else {
        facts.push(format!(
            "Branch rules: {} approving review(s), required checks: {}",
            rules.approvals,
            if rules.required_checks.is_empty() {
                "none".into()
            } else {
                rules.required_checks.join(", ")
            }
        ));
    }
    match pr["auto_merge"].as_object() {
        Some(a) => {
            facts.push(format!(
            "Auto-merge: on ({} merge, enabled by {}); it merges when the blockers below clear.",
            a.get("merge_method").and_then(|v| v.as_str()).unwrap_or("?"),
            a.get("enabled_by").and_then(|u| u["login"].as_str()).unwrap_or("?")
        ))
        }
        None => facts.push("Auto-merge: not enabled on GitHub for this pull request.".into()),
    }
    if blockers.is_empty() && ms == "blocked" {
        blockers.push("GitHub says it is blocked, and no check or review above explains it: a rule that this app can't read (a deployment, a signed-commit or a conversation-resolution rule) is the likely cause.".into());
    }
    let mut out = String::new();
    out.push_str(&facts.join("\n"));
    out.push_str("\n\nBlockers:\n");
    if blockers.is_empty() {
        out.push_str("- None found: it can merge now.\n");
    } else {
        for b in &blockers {
            out.push_str(&format!("- {b}\n"));
        }
    }
    out
}

pub async fn merge_state(
    ctx: &Ctx,
    reg: &mut common::knowledge::answer::Registry,
    input: &Value,
) -> (String, String, bool) {
    let http = common::mcp_remote::http::GuardedHttps;
    let Some(mut gh) = client(ctx, &http).await else {
        return fail("CoderHelm can't reach GitHub for this team right now.");
    };
    let (repo, pr) = match locate(&mut gh, input, &ctx.repos).await {
        Ok(x) => x,
        Err(e) => return fail(&e),
    };
    let n = pr["number"].as_u64().unwrap_or(0);
    let base = pr["base"]["ref"].as_str().unwrap_or("main").to_string();
    let sha = pr["head"]["sha"].as_str().unwrap_or("").to_string();
    let checks = gh
        .get(&format!(
            "/repos/{repo}/commits/{sha}/check-runs?per_page=100"
        ))
        .await
        .ok()
        .flatten();
    let reviews = gh
        .get(&format!("/repos/{repo}/pulls/{n}/reviews?per_page=100"))
        .await
        .ok()
        .flatten();
    let protection = gh
        .get(&format!("/repos/{repo}/branches/{base}/protection"))
        .await;
    let ruleset = gh
        .get(&format!("/repos/{repo}/rules/branches/{base}"))
        .await;
    let mut rules = read_rules(
        protection.as_ref().ok().and_then(|p| p.as_ref()),
        ruleset.as_ref().ok().and_then(|p| p.as_ref()),
    );
    if let Err(e) = &protection {
        if e.contains("403") {
            rules.unread = Some("GitHub wouldn't show this branch's protection to CoderHelm's GitHub app (it needs the Administration permission, read only), so required reviews and checks from protection aren't listed.".into());
        }
    }
    // The same plain status the pull requests page shows, first.
    let status = super::prs::status_line(&ctx.state, &ctx.claims.team_id, &repo, n)
        .await
        .map(|l| format!("{l}\n"))
        .unwrap_or_default();
    let text = format!(
        "Pull request #{n} in {repo} ({}), base {base}\n{status}{}",
        clip(pr["title"].as_str().unwrap_or(""), 120),
        merge_report(&pr, checks.as_ref(), reviews.as_ref(), &rules)
    );
    register(
        reg,
        "pull_request",
        format!("#{n} merge state"),
        &repo,
        pr["html_url"].as_str().unwrap_or(""),
        text,
        "Read the merge state".into(),
    )
}

// ── A run's open gaps ───────────────────────────────────────────────────────

/// The items under an "Open items" or "Not yet settled" heading of a pull
/// request's description. Pure.
pub fn gaps_from_body(body: &str) -> Vec<String> {
    let mut out = Vec::new();
    let mut on = false;
    for l in body.lines() {
        let t = l.trim();
        let low = t
            .trim_matches(|c| c == '*' || c == '#' || c == ' ')
            .to_lowercase();
        if t.starts_with('#') || (t.starts_with("**") && t.ends_with("**")) {
            on = low.starts_with("open items") || low.starts_with("not yet settled");
            continue;
        }
        if on {
            if let Some(item) = t.strip_prefix("- ").or_else(|| t.strip_prefix("* ")) {
                let item = item.trim();
                if !item.is_empty() {
                    out.push(item.to_string());
                }
            }
        }
    }
    out
}

/// The gaps the plan reviews kept (`reviews[].gaps`), with the reviewer. Pure.
pub fn gaps_from_review_detail(detail: &Value) -> Vec<String> {
    let mut out = Vec::new();
    for r in detail["reviews"].as_array().into_iter().flatten() {
        let Some(g) = r["gaps"].as_str().map(str::trim).filter(|g| !g.is_empty()) else {
            continue;
        };
        out.push(format!(
            "{}: {}",
            r["agent"].as_str().unwrap_or("review"),
            g
        ));
    }
    out
}

pub async fn run_gaps(
    ctx: &Ctx,
    reg: &mut common::knowledge::answer::Registry,
    input: &Value,
) -> (String, String, bool) {
    use super::chat_work_runs as runs;
    let team = ctx.claims.team_id.as_str();
    let ask = runs::RunAsk::from_input(input, chrono::Utc::now());
    if ask.run_id.is_none() && ask.ticket.is_none() && ask.pr.is_none() {
        return fail("give a run id, a ticket or a pull request number.");
    }
    let listed = match runs::matching(&ctx.state, team, &ask).await {
        Ok(l) => l,
        Err(e) => {
            tracing::warn!(tool = RUN_GAPS, error = %e, "Chat: a lookup failed");
            return fail("the runs couldn't be read just now.");
        }
    };
    let Some(first) = listed.first() else {
        return ("No run matched.".into(), "No run matched".into(), false);
    };
    let run_id = runs::st(first, "run_id").to_string();
    let item = runs::get_run(&ctx.state, team, &run_id)
        .await
        .ok()
        .flatten()
        .unwrap_or_else(|| first.clone());
    let mut gaps: Vec<(String, String)> = Vec::new();
    // The plan reviews' gaps, as the run's trace kept them.
    if !ctx.state.config.traces_table_name.is_empty() {
        if let Ok(r) = ctx
            .state
            .dynamo
            .query()
            .table_name(&ctx.state.config.traces_table_name)
            .key_condition_expression("team_id = :tid AND begins_with(sk, :p)")
            .expression_attribute_values(
                ":tid",
                aws_sdk_dynamodb::types::AttributeValue::S(team.to_string()),
            )
            .expression_attribute_values(
                ":p",
                aws_sdk_dynamodb::types::AttributeValue::S(format!("RUN#{run_id}#PASS#")),
            )
            .send()
            .await
        {
            for it in r.items() {
                let Some(d) = it.get("detail").and_then(|v| v.as_s().ok()) else {
                    continue;
                };
                let Ok(v) = serde_json::from_str::<Value>(d) else {
                    continue;
                };
                let pass = it
                    .get("pass")
                    .and_then(|v| v.as_s().ok())
                    .cloned()
                    .unwrap_or_default();
                for g in gaps_from_review_detail(&v) {
                    gaps.push((format!("plan review ({pass})"), g));
                }
            }
        }
    }
    // The pull request's own open items.
    let http = common::mcp_remote::http::GuardedHttps;
    if let (Some((repo, n)), Some(mut gh)) = (runs::primary_pr(&item), client(ctx, &http).await) {
        if let Ok(Some(pr)) = gh.get(&format!("/repos/{repo}/pulls/{n}")).await {
            for g in gaps_from_body(pr["body"].as_str().unwrap_or("")) {
                gaps.push((format!("open items of pull request #{n}"), g));
            }
        }
    }
    let mut text = format!(
        "Run {run_id}: {} ({})\n",
        clip(runs::st(&item, "title"), 120),
        runs::st(&item, "status")
    );
    if gaps.is_empty() {
        text.push_str("No open gaps were recorded for this run: neither its plan reviews nor its pull request list any.");
    } else {
        text.push_str(&format!("{} open gap(s):\n", gaps.len()));
        for (i, (from, g)) in gaps.iter().enumerate() {
            text.push_str(&format!("{}. {} [from {from}]\n", i + 1, clip(g, 500)));
        }
    }
    let notes = runs::notes_of(&item);
    if !notes.is_empty() {
        let start = notes.len().saturating_sub(4);
        text.push_str(&format!(
            "\nLatest run notes:\n{}\n",
            notes[start..].join("\n")
        ));
    }
    let count = gaps.len();
    register(
        reg,
        "run",
        format!("Run {run_id}: open gaps"),
        runs::st(&item, "repo"),
        "",
        text,
        format!("{count} open gaps"),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn pr() -> Value {
        json!({"number": 41, "state": "open", "draft": false, "mergeable": false,
            "mergeable_state": "blocked", "title": "Move the banner check",
            "head": {"ref": "coderhelm/abc-1", "sha": "deadbeefcafe"}, "base": {"ref": "main"},
            "auto_merge": null, "requested_reviewers": [{"login": "dana"}]})
    }

    #[test]
    fn a_blocked_pr_names_each_blocker_and_what_clears_it() {
        let checks = json!({"check_runs": [
            {"name": "lint", "status": "completed", "conclusion": "success"},
            {"name": "unit", "status": "completed", "conclusion": "failure"},
            {"name": "e2e", "status": "in_progress", "conclusion": null}]});
        let reviews = json!([{"user": {"login": "dana"}, "state": "CHANGES_REQUESTED"}]);
        let rules = read_rules(
            Some(
                &json!({"required_pull_request_reviews": {"required_approving_review_count": 2},
                "required_status_checks": {"contexts": ["lint", "build"]}}),
            ),
            None,
        );
        let t = merge_report(&pr(), Some(&checks), Some(&reviews), &rules);
        assert!(t.contains("Failing checks: unit"), "{t}");
        assert!(t.contains("Checks still running: e2e"), "{t}");
        assert!(
            t.contains("Required checks that haven't reported: build"),
            "{t}"
        );
        assert!(t.contains("dana asked for changes"), "{t}");
        assert!(t.contains("2 approving review(s) required, 0 given"), "{t}");
        assert!(t.contains("Auto-merge: not enabled"), "{t}");
    }

    #[test]
    fn rulesets_and_an_unreadable_protection_are_said_plainly() {
        let rules = read_rules(
            None,
            Some(
                &json!([{"type": "pull_request", "parameters": {"required_approving_review_count": 1}},
                {"type": "required_status_checks", "parameters": {"required_status_checks": [{"context": "build"}]}},
                {"type": "merge_queue"}]),
            ),
        );
        assert_eq!((rules.approvals, rules.merge_queue), (1, true));
        assert_eq!(rules.required_checks, ["build"]);
        let unread = Rules {
            unread: Some("GitHub wouldn't show this branch's protection".into()),
            ..Default::default()
        };
        let ready = json!({"state": "open", "mergeable_state": "clean", "mergeable": true,
            "auto_merge": {"merge_method": "squash", "enabled_by": {"login": "bot"}}});
        let t = merge_report(
            &ready,
            Some(&json!({"check_runs": []})),
            Some(&json!([])),
            &unread,
        );
        assert!(t.contains("None found: it can merge now"), "{t}");
        assert!(
            t.contains("Auto-merge: on (squash merge, enabled by bot)"),
            "{t}"
        );
        assert!(t.contains("wouldn't show this branch's protection"), "{t}");
        assert_eq!(
            merge_report(&json!({"state": "closed"}), None, None, &unread),
            "Closed without merging."
        );
    }

    #[test]
    fn a_blocked_state_with_nothing_visible_says_what_it_cannot_see() {
        let t = merge_report(
            &pr(),
            Some(&json!({"check_runs": []})),
            Some(&json!([])),
            &Rules::default(),
        );
        assert!(t.contains("no check or review above explains it"), "{t}");
    }

    #[test]
    fn changes_list_files_commits_and_the_named_file_in_full() {
        let files = vec![
            json!({"filename": "src/embed.tsx", "status": "modified", "additions": 3, "deletions": 1, "patch": "@@ -1 +1 @@\n-old\n+new"}),
            json!({"filename": "src/utm.ts", "status": "modified", "additions": 0, "deletions": 4, "patch": "@@ -9 +9 @@\n-gone"}),
        ];
        let commits = vec![
            json!({"sha": "abcdef123456", "commit": {"message": "Move the check\n\nbody", "author": {"name": "bot", "date": "2026-12-01"}}}),
        ];
        let t = render_changes("acme/web", &pr(), &files, &commits, Some("utm"));
        assert!(
            t.contains("- src/embed.tsx (modified, +3 -1)") && t.contains("- src/utm.ts"),
            "{t}"
        );
        assert!(
            t.contains("Patch of src/utm.ts") && !t.contains("Patch of src/embed.tsx"),
            "{t}"
        );
        assert!(
            t.contains("- abcdef1 Move the check (bot, 2026-12-01)"),
            "{t}"
        );
        assert!(
            render_changes("acme/web", &pr(), &files, &commits, Some("nope"))
                .contains("No changed file matches")
        );
    }

    #[test]
    fn the_agents_words_naming_the_file_come_first() {
        let long = |s: &str| format!("{s} {}", "x".repeat(90));
        let texts = vec![
            long("Started with the form"),
            long("Moved the check out of utm.ts"),
            long("Ran the tests"),
        ];
        let out = pick_reasoning(texts, Some("src/utm.ts"));
        assert!(out.lines().next().unwrap().contains("utm.ts"), "{out}");
        let entries = json!([{"role": "assistant", "content": [{"type": "text", "text": long("Reason")}, {"type": "tool_use"}]},
            {"role": "tool_results", "content": []}]);
        assert_eq!(assistant_texts(&entries).len(), 1);
    }

    #[test]
    fn gaps_come_from_the_pr_open_items_and_the_plan_reviews() {
        let body = "## Summary\nDone.\n\n**Not yet settled in this plan**\n- Rollback isn't described\n- No test for the empty case\n\n## Open items\n- Lockfile is out of sync\n\n## Verification\n- ran tests\n";
        assert_eq!(
            gaps_from_body(body),
            [
                "Rollback isn't described",
                "No test for the empty case",
                "Lockfile is out of sync"
            ]
        );
        let d = json!({"reviews": [{"agent": "spec-review", "gaps": "No rollback task"}, {"agent": "x", "gaps": ""}]});
        assert_eq!(
            gaps_from_review_detail(&d),
            ["spec-review: No rollback task"]
        );
    }
}
