//! The pull request overview's weekly digest and per-pull-request nudges,
//! both off until a team turns them on in its pull request settings
//! (`common::pr_settings`). Run on the review-reminder tick; each team's
//! digest at most once a week (a claim per ISO week), each nudge once
//! (`common::pr_notify::nudge_due` and a state per pull request).

use std::collections::HashMap;

use aws_sdk_dynamodb::types::AttributeValue;
use chrono::{Datelike, TimeZone, Utc};
use common::pr_notify::{self, NudgeState};
use common::pr_overview_read::{self, Tables};
use tracing::{info, warn};

use crate::WorkerState;

type Item = HashMap<String, AttributeValue>;

fn tables(state: &WorkerState) -> Tables<'_> {
    Tables {
        dynamo: &state.dynamo,
        settings: &state.config.settings_table_name,
        runs: &state.config.runs_table_name,
    }
}

fn s(item: &Item, k: &str) -> String {
    item.get(k)
        .and_then(|v| v.as_s().ok())
        .cloned()
        .unwrap_or_default()
}

/// A team member: their email, and their GitHub login when they linked one.
struct Member {
    email: String,
    github_login: String,
}

async fn members(state: &WorkerState, team_id: &str) -> Vec<Member> {
    let mut out = Vec::new();
    let mut start: Option<Item> = None;
    for _ in 0..40 {
        let resp = match state
            .dynamo
            .query()
            .table_name(&state.config.users_table_name)
            .key_condition_expression("pk = :pk AND begins_with(sk, :p)")
            .expression_attribute_values(":pk", AttributeValue::S(team_id.into()))
            .expression_attribute_values(":p", AttributeValue::S("USER#".into()))
            .set_exclusive_start_key(start.take())
            .send()
            .await
        {
            Ok(r) => r,
            Err(e) => {
                warn!(team_id, error = %e, "Pull request notes: members not read");
                return out;
            }
        };
        for i in resp.items() {
            let email = s(i, "email");
            if email.is_empty() || s(i, "status") == "invited" {
                continue;
            }
            out.push(Member {
                email,
                github_login: s(i, "github_login"),
            });
        }
        match resp.last_evaluated_key() {
            Some(k) => start = Some(k.clone()),
            None => break,
        }
    }
    out
}

/// Emails the member with this GitHub login; false when the team has none or
/// it wasn't sent.
pub(crate) async fn tell(
    state: &WorkerState,
    team_id: &str,
    login: &str,
    kind: &'static str,
    subject: &str,
    text: &str,
) -> bool {
    let all = members(state, team_id).await;
    match all
        .iter()
        .find(|m| m.github_login.eq_ignore_ascii_case(login))
    {
        Some(m) => send_email(state, team_id, kind, &m.email, subject, text).await,
        None => false,
    }
}

async fn send_email(
    state: &WorkerState,
    team_id: &str,
    kind: &'static str,
    to: &str,
    subject: &str,
    text: &str,
) -> bool {
    let mail = common::mail::Mail {
        kind: kind.into(),
        to: to.to_string(),
        template: kind,
        params: Default::default(),
        ses: common::mail::SesBody::Simple {
            subject: subject.to_string(),
            text: text.to_string(),
            html: None,
            headers: Vec::new(),
        },
    };
    let clock = common::deliveries::Clock::start();
    let sent = common::mail::send(&crate::clients::email::sender(state), &mail).await;
    common::deliveries::record(
        &state.dynamo,
        &state.config.settings_table_name,
        team_id,
        &common::mail::delivery(kind, to, &sent, clock.ms()),
    )
    .await;
    sent.is_ok()
}

/// "2026-W02": the digest's once-a-week claim.
fn week_key(now: i64) -> String {
    let w = Utc
        .timestamp_opt(now, 0)
        .single()
        .unwrap_or_default()
        .iso_week();
    format!("{}-W{:02}", w.year(), w.week())
}

/// Monday from 13:00 UTC: each team that turned the digest on gets one.
pub async fn digest_sweep(state: &WorkerState) -> usize {
    let now = Utc::now().timestamp();
    if !pr_notify::digest_due(now) {
        return 0;
    }
    let t = tables(state);
    let mut sent = 0;
    for team in super::learning_wait::teams(state).await {
        let settings = match common::pr_settings::load(&state.dynamo, t.settings, &team).await {
            Ok(s) => s,
            Err(e) => {
                warn!(team_id = %team, error = %e, "Digest: settings not read");
                continue;
            }
        };
        if !settings.digest.enabled {
            continue;
        }
        let claim = format!("PRDIGEST#{}", week_key(now));
        if !super::review_pr::claim_once_ttl(state, &team, &claim, 14 * 86_400).await {
            continue;
        }
        let digests = match digests_of(&t, &team, now).await {
            Ok(d) if !d.is_empty() => d,
            Ok(_) => {
                common::claim::release(&state.dynamo, t.settings, &team, &claim).await;
                continue;
            }
            Err(e) => {
                warn!(team_id = %team, error = %e, "Digest: overview not read");
                // Free the week's claim, so a later tick tries again.
                common::claim::release(&state.dynamo, t.settings, &team, &claim).await;
                continue;
            }
        };
        let mut ok = false;
        match settings.digest.channel.as_str() {
            "email" => {
                // Only the team's own members: never an address outside it.
                let team_emails: Vec<String> = members(state, &team)
                    .await
                    .into_iter()
                    .map(|m| m.email.to_ascii_lowercase())
                    .collect();
                let members_listed: Vec<&String> = settings
                    .digest
                    .to
                    .iter()
                    .filter(|a| team_emails.contains(&a.to_ascii_lowercase()))
                    .collect();
                if members_listed.is_empty() {
                    warn!(team_id = %team, "Digest: none of the listed addresses belongs to a team member");
                }
                for (d, link) in &digests {
                    for to in &members_listed {
                        ok |= send_email(state, &team, "pr_digest", to, &d.subject, &d.text(link))
                            .await;
                    }
                }
            }
            _ => {
                let channels = super::security_fixes::team_channels(state, &team)
                    .await
                    .get(common::notify::route::Kind::Update);
                for (d, link) in &digests {
                    ok |= common::notify::deliver_recorded(
                        &common::notify::Http(&state.http),
                        &channels,
                        &d.message(link),
                        "pr_digest",
                        &state.dynamo,
                        t.settings,
                        &team,
                    )
                    .await
                    .any_ok();
                }
            }
        }
        if ok {
            sent += 1;
            info!(team_id = %team, "Pull request digest sent");
        } else {
            // Nothing reached anyone: a later tick this Monday tries again.
            common::claim::release(&state.dynamo, t.settings, &team, &claim).await;
        }
    }
    sent
}

/// The week's digests for one team, each with its page link: one per org
/// the team has open pull requests in, so a team across several orgs gets
/// every one of them, never only the org that sorts first.
async fn digests_of(
    t: &pr_overview_read::Tables<'_>,
    team: &str,
    now: i64,
) -> Result<Vec<(pr_notify::Digest, String)>, String> {
    let loaded = pr_overview_read::records_and_joins(t, team, now)
        .await
        .map_err(|e| e.to_string())?;
    let records = || Some((loaded.0.as_slice(), &loaded.1, loaded.2.clone()));
    let first = pr_overview_read::read(t, team, None, None, now, records())
        .await
        .map_err(|e| e.to_string())?;
    let orgs: Vec<String> = first["scope"]["orgs"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|o| o.as_str().map(str::to_string))
        .collect();
    let mut overviews = Vec::new();
    if orgs.len() <= 1 {
        overviews.push(first);
    } else {
        for org in &orgs {
            match pr_overview_read::read(t, team, Some(org), None, now, records()).await {
                Ok(o) => overviews.push(o),
                Err(e) => {
                    warn!(team_id = %team, org = %org, error = %e, "Digest: org overview not read")
                }
            }
        }
    }
    let base = format!("{}/prs/overview", common::public_urls::app_url_from_env());
    Ok(overviews
        .iter()
        .map(|o| {
            let org = o["scope"]["org"].as_str();
            let link = match org {
                Some(org) => format!("{base}?org={org}"),
                None => base.clone(),
            };
            (
                pr_notify::digest(o, org.unwrap_or("your repositories")),
                link,
            )
        })
        .collect())
}

/// Each team that turned nudges on: the open pull requests whose
/// turn-holder has waited longer than most do in that status, a private
/// note to them.
pub async fn nudge_sweep(state: &WorkerState) -> usize {
    let now = Utc::now().timestamp();
    let t = tables(state);
    let mut sent = 0;
    for team in super::learning_wait::teams(state).await {
        let settings = common::pr_settings::load(&state.dynamo, t.settings, &team)
            .await
            .unwrap_or_default();
        if !settings.nudges.enabled {
            continue;
        }
        sent += nudge_team(state, &t, &team, now).await;
    }
    sent
}

async fn nudge_team(state: &WorkerState, t: &Tables<'_>, team: &str, now: i64) -> usize {
    let (items, joins, _) = match pr_overview_read::records_and_joins(t, team, now).await {
        Ok(r) => r,
        Err(e) => {
            warn!(team_id = %team, error = %e, "Nudges: records not read");
            return 0;
        }
    };
    let rows = common::pr_view::rows(team, &items, &joins, None, now);
    let recs = common::pr_view::records_of(team, &items);
    let people = members(state, team).await;
    let since_day = Utc
        .timestamp_opt(now - 3 * 86_400, 0)
        .single()
        .unwrap_or_default()
        .format("%Y-%m-%d")
        .to_string();
    let mut p85_by_scope: HashMap<String, std::collections::BTreeMap<String, i64>> = HashMap::new();
    let mut sent = 0;
    for row in rows.iter().filter(|r| r.turn == "person") {
        let Some(stage) = row.status.clone() else {
            continue;
        };
        let Some(login) = row.next.from.iter().find_map(|f| f.strip_prefix("person:")) else {
            continue;
        };
        let Some(member) = people
            .iter()
            .find(|m| m.github_login.eq_ignore_ascii_case(login))
        else {
            continue;
        };
        let Some(rec) = recs
            .iter()
            .find(|r| r.repo.eq_ignore_ascii_case(&row.repo) && r.number == row.number)
        else {
            continue;
        };
        // How long most wait in this status: the repository's own, else
        // its org's (the nightly snapshot already chose).
        if !p85_by_scope.contains_key(&row.repo) {
            let snaps =
                common::pr_history::snapshots_of(t.dynamo, t.settings, team, &row.repo, &since_day)
                    .await
                    .unwrap_or_default();
            p85_by_scope.insert(
                row.repo.clone(),
                snaps
                    .last()
                    .map(|s| s.pct.stage_p85.clone())
                    .unwrap_or_default(),
            );
        }
        let Some(p85) = p85_by_scope
            .get(&row.repo)
            .and_then(|m| m.get(&stage))
            .copied()
        else {
            continue;
        };
        let since = row
            .next
            .since
            .as_deref()
            .or(row.waiting_since.as_deref())
            .and_then(|s| chrono::DateTime::parse_from_rfc3339(s).ok())
            .map(|d| d.timestamp())
            .unwrap_or(0);
        let sk = pr_notify::nudge_sk(&row.repo, row.number);
        let state_now: NudgeState = state
            .dynamo
            .get_item()
            .table_name(t.settings)
            .key("pk", AttributeValue::S(team.into()))
            .key("sk", AttributeValue::S(sk.clone()))
            .send()
            .await
            .ok()
            .and_then(|o| {
                o.item()
                    .and_then(|i| i.get("doc"))
                    .and_then(|v| v.as_s().ok())
                    .cloned()
            })
            .and_then(|d| serde_json::from_str(&d).ok())
            .unwrap_or_default();
        let last_person = rec.last_author_action_at.max(rec.last_reviewer_action_at);
        let Some(n) = pr_notify::nudge_due(&state_now, &stage, since, p85, last_person, now) else {
            continue;
        };
        // One note per step, even when two workers tick at once.
        let claim = format!(
            "PRNUDGE_SENT#{}#{}#{stage}#{since}#{n}",
            row.repo, row.number
        );
        if !super::review_pr::claim_once_ttl(state, team, &claim, pr_notify::NUDGE_KEEP_SECS as u64)
            .await
        {
            continue;
        }
        let (subject, body) = pr_notify::nudge_text(
            &row.repo,
            row.number,
            &row.title,
            &row.next.text,
            now - since,
            &row.url,
            n,
        );
        if !send_email(state, team, "pr_nudge", &member.email, &subject, &body).await {
            // Not sent: free this step's claim so the next tick tries again.
            common::claim::release(&state.dynamo, t.settings, team, &claim).await;
            continue;
        }
        sent += 1;
        let next = NudgeState {
            stage: stage.clone(),
            since,
            sent: n + 1,
            last_at: now,
        };
        if let Ok(doc) = serde_json::to_string(&next) {
            // Sent. If the state isn't written, the step's claim (kept 60
            // days) still stops a second copy; the warning says the state
            // is behind.
            if let Err(e) = state
                .dynamo
                .put_item()
                .table_name(t.settings)
                .item("pk", AttributeValue::S(team.into()))
                .item("sk", AttributeValue::S(sk))
                .item("doc", AttributeValue::S(doc))
                .item(
                    "ttl",
                    AttributeValue::N((now + pr_notify::NUDGE_KEEP_SECS).to_string()),
                )
                .send()
                .await
            {
                warn!(team_id = %team, repo = %row.repo, number = row.number, error = %e, "Nudge state not written");
            }
        }
    }
    sent
}
