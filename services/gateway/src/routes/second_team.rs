//! A team of its own for another GitHub account.
//!
//! A team has one GitHub account. Someone whose team already has one may
//! connect another they run, such as their personal one: it gets a team of
//! its own, with them alone in it. Hosted only; a self-hosted install is one
//! organization.
//!
//! GitHub decides, on the way back from its own page ([`offer`]): the account
//! is theirs, or they are an admin of every repository the installation
//! holds. What it said is kept here for a few minutes and the browser gets
//! only a random name for it, in a cookie no page can read. The person then
//! says yes ([`create`]). Nothing the page sends counts: the installation,
//! the account and the person all come from what was kept.
//!
//! The team, its one member, its limits, its link to GitHub and the record of
//! who owns the installation are written together or not at all, so there is
//! never half a team, and never two teams with one installation. Nothing is
//! copied from the team they came from.

use std::collections::HashMap;
use std::sync::Arc;

use aws_sdk_dynamodb::types::{AttributeValue, Put, TransactWriteItem, Update};
use axum::{
    extract::State,
    http::{header, HeaderMap, HeaderValue, StatusCode},
    Extension, Json,
};
use base64::Engine as _;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use tracing::{error, info, warn};

use super::installation_link::{self, GithubWho};
use super::installation_owner;
use super::link_intent::Intent;
use crate::middleware::rate_limit::ClientIp;
use crate::models::Claims;
use crate::AppState;

type Item = HashMap<String, AttributeValue>;
type ApiError = (StatusCode, Json<Value>);

const COOKIE: &str = "__Host-coderhelm_team_choice";
/// How long the choice waits for an answer.
const TTL_SECS: i64 = 600;
/// The most installations looked at for one that has no team yet.
const MOST_ASKED: usize = 10;
/// On a team's record and on its maker's: the team was made on purpose. It
/// never gives its installation up, and a sign-in lands on the person's
/// other teams first.
pub const MADE: &str = "second_team";

const ENDED: &str = "This took too long, or was already answered. Start again.";
const TAKEN: &str = "This GitHub account is already connected to another team.";
const NOTHING_MADE: &str = "Nothing was created. Try again.";

fn s(v: &str) -> AttributeValue {
    AttributeValue::S(v.to_string())
}

fn n(v: impl ToString) -> AttributeValue {
    AttributeValue::N(v.to_string())
}

fn text<'a>(i: &'a Item, k: &str) -> &'a str {
    i.get(k)
        .and_then(|v| v.as_s().ok())
        .map_or("", String::as_str)
}

fn number<T: std::str::FromStr>(i: &Item, k: &str) -> Option<T> {
    i.get(k)?.as_n().ok()?.parse().ok()
}

fn fail(code: StatusCode, msg: &str, key: &str) -> ApiError {
    (code, Json(json!({ "error": msg, "code": key })))
}

fn ended() -> ApiError {
    fail(StatusCode::NOT_FOUND, ENDED, "choice_ended")
}

fn broken(what: &str, e: impl std::fmt::Display) -> ApiError {
    error!(error = %e, "Second team: {what}");
    fail(StatusCode::SERVICE_UNAVAILABLE, NOTHING_MADE, "server")
}

/// Whether the record was made by [`create`].
pub fn made_on_purpose(record: &Item) -> bool {
    matches!(record.get(MADE), Some(AttributeValue::Bool(true)))
}

/// What the way back from GitHub does.
pub enum Offer {
    /// Connect the installation to the team the person is on, as ever.
    Connect,
    /// Nothing to ask: the page says this word.
    Say(&'static str),
    /// The page asks the person; the cookie names what about.
    Ask(HeaderValue),
    /// GitHub showed no other account they run: they install the app on one.
    Install,
}

/// Decides, from what GitHub just listed for the person's own token, whether
/// their team connects as ever or another account gets a team of its own.
pub async fn offer(
    state: &AppState,
    claims: &Claims,
    trip: Option<&Intent>,
    who: GithubWho<'_>,
    visible: &[(u64, String)],
) -> Offer {
    let another = trip.is_some_and(|t| t.another);
    let wanted = trip.and_then(|t| t.installation);
    if super::setup_checks::self_hosted() || (wanted.is_none() && !another) {
        return Offer::Connect;
    }
    let now = match installation_link::current(state, &claims.team_id).await {
        Ok(c) => c,
        Err(e) => {
            warn!(team_id = %claims.team_id, error = %e, "The team's GitHub installation not read; nothing offered");
            return Offer::Say("server");
        }
    };
    // A team without an account gets this one, from someone who runs it.
    if now.is_none() && (!another || super::auth::may_link_for_role(&claims.role)) {
        return Offer::Connect;
    }
    let of_the_team = |id: u64, account: &str| {
        now.as_ref()
            .is_some_and(|(i, a)| *i == id || a.eq_ignore_ascii_case(account))
    };
    if let Some(id) = wanted {
        return match visible.iter().find(|(i, _)| *i == id) {
            None => Offer::Say("none_visible"),
            Some((_, account)) if of_the_team(id, account) => Offer::Connect,
            Some((_, account)) => ask_about(state, claims, who, id, account).await,
        };
    }
    let mut others: Vec<&(u64, String)> = visible
        .iter()
        .filter(|(id, account)| !of_the_team(*id, account))
        .collect();
    others.sort_by_key(|i| std::cmp::Reverse(i.0));
    for (id, account) in others.into_iter().take(MOST_ASKED) {
        match installation_owner::holder(state, *id).await {
            Ok(None) => {}
            Ok(Some(_)) => continue,
            Err(_) => return Offer::Say("server"),
        }
        // One GitHub won't speak about (suspended, say) hides no other.
        match ask_about(state, claims, who, *id, account).await {
            Offer::Say(_) => {}
            decided => return decided,
        }
    }
    Offer::Install
}

/// One installation: theirs to make a team for, already on a team of theirs,
/// or neither.
async fn ask_about(
    state: &AppState,
    claims: &Claims,
    who: GithubWho<'_>,
    id: u64,
    account: &str,
) -> Offer {
    let mut holder = match installation_owner::holder(state, id).await {
        Ok(h) => h,
        Err(e) => {
            warn!(installation_id = id, error = %e, "The installation's team not read; nothing offered");
            return Offer::Say("server");
        }
    };
    if holder.is_none() && installation_link::on_an_install(state, id).await {
        return Offer::Say("owned_elsewhere");
    }
    let personal = account.eq_ignore_ascii_case(who.login);
    let mut row = Item::from([
        ("sub".into(), s(&claims.sub)),
        ("team_id".into(), s(&claims.team_id)),
        ("installation_id".into(), n(id)),
        ("account".into(), s(account)),
        ("personal".into(), AttributeValue::Bool(personal)),
        ("github_id".into(), n(who.id)),
        ("github_login".into(), s(who.login)),
    ]);
    if holder.is_none() {
        match if personal {
            Ok(true)
        } else {
            who.runs(state, id).await
        } {
            Ok(true) => {}
            Ok(false) => return Offer::Say("not_yours"),
            Err(e) => {
                warn!(installation_id = id, error = %e, "GitHub didn't say who runs the installation; nothing offered");
                return Offer::Say("server");
            }
        }
        // The app was taken off the account and is back on it: it is still
        // the account of the team it had.
        holder = match back_on_its_team(state, claims, who, id, account).await {
            Ok(Back::On(t)) => Some(t),
            Ok(Back::NoTeam) => None,
            Ok(Back::Held) => return Offer::Say("own_sign_in"),
            Err(e) => {
                warn!(installation_id = id, error = %e, "The account's last team not read; nothing offered");
                return Offer::Say("server");
            }
        };
    }
    if let Some(team) = holder {
        // Said only to someone on that team; to anybody else it is a team
        // like any other, without a name.
        match active_member(state, &team, &claims.sub).await {
            Ok(Some(_)) => row.insert("holder".into(), s(&team)),
            Ok(None) => return Offer::Say("owned_elsewhere"),
            Err(_) => return Offer::Say("server"),
        };
    } else if let Some(count) = installation_link::holds(state, id).await {
        row.insert("repositories".into(), n(count));
    }
    match keep(state, row).await {
        Ok(cookie) => Offer::Ask(cookie),
        Err(e) => {
            warn!(installation_id = id, error = %e, "The choice wasn't kept; nothing offered");
            Offer::Say("server")
        }
    }
}

/// What became of an account that had a team before.
enum Back {
    On(String),
    NoTeam,
    /// Its team takes this from its own sessions only.
    Held,
}

/// Connects the account to the person's team that had it, if there is one
/// they still run. GitHub has just said they run the account.
async fn back_on_its_team(
    state: &AppState,
    claims: &Claims,
    who: GithubWho<'_>,
    id: u64,
    account: &str,
) -> Result<Back, String> {
    use installation_link::Linked;
    let found = super::sign_in::person_records(state, &claims.team_id, &claims.sub, &claims.email);
    let mut teams: Vec<String> = found
        .await?
        .into_iter()
        // Their other records may be another sign-in's; this session is one.
        .filter(|(_, sub)| *sub == claims.sub)
        .map(|(team, _)| team)
        .collect();
    // A record without their email is found by the GitHub login.
    let key = format!("GHUSER#{}", who.id);
    for i in super::auth::query_all(state, "gsi1", "gsi1pk", &key).await {
        let team = text(&i, "pk").to_string();
        if text(&i, "sk") == claims.sub && !teams.contains(&team) {
            teams.push(team);
        }
    }
    let mut mine = Vec::new();
    for team in &teams {
        mine.extend(active_member(state, team, &claims.sub).await?);
    }
    let team = match installation_link::team_that_had(state, &mine, account).await? {
        None => return Ok(Back::NoTeam),
        Some((_, r)) if r.require_sso.is_some() || r.moved_to.is_some() => return Ok(Back::Held),
        Some((team, _)) => team,
    };
    match installation_link::link(state, &team, id, account, who.id, false).await {
        Linked::Yes { .. } => Ok(Back::On(team)),
        Linked::Failed => Err("its team wasn't connected again".into()),
        // The team can't have it any more (its plan, say): they are asked
        // about a new one, and told there why if that can't be either.
        _ => Ok(Back::NoTeam),
    }
}

/// The row's key: only a digest is stored, so no record names a live choice.
fn key_of(name: &str) -> String {
    format!("TEAM_CHOICE#{}", hex::encode(Sha256::digest(name)))
}

async fn keep(state: &AppState, mut row: Item) -> Result<HeaderValue, String> {
    let random: [u8; 32] = rand::random();
    let name = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(random);
    let until = chrono::Utc::now().timestamp() + TTL_SECS;
    row.insert("pk".into(), s(&key_of(&name)));
    row.insert("sk".into(), s("CHOICE"));
    row.insert("until".into(), n(until));
    // The table clears it a while after; `until` is what counts.
    row.insert("ttl".into(), n(until + 3600));
    state
        .dynamo
        .put_item()
        .table_name(&state.config.settings_table_name)
        .set_item(Some(row))
        .condition_expression("attribute_not_exists(pk)")
        .send()
        .await
        .map_err(|e| common::run_fail::error_text(&e))?;
    HeaderValue::from_str(&format!(
        "{COOKIE}={name}; HttpOnly; Secure; SameSite=Strict; Path=/; Max-Age={TTL_SECS}"
    ))
    .map_err(|e| e.to_string())
}

/// The choice this browser has, when it is this person's, made from the team
/// they are on, and still open.
async fn kept(state: &AppState, claims: &Claims, headers: &HeaderMap) -> Result<Item, ApiError> {
    // A key, a connected app or a support view is nobody's browser, and a
    // session from a team's Okta speaks for that team only.
    if super::setup_checks::self_hosted()
        || claims.api_key.is_some()
        || claims.support_view.is_some()
        || super::oidc_signin::team_only(claims)
    {
        return Err(ended());
    }
    let name = headers
        .get(header::COOKIE)
        .and_then(|v| v.to_str().ok())
        .and_then(|c| super::oauth_signin::cookie_value(c, COOKIE))
        .ok_or_else(ended)?;
    let row = state
        .dynamo
        .get_item()
        .table_name(&state.config.settings_table_name)
        .key("pk", s(&key_of(name)))
        .key("sk", s("CHOICE"))
        .consistent_read(true)
        .send()
        .await
        .map_err(|e| broken("choice not read", common::run_fail::error_text(&e)))?
        .item
        .ok_or_else(ended)?;
    let open =
        number::<i64>(&row, "until").is_some_and(|until| until > chrono::Utc::now().timestamp());
    if !open || text(&row, "sub") != claims.sub {
        return Err(ended());
    }
    Ok(row)
}

/// The person's own record on `team`, while they are on it.
async fn active_member(state: &AppState, team: &str, sub: &str) -> Result<Option<Item>, String> {
    let r = state
        .dynamo
        .get_item()
        .table_name(&state.config.users_table_name)
        .key("pk", s(team))
        .key("sk", s(sub))
        .consistent_read(true)
        .send()
        .await
        .map_err(|e| {
            let e = common::run_fail::error_text(&e);
            warn!(error = %e, "Member record not read");
            e
        })?;
    Ok(r.item
        .filter(|i| matches!(text(i, "status"), "" | "active")))
}

async fn name_of(state: &AppState, team: &str) -> Result<String, String> {
    let r = state
        .dynamo
        .get_item()
        .table_name(&state.config.table_name)
        .key("pk", s(team))
        .key("sk", s("META"))
        .consistent_read(true)
        .send()
        .await
        .map_err(|e| common::run_fail::error_text(&e))?;
    Ok(r.item
        .map(|i| text(&i, "github_org").to_string())
        .unwrap_or_default())
}

/// A team the person is on, to open; `None` once they aren't.
async fn theirs(state: &AppState, claims: &Claims, team: &str) -> Result<Option<Value>, ApiError> {
    let read = |e: String| broken("the person's team not read", e);
    if active_member(state, team, &claims.sub)
        .await
        .map_err(read)?
        .is_none()
    {
        return Ok(None);
    }
    let org = name_of(state, team).await.map_err(read)?;
    Ok(Some(json!({ "team_id": team, "org": org })))
}

/// GET /api/github/team-choice: what the person is asked after GitHub.
pub async fn show(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    headers: HeaderMap,
) -> Result<Json<Value>, ApiError> {
    let row = kept(&state, &claims, &headers).await?;
    let account = text(&row, "account");
    // Already answered, or the account was on a team of theirs: that team.
    for team in [text(&row, "made"), text(&row, "holder")] {
        if !team.is_empty() {
            let team = theirs(&state, &claims, team).await?.ok_or_else(ended)?;
            return Ok(Json(
                json!({ "kind": "yours", "account": account, "team": team }),
            ));
        }
    }
    let from = name_of(&state, &claims.team_id)
        .await
        .map_err(|e| broken("the team's name not read", e))?;
    let personal = matches!(row.get("personal"), Some(AttributeValue::Bool(true)));
    Ok(Json(json!({
        "kind": "new_team",
        "account": account,
        "account_type": if personal { "User" } else { "Organization" },
        "repositories": number::<u64>(&row, "repositories"),
        "current_team": if from.is_empty() { "Your current team" } else { &from },
    })))
}

/// POST /api/github/team-choice: yes. Makes the team, or gives the one this
/// answer already made (a second press, another tab, a lost answer).
pub async fn create(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    ip: ClientIp,
    headers: HeaderMap,
) -> Result<Json<Value>, ApiError> {
    let row = kept(&state, &claims, &headers).await?;
    if let Some(team) = already(&state, &claims, &row).await? {
        return Ok(Json(team));
    }
    // An account that already has a team is only ever switched to.
    if row.contains_key("holder") || text(&row, "team_id") != claims.team_id {
        return Err(ended());
    }
    let id = number::<u64>(&row, "installation_id").ok_or_else(ended)?;
    let me = active_member(&state, &claims.team_id, &claims.sub)
        .await
        .map_err(|e| broken("the person's record not read", e))?
        .ok_or_else(ended)?;
    let email = match text(&me, "email") {
        "" => claims.email.as_str(),
        e => e,
    };
    let refused = super::open_signup::refuses_email(email).await;
    rules(refused, false)?;
    // The app may have been taken off, or the account renamed, meanwhile.
    let (account, account_id) = on_github(&state, id, text(&row, "account")).await?;
    let taken = || fail(StatusCode::CONFLICT, TAKEN, "owned_elsewhere");
    match installation_owner::holder(&state, id).await {
        Ok(None) if installation_link::on_an_install(&state, id).await => return Err(taken()),
        Ok(None) => {}
        Ok(Some(_)) => {
            return already(&state, &claims, &row)
                .await?
                .map(Json)
                .ok_or_else(taken)
        }
        Err(e) => return Err(broken("the installation's team not read", e)),
    }
    let team = format!("TEAM#{}", ulid::Ulid::new().to_string().to_lowercase());
    let on_free = common::billing::gate::free_installation_taken(&team, account_id).await;
    rules(refused, on_free)?;
    if super::open_signup::allow_new_team(&state, &ip.0)
        .await
        .is_err()
    {
        return Err(fail(
            StatusCode::TOO_MANY_REQUESTS,
            "Too many new teams were started from here. Try again in an hour.",
            "signup_limit",
        ));
    }
    let new = NewTeam {
        id: &team,
        installation: id,
        account: &account,
        email,
        me: &me,
        row: &row,
    };
    if let Err(e) = write_together(&state, &claims, &new).await {
        // Someone was first: this person in another tab, or another team.
        let row = kept(&state, &claims, &headers).await?;
        if let Some(made) = already(&state, &claims, &row).await? {
            return Ok(Json(made));
        }
        return match installation_owner::holder(&state, id).await {
            Ok(Some(_)) => Err(taken()),
            _ => Err(broken("team not created", e)),
        };
    }
    info!(team_id = %team, installation_id = id, from = %claims.team_id, "Second team created for another GitHub account");
    common::billing::gate::note_account(&team, account_id).await;
    // Off until someone turns them on. A list GitHub didn't give now is read
    // by Refresh from GitHub.
    installation_link::list_repos(&state, &team, id).await;
    let mut actor = claims.clone();
    actor.team_id = team.clone();
    actor.role = "owner".into();
    let entry = super::roles::AuditEntry {
        action: "team_created",
        role_id: "",
        role_name: "",
        detail: format!("Team created and connected to {account} on GitHub"),
    };
    let _ = super::roles::record(&state, &actor, entry).await;
    Ok(Json(json!({ "team_id": team, "org": account })))
}

/// A new team follows the rules of a sign-up: no throwaway address, and one
/// Free team per GitHub account.
fn rules(throwaway: bool, on_free_elsewhere: bool) -> Result<(), ApiError> {
    if throwaway {
        return Err(fail(
            StatusCode::FORBIDDEN,
            super::open_signup::DISPOSABLE_REFUSED,
            "signup_email",
        ));
    }
    if on_free_elsewhere {
        return Err(fail(
            StatusCode::CONFLICT,
            common::billing::gate::FREE_INSTALLATION_TAKEN,
            "free_installation_taken",
        ));
    }
    Ok(())
}

/// The team this answer already made, while the person is still on it.
async fn already(state: &AppState, claims: &Claims, row: &Item) -> Result<Option<Value>, ApiError> {
    match text(row, "made") {
        "" => Ok(None),
        team => theirs(state, claims, team)
            .await?
            .map(Some)
            .ok_or_else(ended),
    }
}

/// The installation as GitHub has it now: its account's name and id.
async fn on_github(state: &AppState, id: u64, _kept: &str) -> Result<(String, u64), ApiError> {
    #[cfg(test)]
    if state.secrets.github_private_key.is_empty() {
        return Ok((_kept.to_string(), 0));
    }
    match super::github::verify_installation(state, id).await {
        Ok((account, account_id)) if account_id > 0 => Ok((account, account_id)),
        Err(StatusCode::NOT_FOUND) => Err(fail(
            StatusCode::CONFLICT,
            "The CoderHelm app is no longer installed on this GitHub account. Start again.",
            "not_installed",
        )),
        _ => Err(fail(
            StatusCode::BAD_GATEWAY,
            "GitHub couldn't be asked about this account. Nothing was created. Try again.",
            "github",
        )),
    }
}

struct NewTeam<'a> {
    id: &'a str,
    installation: u64,
    account: &'a str,
    email: &'a str,
    /// The person's record on the team they came from: who they are is taken
    /// from it, nothing they may do.
    me: &'a Item,
    row: &'a Item,
}

/// Everything the team is, in one write that happens whole or not at all.
async fn write_together(state: &AppState, claims: &Claims, t: &NewTeam<'_>) -> Result<(), String> {
    let now = chrono::Utc::now();
    let at = s(&now.to_rfc3339());
    let c = &state.config;
    let made = || (MADE.to_string(), AttributeValue::Bool(true));
    let main = Item::from([
        ("pk".into(), s(t.id)),
        ("sk".into(), s("META")),
        ("status".into(), s("active")),
        ("plan".into(), s("free")),
        ("run_count_mtd".into(), n(0)),
        ("github_install_id".into(), n(t.installation)),
        ("github_org".into(), s(t.account)),
        ("created_at".into(), at.clone()),
        ("updated_at".into(), at.clone()),
    ]);
    let team = Item::from([
        ("team_id".into(), s(t.id)),
        ("sk".into(), s("META")),
        ("github_installation_id".into(), n(t.installation)),
        ("github_org".into(), s(t.account)),
        ("installation_linked_at".into(), at.clone()),
        ("created_at".into(), at.clone()),
        ("updated_at".into(), at.clone()),
        made(),
    ]);
    let github_id = number::<u64>(t.row, "github_id").ok_or("a choice without a GitHub account")?;
    let mut member = Item::from([
        ("pk".into(), s(t.id)),
        ("sk".into(), s(&claims.sub)),
        ("role".into(), s("owner")),
        ("status".into(), s("active")),
        ("email".into(), s(t.email)),
        ("name".into(), s(text(t.me, "name"))),
        ("avatar_url".into(), s(text(t.me, "avatar_url"))),
        ("github_id".into(), n(github_id)),
        ("github_login".into(), s(text(t.row, "github_login"))),
        ("gsi1pk".into(), s(&format!("GHUSER#{github_id}"))),
        ("gsi1sk".into(), s(t.id)),
        ("created_at".into(), at.clone()),
        ("updated_at".into(), at.clone()),
        made(),
    ]);
    // The key their other records are found by; an empty one isn't allowed.
    let by_email = match (text(t.me, "gsi2pk"), t.email) {
        ("", "") => String::new(),
        ("", email) => format!("EMAIL#{}", super::auth::normalize_email(email)),
        (key, _) => key.to_string(),
    };
    if !by_email.is_empty() {
        member.insert("gsi2pk".into(), s(&by_email));
        member.insert("gsi2sk".into(), s(t.id));
    }
    let put = |table: &str, item: Item, new: &str| {
        Put::builder()
            .table_name(table)
            .set_item(Some(item))
            .condition_expression(new)
            .build()
            .map(|p| TransactWriteItem::builder().put(p).build())
            .map_err(|e| e.to_string())
    };
    let answered = Update::builder()
        .table_name(&c.settings_table_name)
        .key("pk", s(text(t.row, "pk")))
        .key("sk", s(text(t.row, "sk")))
        .update_expression("SET made = :team")
        .condition_expression("attribute_not_exists(made) AND #u = :until AND #s = :sub")
        .expression_attribute_names("#u", "until")
        .expression_attribute_names("#s", "sub")
        .expression_attribute_values(":team", s(t.id))
        .expression_attribute_values(":until", t.row.get("until").cloned().ok_or("no end")?)
        .expression_attribute_values(":sub", s(&claims.sub))
        .build()
        .map_err(|e| e.to_string())?;
    let owner = installation_owner::claim(state, t.installation, t.id, "second team").await?;
    let writes = vec![
        TransactWriteItem::builder().update(answered).build(),
        TransactWriteItem::builder().put(owner).build(),
        put(&c.table_name, main, "attribute_not_exists(pk)")?,
        put(&c.teams_table_name, team, "attribute_not_exists(team_id)")?,
        put(&c.users_table_name, member, "attribute_not_exists(pk)")?,
        put(
            &c.settings_table_name,
            super::open_signup::default_limits(t.id),
            "attribute_not_exists(pk)",
        )?,
    ];
    state
        .dynamo
        .transact_write_items()
        .set_transact_items(Some(writes))
        .send()
        .await
        .map(|_| ())
        .map_err(|e| common::run_fail::error_text(&e))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_throwaway_address_or_a_second_free_team_for_one_account_is_refused() {
        let code = |r: Result<(), ApiError>| r.err().map(|(c, b)| (c, b.0["code"].clone()));
        assert_eq!(code(rules(false, false)), None);
        assert_eq!(
            code(rules(true, false)),
            Some((StatusCode::FORBIDDEN, json!("signup_email")))
        );
        assert_eq!(
            code(rules(false, true)),
            Some((StatusCode::CONFLICT, json!("free_installation_taken")))
        );
        // What was found out is what is decided on.
        let src = include_str!("second_team.rs");
        assert!(src.contains("refuses_email(email).await;\n    rules(refused, false)?;"));
        assert!(src.contains("account_id).await;\n    rules(refused, on_free)?;"));
    }
}
