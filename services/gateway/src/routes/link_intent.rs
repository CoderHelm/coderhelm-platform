//! What a GitHub sign-in trip is for, and where it comes back to.
//!
//! `GET /auth/github` serves three trips: a sign-in, an admin linking the
//! team's GitHub App installation, and a person linking their own GitHub
//! account (the For you page's Connected accounts). They share GitHub's
//! authorize step and callback, so the trip's purpose and the page it began on
//! travel with it in one sealed cookie, signed with the install's own session
//! key and bound to the OAuth `state` it was started with:
//!
//! - `purpose=user_link`: the callback stores the GitHub id and login on the
//!   signed-in person and nothing else. It never links an installation, never
//!   signs anyone in, and never changes who the session belongs to.
//! - `purpose=team_link`: an admin connects the team's GitHub installation.
//!   It finishes for the person who started it or not at all: it never signs
//!   anyone in and never starts a team.
//! - anything else: a sign-in.
//!
//! The return path is a path on this dashboard, never another site
//! ([`safe_return_to`]); a value that fails the check is dropped, never
//! repaired.

use axum::http::{header, HeaderMap, HeaderValue};
use base64::Engine as _;
use hmac::{Hmac, Mac};
use serde::{Deserialize, Serialize};
use sha2::Sha256;
use subtle::ConstantTimeEq;

pub const COOKIE: &str = "__Host-coderhelm_link_intent";
const TTL_SECS: i64 = 900;
const MAX_PATH: usize = 2_000;

/// A path on the dashboard a trip may return to: one leading slash, no second
/// slash anywhere (so no `//host`, no `https://`), no backslash, no control
/// or non-ASCII character, and a bounded length.
pub fn safe_return_to(raw: &str) -> Option<String> {
    let r = raw.trim();
    let ok = r.starts_with('/')
        && r.len() <= MAX_PATH
        && !r[1..].contains("//")
        && !r.starts_with("//")
        && !r.contains('\\')
        && !r.contains("://")
        && r.chars().all(|c| c.is_ascii_graphic());
    ok.then(|| r.to_string())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Purpose {
    /// A sign-in.
    Default,
    /// A person linking their own GitHub account.
    UserLink,
    /// An owner or admin connecting the team's GitHub installation.
    TeamLink,
    /// A person linking their own Jira account by signing in to Atlassian
    /// (`routes::atlassian_link`). Its own kind, so no GitHub trip can be
    /// finished as one and no Atlassian trip as a GitHub link.
    AtlassianLink,
    /// An admin adding CoderHelm to the team's Slack workspace
    /// (`routes::chat_apps::link`).
    ChatInstall,
    /// A person proving their own Slack account.
    ChatLink,
    /// The same with Microsoft's, for Teams.
    ChatLinkTeams,
}

/// Where a team's GitHub connection is shown.
pub const GITHUB_PAGE: &str = "/settings/integrations/github/";

impl Purpose {
    /// A trip a signed-in person makes on GitHub: it carries their session
    /// and always comes back to a page, whatever happened.
    pub fn needs_session(self) -> bool {
        matches!(self, Purpose::UserLink | Purpose::TeamLink)
    }

    /// The page it comes back to when it names none.
    pub fn page(self) -> &'static str {
        match self {
            Purpose::TeamLink => GITHUB_PAGE,
            _ => "/foryou/",
        }
    }

    pub fn parse(raw: Option<&str>) -> Purpose {
        match raw {
            Some("user_link") => Purpose::UserLink,
            Some("team_link") => Purpose::TeamLink,
            Some("atlassian_link") => Purpose::AtlassianLink,
            Some("chat_install") => Purpose::ChatInstall,
            Some("chat_link") => Purpose::ChatLink,
            Some("chat_link_teams") => Purpose::ChatLinkTeams,
            _ => Purpose::Default,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Intent {
    /// The OAuth `state` this trip was started with (the cookie opens only for that one).
    pub bound_state: String,
    pub purpose: Purpose,
    pub return_to: Option<String>,
    /// The person's own session token as it stood when they pressed Link, for
    /// a `user_link` or `team_link` trip. The session cookie is `SameSite=Strict`, so the
    /// browser does not send it on the callback (a navigation back from
    /// GitHub, a different site); the start, a click from the dashboard,
    /// does carry it. It rides in this sealed, state-bound cookie and every
    /// check on a session still runs on it at the end.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session: Option<String>,
    /// The installation a `team_link` trip is for, when GitHub just named it.
    /// Only ever a choice among those GitHub lists for the person.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub installation: Option<u64>,
    /// A `team_link` trip for an account other than the team's own
    /// (`routes::second_team`).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub another: bool,
    pub exp: i64,
}

fn mac(key: &str, body: &str) -> Hmac<Sha256> {
    let mut m = <Hmac<Sha256> as Mac>::new_from_slice(format!("link-intent|{key}").as_bytes())
        .expect("hmac takes any key length");
    m.update(body.as_bytes());
    m
}

/// The cookie value: `<json, base64url>.<signature, base64url>`.
pub fn seal(key: &str, i: &Intent) -> String {
    let b = base64::engine::general_purpose::URL_SAFE_NO_PAD;
    let body = b.encode(serde_json::to_vec(i).unwrap_or_default());
    let sig = b.encode(mac(key, &body).finalize().into_bytes());
    format!("{body}.{sig}")
}

/// The intent in a cookie value, when this install sealed it, it is
/// unchanged, and it hasn't expired.
pub fn open(key: &str, raw: &str, now: i64) -> Option<Intent> {
    let b = base64::engine::general_purpose::URL_SAFE_NO_PAD;
    let (body, sig) = raw.split_once('.')?;
    let want = mac(key, body).finalize().into_bytes();
    let got = b.decode(sig).ok()?;
    if !bool::from(want.as_slice().ct_eq(&got)) {
        return None;
    }
    let i: Intent = serde_json::from_slice(&b.decode(body).ok()?).ok()?;
    (i.exp > now).then_some(i)
}

/// A new trip's intent, when it has anything to carry (a purpose or a page).
pub fn start(
    state_param: &str,
    purpose: Option<&str>,
    return_to: Option<&str>,
    now: i64,
) -> Option<Intent> {
    let purpose = Purpose::parse(purpose);
    let return_to = return_to.and_then(safe_return_to);
    (purpose != Purpose::Default || return_to.is_some()).then(|| Intent {
        bound_state: state_param.to_string(),
        purpose,
        return_to,
        session: None,
        installation: None,
        another: false,
        exp: now + TTL_SECS,
    })
}

pub fn set_cookie(key: &str, i: &Intent) -> Option<HeaderValue> {
    HeaderValue::from_str(&format!(
        "{COOKIE}={}; HttpOnly; Secure; SameSite=Lax; Path=/; Max-Age={TTL_SECS}",
        seal(key, i)
    ))
    .ok()
}

pub fn clear_cookie() -> HeaderValue {
    HeaderValue::from_static(
        "__Host-coderhelm_link_intent=; HttpOnly; Secure; SameSite=Lax; Path=/; Max-Age=0",
    )
}

/// The intent the browser's cookie carries for the trip with this `state`.
pub fn read(key: &str, headers: &HeaderMap, state: &str, now: i64) -> Option<Intent> {
    let raw =
        super::oauth_signin::cookie_value(headers.get(header::COOKIE)?.to_str().ok()?, COOKIE)?;
    open(key, raw, now).filter(|i| !state.is_empty() && i.bound_state == state)
}

/// Where a trip lands: the page it began on (or `fallback`), with one
/// `github_link=<outcome>` word so the page can say what happened.
pub fn back_url(app: &str, return_to: Option<&str>, fallback: &str, outcome: &str) -> String {
    back_url_as(app, return_to, fallback, "github_link", outcome)
}

/// [`back_url`] with the outcome word under `param` (`atlassian_link`).
pub fn back_url_as(
    app: &str,
    return_to: Option<&str>,
    fallback: &str,
    param: &str,
    outcome: &str,
) -> String {
    let path = return_to.unwrap_or(fallback);
    let (path, hash) = path.split_once('#').unwrap_or((path, ""));
    let sep = if path.contains('?') { '&' } else { '?' };
    let hash = if hash.is_empty() {
        String::new()
    } else {
        format!("#{hash}")
    };
    format!(
        "{}{path}{sep}{param}={outcome}{hash}",
        app.trim_end_matches('/')
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    const K: &str = "session-key";

    #[test]
    fn only_dashboard_paths_come_back() {
        for ok in [
            "/foryou",
            "/foryou/?tab=sprint",
            "/runs/detail/?id=r1#top",
            "/authorize/?request=abc",
        ] {
            assert_eq!(safe_return_to(ok).as_deref(), Some(ok), "{ok}");
        }
        for bad in [
            "https://evil.example/x",
            "http://evil.example",
            "//evil.example/x",
            "///evil.example",
            "/\\evil.example",
            "/foryou//x",
            "/x?next=https://evil.example",
            "foryou",
            "",
            "javascript:alert(1)",
            "/a\nb",
            "/caf\u{e9}",
        ] {
            assert!(safe_return_to(bad).is_none(), "{bad}");
        }
        assert!(safe_return_to(&format!("/{}", "a".repeat(2_000))).is_none());
    }

    #[test]
    fn a_sealed_intent_opens_once_unchanged_and_in_time() {
        let i = start("st1", Some("user_link"), Some("/foryou/?x=1"), 1_000).unwrap();
        let raw = seal(K, &i);
        assert_eq!(open(K, &raw, 1_100), Some(i.clone()));
        assert_eq!(open(K, &raw, 1_000 + 901), None, "expired");
        assert_eq!(open("another-key", &raw, 1_100), None, "another install's");
        let (body, sig) = raw.split_once('.').unwrap();
        let forged = Intent {
            return_to: Some("/evil".into()),
            ..i.clone()
        };
        let forged = format!(
            "{}.{sig}",
            base64::engine::general_purpose::URL_SAFE_NO_PAD
                .encode(serde_json::to_vec(&forged).unwrap())
        );
        assert_eq!(open(K, &forged, 1_100), None, "edited body");
        assert_ne!(body, "");
    }

    #[test]
    fn a_bad_return_path_is_dropped_not_repaired() {
        let i = start("s", Some("user_link"), Some("https://evil.example/"), 0).unwrap();
        assert_eq!(i.return_to, None);
        assert_eq!(i.purpose, Purpose::UserLink);
        assert!(start("s", None, Some("//evil.example"), 0).is_none());
        assert!(start("s", None, None, 0).is_none());
    }

    #[test]
    fn the_intent_belongs_to_one_state() {
        let i = start(
            "st1",
            Some("user_link"),
            None,
            chrono::Utc::now().timestamp(),
        )
        .unwrap();
        let mut h = HeaderMap::new();
        h.insert(
            header::COOKIE,
            HeaderValue::from_str(&format!("{COOKIE}={}", seal(K, &i))).unwrap(),
        );
        let now = chrono::Utc::now().timestamp();
        assert!(read(K, &h, "st1", now).is_some());
        assert!(read(K, &h, "st2", now).is_none(), "another trip's state");
        assert!(read(K, &h, "", now).is_none());
    }

    #[test]
    fn an_atlassian_trip_is_its_own_purpose_and_word() {
        let i = start("s", Some("atlassian_link"), Some("/foryou/#link"), 0).unwrap();
        assert_eq!(i.purpose, Purpose::AtlassianLink);
        assert_ne!(i.purpose, Purpose::UserLink);
        assert_eq!(
            back_url_as(
                "https://d1.cloudfront.net",
                i.return_to.as_deref(),
                "/foryou/",
                "atlassian_link",
                "linked"
            ),
            "https://d1.cloudfront.net/foryou/?atlassian_link=linked#link"
        );
    }

    #[test]
    fn back_url_keeps_the_page_and_query() {
        let i = start("s", Some("user_link"), Some("/foryou/?tab=sprint#x"), 0).unwrap();
        assert_eq!(
            back_url(
                "https://d1.cloudfront.net/",
                i.return_to.as_deref(),
                "/foryou/",
                "linked"
            ),
            "https://d1.cloudfront.net/foryou/?tab=sprint&github_link=linked#x"
        );
        let none = start("s", Some("user_link"), None, 0).unwrap();
        assert_eq!(
            back_url(
                "https://d1.cloudfront.net",
                none.return_to.as_deref(),
                "/foryou/",
                "linked"
            ),
            "https://d1.cloudfront.net/foryou/?github_link=linked"
        );
    }
}
