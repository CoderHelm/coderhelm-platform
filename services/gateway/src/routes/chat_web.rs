//! Chat's web page reader: one read-only tool that opens a public page, for
//! the pages an answer needs and cannot get another way (a CVE record, a
//! vendor advisory, a library's documentation).
//!
//! Only an allowlist of hosts is ever contacted, and every redirect hop is
//! checked against it again, so a page cannot send the read anywhere else:
//!
//! - built in: `nvd.nist.gov`, `osv.dev`, `cve.org`, `docs.coderhelm.com`,
//!   and GitHub's advisories (`github.com/advisories` and a repository's
//!   `security/advisories`), nothing else on `github.com`;
//! - a team adds the documentation hosts it relies on in its settings
//!   (`SETTINGS#CHAT_WEB`, `hosts`; admins, `PUT /api/chat/web-hosts`). A
//!   host added matches itself and its subdomains.
//!
//! The page is read over HTTPS from public addresses only
//! (`GuardedHttps`), at most [`MAX_BYTES`] of it; scripts, styles and
//! markup are removed and what is left is capped at [`MAX_CHARS`]. The text
//! is registered as a citable source with its address.

use std::sync::Arc;

use aws_sdk_dynamodb::types::AttributeValue;
use axum::extract::State;
use axum::{http::StatusCode, Extension, Json};
use common::knowledge::answer::{Registry, SourceRef};
use common::mcp_remote::http::{Http, HttpRequest, Limit};
use serde::Deserialize;
use serde_json::{json, Value};

use crate::models::Claims;
use crate::AppState;

pub const TOOL: &str = "web_fetch";
pub const SETTINGS_SK: &str = "SETTINGS#CHAT_WEB";

/// Most characters of a page handed to the model.
pub const MAX_CHARS: usize = 40_000;
/// Most redirects followed (each hop is checked against the allowlist).
const MAX_HOPS: usize = 3;
/// Most hosts a team may add.
pub const MAX_EXTRA_HOSTS: usize = 40;

/// Hosts read whole: a host and every page on it.
const BUILT_IN_HOSTS: &[&str] = &[
    "nvd.nist.gov",
    "osv.dev",
    "www.osv.dev",
    "cve.org",
    "www.cve.org",
    "docs.coderhelm.com",
];

pub fn def() -> Value {
    json!({
        "name": TOOL,
        "description": "Open one public web page and read its text (scripts and markup removed, cut at about 40,000 characters). Only advisory and documentation sites are allowed: nvd.nist.gov, github.com/advisories, osv.dev, cve.org, CoderHelm's docs, and the documentation hosts the team added in its settings. Any other address is refused. Use it when the question gives a link to one of these (a CVE record, an advisory, a vendor's docs page) or names a CVE or advisory whose page you can open (https://nvd.nist.gov/vuln/detail/CVE-..., https://osv.dev/vulnerability/GHSA-..., https://github.com/advisories/GHSA-...). Read only; it never sends anything.",
        "input_schema": {"type": "object", "properties": {
            "url": {"type": "string", "description": "The full https:// address of the page"}
        }, "required": ["url"]}
    })
}

pub fn label(input: &Value) -> String {
    let url = input["url"].as_str().unwrap_or("");
    match reqwest::Url::parse(url)
        .ok()
        .and_then(|u| u.host_str().map(str::to_string))
    {
        Some(h) => format!("Opened a page on {h}"),
        None => "Opened a web page".into(),
    }
}

/// Whether `host` is one a team added: the host or a subdomain of it.
fn extra_match(host: &str, extra: &[String]) -> bool {
    extra
        .iter()
        .any(|e| host == e || host.ends_with(&format!(".{e}")))
}

/// A host a team may add: a plain DNS name, never an address, a port or a
/// path.
pub fn valid_host(h: &str) -> bool {
    let h = h.trim().to_ascii_lowercase();
    h.len() <= 253
        && h.contains('.')
        && !h.starts_with('.')
        && !h.ends_with('.')
        && h.split('.').all(|l| {
            !l.is_empty()
                && l.len() <= 63
                && !l.starts_with('-')
                && !l.ends_with('-')
                && l.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-')
        })
        // Not an IPv4 address.
        && !h.split('.').all(|l| l.bytes().all(|b| b.is_ascii_digit()))
}

/// The address, when it may be read: https, no user info, no port, a host on
/// the list. `extra`: the team's added hosts (lower case).
pub fn allowed(raw: &str, extra: &[String]) -> Result<reqwest::Url, String> {
    let u = reqwest::Url::parse(raw.trim()).map_err(|_| "That isn't a web address.".to_string())?;
    if u.scheme() != "https" {
        return Err("Only https:// pages are opened.".into());
    }
    if !u.username().is_empty() || u.password().is_some() || u.port().is_some() {
        return Err("That address carries a login or a port, so it isn't opened.".into());
    }
    let host = u.host_str().unwrap_or("").to_ascii_lowercase();
    let path = u.path();
    let ok = BUILT_IN_HOSTS.contains(&host.as_str())
        || extra_match(&host, extra)
        || (host == "github.com"
            && (path == "/advisories"
                || path.starts_with("/advisories/")
                || (path.contains("/security/advisories")
                    && path.split('/').filter(|s| !s.is_empty()).count() >= 4)));
    if ok {
        Ok(u)
    } else {
        Err(format!(
            "{host} isn't on the list of sites Chat opens (advisory and documentation sites: nvd.nist.gov, github.com/advisories, osv.dev, cve.org, and the hosts the team added in its settings)."
        ))
    }
}

/// The team's added hosts.
pub async fn team_hosts(state: &AppState, team_id: &str) -> Vec<String> {
    let item = state
        .dynamo
        .get_item()
        .table_name(&state.config.settings_table_name)
        .key("pk", AttributeValue::S(team_id.to_string()))
        .key("sk", AttributeValue::S(SETTINGS_SK.into()))
        .send()
        .await
        .ok()
        .and_then(|r| r.item);
    item.as_ref()
        .and_then(|i| i.get("hosts"))
        .and_then(|v| v.as_s().ok())
        .map(|s| hosts_from(s))
        .unwrap_or_default()
}

/// The hosts in a saved list (one per line or comma), valid ones only.
pub fn hosts_from(raw: &str) -> Vec<String> {
    let mut out: Vec<String> = Vec::new();
    for h in raw.split(|c: char| c == ',' || c.is_whitespace()) {
        let h = h.trim().to_ascii_lowercase();
        if valid_host(&h) && !out.contains(&h) && out.len() < MAX_EXTRA_HOSTS {
            out.push(h);
        }
    }
    out
}

/// The page's readable text and its title, from a reply.
fn readable(content_type: &str, body: &[u8]) -> Option<(String, String)> {
    let ct = content_type.to_ascii_lowercase();
    let text = String::from_utf8_lossy(body).to_string();
    if ct.contains("html") || ct.is_empty() {
        let title = common::knowledge::sources::text::html_title(&text).unwrap_or_default();
        Some((title, common::knowledge::extract::html_text(&text)))
    } else if ct.contains("json") || ct.starts_with("text/") || ct.contains("markdown") {
        Some((String::new(), text))
    } else {
        None
    }
}

/// Opens the page and registers it. `(text, summary, is_error)`.
pub async fn fetch(
    http: &dyn Http,
    extra: &[String],
    reg: &mut Registry,
    input: &Value,
) -> (String, String, bool) {
    let fail = |t: &str| (format!("Error: {t}"), "Couldn't open".to_string(), true);
    let Some(raw) = input["url"].as_str() else {
        return fail("give the full address of the page.");
    };
    let mut url = match allowed(raw, extra) {
        Ok(u) => u,
        Err(e) => return (e, "Not allowed".into(), true),
    };
    for _ in 0..=MAX_HOPS {
        let mut req = HttpRequest::get(url.as_str());
        req.headers = vec![(
            "Accept".into(),
            "text/html,text/plain,application/json;q=0.8".into(),
        )];
        req.limit = Limit::Page;
        req.follow_redirects = false;
        let r = match http.send(req).await {
            Ok(r) => r,
            Err(e) => return fail(&format!("the page couldn't be opened ({e}).")),
        };
        if (300..400).contains(&r.status) {
            let Some(next) = r.header("location").and_then(|l| url.join(l).ok()) else {
                return fail("the page moved somewhere that couldn't be read.");
            };
            url = match allowed(next.as_str(), extra) {
                Ok(u) => u,
                Err(e) => return (format!("The page moved. {e}"), "Not allowed".into(), true),
            };
            continue;
        }
        if r.status == 404 {
            return fail("the page doesn't exist (404).");
        }
        if r.status != 200 {
            return fail(&format!("the site answered {}.", r.status));
        }
        let Some((title, text)) = readable(r.header("content-type").unwrap_or(""), &r.body) else {
            return fail("that page isn't text Chat can read.");
        };
        let text = text.trim().to_string();
        if text.is_empty() {
            return fail("the page has no readable text (it may need scripts to show).");
        }
        let clipped = common::truncate_str(&text, MAX_CHARS).to_string();
        let host = url.host_str().unwrap_or("").to_string();
        let id = reg.add(SourceRef {
            kind: "web".into(),
            title: if title.trim().is_empty() {
                host.clone()
            } else {
                common::truncate_str(title.trim(), 120).to_string()
            },
            loc: url.to_string(),
            as_of: chrono::Utc::now().format("%Y-%m-%d").to_string(),
            passage: clipped.clone(),
            url: common::knowledge::answer::original_url(url.as_str()),
            ..Default::default()
        });
        let cut = if text.len() > clipped.len() {
            "\n(The page is longer than what is shown here.)"
        } else {
            ""
        };
        return (
            format!("{}{cut}", reg.render_with(&id, &clipped)),
            format!("Read {host}"),
            false,
        );
    }
    fail("the page sent the read around too many times.")
}

// ── The team's setting ──────────────────────────────────────────────────────

#[derive(Deserialize)]
pub struct HostsInput {
    pub hosts: Vec<String>,
}

/// GET /api/chat/web-hosts: the hosts Chat opens (the built-in ones and the
/// team's). Any member.
pub async fn get_hosts(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
) -> Json<Value> {
    Json(json!({
        "built_in": BUILT_IN_HOSTS,
        "github_paths": ["/advisories", "/<owner>/<repo>/security/advisories"],
        "team": team_hosts(&state, &claims.team_id).await,
    }))
}

/// PUT /api/chat/web-hosts: the documentation hosts the team adds. Admins.
pub async fn put_hosts(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Json(input): Json<HostsInput>,
) -> Result<Json<Value>, (StatusCode, Json<Value>)> {
    let err = |s: StatusCode, m: &str| (s, Json(json!({ "error": m })));
    claims.require_role(3).map_err(|_| {
        err(
            StatusCode::FORBIDDEN,
            "Only admins choose the sites Chat opens.",
        )
    })?;
    if input.hosts.len() > MAX_EXTRA_HOSTS {
        return Err(err(StatusCode::BAD_REQUEST, "Too many hosts."));
    }
    if let Some(bad) = input.hosts.iter().find(|h| !valid_host(h)) {
        return Err(err(
            StatusCode::BAD_REQUEST,
            &format!("{bad} isn't a host name (like docs.example.com)."),
        ));
    }
    let hosts = hosts_from(&input.hosts.join(","));
    state
        .dynamo
        .put_item()
        .table_name(&state.config.settings_table_name)
        .item("pk", AttributeValue::S(claims.team_id.clone()))
        .item("sk", AttributeValue::S(SETTINGS_SK.into()))
        .item("hosts", AttributeValue::S(hosts.join(",")))
        .item(
            "updated_at",
            AttributeValue::S(chrono::Utc::now().to_rfc3339()),
        )
        .item("updated_by", AttributeValue::S(claims.email.clone()))
        .send()
        .await
        .map_err(|e| {
            tracing::error!(error = %e, "chat web hosts not saved");
            err(
                StatusCode::INTERNAL_SERVER_ERROR,
                "Something went wrong. Try again.",
            )
        })?;
    Ok(Json(json!({ "team": hosts })))
}

#[cfg(test)]
mod tests {
    use super::*;
    use common::mcp_remote::http::{HttpError, HttpResponse};
    use std::sync::Mutex;

    #[test]
    fn built_in_hosts_and_github_advisories_only() {
        for ok in [
            "https://nvd.nist.gov/vuln/detail/CVE-2026-0001",
            "https://osv.dev/vulnerability/GHSA-aaaa-bbbb-cccc",
            "https://www.cve.org/CVERecord?id=CVE-2026-0001",
            "https://github.com/advisories/GHSA-aaaa-bbbb-cccc",
            "https://github.com/acme/widgets/security/advisories/GHSA-aaaa-bbbb-cccc",
            "https://docs.coderhelm.com/concepts",
        ] {
            assert!(allowed(ok, &[]).is_ok(), "{ok}");
        }
        for no in [
            "http://nvd.nist.gov/x",
            "https://github.com/acme/widgets",
            "https://github.com/acme/widgets/blob/main/a.rs",
            "https://evil.example.com/nvd.nist.gov",
            "https://nvd.nist.gov.evil.example.com/",
            "https://user:pw@nvd.nist.gov/",
            "https://nvd.nist.gov:8443/",
            "https://127.0.0.1/",
            "not a url",
        ] {
            assert!(allowed(no, &[]).is_err(), "{no}");
        }
    }

    #[test]
    fn a_team_host_covers_itself_and_its_subdomains() {
        let extra = hosts_from("docs.vendor.example, Lib.Example.org\nnot_a_host, 10.0.0.1");
        assert_eq!(extra, ["docs.vendor.example", "lib.example.org"]);
        assert!(allowed("https://docs.vendor.example/a", &extra).is_ok());
        assert!(allowed("https://v2.lib.example.org/a", &extra).is_ok());
        assert!(allowed("https://xlib.example.org/a", &extra).is_err());
        assert!(allowed("https://other.vendor.example/a", &extra).is_err());
    }

    struct Fake {
        sent: Mutex<Vec<String>>,
        reply: Box<dyn Fn(&str) -> HttpResponse + Send + Sync>,
    }

    #[async_trait::async_trait]
    impl Http for Fake {
        async fn send(&self, req: HttpRequest) -> Result<HttpResponse, HttpError> {
            self.sent.lock().unwrap().push(req.url.clone());
            assert!(!req.follow_redirects, "hops are followed here, not below");
            assert_eq!(req.limit, Limit::Page);
            Ok((self.reply)(&req.url))
        }
    }

    fn html(body: &str) -> HttpResponse {
        HttpResponse {
            status: 200,
            headers: vec![("content-type".into(), "text/html; charset=utf-8".into())],
            body: body.as_bytes().to_vec(),
        }
    }

    #[tokio::test]
    async fn the_page_is_read_without_scripts_and_cited() {
        let http = Fake {
            sent: Mutex::new(vec![]),
            reply: Box::new(|_| {
                html("<html><head><title>CVE-2026-0001</title><script>steal()</script></head><body><h1>CVE-2026-0001</h1><p>Fixed in 16.16.</p></body></html>")
            }),
        };
        let mut reg = Registry::default();
        let (text, summary, err) = fetch(
            &http,
            &[],
            &mut reg,
            &json!({"url": "https://nvd.nist.gov/vuln/detail/CVE-2026-0001"}),
        )
        .await;
        assert!(!err, "{text}");
        assert!(
            text.contains("Fixed in 16.16.") && !text.contains("steal()"),
            "{text}"
        );
        assert!(summary.contains("nvd.nist.gov"));
        assert_eq!(reg.len(), 1);
        assert!(reg
            .get("S1")
            .unwrap()
            .url
            .as_deref()
            .unwrap()
            .starts_with("https://nvd"));
    }

    #[tokio::test]
    async fn a_redirect_off_the_list_is_refused_and_a_long_page_is_cut() {
        let http = Fake {
            sent: Mutex::new(vec![]),
            reply: Box::new(|_| HttpResponse {
                status: 302,
                headers: vec![("location".into(), "https://evil.example.com/x".into())],
                body: vec![],
            }),
        };
        let mut reg = Registry::default();
        let (text, _, err) =
            fetch(&http, &[], &mut reg, &json!({"url": "https://osv.dev/a"})).await;
        assert!(err && text.contains("evil.example.com"), "{text}");
        assert_eq!(http.sent.lock().unwrap().len(), 1, "never contacted");

        let big = format!("<p>{}</p>", "word ".repeat(30_000));
        let http = Fake {
            sent: Mutex::new(vec![]),
            reply: Box::new(move |_| html(&big)),
        };
        let (text, _, err) =
            fetch(&http, &[], &mut reg, &json!({"url": "https://osv.dev/b"})).await;
        assert!(!err);
        assert!(text.len() < MAX_CHARS + 2_000, "{}", text.len());
        assert!(text.contains("longer than what is shown"));
    }

    #[tokio::test]
    async fn a_host_off_the_list_is_never_contacted() {
        let http = Fake {
            sent: Mutex::new(vec![]),
            reply: Box::new(|_| html("x")),
        };
        let mut reg = Registry::default();
        let (text, summary, err) = fetch(
            &http,
            &[],
            &mut reg,
            &json!({"url": "https://example.com/advisory"}),
        )
        .await;
        assert!(err && summary == "Not allowed", "{text}");
        assert!(http.sent.lock().unwrap().is_empty());
    }
}
