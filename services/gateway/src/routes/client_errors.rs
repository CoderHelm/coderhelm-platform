//! POST /api/client-errors: the dashboard reports a render crash, an error
//! nothing caught or an unhandled promise rejection, and it is logged as
//! "Dashboard error". The next time someone is flashed with an error, the
//! logs say which page and part it was, and which build.
//!
//! The report holds the route (no query, no hash), the component, a short
//! error message and the build, and nothing about the person: no name, no
//! email, no team, no page content. Messages are scrubbed again here, and a
//! person may send a few a minute.

use axum::{http::StatusCode, Extension, Json};
use serde_json::Value;
use tracing::info;

use crate::middleware::rate_limit::{allow, ClientIp};
use crate::models::Claims;

/// Reports one person may send in a window.
const MAX_REPORTS: u64 = 10;
const WINDOW_SECS: u64 = 60;
/// Longest value kept of any field.
const MAX_MESSAGE: usize = 300;
const MAX_ROUTE: usize = 200;
const MAX_SHORT: usize = 80;

/// A report that passed [`clean`].
#[derive(Debug, PartialEq, Eq)]
pub struct Report {
    pub kind: &'static str,
    pub route: String,
    pub component: String,
    pub message: String,
    pub build: String,
}

fn cut(s: &str, max: usize) -> String {
    s.chars().take(max).collect()
}

/// A message without addresses, long tokens or query strings, on one line.
pub fn scrub(message: &str) -> String {
    let mut out = Vec::new();
    for word in message.split_whitespace() {
        let w = if word.contains('@') && word.contains('.') {
            "[email]".to_string()
        } else if word.starts_with("http://") || word.starts_with("https://") {
            // Keep the origin and path only.
            let end = word.find(['?', '#']).unwrap_or(word.len());
            word[..end].to_string()
        } else if word.len() >= 32
            && word
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-')
        {
            "[id]".to_string()
        } else {
            word.to_string()
        };
        out.push(w);
    }
    cut(&out.join(" "), MAX_MESSAGE)
}

fn route_of(v: &str) -> String {
    let end = v.find(['?', '#']).unwrap_or(v.len());
    cut(&v[..end], MAX_ROUTE)
}

/// The fields of a report from the body, or `None` when it is not one.
pub fn clean(body: &Value) -> Option<Report> {
    let get = |k: &str| body.get(k).and_then(Value::as_str);
    let kind = match get("kind")? {
        "render" => "render",
        "rejection" => "rejection",
        "error" => "error",
        _ => return None,
    };
    let message = scrub(get("message")?);
    if message.is_empty() {
        return None;
    }
    let token = |v: Option<&str>| {
        cut(
            &v.unwrap_or("")
                .chars()
                .filter(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | ':' | '.' | '/'))
                .collect::<String>(),
            MAX_SHORT,
        )
    };
    Some(Report {
        kind,
        route: route_of(get("route").unwrap_or("")),
        component: token(get("component")),
        message,
        build: token(get("build")),
    })
}

/// Logs the report when `who` is within the limit. The status says what happened.
pub fn accept(who: &str, body: &Value) -> StatusCode {
    let Some(r) = clean(body) else {
        return StatusCode::BAD_REQUEST;
    };
    if allow(
        &ClientIp(who.to_string()),
        "client-errors",
        MAX_REPORTS,
        WINDOW_SECS,
    )
    .is_err()
    {
        return StatusCode::TOO_MANY_REQUESTS;
    }
    info!(
        kind = r.kind,
        route = %r.route,
        component = %r.component,
        build = %r.build,
        error = %r.message,
        "Dashboard error"
    );
    StatusCode::NO_CONTENT
}

pub async fn report(Extension(claims): Extension<Claims>, Json(body): Json<Value>) -> StatusCode {
    // The limit is per person; the person is never written to the log.
    accept(&claims.sub, &body)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn body() -> Value {
        json!({"kind": "render", "route": "/foryou/?github_link=x#top", "component": "foryou:needs", "message": "Cannot read properties of undefined (reading 'filter')", "build": "a093b44"})
    }

    #[test]
    fn a_report_keeps_route_component_message_and_build() {
        let r = clean(&body()).unwrap();
        assert_eq!(r.kind, "render");
        assert_eq!(r.route, "/foryou/");
        assert_eq!(r.component, "foryou:needs");
        assert_eq!(r.build, "a093b44");
        assert!(r.message.starts_with("Cannot read properties"));
    }

    #[test]
    fn what_is_not_a_report_is_refused() {
        assert_eq!(
            accept("t-refused", &json!({"kind": "render"})),
            StatusCode::BAD_REQUEST
        );
        assert_eq!(
            accept("t-refused", &json!({"kind": "other", "message": "x"})),
            StatusCode::BAD_REQUEST
        );
        assert_eq!(accept("t-refused", &json!("text")), StatusCode::BAD_REQUEST);
        assert_eq!(
            accept("t-refused", &json!({"kind": "error", "message": "   "})),
            StatusCode::BAD_REQUEST
        );
    }

    #[test]
    fn no_personal_data_is_kept() {
        let mut b = body();
        b["message"] = json!("Failed for dana@example.com at https://acme.example/api/me?token=abc123 with 0123456789abcdef0123456789abcdef0123");
        b["name"] = json!("Dana");
        b["email"] = json!("dana@example.com");
        let r = clean(&b).unwrap();
        assert!(!r.message.contains("dana@example.com"));
        assert!(!r.message.contains("token=abc123"));
        assert!(!r.message.contains("0123456789abcdef"));
        assert!(r.message.contains("https://acme.example/api/me"));
        // Only the five fields exist on a report.
        assert!(!format!("{r:?}").contains("Dana"));
    }

    #[test]
    fn a_long_message_is_cut() {
        let mut b = body();
        b["message"] = json!("x ".repeat(1000));
        assert!(clean(&b).unwrap().message.chars().count() <= MAX_MESSAGE);
    }

    #[test]
    fn one_person_sends_a_few_a_minute_and_no_more() {
        let who = "t-limited-person";
        for _ in 0..MAX_REPORTS {
            assert_eq!(accept(who, &body()), StatusCode::NO_CONTENT);
        }
        assert_eq!(accept(who, &body()), StatusCode::TOO_MANY_REQUESTS);
        // Another person is not held back by it.
        assert_eq!(accept("t-other-person", &body()), StatusCode::NO_CONTENT);
    }
}
