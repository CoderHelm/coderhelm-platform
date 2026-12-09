//! A team's REST API, read only: GET requests under the paths the team
//! allows, with its key sent in the header the API expects.
//!
//! Every request is built here: the path must start with one of the team's
//! allowed prefixes and can't climb out of it (`..`, `//`, a scheme or a host
//! in the path are refused), the query is plain key/value pairs, and only GET
//! is ever sent, never with a body. The team's fixed, non-secret headers go
//! on every call beside the key. Results go through the same redaction as every other source:
//! hidden fields by name, and emails, card numbers and keys in text.

use serde_json::Value;

use super::connectors::{clip, Connector};
use super::http::{Method, Request, Transport};
use super::redact::{hidden_terms, redact_all, redact_text, DEFAULT_HIDDEN};
use super::source_errors::{for_source, Failure, SourceType};
use super::StepError;

/// Characters of a response an agent reads.
pub const MAX_CHARS: usize = 30_000;
/// Path prefixes a team may allow.
pub const MAX_PATHS: usize = 20;

fn refused(message: impl Into<String>, fix: &str) -> StepError {
    StepError::new("read_only", message, fix)
}

/// Accepts `https://host` (an optional port), no path, query or credentials.
pub fn check_base(raw: &str) -> Result<String, StepError> {
    let fix = "Paste the API's base address, like https://api.yourcompany.com (the paths agents may read are listed separately)";
    let url = reqwest::Url::parse(raw.trim())
        .map_err(|_| StepError::new("reach", "That isn't a web address.", fix))?;
    let host = url.host_str().unwrap_or("").to_ascii_lowercase();
    let ok = url.scheme() == "https"
        && url.username().is_empty()
        && url.password().is_none()
        && url.query().is_none()
        && matches!(url.path(), "" | "/")
        && host.contains('.')
        && host.parse::<std::net::IpAddr>().is_err();
    if !ok {
        return Err(StepError::new(
            "reach",
            "That isn't an https API address.",
            fix,
        ));
    }
    Ok(match url.port() {
        Some(p) => format!("https://{host}:{p}"),
        None => format!("https://{host}"),
    })
}

/// A header name the key is sent in: letters, digits and `-`.
pub fn check_header(raw: &str) -> Result<String, StepError> {
    let h = raw.trim();
    let ok = !h.is_empty()
        && h.len() <= 64
        && h.chars().all(|c| c.is_ascii_alphanumeric() || c == '-')
        && !matches!(
            h.to_ascii_lowercase().as_str(),
            "host" | "cookie" | "content-length" | "transfer-encoding" | "connection"
        );
    if ok {
        Ok(h.to_string())
    } else {
        Err(refused(
            format!("{h} isn't a header the key can go in."),
            "Use the header the API documents, like X-Api-Key or Authorization.",
        ))
    }
}

/// Fixed headers a REST source may send on every call.
pub const MAX_FIXED_HEADERS: usize = 5;
/// Characters a fixed header's value may have, exclusive.
const MAX_FIXED_VALUE: usize = 200;

/// Whether `v` reads like a key or token: long, no spaces, mixed letters and
/// digits, and varied (high entropy).
fn key_like(v: &str) -> bool {
    if v.chars().count() <= 40 || v.chars().any(char::is_whitespace) {
        return false;
    }
    if !(v.chars().any(|c| c.is_ascii_digit()) && v.chars().any(|c| c.is_ascii_alphabetic())) {
        return false;
    }
    let mut counts = std::collections::HashMap::new();
    for c in v.chars() {
        *counts.entry(c).or_insert(0usize) += 1;
    }
    let n = v.chars().count() as f64;
    let entropy: f64 = counts
        .values()
        .map(|&k| {
            let p = k as f64 / n;
            -p * p.log2()
        })
        .sum();
    entropy >= 3.5
}

/// The fixed headers of a REST source, checked: at most five, each name valid
/// as [`check_header`] and not one that carries credentials, routing or the
/// body's framing, nor the key's own header; each value a short single line
/// that isn't a key. Returns them with names and values trimmed.
pub fn check_fixed_headers(
    list: &[(String, String)],
    key_header: &str,
) -> Result<Vec<(String, String)>, StepError> {
    if list.len() > MAX_FIXED_HEADERS {
        return Err(refused(
            format!("At most {MAX_FIXED_HEADERS} extra headers."),
            "Remove one, or ask the API owner for a single header.",
        ));
    }
    let mut out: Vec<(String, String)> = Vec::new();
    for (name, value) in list {
        let name = check_header(name)?;
        let low = name.to_ascii_lowercase();
        let refused_name = matches!(low.as_str(), "authorization")
            || low.starts_with("proxy-")
            || low.starts_with("content-")
            || low.starts_with("x-forwarded-")
            || low.eq_ignore_ascii_case(key_header.trim());
        if refused_name {
            return Err(refused(
                format!("{name} can't be an extra header."),
                "Put the key in the key field. Extra headers can't be Authorization, Cookie, Proxy-*, Host, Content-*, X-Forwarded-* or the key's own header.",
            ));
        }
        if out.iter().any(|(n, _)| n.eq_ignore_ascii_case(&name)) {
            return Err(refused(
                format!("{name} is listed twice."),
                "Each extra header goes in once.",
            ));
        }
        let v = value.trim();
        if v.is_empty()
            || v.chars().count() >= MAX_FIXED_VALUE
            || !v.chars().all(|c| c.is_ascii() && !c.is_ascii_control())
        {
            return Err(refused(
                format!("The value for {name} isn't a short single line of plain text."),
                "Use under 200 characters, on one line, with no control characters.",
            ));
        }
        if key_like(v) {
            return Err(refused(
                format!("The value for {name} looks like a key."),
                "Put keys in the key field. Extra headers are shown on the page and aren't secret.",
            ));
        }
        out.push((name, v.to_string()));
    }
    Ok(out)
}

/// A path as it may be requested: starts with `/`, plain URL path characters,
/// nothing that climbs out (`..`, `//`, `\`), no query or fragment (pass the
/// query separately).
pub fn check_path(raw: &str) -> Result<String, StepError> {
    let p = raw.trim();
    let ok = p.starts_with('/')
        && p.len() <= 500
        && !p.contains("..")
        && !p.contains("//")
        && p.chars()
            .all(|c| c.is_ascii_alphanumeric() || "/-_.~:@%,+=".contains(c));
    if ok {
        Ok(p.to_string())
    } else {
        Err(refused(
            format!("{p} isn't a path that can be requested."),
            "Pass a path like /v1/items/42, without the address, query or `..`.",
        ))
    }
}

/// Whether `path` sits under one of the team's allowed prefixes, at a
/// segment boundary (`/v1/orders` allows `/v1/orders/7`, not `/v1/ordersx`).
pub fn path_allowed(path: &str, allowed: &[String]) -> bool {
    allowed.iter().any(|a| {
        let a = a.trim_end_matches('/');
        path == a
            || path
                .strip_prefix(a)
                .is_some_and(|rest| rest.starts_with('/'))
    })
}

/// The query string for `query` (an object of strings, numbers or booleans).
pub fn query_string(query: Option<&Value>) -> Result<String, StepError> {
    let Some(q) = query.filter(|q| !q.is_null()) else {
        return Ok(String::new());
    };
    let Some(map) = q.as_object() else {
        return Err(refused(
            "The query must be an object of names and values.",
            "Pass e.g. {\"page\": 2}.",
        ));
    };
    let mut ser = url::form_urlencoded::Serializer::new(String::new());
    for (k, v) in map {
        let v = match v {
            Value::String(s) => s.clone(),
            Value::Number(n) => n.to_string(),
            Value::Bool(b) => b.to_string(),
            _ => {
                return Err(refused(
                    format!("`{k}` must be a plain value."),
                    "Use strings, numbers or true/false in the query.",
                ))
            }
        };
        ser.append_pair(k, &v);
    }
    let s = ser.finish();
    Ok(if s.is_empty() { s } else { format!("?{s}") })
}

/// A REST connection for one call.
pub struct Rest<'a> {
    pub conn: &'a Connector,
    /// The key, opened.
    pub key: &'a str,
    pub http: &'a dyn Transport,
}

/// What came back, cleaned.
#[derive(Debug, Clone, PartialEq)]
pub struct Answer {
    pub asked: String,
    pub text: String,
    pub hidden: usize,
    /// How much came back, for the activity log ("12 items", "0 items").
    pub size: String,
    /// The reply held a list of records and it was empty: nothing about the
    /// system was read, so this is not evidence of what its records hold.
    pub empty: bool,
}

/// The records in a reply: a top-level list, or the list under a `data`,
/// `items` or `results` key. `None` when the reply holds no such list.
fn items(v: &Value) -> Option<usize> {
    match v {
        Value::Array(a) => Some(a.len()),
        Value::Object(o) => ["data", "items", "results"]
            .iter()
            .find_map(|k| o.get(*k).and_then(Value::as_array).map(Vec::len)),
        _ => None,
    }
}

/// Said to the agent with an empty list: many APIs answer a path with a
/// wrong parent id as an empty list, not a 404.
const EMPTY_NOTE: &str = "\n\n(The API answered with an empty list. If you expected records \
     here, an id in the path may belong to another record or parent: find where the team's \
     code builds this path and which ids it puts in it, then read again.)";

impl Rest<'_> {
    /// One GET of `path` (under an allowed prefix) with `query`.
    pub async fn get(&self, path: &str, query: Option<&Value>) -> Result<Answer, StepError> {
        let path = check_path(path)?;
        if !path_allowed(&path, &self.conn.paths) {
            return Err(refused(
                format!("{path} isn't under the paths the team allowed."),
                &format!("Read under: {}.", self.conn.paths.join(", ")),
            ));
        }
        let qs = query_string(query)?;
        let base = check_base(&self.conn.site)?;
        let header = check_header(&self.conn.header_name)?;
        let fixed = check_fixed_headers(&self.conn.fixed_headers, &header)?;
        let mut asked = format!("GET {path}{qs}");
        if !fixed.is_empty() {
            let shown: Vec<String> = fixed.iter().map(|(n, v)| format!("{n}: {v}")).collect();
            asked.push_str(&format!(" (headers {})", shown.join(", ")));
        }
        let mut headers = vec![(header, self.key.to_string())];
        headers.extend(fixed);
        headers.push(("Accept".to_string(), "application/json".to_string()));
        let reply = self
            .http
            .send(Request {
                method: Method::Get,
                url: format!("{base}{path}{qs}"),
                headers,
                body: None,
            })
            .await
            .map_err(|e| for_source(SourceType::Rest, e))?;
        match reply.status {
            200..=299 => {}
            s if Failure::from_status(s).is_some() => {
                let host = base
                    .trim_start_matches("https://")
                    .split(':')
                    .next()
                    .unwrap_or("");
                let f = Failure::from_status(s).expect("checked");
                return Err(for_source(
                    SourceType::Rest,
                    StepError::marked(f, host, "", ""),
                ));
            }
            s => {
                return Err(StepError::new(
                    "read",
                    format!("The API answered {s}."),
                    "Try again in a minute.",
                ))
            }
        }
        let (text, hidden, found) = match reply.json() {
            Some(mut v) => {
                let mut terms: Vec<String> = DEFAULT_HIDDEN.iter().map(|s| s.to_string()).collect();
                terms.extend(self.conn.hidden_fields.iter().cloned());
                let n = redact_all(&mut v, &hidden_terms(&terms));
                let found = items(&v);
                (
                    serde_json::to_string_pretty(&v).unwrap_or_default(),
                    n,
                    found,
                )
            }
            None => {
                let (t, n) = redact_text(&reply.body);
                (t, n, None)
            }
        };
        let size = match found {
            Some(n) => crate::live::count(n, "item"),
            None => crate::live::count(text.chars().count(), "character"),
        };
        let mut text = clip(&text, MAX_CHARS);
        if found == Some(0) {
            text.push_str(EMPTY_NOTE);
        }
        Ok(Answer {
            asked,
            text,
            hidden,
            size,
            empty: found == Some(0),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::live::connectors::ConnKind;
    use crate::live::http::fake::Fake;
    use serde_json::json;

    fn conn() -> Connector {
        Connector {
            enabled: true,
            status: "ready".into(),
            site: "https://api.example.com".into(),
            header_name: "X-Api-Key".into(),
            paths: vec!["/v1/org/7/programs".into()],
            ..Connector::new(ConnKind::Rest)
        }
    }

    #[test]
    fn addresses_headers_and_paths_are_checked() {
        assert_eq!(
            check_base("https://API.example.com/").unwrap(),
            "https://api.example.com"
        );
        assert!(check_base("http://api.example.com").is_err());
        assert!(check_base("https://api.example.com/v1").is_err());
        assert!(check_base("https://1.2.3.4").is_err());
        assert!(check_header("X-Api-Key").is_ok());
        assert!(check_header("Cookie").is_err());
        assert!(check_header("X Api").is_err());
        assert!(check_path("/v1/org/7/programs/12").is_ok());
        for bad in [
            "v1/x",
            "/v1/../admin",
            "//evil.com/x",
            "/v1/x?y=1",
            "/v1/x#y",
            "/v1\\x",
        ] {
            assert!(check_path(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn only_paths_under_an_allowed_prefix() {
        let allowed = vec!["/v1/org/7/programs".to_string()];
        assert!(path_allowed("/v1/org/7/programs", &allowed));
        assert!(path_allowed("/v1/org/7/programs/12/sessions", &allowed));
        assert!(!path_allowed("/v1/org/7/programsx", &allowed));
        assert!(!path_allowed("/v1/org/8/programs", &allowed));
        assert!(!path_allowed("/v1/org/7/programs", &[]));
    }

    #[test]
    fn queries_are_plain_pairs() {
        assert_eq!(
            query_string(Some(&json!({"page": 2, "q": "a b"}))).unwrap(),
            "?page=2&q=a+b"
        );
        assert_eq!(query_string(None).unwrap(), "");
        assert!(query_string(Some(&json!({"x": {"y": 1}}))).is_err());
        assert!(query_string(Some(&json!([1]))).is_err());
    }

    #[tokio::test]
    async fn a_get_sends_the_key_in_its_header_and_hides_sensitive_fields() {
        let http = Fake::answering(vec![(
            200,
            r#"{"id":12,"name":"Pottery 1","email":"a@b.co","facility":"North"}"#,
        )]);
        let c = conn();
        let r = Rest {
            conn: &c,
            key: "k-123",
            http: &http,
        };
        let a = r
            .get(
                "/v1/org/7/programs/12",
                Some(&json!({"expand": "sessions"})),
            )
            .await
            .unwrap();
        let sent = http.sent();
        assert_eq!(sent.len(), 1);
        assert_eq!(sent[0].method, Method::Get);
        assert_eq!(
            sent[0].url,
            "https://api.example.com/v1/org/7/programs/12?expand=sessions"
        );
        assert!(sent[0]
            .headers
            .iter()
            .any(|(k, v)| k == "X-Api-Key" && v == "k-123"));
        assert!(a.text.contains("\"facility\": \"North\""), "{}", a.text);
        assert!(!a.text.contains("a@b.co"));
        assert!(!a.text.contains("k-123"), "the key never comes back");
    }

    #[tokio::test]
    async fn an_empty_list_is_counted_and_flagged_to_the_agent() {
        let http = Fake::answering(vec![
            (200, r#"{"data":[],"meta":{"totalItems":0}}"#),
            (200, r#"{"data":[{"id":1},{"id":2}]}"#),
            (200, r#"{"id":12,"name":"Pottery 1"}"#),
        ]);
        let c = conn();
        let r = Rest {
            conn: &c,
            key: "k",
            http: &http,
        };
        let empty = r.get("/v1/org/7/programs/1/sessions", None).await.unwrap();
        assert_eq!(empty.size, "0 items");
        assert!(empty.text.contains("empty list"), "{}", empty.text);
        assert!(
            empty.empty,
            "an empty list is not evidence of what records hold"
        );
        let two = r.get("/v1/org/7/programs/2/sessions", None).await.unwrap();
        assert_eq!(two.size, "2 items");
        assert!(!two.text.contains("empty list"));
        assert!(!two.empty);
        let one = r.get("/v1/org/7/programs/12", None).await.unwrap();
        assert!(one.size.ends_with("characters"), "{}", one.size);
        assert!(!one.empty, "a single record is not an empty list");
    }

    #[tokio::test]
    async fn a_path_outside_the_allowed_ones_is_never_requested() {
        let http = Fake::answering(vec![]);
        let c = conn();
        let r = Rest {
            conn: &c,
            key: "k",
            http: &http,
        };
        assert!(r.get("/v1/org/7/customers", None).await.is_err());
        assert!(r
            .get("/v1/org/7/programs/../customers", None)
            .await
            .is_err());
        assert!(http.sent().is_empty());
    }

    fn hdrs(list: &[(&str, &str)]) -> Vec<(String, String)> {
        list.iter()
            .map(|(n, v)| (n.to_string(), v.to_string()))
            .collect()
    }

    #[test]
    fn fixed_headers_are_validated() {
        let ok =
            check_fixed_headers(&hdrs(&[(" X-Camp-Initials ", " ABCD ")]), "X-Api-Key").unwrap();
        assert_eq!(ok, hdrs(&[("X-Camp-Initials", "ABCD")]));
        assert!(check_fixed_headers(&[], "X-Api-Key").unwrap().is_empty());
        for name in [
            "Authorization",
            "authorization",
            "Cookie",
            "Proxy-Authorization",
            "Host",
            "Content-Type",
            "content-length",
            "X-Forwarded-For",
            "x-api-key",
            "Bad Name",
            "",
        ] {
            assert!(
                check_fixed_headers(&hdrs(&[(name, "v")]), "X-Api-Key").is_err(),
                "{name}"
            );
        }
        assert!(check_fixed_headers(&hdrs(&[("A", "1"), ("a", "2")]), "K").is_err());
        let six: Vec<(String, String)> = (0..6).map(|i| (format!("X-H{i}"), "v".into())).collect();
        assert!(check_fixed_headers(&six, "K").is_err());
        assert!(check_fixed_headers(&six[..5], "K").is_ok());
    }

    #[test]
    fn fixed_header_values_are_short_plain_and_not_keys() {
        let f = |v: &str| check_fixed_headers(&hdrs(&[("X-Camp", v)]), "K");
        assert!(f("ABCD").is_ok());
        assert!(f("").is_err());
        assert!(f("a\nb").is_err());
        assert!(f("a\tb").is_err());
        assert!(f(&"a".repeat(199)).is_ok());
        assert!(f(&"a".repeat(200)).is_err());
        // Long plain text with spaces is fine; a long random token is not.
        assert!(f("Summer day camp, north campus, registration desk for families").is_ok());
        let e = f("sk9Qx7LmP2vT8aZc4RwB1nHd6YeU3fJgK5oX0iVs").map(|_| ());
        assert!(e.is_ok(), "40 characters is allowed");
        let e = f("sk9Qx7LmP2vT8aZc4RwB1nHd6YeU3fJgK5oX0iVsMq").unwrap_err();
        assert!(e.fix.contains("key field"), "{}", e.fix);
    }

    #[tokio::test]
    async fn fixed_headers_go_on_every_call_beside_the_key_and_no_body_is_sent() {
        let http = Fake::answering(vec![(200, r#"{"id":1}"#), (200, r#"{"id":2}"#)]);
        let mut c = conn();
        c.fixed_headers = hdrs(&[("X-Camp-Initials", "ABCD")]);
        let r = Rest {
            conn: &c,
            key: "k-123",
            http: &http,
        };
        let a = r.get("/v1/org/7/programs", None).await.unwrap();
        r.get("/v1/org/7/programs/2", Some(&json!({"page": 1})))
            .await
            .unwrap();
        assert!(a.asked.contains("X-Camp-Initials: ABCD"), "{}", a.asked);
        assert!(!a.asked.contains("k-123"));
        for req in http.sent() {
            assert_eq!(req.method, Method::Get);
            assert!(req.body.is_none(), "a GET never carries a body");
            assert!(req
                .headers
                .iter()
                .any(|(k, v)| k == "X-Api-Key" && v == "k-123"));
            assert!(req
                .headers
                .iter()
                .any(|(k, v)| k == "X-Camp-Initials" && v == "ABCD"));
        }
    }

    #[tokio::test]
    async fn a_refused_fixed_header_stops_the_call_before_it_is_sent() {
        let http = Fake::answering(vec![(200, "{}")]);
        let mut c = conn();
        c.fixed_headers = hdrs(&[("Authorization", "Bearer x")]);
        let r = Rest {
            conn: &c,
            key: "k",
            http: &http,
        };
        assert!(r.get("/v1/org/7/programs", None).await.is_err());
        assert!(http.sent().is_empty());
    }
}
