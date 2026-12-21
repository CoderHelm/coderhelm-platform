//! What is hidden from every frame and video before it leaves the sandbox,
//! and what makes a frame be dropped.
//!
//! Two layers, both in the sandbox, before anything is written out:
//!
//! 1. **Masks** ([`mask_selectors`]): password inputs, the fields named
//!    after the team's hidden fields (the same list Settings, Data sources
//!    keeps out of agents' reads, `crate::live::redact::DEFAULT_HIDDEN` and
//!    each source's own), and anything marked `[data-private]`. The driver
//!    paints them over with a style it adds to every page (so the video and
//!    the trace's screenshots never show them) and passes them to
//!    Playwright's `mask` for every frame.
//! 2. **OCR** ([`Patterns`]): every frame, and frames sampled from each
//!    video and GIF, is read as text. A frame that shows a secret value
//!    CoderHelm holds for the repository ([`held_values`]), an email address
//!    outside the reserved example domains, or a phone number is dropped and
//!    named in the check; a video or GIF with such a frame is dropped whole.
//!    A frame the OCR couldn't read in its budget is dropped too: nothing
//!    unread leaves.
//!
//! The trace is kept only when none of the held values, and no value typed
//! into a masked field, appears in it.

use serde::{Deserialize, Serialize};

/// Always masked, whatever the team's list.
pub const ALWAYS: &[&str] = &["input[type=\"password\" i]", "[data-private]"];

/// A field name the selectors may hold: letters, digits, `_` and `-`.
fn field_ok(f: &str) -> Option<String> {
    let f = f.trim();
    // A scoped entry (`users.email`) names its last part.
    let f = f.rsplit('.').next().unwrap_or(f);
    let clean: String = f
        .chars()
        .filter(|c| c.is_ascii_alphanumeric() || *c == '_' || *c == '-')
        .collect();
    (clean.len() >= 2).then(|| clean.to_ascii_lowercase())
}

/// The selectors masked in every frame: [`ALWAYS`], then each hidden field
/// as an input, text area or select whose name, id or autocomplete holds
/// it (case ignored).
pub fn mask_selectors(hidden: &[String]) -> Vec<String> {
    let mut out: Vec<String> = ALWAYS.iter().map(|s| s.to_string()).collect();
    let mut fields: Vec<String> = hidden.iter().filter_map(|h| field_ok(h)).collect();
    fields.sort();
    fields.dedup();
    for f in fields {
        for el in ["input", "textarea", "select"] {
            for attr in ["name", "id", "autocomplete"] {
                out.push(format!("{el}[{attr}*=\"{f}\" i]"));
            }
        }
    }
    out
}

/// The team's hidden fields: the defaults and each data source's own.
pub fn hidden_fields(per_source: &[Vec<String>]) -> Vec<String> {
    let mut out: Vec<String> = crate::live::store::default_hidden_fields();
    for list in per_source {
        for h in list {
            if !out.iter().any(|x| x.eq_ignore_ascii_case(h)) {
                out.push(h.clone());
            }
        }
    }
    out
}

/// Shortest value the OCR looks for: shorter ones match ordinary words.
pub const MIN_HELD: usize = 6;

/// The values of a secret CoderHelm holds, as they could show on a page:
/// the whole secret, each header's value, each query value, a password.
/// Values shorter than [`MIN_HELD`] are left out.
pub fn held_values(secret: &str) -> Vec<String> {
    let mut out: Vec<String> = Vec::new();
    let mut push = |v: &str| {
        let v = v.trim();
        if v.chars().count() >= MIN_HELD && !out.iter().any(|x| x == v) {
            out.push(v.to_string());
        }
    };
    push(secret);
    for line in secret.lines() {
        push(line);
        if let Some((_, v)) = line.split_once(':') {
            push(v);
        }
        for pair in line.split('&') {
            if let Some((_, v)) = pair.split_once('=') {
                push(v);
            }
        }
    }
    out
}

/// Domains an email address may show on without its frame being dropped:
/// the ones reserved for examples and tests.
pub const RESERVED_DOMAINS: &[&str] = &[
    "example.com",
    "example.org",
    "example.net",
    ".example",
    ".test",
    ".invalid",
    ".localhost",
];

/// The patterns the OCR text is read for, given to the driver.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Patterns {
    /// JavaScript regular expression sources.
    pub email: String,
    pub phone: String,
    pub reserved: Vec<String>,
}

/// An email address.
pub const EMAIL: &str = r"[A-Za-z0-9._%+-]+@[A-Za-z0-9-]+(?:\.[A-Za-z0-9-]+)*\.[A-Za-z]{2,}";
/// A phone number: an international one (`+` and 8 to 14 more digits in
/// groups) or a North American one (`(555) 010-0199`, `555-010-0199`).
/// Prices, dates and times don't match: they lack the groups' separators.
pub const PHONE: &str = r"(?:\+\d{1,3}[ .-]?(?:\(?\d{1,4}\)?[ .-]?){2,5}\d{2,4})|(?:\(\d{3}\)[ .-]?\d{3}[ .-]\d{4})|(?:\b\d{3}[.-]\d{3}[.-]\d{4}\b)";

pub fn patterns() -> Patterns {
    Patterns {
        email: EMAIL.to_string(),
        phone: PHONE.to_string(),
        reserved: RESERVED_DOMAINS.iter().map(|s| s.to_string()).collect(),
    }
}

/// Whether an email address is on a reserved example domain.
pub fn reserved_email(email: &str) -> bool {
    let domain = email.rsplit('@').next().unwrap_or("").to_ascii_lowercase();
    RESERVED_DOMAINS.iter().any(|r| {
        if let Some(suffix) = r.strip_prefix('.') {
            domain == suffix || domain.ends_with(r)
        } else {
            domain == *r || domain.ends_with(&format!(".{r}"))
        }
    })
}

/// Why a frame's text makes it be dropped, or `None`: a held value, an
/// email address off the example domains, a phone number. The same rules
/// as the driver's (`driver.mjs`, `hitsIn`), kept here so the PR text and
/// the tests read them from one place.
pub fn hit(text: &str, held: &[String]) -> Option<String> {
    let squeezed: String = text.chars().filter(|c| !c.is_whitespace()).collect();
    if held
        .iter()
        .any(|h| !h.is_empty() && (text.contains(h.as_str()) || squeezed.contains(h.as_str())))
    {
        return Some("a secret CoderHelm holds for the repository still showed".into());
    }
    let email = regex::Regex::new(EMAIL).ok()?;
    if email.find_iter(text).any(|m| !reserved_email(m.as_str())) {
        return Some("an email address still showed after masking".into());
    }
    let phone = regex::Regex::new(PHONE).ok()?;
    if phone.is_match(text) {
        return Some("a phone number still showed after masking".into());
    }
    None
}
