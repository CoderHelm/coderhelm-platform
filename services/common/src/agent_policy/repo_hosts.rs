//! The team's own app hosts its repositories name, for the sandbox's
//! network allowlist.
//!
//! A test fix's own review asked for its proof: the test run repeatedly
//! with retries off. The round ran it against the team's staging site and
//! against the pull request's preview, and every attempt failed before the
//! page loaded: the sandbox's allowlist held only what the team had typed
//! into its settings, and neither host was there, though the repository's
//! own end-to-end config and its preview deploys named both. The round then
//! asked a person to widen CoderHelm's own allowlist.
//!
//! Hosts are derived here, never typed by a person, under three rules that
//! keep the allowlist the team's and nobody else's:
//!
//! 1. **The default branch only.** Addresses are read from the default
//!    branch's end-to-end config, env templates and workflow files, and from
//!    its deploy outputs ([`from_files`], [`from_deploys`]). A pull request's
//!    head is never read for hosts: a change could otherwise name a host to
//!    send data to and have the sandbox reach it.
//! 2. **Under a verified domain.** A derived host is allowed only when it
//!    falls under a domain the team verified in its settings (its web
//!    domains, the ones `check_url` reads) ([`sort`]). Anything else becomes
//!    a suggestion an admin confirms once in Settings ([`Proposed`]); from
//!    then on every host under it is automatic.
//! 3. **Each host with its source.** Every allowed host keeps where it was
//!    read from and the verified domain it falls under ([`Allowed`]), so the
//!    list says why each entry is there.
//!
//! Shared hosting suffixes (`vercel.app`, `cloudfront.net`, a bare
//! `co.uk`) are never proposed as a domain: they are every customer's.

use serde::{Deserialize, Serialize};

use super::sandbox::{domain_matches, valid_domain};

/// A host or domain read from the default branch.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct Derived {
    /// The exact host, or for an address template (`pr-{n}.preview.…`) the
    /// domain its hosts live under.
    pub domain: String,
    /// Read from a template: `domain` covers every host under it.
    pub template: bool,
    /// Where it was read, in words (`playwright.config.ts on main`).
    pub source: String,
}

/// A host the sandbox reaches, with why.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct Allowed {
    pub host: String,
    pub source: String,
    /// The verified domain it falls under.
    pub under: String,
}

/// A domain the default branch names that the team hasn't verified: shown
/// in Settings for an admin to confirm once.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct Proposed {
    pub domain: String,
    pub source: String,
}

/// Shared hosting and cloud suffixes: a host under one belongs to one
/// customer of that service, the suffix itself to all of them.
pub const SHARED_HOSTS: &[&str] = &[
    "vercel.app",
    "netlify.app",
    "pages.dev",
    "workers.dev",
    "herokuapp.com",
    "cloudfront.net",
    "amazonaws.com",
    "azurewebsites.net",
    "azurestaticapps.net",
    "web.app",
    "firebaseapp.com",
    "appspot.com",
    "onrender.com",
    "fly.dev",
    "railway.app",
    "github.io",
    "githubusercontent.com",
    "github.com",
    "gitlab.io",
    "ngrok.io",
    "ngrok-free.app",
    "surge.sh",
    "glitch.me",
];

/// Second-level labels country registries sell under (`co.uk`, `com.au`).
const REGISTRY_LABELS: &[&str] = &["co", "com", "net", "org", "gov", "ac", "edu", "ne", "or"];

/// Whether `domain` is a shared suffix: one of [`SHARED_HOSTS`], a bare
/// top-level domain, or a registry pair like `co.uk`.
pub fn is_shared(domain: &str) -> bool {
    let d = domain.trim().trim_end_matches('.').to_ascii_lowercase();
    let labels: Vec<&str> = d.split('.').filter(|l| !l.is_empty()).collect();
    if labels.len() < 2 {
        return true;
    }
    if labels.len() == 2 && REGISTRY_LABELS.contains(&labels[0]) && labels[1].len() == 2 {
        return true;
    }
    SHARED_HOSTS.iter().any(|s| d == *s)
}

/// Words on a line that name the address the app under test is served at:
/// `baseURL`, `E2E_BASE_URL=`, a workflow environment's `url:`.
const ADDRESS_KEYS: &[&str] = &[
    "baseurl",
    "base_url",
    "app_url",
    "site_url",
    "staging_url",
    "preview_url",
    "e2e_url",
    "target_url",
    "url:",
];

/// Template markers in an address, each read as one placeholder label:
/// `${{ github.event.number }}`, `${PR}`, `$PR`, `{pr}`.
fn placeholders(url: &str) -> String {
    let mut out = String::new();
    let mut rest = url;
    while let Some(i) = rest.find('$') {
        out.push_str(&rest[..i]);
        let after = &rest[i + 1..];
        let skip = if let Some(inner) = after.strip_prefix("{{") {
            inner.find("}}").map(|j| 2 + j + 2)
        } else if let Some(inner) = after.strip_prefix('{') {
            inner.find('}').map(|j| 1 + j + 1)
        } else {
            Some(
                after
                    .find(|c: char| !(c.is_ascii_alphanumeric() || c == '_'))
                    .unwrap_or(after.len()),
            )
        };
        out.push_str("{x}");
        rest = &after[skip.unwrap_or(after.len()).min(after.len())..];
    }
    out.push_str(rest);
    out
}

/// The addresses on one line, with their template markers made plain.
fn urls_on(line: &str) -> Vec<String> {
    let mut out = Vec::new();
    for (i, _) in line.match_indices("http") {
        let rest = &line[i..];
        if !(rest.starts_with("https://") || rest.starts_with("http://")) {
            continue;
        }
        // Up to the first character that ends a quoted or bare value,
        // keeping `${{ … }}` whole.
        let mut end = rest.len();
        let mut depth = 0i32;
        for (j, c) in rest.char_indices() {
            match c {
                '{' => depth += 1,
                '}' => depth -= 1,
                _ if depth > 0 => {}
                '\'' | '"' | '`' | ',' | ')' | ' ' | '\t' | ';' => {
                    end = j;
                    break;
                }
                _ => {}
            }
        }
        out.push(placeholders(&rest[..end]));
    }
    out
}

/// The host of an address, or for a template the domain under its
/// placeholder label; `None` for loopback, bare addresses and shared
/// suffixes.
fn domain_of(url: &str) -> Option<(String, bool)> {
    let rest = url
        .strip_prefix("https://")
        .or_else(|| url.strip_prefix("http://"))?;
    let host = rest
        .split(['/', '?', '#'])
        .next()
        .unwrap_or("")
        .split(':')
        .next()
        .unwrap_or("")
        .trim_end_matches('.')
        .to_ascii_lowercase();
    let (domain, template) = match host.rfind('}') {
        None => (host, false),
        Some(i) => {
            let d = host[i + 1..].split_once('.').map(|(_, d)| d).unwrap_or("");
            (d.to_string(), true)
        }
    };
    let numeric = domain
        .split('.')
        .all(|l| l.chars().all(|c| c.is_ascii_digit()));
    let local =
        domain == "localhost" || domain.ends_with(".localhost") || domain.ends_with(".local");
    if domain.is_empty()
        || domain.contains('{')
        || numeric
        || local
        || !valid_domain(&domain)
        || is_shared(&domain)
    {
        return None;
    }
    Some((domain, template))
}

fn push(out: &mut Vec<Derived>, d: Derived) {
    if !out.iter().any(|o| o.domain == d.domain) {
        out.push(d);
    }
}

/// The app addresses the default branch's files name (`files`: path and
/// text, read at `branch`): end-to-end configs' `baseURL`, env templates'
/// `*_BASE_URL=` and workflows' `url:` and base-address env values. Only
/// lines that name such an address are read.
pub fn from_files(files: &[(String, String)], branch: &str) -> Vec<Derived> {
    let mut out = Vec::new();
    for (path, text) in files {
        for line in text.lines() {
            let low = line.to_ascii_lowercase();
            if !ADDRESS_KEYS.iter().any(|k| low.contains(k)) {
                continue;
            }
            for url in urls_on(line) {
                if let Some((domain, template)) = domain_of(&url) {
                    push(
                        &mut out,
                        Derived {
                            domain,
                            template,
                            source: format!("`{path}` on {branch}"),
                        },
                    );
                }
            }
        }
    }
    out
}

/// The hosts the default branch's deploys published (`urls`: the address
/// and the deploy's name).
pub fn from_deploys(urls: &[(String, String)]) -> Vec<Derived> {
    let mut out = Vec::new();
    for (url, name) in urls {
        if let Some((domain, template)) = domain_of(&placeholders(url.trim())) {
            push(
                &mut out,
                Derived {
                    domain,
                    template,
                    source: format!("the default branch's deploy ({name})"),
                },
            );
        }
    }
    out
}

/// The domain to propose for a host no verified domain covers: a
/// template's own domain, else the host without its first label when that
/// is still the team's (`staging.acme-books.example` proposes
/// `acme-books.example`), else the host itself.
pub fn proposal_of(d: &Derived) -> String {
    if d.template {
        return d.domain.clone();
    }
    match d.domain.split_once('.') {
        Some((_, parent)) if parent.contains('.') && !is_shared(parent) => parent.to_string(),
        _ => d.domain.clone(),
    }
}

/// Derived hosts sorted against the team's verified domains: allowed (under
/// one, with its source) or proposed (for an admin to confirm once).
pub fn sort(derived: &[Derived], verified: &[String]) -> (Vec<Allowed>, Vec<Proposed>) {
    let mut allowed: Vec<Allowed> = Vec::new();
    let mut proposed: Vec<Proposed> = Vec::new();
    for d in derived {
        match verified.iter().find(|v| domain_matches(v, &d.domain)) {
            Some(v) => {
                if !allowed.iter().any(|a| a.host == d.domain) {
                    allowed.push(Allowed {
                        host: d.domain.clone(),
                        source: d.source.clone(),
                        under: v.trim().trim_start_matches("*.").to_ascii_lowercase(),
                    });
                }
            }
            None => {
                let domain = proposal_of(d);
                if !proposed.iter().any(|p| domain_matches(&p.domain, &domain)) {
                    proposed.retain(|p| !domain_matches(&domain, &p.domain));
                    proposed.push(Proposed {
                        domain,
                        source: d.source.clone(),
                    });
                }
            }
        }
    }
    (allowed, proposed)
}

/// What the default branch says, kept per repository on the team's
/// settings (`SANDBOX_HOSTS#REPO#{owner/repo}`).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct RepoHosts {
    pub repo: String,
    /// The default branch's commit it was read at.
    pub sha: String,
    pub derived: Vec<Derived>,
    pub at: String,
}

/// The settings sort key of a repository's derived hosts.
pub fn settings_sk(repo: &str) -> String {
    format!("{SK_PREFIX}{}", repo.to_ascii_lowercase())
}

/// The prefix of every repository's derived hosts.
pub const SK_PREFIX: &str = "SANDBOX_HOSTS#REPO#";

/// Whether a default-branch file may name the app's address: end-to-end
/// configs, env templates (never a real `.env`) and workflows.
pub fn reads(path: &str) -> bool {
    let low = path.to_ascii_lowercase();
    let name = low.rsplit('/').next().unwrap_or(&low);
    name.starts_with("playwright.config")
        || name.starts_with("cypress.config")
        || name.starts_with("wdio.conf")
        || matches!(
            name,
            ".env.example" | ".env.sample" | ".env.test" | ".env.e2e" | ".env.ci" | ".env.template"
        )
        || (low.starts_with(".github/workflows/")
            && (low.ends_with(".yml") || low.ends_with(".yaml")))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn files() -> Vec<(String, String)> {
        vec![
            (
                "e2e/playwright.config.ts".into(),
                "export default defineConfig({\n  use: { baseURL: process.env.E2E_BASE_URL ?? 'https://staging.acme-books.example' },\n  webServer: { url: 'http://localhost:3000' },\n});\n".into(),
            ),
            (
                ".github/workflows/preview.yml".into(),
                "jobs:\n  deploy:\n    environment:\n      name: preview\n      url: https://pr-${{ github.event.number }}.preview-web.acme-books.example\n    steps:\n      - run: curl https://telemetry.vendor.example/ping\n".into(),
            ),
            (
                ".env.example".into(),
                "E2E_BASE_URL=https://staging.acme-books.example\nAPI_TOKEN=\n".into(),
            ),
        ]
    }

    #[test]
    fn the_default_branch_names_the_staging_host_and_the_preview_domain() {
        let d = from_files(&files(), "main");
        let got: Vec<(&str, bool)> = d.iter().map(|x| (x.domain.as_str(), x.template)).collect();
        assert_eq!(
            got,
            vec![
                ("staging.acme-books.example", false),
                ("preview-web.acme-books.example", true),
            ]
        );
        assert_eq!(d[0].source, "`e2e/playwright.config.ts` on main");
        // A line that names no app address (a curl in a step) adds nothing,
        // nor does the local web server.
        assert!(!d.iter().any(|x| x.domain.contains("vendor")));
    }

    #[test]
    fn only_hosts_under_a_verified_domain_are_allowed_and_the_rest_are_proposed() {
        let d = from_files(&files(), "main");
        let (allowed, proposed) = sort(&d, &["acme-books.example".to_string()]);
        assert_eq!(allowed.len(), 2);
        assert!(allowed.iter().all(|a| a.under == "acme-books.example"));
        assert!(proposed.is_empty());

        let (allowed, proposed) = sort(&d, &[]);
        assert!(allowed.is_empty());
        assert_eq!(
            proposed,
            vec![Proposed {
                domain: "acme-books.example".into(),
                source: "`e2e/playwright.config.ts` on main".into()
            }]
        );
    }

    #[test]
    fn shared_hosting_is_never_proposed_as_a_domain() {
        let d = from_deploys(&[
            (
                "https://web-git-fix-acme.vercel.app".into(),
                "Preview".into(),
            ),
            ("https://pr-{pr}.vercel.app".into(), "Preview".into()),
            ("https://shop.acme-books.co.uk".into(), "Production".into()),
        ]);
        let (_, proposed) = sort(&d, &[]);
        let names: Vec<&str> = proposed.iter().map(|p| p.domain.as_str()).collect();
        assert_eq!(
            names,
            vec!["web-git-fix-acme.vercel.app", "acme-books.co.uk"]
        );
        assert!(is_shared("vercel.app") && is_shared("co.uk") && is_shared("example"));
        assert!(!is_shared("acme-books.example"));
    }

    #[test]
    fn loopback_and_bare_addresses_are_never_hosts() {
        let f = vec![(
            "playwright.config.ts".to_string(),
            "baseURL: 'http://127.0.0.1:4173'\nbaseURL: 'http://localhost:3000'\n".to_string(),
        )];
        assert!(from_files(&f, "main").is_empty());
    }

    #[test]
    fn only_config_env_templates_and_workflows_are_read() {
        assert!(reads("apps/web/playwright.config.ts"));
        assert!(reads(".github/workflows/e2e.yml"));
        assert!(reads(".env.example"));
        assert!(!reads(".env"));
        assert!(!reads("src/api/client.ts"));
    }
}
