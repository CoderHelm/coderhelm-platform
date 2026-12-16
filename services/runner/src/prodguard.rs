//! Production settings in a run's copy: found before anything runs.
//!
//! The person's setup can bring their `.env` and local config files into
//! the run's copy, and a login shell's variables into its commands. If one
//! of them points at production (a database on a production host, a live
//! payment key, an AWS profile named for production, an app told it runs in
//! production), a test or a migration could write to it. Before the setup
//! command and before Claude start, the runner reads every `name = value`
//! the copy's gitignored config files and the run's environment hold
//! ([`crate::secrets::collect`]) and stops the round when one looks like
//! production, naming the file and the variable, never the value. The
//! person marks a variable safe for a repository on this machine with
//! `coderhelm safe <owner/name> <VARIABLE>`; it is kept in the machine's
//! own config and never sent.
//!
//! The sandbox already keeps Claude's commands off every host but package
//! registries and GitHub, so a production database is out of their reach
//! today; this guard is for what runs outside it (the setup command, local
//! services) and for hosts a person allows later.

use crate::secrets::Pair;

/// One production-looking setting: where, which, and why. Never the value.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Risk {
    pub name: String,
    /// The file (relative to the copy), or `environment`.
    pub source: String,
    pub why: &'static str,
}

impl Risk {
    pub fn said(&self) -> String {
        format!("{} in {} {}", self.name, self.source, self.why)
    }
}

/// Names whose value says which environment the app runs in.
const ENV_NAMES: &[&str] = &[
    "NODE_ENV",
    "RAILS_ENV",
    "RACK_ENV",
    "APP_ENV",
    "APP_ENVIRONMENT",
    "ENVIRONMENT",
    "ENV",
    "STAGE",
    "FLASK_ENV",
    "MIX_ENV",
    "SPRING_PROFILES_ACTIVE",
    "ASPNETCORE_ENVIRONMENT",
    "DEPLOY_ENV",
];

/// Host labels that say production.
const PROD_LABELS: &[&str] = &["prod", "production", "prd", "live"];
/// Host labels that say not production.
const SAFE_LABELS: &[&str] = &[
    "dev",
    "development",
    "staging",
    "stage",
    "stg",
    "test",
    "testing",
    "qa",
    "sandbox",
    "local",
    "preview",
    "demo",
    "ci",
];

/// URL schemes of data stores.
const DB_SCHEMES: &[&str] = &[
    "postgres",
    "postgresql",
    "mysql",
    "mariadb",
    "mongodb",
    "mongodb+srv",
    "redis",
    "rediss",
    "amqp",
    "amqps",
    "sqlserver",
    "mssql",
    "cockroachdb",
    "clickhouse",
];

/// A host on this machine or a local container network.
pub fn local_host(host: &str) -> bool {
    let h = host
        .trim_matches(|c| c == '[' || c == ']')
        .to_ascii_lowercase();
    h == "localhost"
        || h.starts_with("127.")
        || h == "::1"
        || h == "0.0.0.0"
        || h == "host.docker.internal"
        || h.ends_with(".localhost")
        || h.ends_with(".local")
        || h.ends_with(".test")
        || h.ends_with(".internal") && h.starts_with("host.")
        // A compose service name (`db`, `postgres`): no dots.
        || !h.contains('.')
}

fn labels(host: &str) -> Vec<String> {
    host.to_ascii_lowercase()
        .split(['.', '-', '_'])
        .map(str::to_string)
        .collect()
}

/// Why a host looks like production, if it does: a label says production,
/// and none says dev, staging or test.
pub fn host_looks_production(host: &str) -> Option<&'static str> {
    if local_host(host) {
        return None;
    }
    let ls = labels(host);
    if ls.iter().any(|l| SAFE_LABELS.contains(&l.as_str())) {
        return None;
    }
    ls.iter()
        .any(|l| PROD_LABELS.contains(&l.as_str()))
        .then_some("points at a host named for production")
}

/// The scheme and host of a URL value, if it is one.
fn url_host(value: &str) -> Option<(String, String)> {
    let (scheme, rest) = value.split_once("://")?;
    let rest = rest.rsplit_once('@').map_or(rest, |(_, r)| r);
    let host = rest
        .split(['/', '?', '#', ','])
        .next()
        .unwrap_or("")
        .rsplit_once(':')
        .map_or_else(
            || rest.split(['/', '?', '#', ',']).next().unwrap_or(""),
            |(h, port)| {
                if port.chars().all(|c| c.is_ascii_digit()) {
                    h
                } else {
                    rest.split(['/', '?', '#', ',']).next().unwrap_or("")
                }
            },
        );
    (!host.is_empty()).then(|| (scheme.to_ascii_lowercase(), host.to_string()))
}

/// Why one setting looks like production, if it does.
pub fn assess(p: &Pair) -> Option<&'static str> {
    let name = p.name.to_ascii_uppercase();
    let value = p.value.trim();
    let low = value.to_ascii_lowercase();
    if value.starts_with("sk_live_") || value.starts_with("rk_live_") {
        return Some("is a live Stripe key");
    }
    if ENV_NAMES.contains(&name.as_str()) && matches!(low.as_str(), "production" | "prod" | "live")
    {
        return Some("says the app runs in production");
    }
    if matches!(
        name.as_str(),
        "AWS_PROFILE"
            | "AWS_DEFAULT_PROFILE"
            | "AWS_VAULT"
            | "GOOGLE_CLOUD_PROJECT"
            | "GCP_PROJECT"
    ) && labels(&low)
        .iter()
        .any(|l| PROD_LABELS.contains(&l.as_str()))
    {
        return Some("names a production cloud account");
    }
    if let Some((scheme, host)) = url_host(value) {
        if let Some(why) = host_looks_production(&host) {
            return Some(why);
        }
        // A data store on a remote host not named for dev, staging or
        // test: the person says whether it is safe.
        if DB_SCHEMES.contains(&scheme.as_str())
            && !local_host(&host)
            && !labels(&host)
                .iter()
                .any(|l| SAFE_LABELS.contains(&l.as_str()))
        {
            return Some("points at a database on a remote host not named for dev or staging");
        }
    }
    None
}

/// Every production-looking setting, except the ones marked safe for
/// `repo` (`owner/name VARIABLE` entries).
pub fn risks(pairs: &[Pair], repo: &str, safe: &[String]) -> Vec<Risk> {
    let mut out: Vec<Risk> = Vec::new();
    for p in pairs {
        let marked = safe.iter().any(|s| {
            s.split_once(' ').is_some_and(|(r, n)| {
                r.eq_ignore_ascii_case(repo) && n.trim().eq_ignore_ascii_case(&p.name)
            })
        });
        if marked {
            continue;
        }
        if let Some(why) = assess(p) {
            let r = Risk {
                name: p.name.clone(),
                source: p.source.clone(),
                why,
            };
            if !out.contains(&r) {
                out.push(r);
            }
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn pair(name: &str, value: &str) -> Pair {
        Pair {
            name: name.into(),
            value: value.into(),
            source: ".env".into(),
        }
    }

    #[test]
    fn production_looking_settings_are_named() {
        // Built here so no key-shaped literal sits in the source.
        let live_key = format!("sk_{}_{}", "live", "Example".repeat(4));
        let test_key = format!("sk_{}_{}", "test", "Example".repeat(4));
        let cases = [
            (
                "DATABASE_URL",
                "postgres://app:pw@orders.prod.larkspur.example:5432/app",
                Some("points at a host named for production"),
            ),
            (
                "DATABASE_URL",
                "postgres://app:pw@db-1.larkspur.example/app",
                Some("points at a database on a remote host not named for dev or staging"),
            ),
            ("DATABASE_URL", "postgres://app:pw@localhost:5432/app", None),
            ("DATABASE_URL", "postgres://app:pw@db:5432/app", None),
            (
                "DATABASE_URL",
                "postgres://app:pw@orders.staging.larkspur.example/app",
                None,
            ),
            ("REDIS_URL", "redis://127.0.0.1:6379", None),
            (
                "API_BASE",
                "https://api-live.larkspur.example/v2",
                Some("points at a host named for production"),
            ),
            ("API_BASE", "https://api.larkspur.example/v2", None),
            ("STRIPE_SECRET_KEY", &live_key, Some("is a live Stripe key")),
            ("STRIPE_SECRET_KEY", &test_key, None),
            (
                "AWS_PROFILE",
                "larkspur-prod",
                Some("names a production cloud account"),
            ),
            ("AWS_PROFILE", "larkspur-dev", None),
            (
                "NODE_ENV",
                "production",
                Some("says the app runs in production"),
            ),
            ("NODE_ENV", "development", None),
            ("PRODUCT_NAME", "Larkspur Live", None),
        ];
        for (n, v, want) in cases {
            assert_eq!(assess(&pair(n, v)), want, "{n}={v}");
        }
    }

    #[test]
    fn a_variable_marked_safe_for_the_repo_is_not_a_risk() {
        let pairs = vec![
            pair("NODE_ENV", "production"),
            pair("AWS_PROFILE", "larkspur-prod"),
        ];
        let all = risks(&pairs, "larkspur/web", &[]);
        assert_eq!(all.len(), 2);
        assert_eq!(
            all[0].said(),
            "NODE_ENV in .env says the app runs in production"
        );
        assert!(!all[0].said().contains("production\""));
        let left = risks(&pairs, "larkspur/web", &["larkspur/web NODE_ENV".into()]);
        assert_eq!(
            left,
            vec![Risk {
                name: "AWS_PROFILE".into(),
                source: ".env".into(),
                why: "names a production cloud account"
            }]
        );
        // Safe for another repository is not safe here.
        assert_eq!(
            risks(&pairs, "larkspur/web", &["larkspur/api NODE_ENV".into()]).len(),
            2
        );
    }

    #[test]
    fn hosts() {
        assert!(host_looks_production("db.prod.larkspur.example").is_some());
        assert!(host_looks_production("prod-db.larkspur.example").is_some());
        assert!(host_looks_production("db.larkspur.example").is_none());
        assert!(host_looks_production("prod.staging.larkspur.example").is_none());
        assert!(host_looks_production("localhost").is_none());
        assert!(host_looks_production("productivity.larkspur.example").is_none());
    }
}
