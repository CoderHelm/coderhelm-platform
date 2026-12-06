//! A team's pull request settings: which paths are sensitive in each
//! repository, the security deadlines, and whether the weekly digest and the
//! per-pull-request nudges are on. Everything that reaches people is off
//! until a team turns it on.
//!
//! One settings-table item per team (`pk` = team id, `sk` = [`SETTINGS_SK`]).

use std::collections::BTreeMap;

use aws_sdk_dynamodb::types::AttributeValue;
use aws_sdk_dynamodb::Client as DynamoClient;
use serde::{Deserialize, Serialize};

pub const SETTINGS_SK: &str = "PRSETTINGS";

/// Sensitive paths when a repository names none: authentication, payments,
/// secrets, infrastructure and database migrations, anywhere in the tree.
pub const DEFAULT_SENSITIVE: &[&str] = &[
    "**/auth/**",
    "**/payments/**",
    "**/secrets/**",
    "**/infra/**",
    "**/migrations/**",
];

/// Most patterns per repository, and most repositories with their own list.
pub const MAX_PATTERNS: usize = 50;
pub const MAX_REPOS: usize = 300;

/// Security deadlines in days by severity; known-exploited counts as critical.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct SlaDays {
    pub critical: i64,
    pub high: i64,
    pub medium: i64,
    pub low: i64,
}

impl Default for SlaDays {
    fn default() -> Self {
        SlaDays {
            critical: 7,
            high: 30,
            medium: 90,
            low: 180,
        }
    }
}

/// The weekly digest: Monday morning, to the channel a team picked.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct Digest {
    pub enabled: bool,
    /// `slack`, `teams` or `email`.
    pub channel: String,
    /// Email: the team members' addresses it goes to. Slack and Teams use
    /// the team's connected channels.
    pub to: Vec<String>,
}

/// Per-pull-request nudges, sent privately to whoever holds the turn.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct Nudges {
    pub enabled: bool,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct PrSettings {
    /// `owner/repo` to its sensitive path patterns; a repository not listed
    /// uses [`DEFAULT_SENSITIVE`].
    pub sensitive: BTreeMap<String, Vec<String>>,
    pub sla: SlaDays,
    pub digest: Digest,
    pub nudges: Nudges,
    pub updated_at: i64,
    pub updated_by: String,
}

impl PrSettings {
    /// The patterns that mark a path sensitive in one repository.
    pub fn sensitive_for(&self, repo: &str) -> Vec<String> {
        self.sensitive
            .iter()
            .find(|(r, _)| r.eq_ignore_ascii_case(repo))
            .map(|(_, p)| p.clone())
            .unwrap_or_else(|| DEFAULT_SENSITIVE.iter().map(|s| s.to_string()).collect())
    }

    /// Whether any of `files` is sensitive in `repo`.
    pub fn touches_sensitive(&self, repo: &str, files: &[String]) -> bool {
        let pats = self.sensitive_for(repo);
        files.iter().any(|f| pats.iter().any(|p| glob_match(p, f)))
    }

    /// Pure: the settings as a person sent them, or why not. Patterns are
    /// trimmed and bounded; channels are one of three.
    pub fn validated(mut self) -> Result<PrSettings, String> {
        if self.sensitive.len() > MAX_REPOS {
            return Err(format!(
                "at most {MAX_REPOS} repositories can have their own list"
            ));
        }
        for (repo, pats) in self.sensitive.iter_mut() {
            if repo.split('/').count() != 2 {
                return Err(format!("{repo} isn't owner/repo"));
            }
            pats.retain(|p| !p.trim().is_empty());
            for p in pats.iter_mut() {
                *p = p.trim().trim_start_matches('/').to_string();
                if p.len() > 200 || p.contains("..") {
                    return Err(format!("{p} isn't a path pattern"));
                }
            }
            if pats.len() > MAX_PATTERNS {
                return Err(format!("at most {MAX_PATTERNS} patterns per repository"));
            }
        }
        let s = &self.sla;
        if [s.critical, s.high, s.medium, s.low]
            .iter()
            .any(|d| !(1..=730).contains(d))
        {
            return Err("each deadline is between 1 and 730 days".into());
        }
        if self.digest.enabled {
            if !["slack", "teams", "email"].contains(&self.digest.channel.as_str()) {
                return Err("the digest goes to Slack, Teams or email".into());
            }
            // Slack and Teams go to the team's own connected channels; email
            // to the members listed.
            // Stored trimmed, so an address typed with a space still
            // matches the member it names.
            self.digest.to = self
                .digest
                .to
                .iter()
                .map(|a| a.trim().to_string())
                .filter(|a| !a.is_empty())
                .collect();
            if self.digest.channel == "email"
                && (self.digest.to.is_empty() || self.digest.to.len() > 20)
            {
                return Err(
                    "an email digest needs between 1 and 20 team members' addresses".into(),
                );
            }
        }
        Ok(self)
    }
}

/// Pure: a path pattern against a repository path. `**` is any number of
/// directories (none included), `*` any characters within one name, and a
/// pattern with no `/` matches a file of that name at any depth.
pub fn glob_match(pattern: &str, path: &str) -> bool {
    // A pattern with no '/' names a file anywhere, as in .gitignore.
    if !pattern.trim_matches('/').contains('/') {
        return glob_match(&format!("**/{}", pattern.trim_matches('/')), path);
    }
    let pat: Vec<&str> = pattern.split('/').filter(|s| !s.is_empty()).collect();
    let p: Vec<&str> = path.split('/').filter(|s| !s.is_empty()).collect();
    fn seg(pat: &str, name: &str) -> bool {
        if !pat.contains('*') {
            return pat.eq_ignore_ascii_case(name);
        }
        let parts: Vec<String> = pat.split('*').map(str::to_ascii_lowercase).collect();
        let lower = name.to_ascii_lowercase();
        let (first, last) = (&parts[0], &parts[parts.len() - 1]);
        // The ends are anchored: the name starts with the first part and
        // ends with the last; the middle parts appear in order between.
        if !lower.starts_with(first.as_str())
            || !lower.ends_with(last.as_str())
            || first.len() + last.len() > lower.len()
        {
            return false;
        }
        let mut rest = &lower[first.len()..lower.len() - last.len()];
        for part in &parts[1..parts.len() - 1] {
            match rest.find(part.as_str()) {
                Some(at) => rest = &rest[at + part.len()..],
                None => return false,
            }
        }
        true
    }
    fn go(pat: &[&str], p: &[&str]) -> bool {
        match pat.first() {
            None => p.is_empty(),
            Some(&"**") => (0..=p.len()).any(|i| go(&pat[1..], &p[i..])),
            Some(s) => !p.is_empty() && seg(s, p[0]) && go(&pat[1..], &p[1..]),
        }
    }
    go(&pat, &p)
}

// ─── Storage ────────────────────────────────────────────────────────────────

type Err = Box<dyn std::error::Error + Send + Sync>;

/// The team's settings, or the defaults (everything that reaches people off).
pub async fn load(dynamo: &DynamoClient, table: &str, team_id: &str) -> Result<PrSettings, Err> {
    let out = dynamo
        .get_item()
        .table_name(table)
        .key("pk", AttributeValue::S(team_id.into()))
        .key("sk", AttributeValue::S(SETTINGS_SK.into()))
        .send()
        .await?;
    Ok(out
        .item()
        .and_then(|i| i.get("doc"))
        .and_then(|v| v.as_s().ok())
        .and_then(|d| serde_json::from_str(d).ok())
        .unwrap_or_default())
}

pub async fn save(
    dynamo: &DynamoClient,
    table: &str,
    team_id: &str,
    s: &PrSettings,
) -> Result<(), Err> {
    dynamo
        .put_item()
        .table_name(table)
        .item("pk", AttributeValue::S(team_id.into()))
        .item("sk", AttributeValue::S(SETTINGS_SK.into()))
        .item("doc", AttributeValue::S(serde_json::to_string(s)?))
        .send()
        .await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn digest_addresses_are_stored_trimmed() {
        let mut s = PrSettings::default();
        s.digest.enabled = true;
        s.digest.channel = "email".into();
        s.digest.to = vec![" octocat@acme.test ".into(), "  ".into()];
        let s = s.validated().unwrap();
        assert_eq!(s.digest.to, vec!["octocat@acme.test".to_string()]);
    }

    #[test]
    fn the_defaults_mark_auth_payments_secrets_infra_and_migrations() {
        let s = PrSettings::default();
        for f in [
            "services/auth/session.rs",
            "checkout/payments/refund.ts",
            "config/secrets/stripe.env",
            "infra/lib/api-stack.ts",
            "db/migrations/0042_add_gift_cards.sql",
        ] {
            assert!(s.touches_sensitive("acme/web", &[f.to_string()]), "{f}");
        }
        assert!(!s.touches_sensitive("acme/web", &["catalog/search.ts".into()]));
        assert!(
            !s.digest.enabled && !s.nudges.enabled,
            "nothing reaches people until turned on"
        );
    }

    #[test]
    fn a_repository_can_name_its_own_paths() {
        let mut s = PrSettings::default();
        s.sensitive.insert(
            "acme/checkout".into(),
            vec!["cart/rounding/**".into(), "*.pem".into()],
        );
        assert!(s.touches_sensitive("acme/checkout", &["cart/rounding/currency.ts".into()]));
        assert!(s.touches_sensitive("acme/checkout", &["store.pem".into()]));
        assert!(
            s.touches_sensitive("acme/checkout", &["certs/live/server.pem".into()]),
            "a pattern with no '/' matches at any depth"
        );
        assert!(
            !s.touches_sensitive("acme/checkout", &["services/auth/x.rs".into()]),
            "its own list replaces the defaults"
        );
        assert!(
            s.touches_sensitive("acme/web", &["services/auth/x.rs".into()]),
            "other repos keep the defaults"
        );
    }

    #[test]
    fn a_wildcard_matches_to_the_end_of_the_name() {
        assert!(glob_match("src/*.rs", "src/a.rs.rs"));
        assert!(glob_match("**/*_test.go", "pkg/a_test_test.go"));
        assert!(glob_match("x*y*z", "xzyzz"));
        assert!(!glob_match("src/*.rs", "src/a.rs.bak"));
        assert!(!glob_match("ab*ba", "aba"), "the ends can't overlap");
    }

    #[test]
    fn the_settings_say_what_is_wrong() {
        let mut s = PrSettings::default();
        s.digest.enabled = true;
        assert!(s.clone().validated().is_err(), "a digest needs a channel");
        s.digest.channel = "email".into();
        assert!(
            s.clone().validated().is_err(),
            "an email digest needs someone"
        );
        s.digest.to = vec!["octocat@example.com".into()];
        assert!(s.clone().validated().is_ok());
        s.digest.channel = "slack".into();
        s.digest.to.clear();
        assert!(
            s.clone().validated().is_ok(),
            "Slack uses the team's channels"
        );
        s.sla.critical = 0;
        assert!(s.validated().is_err());
    }
}
