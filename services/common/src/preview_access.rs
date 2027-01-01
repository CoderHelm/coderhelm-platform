//! A repository's preview access: optional, per repository, one Settings
//! item (Settings, Repositories, Preview access).
//!
//! Most previews are found and opened with nothing set (`preview_find`
//! reads deployments, statuses, checks and comments). Two things only a
//! team can give, and they live here:
//!
//! - the preview's address as a template (`https://pr-{pr}.preview.example`),
//!   for a host that publishes it nowhere CoderHelm can read
//!   (`preview_find::expand`);
//! - how an automated browser gets through a protected preview, with one
//!   secret the team stores:
//!   - [`Kind::Header`]: one to four `Name: value` lines sent with every
//!     request to the preview's host only (a protection bypass header, a
//!     sign-in wall's service token pair);
//!   - [`Kind::Query`]: `name=value` added to each page's address (a bypass
//!     parameter that sets a cookie);
//!   - [`Kind::Basic`]: `user:password` answered to the preview host's
//!     password prompt.
//!
//! The secret is sealed by KMS bound to the team, the repository and this
//! purpose, never returned by the API, handed to the sandbox's capture
//! through its one-time secret object (never in the script, its environment
//! or its log) and only ever sent to the preview's own host.
//!
//! UI proof's choices live here too: whether it runs ([`PreviewAccess::proof_on`],
//! off until an admin picks a level), whether it is required, and the saved sign-in
//! ([`SignIn`]) with its test account ([`Account`], sealed on its own).

use std::collections::HashMap;

use aws_sdk_dynamodb::types::AttributeValue;
use serde::{Deserialize, Serialize};

/// The settings-table sort key for a repository's preview access.
pub fn sk(repo: &str) -> String {
    format!("PREVIEW_ACCESS#REPO#{repo}")
}

/// Where the sealed secret is kept on the record.
pub const SECRET_ATTR: &str = "secret_sealed";
const PURPOSE: &str = "preview-access";
/// Where the sealed test account is kept on the record.
pub const ACCOUNT_ATTR: &str = "account_sealed";
const ACCOUNT_PURPOSE: &str = "preview-test-account";
/// The longest secret kept.
pub const MAX_SECRET: usize = 2000;
/// Header lines a header secret may hold.
pub const MAX_HEADERS: usize = 4;

/// How the preview is protected.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Kind {
    /// Open, or only the address is set.
    #[default]
    None,
    Header,
    Query,
    Basic,
}

impl Kind {
    pub fn parse(s: &str) -> Option<Kind> {
        match s.trim() {
            "" | "none" => Some(Kind::None),
            "header" => Some(Kind::Header),
            "query" => Some(Kind::Query),
            "basic" => Some(Kind::Basic),
            _ => None,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Kind::None => "none",
            Kind::Header => "header",
            Kind::Query => "query",
            Kind::Basic => "basic",
        }
    }
}

/// What UI proof makes for a repository. Each level costs more than the one
/// before, so nothing is picked for anyone: off until an admin chooses.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Proof {
    /// Nothing runs and nothing is spent.
    #[default]
    Off,
    /// The change is clicked through and its pictures kept.
    Screenshots,
    /// And one short video of it.
    Video,
}

impl Proof {
    pub fn as_str(self) -> &'static str {
        match self {
            Proof::Off => "off",
            Proof::Screenshots => "screenshots",
            Proof::Video => "video",
        }
    }

    /// Anything it doesn't know is off.
    pub fn parse(s: &str) -> Proof {
        match s {
            "screenshots" => Proof::Screenshots,
            "video" => Proof::Video,
            _ => Proof::Off,
        }
    }
}

/// How the app is signed in to before UI proof runs: the same steps every
/// time, found the way a person finds them, never written by a model.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct SignIn {
    /// The page the form is on (`/login`).
    pub page: String,
    /// The labels of the two fields.
    pub user_field: String,
    pub password_field: String,
    /// The button's words (pressed after each field when the page asks for
    /// them one at a time).
    pub button: String,
    /// Words that show once signed in.
    pub signed_in: String,
}

impl SignIn {
    pub fn validate(&self) -> Result<(), String> {
        let p = self.page.trim();
        if !p.starts_with('/') || p.starts_with("//") || p.contains("://") || p.contains('\\') {
            return Err("The sign-in page is a path on the site, like `/login`.".into());
        }
        for (what, t) in [
            ("the label of the user field", &self.user_field),
            ("the label of the password field", &self.password_field),
            ("the button's words", &self.button),
            ("the words that show once signed in", &self.signed_in),
        ] {
            if t.trim().is_empty() {
                return Err(format!("Enter {what}."));
            }
            if t.chars().count() > 120 || t.chars().any(char::is_control) {
                return Err(format!("That is too long for {what}."));
            }
        }
        Ok(())
    }
}

/// The test account the saved sign-in uses. Never a person's own.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Account {
    pub user: String,
    pub password: String,
}

impl std::fmt::Debug for Account {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Account(..)")
    }
}

impl Account {
    /// Checks a test account; `people`: the team's own addresses, none of
    /// which may be used.
    pub fn validate(&self, people: &[String]) -> Result<(), String> {
        let bad = |t: &str| t.is_empty() || t.len() > 300 || t.chars().any(char::is_control);
        if bad(self.user.trim()) || bad(&self.password) {
            return Err("Enter the test account's user name and password.".into());
        }
        if self.password.len() < 6 {
            // Too short to look for in the pictures without hiding others.
            return Err("Use a test account whose password has at least 6 characters.".into());
        }
        if people
            .iter()
            .any(|p| p.trim().eq_ignore_ascii_case(self.user.trim()))
        {
            return Err(
                "That is a team member's own account. Use an account made for tests.".into(),
            );
        }
        Ok(())
    }
}

/// A repository's preview access, without its secret.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct PreviewAccess {
    /// `owner/name`.
    pub repo: String,
    pub kind: Kind,
    /// The preview's address template, "" when the preview publishes its
    /// own address.
    pub address: String,
    /// "UI proof required": the "CoderHelm UI proof" check turns red when a
    /// criterion isn't shown passing on the head (`crate::ui_proof`). Off
    /// by default: the check is neutral.
    pub ui_proof_required: bool,
    /// "UI proof": what is made for a pull request that changes what people
    /// see. Off by default, and [`Self::ui_proof_required`] saved by an
    /// earlier version doesn't turn it on.
    pub proof: Proof,
    /// The saved sign-in, when the app asks for one.
    pub sign_in: Option<SignIn>,
}

/// Headers a secret may not set: the browser owns them.
const OWNED_HEADERS: &[&str] = &[
    "host",
    "content-length",
    "connection",
    "transfer-encoding",
    "upgrade",
    "te",
    "trailer",
    "keep-alive",
];

fn token_chars(s: &str, extra: &[char]) -> bool {
    !s.is_empty()
        && s.chars()
            .all(|c| c.is_ascii_alphanumeric() || extra.contains(&c))
}

/// Checks a secret's shape for its kind; the error is one sentence a person
/// can act on and never repeats the secret.
pub fn check_secret(kind: Kind, secret: &str) -> Result<(), String> {
    if secret.len() > MAX_SECRET {
        return Err("The secret is too long.".into());
    }
    if secret
        .chars()
        .any(|c| c.is_control() && c != '\n' && c != '\r')
    {
        return Err("The secret can't hold control characters.".into());
    }
    match kind {
        Kind::None => Ok(()),
        Kind::Header => {
            let lines: Vec<&str> = secret
                .lines()
                .map(str::trim)
                .filter(|l| !l.is_empty())
                .collect();
            if lines.is_empty() || lines.len() > MAX_HEADERS {
                return Err(format!(
                    "Enter one to {MAX_HEADERS} lines, each `Header-Name: value`."
                ));
            }
            for l in lines {
                let Some((name, value)) = l.split_once(':') else {
                    return Err("Each line is `Header-Name: value`.".into());
                };
                let name = name.trim();
                if !token_chars(name, &['-', '_']) {
                    return Err(format!("`{name}` isn't a header name."));
                }
                if OWNED_HEADERS.contains(&name.to_ascii_lowercase().as_str()) {
                    return Err(format!("`{name}` is set by the browser itself."));
                }
                if value.trim().is_empty() {
                    return Err(format!("The `{name}` header has no value."));
                }
            }
            Ok(())
        }
        Kind::Query => {
            let s = secret.trim();
            if s.contains(char::is_whitespace) || s.starts_with('?') || s.contains('#') {
                return Err("Enter the parameters as `name=value` (join several with &).".into());
            }
            for pair in s.split('&') {
                let Some((name, value)) = pair.split_once('=') else {
                    return Err(
                        "Enter the parameters as `name=value` (join several with &).".into(),
                    );
                };
                if !token_chars(name, &['-', '_', '.']) || value.is_empty() {
                    return Err(
                        "Enter the parameters as `name=value` (join several with &).".into(),
                    );
                }
            }
            Ok(())
        }
        Kind::Basic => match secret.trim().split_once(':') {
            Some((user, pass)) if !user.is_empty() && !pass.is_empty() && !user.contains('\n') => {
                Ok(())
            }
            _ => Err("Enter the user name and password as `user:password`.".into()),
        },
    }
}

impl PreviewAccess {
    /// UI proof runs for this repository: an admin picked a level.
    pub fn proof_on(&self) -> bool {
        self.proof != Proof::Off
    }

    /// Checks the access as a team entered it.
    pub fn validate(&self) -> Result<(), String> {
        if !self.repo.contains('/') || self.repo.len() > 200 {
            return Err("Pick the repository this is for.".into());
        }
        crate::preview_find::check_template(&self.address)?;
        if let Some(s) = &self.sign_in {
            s.validate()?;
        }
        if self.kind == Kind::None
            && self.address.trim().is_empty()
            && !self.proof_on()
            && !self.ui_proof_required
            && self.sign_in.is_none()
        {
            return Err(
                "Set the preview's address, how it is protected, or both. With neither, remove it."
                    .into(),
            );
        }
        Ok(())
    }

    /// The record, without the secret.
    pub fn item(&self, team_id: &str) -> HashMap<String, AttributeValue> {
        let s = |v: &str| AttributeValue::S(v.to_string());
        let mut item = HashMap::from([
            ("pk".to_string(), s(team_id)),
            ("sk".to_string(), s(&sk(&self.repo))),
            ("repo".to_string(), s(&self.repo)),
            ("kind".to_string(), s(self.kind.as_str())),
            ("address".to_string(), s(&self.address)),
            (
                "ui_proof_required".to_string(),
                AttributeValue::Bool(self.ui_proof_required),
            ),
            ("ui_proof".to_string(), s(self.proof.as_str())),
        ]);
        if let Some(j) = self
            .sign_in
            .as_ref()
            .and_then(|x| serde_json::to_string(x).ok())
        {
            item.insert("sign_in".to_string(), AttributeValue::S(j));
        }
        item
    }

    /// Reads a record. `None` when it isn't one.
    pub fn from_item(item: &HashMap<String, AttributeValue>) -> Option<PreviewAccess> {
        let s = |k: &str| {
            item.get(k)
                .and_then(|v| v.as_s().ok())
                .cloned()
                .unwrap_or_default()
        };
        let a = PreviewAccess {
            repo: s("repo"),
            kind: Kind::parse(&s("kind")).unwrap_or_default(),
            address: s("address"),
            ui_proof_required: item
                .get("ui_proof_required")
                .and_then(|v| v.as_bool().ok())
                .copied()
                .unwrap_or(false),
            proof: Proof::parse(&s("ui_proof")),
            sign_in: serde_json::from_str(&s("sign_in")).ok(),
        };
        (!a.repo.is_empty()).then_some(a)
    }

    /// The API's view: never the secret, only whether one is set.
    pub fn view(&self, secret_set: bool, account_set: bool) -> serde_json::Value {
        serde_json::json!({
            "configured": true,
            "repo": self.repo,
            "kind": self.kind.as_str(),
            "address": self.address,
            "secret_set": secret_set,
            // As saved: a simulator's proof reads it with the browser's off,
            // and a form that shows it off would save it off.
            "ui_proof_required": self.ui_proof_required,
            "ui_proof": self.proof.as_str(),
            "sign_in": self.sign_in,
            "account_set": account_set,
        })
    }
}

/// The encryption context: the team, the repository and the purpose.
pub fn context(team_id: &str, repo: &str) -> HashMap<String, String> {
    context_for(PURPOSE, team_id, repo)
}

fn context_for(purpose: &str, team_id: &str, repo: &str) -> HashMap<String, String> {
    HashMap::from([
        ("team".to_string(), team_id.to_string()),
        ("repo".to_string(), repo.to_string()),
        ("purpose".to_string(), purpose.to_string()),
    ])
}

/// Seals a secret for one team's repository. Returns text safe to store.
pub async fn seal(
    cipher: &dyn crate::mcp_credentials::Cipher,
    team_id: &str,
    repo: &str,
    secret: &str,
) -> Result<String, String> {
    seal_as(cipher, context(team_id, repo), secret).await
}

/// Seals a repository's test account, for its own purpose.
pub async fn seal_account(
    cipher: &dyn crate::mcp_credentials::Cipher,
    team_id: &str,
    repo: &str,
    account: &Account,
) -> Result<String, String> {
    let text = serde_json::to_string(account).map_err(|_| "not an account".to_string())?;
    seal_as(cipher, context_for(ACCOUNT_PURPOSE, team_id, repo), &text).await
}

/// Opens a repository's test account.
pub async fn open_account(
    cipher: &dyn crate::mcp_credentials::Cipher,
    team_id: &str,
    repo: &str,
    sealed: &str,
) -> Result<Account, String> {
    let text = open_as(cipher, context_for(ACCOUNT_PURPOSE, team_id, repo), sealed).await?;
    serde_json::from_str(&text).map_err(|_| "stored account is not valid".to_string())
}

async fn seal_as(
    cipher: &dyn crate::mcp_credentials::Cipher,
    context: HashMap<String, String>,
    secret: &str,
) -> Result<String, String> {
    use base64::Engine;
    let blob = cipher.encrypt(context, secret.as_bytes()).await?;
    Ok(base64::engine::general_purpose::STANDARD.encode(blob))
}

/// Opens a secret sealed for one team's repository.
pub async fn open(
    cipher: &dyn crate::mcp_credentials::Cipher,
    team_id: &str,
    repo: &str,
    sealed: &str,
) -> Result<String, String> {
    open_as(cipher, context(team_id, repo), sealed).await
}

async fn open_as(
    cipher: &dyn crate::mcp_credentials::Cipher,
    context: HashMap<String, String>,
    sealed: &str,
) -> Result<String, String> {
    use base64::Engine;
    let bytes = base64::engine::general_purpose::STANDARD
        .decode(sealed)
        .map_err(|_| "stored secret is not valid".to_string())?;
    let plain = cipher.decrypt(context, &bytes).await?;
    String::from_utf8(plain).map_err(|_| "stored secret is not text".to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn secrets_are_checked_for_their_kind_without_repeating_them() {
        assert!(check_secret(Kind::Header, "X-Bypass-Token: s3cr3t").is_ok());
        assert!(check_secret(
            Kind::Header,
            "X-Client-Id: abc.access\nX-Client-Secret: def\n"
        )
        .is_ok());
        let e = check_secret(Kind::Header, "no-colon-s3cr3t").unwrap_err();
        assert!(!e.contains("s3cr3t"), "{e}");
        assert!(check_secret(Kind::Header, "Host: evil.example").is_err());
        assert!(check_secret(Kind::Header, "A: 1\nB: 2\nC: 3\nD: 4\nE: 5").is_err());
        assert!(check_secret(Kind::Query, "bypass=abc123").is_ok());
        assert!(check_secret(Kind::Query, "bypass=abc&set-cookie=true").is_ok());
        assert!(check_secret(Kind::Query, "?bypass=abc").is_err());
        assert!(check_secret(Kind::Query, "abc").is_err());
        assert!(check_secret(Kind::Basic, "preview:hunter2").is_ok());
        assert!(check_secret(Kind::Basic, "hunter2").is_err());
        assert!(check_secret(Kind::Basic, &"x".repeat(MAX_SECRET + 1)).is_err());
    }

    #[test]
    fn an_access_needs_an_address_or_a_protection_and_a_valid_template() {
        let a = |kind, address: &str| PreviewAccess {
            repo: "acme/web".into(),
            kind,
            address: address.into(),
            ..Default::default()
        };
        assert!(a(Kind::None, "").validate().is_err());
        assert!(a(Kind::Header, "").validate().is_ok());
        assert!(a(Kind::None, "https://pr-{pr}.preview.example.com")
            .validate()
            .is_ok());
        assert!(a(Kind::None, "https://staging.example.com")
            .validate()
            .is_err());
        // "UI proof required" alone is a setting worth keeping.
        let required = PreviewAccess {
            ui_proof_required: true,
            ..a(Kind::None, "")
        };
        assert!(required.validate().is_ok());
    }

    #[test]
    fn the_record_round_trips_without_its_secret() {
        let a = PreviewAccess {
            repo: "acme/web".into(),
            kind: Kind::Query,
            address: "https://pr-{pr}.preview.example.com".into(),
            ui_proof_required: true,
            proof: Proof::Video,
            sign_in: Some(sign_in()),
        };
        assert!(a.proof_on());
        let item = a.item("team-1");
        assert!(!item.contains_key(SECRET_ATTR));
        assert_eq!(PreviewAccess::from_item(&item), Some(a.clone()));
        let v = a.view(true, true);
        assert_eq!(v["kind"], "query");
        assert_eq!(v["secret_set"], true);
        assert_eq!(v["ui_proof_required"], true);
        assert!(v.get("secret").is_none());
    }

    #[test]
    fn ui_proof_is_off_for_every_record_saved_before_and_required_never_turns_it_on() {
        assert_eq!(PreviewAccess::default().proof, Proof::Off);
        // A record an earlier version saved, with "required" on.
        let old = HashMap::from([
            ("repo".to_string(), AttributeValue::S("acme/web".into())),
            ("kind".to_string(), AttributeValue::S("none".into())),
            ("ui_proof_required".to_string(), AttributeValue::Bool(true)),
        ]);
        let a = PreviewAccess::from_item(&old).unwrap();
        assert!(!a.proof_on());
        assert_eq!(a.view(false, false)["ui_proof"], "off");
        // What was saved is what the form shows, so saving it changes nothing.
        assert_eq!(a.view(false, false)["ui_proof_required"], true);
        // Off, screenshots, screenshots and video: each its own choice.
        assert!(Proof::Off < Proof::Screenshots && Proof::Screenshots < Proof::Video);
        for p in [Proof::Off, Proof::Screenshots, Proof::Video] {
            assert_eq!(Proof::parse(p.as_str()), p);
        }
        assert_eq!(Proof::parse("true"), Proof::Off);
    }

    fn sign_in() -> SignIn {
        SignIn {
            page: "/login".into(),
            user_field: "Work email".into(),
            password_field: "Password".into(),
            button: "Sign in".into(),
            signed_in: "Your orders".into(),
        }
    }

    #[test]
    fn a_saved_sign_in_stays_on_the_site_and_never_uses_a_persons_account() {
        assert!(sign_in().validate().is_ok());
        for page in ["", "login", "//evil.example", "https://evil.example/login"] {
            let s = SignIn {
                page: page.into(),
                ..sign_in()
            };
            assert!(s.validate().is_err(), "{page}");
        }
        let people = ["Dana@Fernway.example".to_string()];
        let a = |user: &str, password: &str| Account {
            user: user.into(),
            password: password.into(),
        };
        assert!(a("ui-tests@fernway.example", "made-up-1")
            .validate(&people)
            .is_ok());
        let e = a("dana@fernway.example", "made-up-1")
            .validate(&people)
            .unwrap_err();
        assert!(e.contains("made for tests") && !e.contains("made-up-1"));
        assert!(a("ui-tests@fernway.example", "abc")
            .validate(&people)
            .is_err());
        assert!(!format!("{:?}", a("u", "made-up-1")).contains("made-up-1"));
    }

    #[test]
    fn the_seal_is_bound_to_the_team_repository_and_purpose() {
        let c = context("team-1", "acme/web");
        assert_eq!(c["purpose"], "preview-access");
        assert_eq!(c["repo"], "acme/web");
    }
}
