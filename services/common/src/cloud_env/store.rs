//! What is kept about a team's cloud environments, in the settings table
//! under the team's own key. Every read and write takes the team from the
//! caller's session or run, never from a request.
//!
//! - `CLOUD_ENV#<scope>`: the list in force ([`Saved`]); the scope is
//!   `*` for the team's default or `owner/name`.
//! - `CLOUD_ENV_VERSION#<scope>#<number>`: every list ever saved, kept.
//! - `CLOUD_ENV_STATE#<repo>`: the environment runs use now, the one being
//!   built, and the failure already told ([`State`]).
//! - `CLOUD_ENV_BUILD#<repo>#<id>`: one build ([`Build`]).
//! - `CLOUD_ENV_SECRET#<scope>#<NAME>`: one sealed secret.

use std::collections::{BTreeMap, HashMap};

use aws_sdk_dynamodb::types::AttributeValue;
use aws_sdk_dynamodb::Client;
use serde::{de::DeserializeOwned, Deserialize, Serialize};

use super::{CloudEnv, TEAM};
use crate::mcp_credentials::Cipher;

/// How many builds a repository's page shows.
const BUILDS_SHOWN: i32 = 20;
/// Days a build's record is kept.
const BUILD_DAYS: i64 = 60;
const PURPOSE: &str = "cloud-env-secret";

/// The list in force for a scope.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct Saved {
    pub env: CloudEnv,
    /// Counts up with every save, a removal included.
    pub version: u64,
    /// Removed: runs work as they do with nothing saved.
    pub off: bool,
    pub by: String,
    pub at: String,
    /// What this version was ("Went back to version 3").
    pub note: String,
}

/// One environment that was prepared and works.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct Good {
    /// The list and lock files it was made from, as one mark.
    pub fingerprint: String,
    /// The list it was made from, the team's default included.
    pub env: CloudEnv,
    /// The lock files it was made with (`(path, blob id)`).
    pub locks: Vec<(String, String)>,
    pub commit: String,
    /// The build that made it, which names its archive ([`super::archive_key`]).
    pub build: String,
    pub at: String,
    pub bytes: u64,
    /// The archive's SHA-256, checked before it is unpacked.
    pub sha: String,
}

/// What a repository's commands start from.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Used {
    pub env: CloudEnv,
    /// The archive's key; `None` starts from nothing.
    pub archive: Option<String>,
    pub locks: Vec<(String, String)>,
    /// The archive's SHA-256.
    pub sha: String,
}

/// What `repo` uses, from what is saved for it now and what was prepared
/// last. The archive's name is made here from the team and the repository.
fn used(team: &str, repo: &str, saved: Option<CloudEnv>, state: State) -> Option<Used> {
    // Removed: commands run as they do with nothing saved, whatever was
    // prepared before.
    let env = saved?;
    if !env.prepares() {
        return (!env.is_empty()).then_some(Used {
            env,
            archive: None,
            locks: Vec::new(),
            sha: String::new(),
        });
    }
    let good = state.good?;
    Some(Used {
        archive: Some(super::archive_key(team, repo, &good.build)),
        env: good.env,
        locks: good.locks,
        sha: good.sha,
    })
}

/// A repository's environment as runs use it.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct State {
    pub good: Option<Good>,
    /// The build under way: its id and when it started (Unix seconds).
    pub building: Option<(String, i64)>,
    /// The failure that was told last; the same one isn't told again.
    pub told: String,
    /// Set by the write that has to tell, so exactly one writer does.
    pub telling: bool,
    /// The fingerprint that failed last; a run doesn't start it again.
    pub failed: String,
    /// Changes with every write, so two writers never undo each other.
    pub rev: u64,
}

/// A build taken for dead: its worker has long given up on it.
pub const BUILD_LIMIT_SECS: i64 = 60 * 60;

impl State {
    /// Whether a build runs now.
    pub fn is_building(&self, now: i64) -> bool {
        self.building
            .as_ref()
            .is_some_and(|(_, at)| now - at < BUILD_LIMIT_SECS)
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Stage {
    #[default]
    Waiting,
    Running,
    /// Prepared, and every check passed.
    Ready,
    /// Prepared, and a check failed on the default branch as it is.
    ChecksFailed,
    Failed,
}

impl Stage {
    pub fn is_over(self) -> bool {
        !matches!(self, Stage::Waiting | Stage::Running)
    }

    /// Whether runs can use what it made.
    pub fn works(self) -> bool {
        matches!(self, Stage::Ready | Stage::ChecksFailed)
    }
}

/// One step or check of a build as the page shows it.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct Part {
    pub name: String,
    pub check: bool,
    pub ok: bool,
    pub seconds: u64,
    /// Its last lines when it failed, without a secret in them.
    pub last: Vec<String>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct Build {
    pub id: String,
    pub team: String,
    pub repo: String,
    /// The list it builds, the team's default included.
    pub env: CloudEnv,
    /// A try of a list that isn't saved: runs never use it as it stands.
    pub trial: bool,
    pub stage: Stage,
    pub parts: Vec<Part>,
    /// Why it stopped, in one sentence, when no step says it.
    pub why: String,
    pub commit: String,
    pub fingerprint: String,
    /// The lock files it is made with (`(path, blob id)`).
    pub locks: Vec<(String, String)>,
    pub by: String,
    pub at: String,
    pub ended_at: String,
    pub bytes: u64,
    pub sha: String,
    /// The sandbox's own id for it, for the worker.
    pub sandbox: String,
}

fn scope_key(scope: &str) -> String {
    if scope == TEAM {
        TEAM.to_string()
    } else {
        scope.to_ascii_lowercase()
    }
}

pub fn saved_sk(scope: &str) -> String {
    format!("CLOUD_ENV#{}", scope_key(scope))
}

pub fn version_sk(scope: &str, version: u64) -> String {
    format!("CLOUD_ENV_VERSION#{}#{version:06}", scope_key(scope))
}

pub fn state_sk(repo: &str) -> String {
    format!("CLOUD_ENV_STATE#{}", scope_key(repo))
}

pub fn build_sk(repo: &str, id: &str) -> String {
    format!("CLOUD_ENV_BUILD#{}#{id}", scope_key(repo))
}

pub fn secret_sk(scope: &str, name: &str) -> String {
    format!("CLOUD_ENV_SECRET#{}#{name}", scope_key(scope))
}

type Item = HashMap<String, AttributeValue>;

fn item<T: Serialize>(team: &str, sk: &str, v: &T) -> Item {
    HashMap::from([
        ("pk".into(), AttributeValue::S(team.into())),
        ("sk".into(), AttributeValue::S(sk.into())),
        (
            "body".into(),
            AttributeValue::S(serde_json::to_string(v).unwrap_or_default()),
        ),
    ])
}

fn read<T: DeserializeOwned>(item: &Item) -> Option<T> {
    serde_json::from_str(item.get("body")?.as_s().ok()?).ok()
}

/// Why a write didn't happen.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Unsaved {
    /// Someone else saved first.
    Changed,
    Broken(String),
}

impl std::fmt::Display for Unsaved {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Unsaved::Changed => write!(f, "it was changed in the meantime"),
            Unsaved::Broken(e) => write!(f, "{e}"),
        }
    }
}

/// The settings table, for one team.
#[derive(Clone, Copy)]
pub struct Store<'a> {
    pub db: &'a Client,
    pub table: &'a str,
    pub team: &'a str,
}

impl Store<'_> {
    async fn get<T: DeserializeOwned>(&self, sk: &str) -> Result<Option<T>, String> {
        self.db
            .get_item()
            .table_name(self.table)
            .key("pk", AttributeValue::S(self.team.into()))
            .key("sk", AttributeValue::S(sk.into()))
            .consistent_read(true)
            .send()
            .await
            .map(|r| r.item.as_ref().and_then(read))
            .map_err(|e| e.into_service_error().to_string())
    }

    /// Writes a record whose number was `was` (0: there was none).
    async fn put_after(&self, mut it: Item, number: u64, was: u64) -> Result<(), Unsaved> {
        it.insert("n".into(), AttributeValue::N(number.to_string()));
        self.db
            .put_item()
            .table_name(self.table)
            .set_item(Some(it))
            .condition_expression(if was == 0 {
                "attribute_not_exists(pk) OR n = :was"
            } else {
                "n = :was"
            })
            .expression_attribute_values(":was", AttributeValue::N(was.to_string()))
            .send()
            .await
            .map(|_| ())
            .map_err(|e| {
                let e = e.into_service_error();
                if e.is_conditional_check_failed_exception() {
                    Unsaved::Changed
                } else {
                    Unsaved::Broken(e.to_string())
                }
            })
    }

    async fn list(&self, prefix: &str, limit: Option<i32>) -> Result<Vec<Item>, String> {
        let mut out = Vec::new();
        let mut from = None;
        loop {
            let r = self
                .db
                .query()
                .table_name(self.table)
                .key_condition_expression("pk = :p AND begins_with(sk, :s)")
                .expression_attribute_values(":p", AttributeValue::S(self.team.into()))
                .expression_attribute_values(":s", AttributeValue::S(prefix.into()))
                .scan_index_forward(false)
                .set_limit(limit)
                .set_exclusive_start_key(from)
                .send()
                .await
                .map_err(|e| e.into_service_error().to_string())?;
            out.extend(r.items.unwrap_or_default());
            from = r.last_evaluated_key;
            if from.is_none() || limit.is_some() {
                return Ok(out);
            }
        }
    }

    pub async fn saved(&self, scope: &str) -> Result<Option<Saved>, String> {
        self.get(&saved_sk(scope)).await
    }

    /// Saves `next` as the version after `was` and keeps it in the history.
    pub async fn save(&self, scope: &str, mut next: Saved, was: u64) -> Result<Saved, Unsaved> {
        next.version = was + 1;
        self.put_after(item(self.team, &saved_sk(scope), &next), next.version, was)
            .await?;
        self.put(item(self.team, &version_sk(scope, next.version), &next))
            .await
            .map_err(Unsaved::Broken)?;
        Ok(next)
    }

    async fn put(&self, it: Item) -> Result<(), String> {
        self.db
            .put_item()
            .table_name(self.table)
            .set_item(Some(it))
            .send()
            .await
            .map(|_| ())
            .map_err(|e| e.into_service_error().to_string())
    }

    /// Every version saved for a scope, newest first.
    pub async fn history(&self, scope: &str) -> Result<Vec<Saved>, String> {
        let prefix = format!("CLOUD_ENV_VERSION#{}#", scope_key(scope));
        Ok(self
            .list(&prefix, None)
            .await?
            .iter()
            .filter_map(read)
            .collect())
    }

    pub async fn version(&self, scope: &str, version: u64) -> Result<Option<Saved>, String> {
        self.get(&version_sk(scope, version)).await
    }

    /// The list a repository's builds use: its own over the team's default.
    /// `None` when neither is set.
    pub async fn effective(&self, repo: &str) -> Result<Option<CloudEnv>, String> {
        let on = |s: Option<Saved>| s.filter(|s| !s.off).map(|s| s.env);
        let own = on(self.saved(repo).await?);
        let team = on(self.saved(TEAM).await?);
        Ok(match (own, team) {
            (None, None) => None,
            (own, team) => Some(own.unwrap_or_default().over(&team.unwrap_or_default())),
        })
    }

    /// What the repository's commands and machines start from.
    pub async fn used(&self, repo: &str) -> Result<Option<Used>, String> {
        let saved = self.effective(repo).await?;
        let state = match &saved {
            Some(e) if e.prepares() => self.state(repo).await?,
            _ => State::default(),
        };
        Ok(used(self.team, repo, saved, state))
    }

    pub async fn state(&self, repo: &str) -> Result<State, String> {
        Ok(self.get(&state_sk(repo)).await?.unwrap_or_default())
    }

    /// Changes a repository's state, reading it again when another writer
    /// was first. `change` returns false to leave it as it is.
    pub async fn change_state(
        &self,
        repo: &str,
        change: impl Fn(&mut State) -> bool,
    ) -> Result<Option<State>, String> {
        for _ in 0..5 {
            let mut s = self.state(repo).await?;
            let was = s.rev;
            if !change(&mut s) {
                return Ok(None);
            }
            s.rev = was + 1;
            match self
                .put_after(item(self.team, &state_sk(repo), &s), s.rev, was)
                .await
            {
                Ok(()) => return Ok(Some(s)),
                Err(Unsaved::Changed) => continue,
                Err(Unsaved::Broken(e)) => return Err(e),
            }
        }
        Err("the environment's state kept changing".into())
    }

    pub async fn build(&self, repo: &str, id: &str) -> Result<Option<Build>, String> {
        self.get(&build_sk(repo, id)).await
    }

    pub async fn put_build(&self, b: &Build) -> Result<(), String> {
        let mut it = item(self.team, &build_sk(&b.repo, &b.id), b);
        let until = chrono::Utc::now().timestamp() + BUILD_DAYS * 86_400;
        it.insert("ttl".into(), AttributeValue::N(until.to_string()));
        self.put(it).await
    }

    /// The last builds of a repository, newest first.
    pub async fn builds(&self, repo: &str) -> Result<Vec<Build>, String> {
        let prefix = format!("CLOUD_ENV_BUILD#{}#", scope_key(repo));
        Ok(self
            .list(&prefix, Some(BUILDS_SHOWN))
            .await?
            .iter()
            .filter_map(read)
            .collect())
    }

    /// The names of the secrets saved for a scope, with who saved each and
    /// when. Never a value.
    pub async fn secret_names(&self, scope: &str) -> Result<Vec<SecretName>, String> {
        let prefix = format!("CLOUD_ENV_SECRET#{}#", scope_key(scope));
        let mut out: Vec<SecretName> = self
            .list(&prefix, None)
            .await?
            .iter()
            .filter_map(read)
            .collect();
        out.sort_by(|a, b| a.name.cmp(&b.name));
        Ok(out)
    }

    pub async fn put_secret(
        &self,
        cipher: &dyn Cipher,
        scope: &str,
        name: &str,
        value: &str,
        by: &str,
    ) -> Result<SecretName, String> {
        super::check_name(name)?;
        super::check_secret(value)?;
        let kept = SecretName {
            name: name.into(),
            by: by.into(),
            at: chrono::Utc::now().to_rfc3339(),
        };
        let sealed = seal(cipher, self.team, scope, name, value).await?;
        let mut it = item(self.team, &secret_sk(scope, name), &kept);
        it.insert("sealed".into(), AttributeValue::S(sealed));
        self.put(it).await?;
        Ok(kept)
    }

    pub async fn delete_secret(&self, scope: &str, name: &str) -> Result<(), String> {
        self.db
            .delete_item()
            .table_name(self.table)
            .key("pk", AttributeValue::S(self.team.into()))
            .key("sk", AttributeValue::S(secret_sk(scope, name)))
            .send()
            .await
            .map(|_| ())
            .map_err(|e| e.into_service_error().to_string())
    }

    /// The values of `names` for a build of `repo`'s default branch: the
    /// repository's own, else the team's. A name saved nowhere is left out;
    /// the step that needs it says so.
    pub async fn open_secrets(
        &self,
        cipher: &dyn Cipher,
        repo: &str,
        names: impl IntoIterator<Item = String>,
    ) -> Result<BTreeMap<String, String>, String> {
        let mut out = BTreeMap::new();
        for name in names {
            for scope in [repo, TEAM] {
                let got = self
                    .db
                    .get_item()
                    .table_name(self.table)
                    .key("pk", AttributeValue::S(self.team.into()))
                    .key("sk", AttributeValue::S(secret_sk(scope, &name)))
                    .consistent_read(true)
                    .send()
                    .await
                    .map_err(|e| e.into_service_error().to_string())?
                    .item;
                if let Some(sealed) = got
                    .as_ref()
                    .and_then(|i| i.get("sealed"))
                    .and_then(|v| v.as_s().ok())
                {
                    let v = open(cipher, self.team, scope, &name, sealed).await?;
                    out.insert(name.clone(), v);
                    break;
                }
            }
        }
        Ok(out)
    }
}

/// A saved secret as the page shows it.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct SecretName {
    pub name: String,
    pub by: String,
    pub at: String,
}

/// What a sealed value is bound to: one copied to another team, scope or
/// name doesn't open.
fn context(team: &str, scope: &str, name: &str) -> HashMap<String, String> {
    HashMap::from([
        ("team".into(), team.into()),
        ("scope".into(), scope_key(scope)),
        ("name".into(), name.into()),
        ("purpose".into(), PURPOSE.into()),
    ])
}

async fn seal(
    cipher: &dyn Cipher,
    team: &str,
    scope: &str,
    name: &str,
    value: &str,
) -> Result<String, String> {
    use base64::Engine;
    let blob = cipher
        .encrypt(context(team, scope, name), value.as_bytes())
        .await?;
    Ok(base64::engine::general_purpose::STANDARD.encode(blob))
}

async fn open(
    cipher: &dyn Cipher,
    team: &str,
    scope: &str,
    name: &str,
    sealed: &str,
) -> Result<String, String> {
    use base64::Engine;
    let blob = base64::engine::general_purpose::STANDARD
        .decode(sealed)
        .map_err(|_| "a saved secret isn't readable".to_string())?;
    let out = cipher.decrypt(context(team, scope, name), &blob).await?;
    String::from_utf8(out).map_err(|_| "a saved secret isn't text".to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Seals by writing the context beside the text, so opening with another
    /// one is refused, as the real key does.
    struct Bound;

    #[async_trait::async_trait]
    impl Cipher for Bound {
        async fn encrypt(
            &self,
            context: HashMap<String, String>,
            plain: &[u8],
        ) -> Result<Vec<u8>, String> {
            let c: BTreeMap<_, _> = context.into_iter().collect();
            serde_json::to_vec(&(c, plain)).map_err(|e| e.to_string())
        }

        async fn decrypt(
            &self,
            context: HashMap<String, String>,
            blob: &[u8],
        ) -> Result<Vec<u8>, String> {
            let want: BTreeMap<_, _> = context.into_iter().collect();
            let (c, plain): (BTreeMap<String, String>, Vec<u8>) =
                serde_json::from_slice(blob).map_err(|e| e.to_string())?;
            if c == want {
                Ok(plain)
            } else {
                Err("refused".into())
            }
        }
    }

    #[tokio::test]
    async fn a_sealed_secret_opens_only_where_it_was_saved() {
        let long = "fixture ".repeat(900) + "\u{e9}nd";
        let sealed = seal(&Bound, "TEAM#a", "Fernway/Shop", "TOKEN_A", &long)
            .await
            .unwrap();
        assert_eq!(
            open(&Bound, "TEAM#a", "fernway/shop", "TOKEN_A", &sealed)
                .await
                .unwrap(),
            long
        );
        for (team, scope, name) in [
            ("TEAM#b", "fernway/shop", "TOKEN_A"),
            ("TEAM#a", "fernway/other", "TOKEN_A"),
            ("TEAM#a", TEAM, "TOKEN_A"),
            ("TEAM#a", "fernway/shop", "TOKEN_B"),
        ] {
            assert!(open(&Bound, team, scope, name, &sealed).await.is_err());
        }
    }

    #[test]
    fn records_read_back_and_an_older_one_still_reads() {
        let s = Saved {
            version: 3,
            by: "sam@example.com".into(),
            ..Default::default()
        };
        assert_eq!(read::<Saved>(&item("T", "x", &s)), Some(s));
        let old: Item = HashMap::from([(
            "body".into(),
            AttributeValue::S(r#"{"version": 2, "gone": true}"#.into()),
        )]);
        assert_eq!(read::<Saved>(&old).unwrap().version, 2);
        // Versions sort as numbers.
        assert!(version_sk("a/b", 9) < version_sk("a/b", 10));
    }

    #[test]
    fn a_scope_never_reads_as_the_start_of_another() {
        // A query by prefix ends at the separator.
        assert!(!build_sk("fernway/shop-two", "1").starts_with("CLOUD_ENV_BUILD#fernway/shop#"));
        assert!(!saved_sk("a/b").starts_with("CLOUD_ENV_"));
    }

    #[test]
    fn a_dead_build_doesnt_hold_the_next_one() {
        let s = State {
            building: Some(("b1".into(), 1000)),
            ..Default::default()
        };
        assert!(s.is_building(1000 + BUILD_LIMIT_SECS - 1));
        assert!(!s.is_building(1000 + BUILD_LIMIT_SECS));
        assert!(!State::default().is_building(5));
    }
}
