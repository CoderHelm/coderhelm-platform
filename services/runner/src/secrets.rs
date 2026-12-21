//! Values the run's copy and environment hold, kept out of everything the
//! runner sends to CoderHelm.
//!
//! The pattern scrubber (`runner_api::scan::scrub`) finds secrets by their
//! shape. A password like `fernway-violet-42` has no shape, so the runner
//! also hides secrets by **value**: before a round's Claude starts, it reads
//! the gitignored files in the run's copy (the `.env` and local config files
//! the person's setup brought along) and the environment Claude gets, keeps
//! every value that could be a secret in memory, and replaces each one with
//! `[hidden]` in every request body it sends while the round holds it
//! ([`scrub_outgoing`], called by `Api`). An upload whose files or commit
//! messages hold one of those values is refused on the machine
//! ([`upload_hit`]): the change would carry the secret into the repository.
//!
//! Values never leave memory: nothing here is written to disk or logged,
//! and a hit names the file and line, never the value.

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::{LazyLock, Mutex};

use regex::Regex;
use serde_json::Value;

/// The replacement for a hidden value.
pub const HIDDEN: &str = "[hidden]";

/// Gitignored files read, at most.
const FILES_MAX: usize = 200;
/// One file read, at most.
const FILE_MAX_BYTES: u64 = 1024 * 1024;

/// One `name = value` the copy or the environment holds.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Pair {
    pub name: String,
    pub value: String,
    /// The file it came from (relative to the copy), or `environment`.
    pub source: String,
}

static LINE: LazyLock<Regex> = LazyLock::new(|| {
    // `KEY=value`, `export KEY="value"`, `key: value`, `"key": "value"`,
    // `//registry.example/:_authToken=value`.
    Regex::new(
        r#"^\s*(?:export\s+)?["']?([A-Za-z_][A-Za-z0-9_.\-/:@]*?)["']?\s*[:=]\s*(.*?)\s*,?\s*$"#,
    )
    .expect("pair pattern")
});

static URL_PASS: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"^[A-Za-z][A-Za-z0-9+.\-]*://[^:/@\s]*:([^@\s]+)@").expect("url pattern")
});

/// The `name = value` pairs of a config file's text. Comments, blank lines
/// and section headers are skipped; quotes around a value are removed.
pub fn pairs_of(text: &str, source: &str) -> Vec<Pair> {
    let mut out = Vec::new();
    for line in text.lines() {
        let t = line.trim();
        if t.is_empty() || t.starts_with('#') || t.starts_with(';') || t.starts_with('[') {
            continue;
        }
        // `.npmrc`'s `//host/path/:_authToken=value`.
        let (name, mut value) = if t.starts_with("//") {
            match t.rsplit_once('=') {
                Some((k, v)) => (k.rsplit(':').next().unwrap_or(k), v.trim().to_string()),
                None => continue,
            }
        } else {
            let Some(c) = LINE.captures(t) else { continue };
            (
                c.get(1).map_or("", |m| m.as_str()),
                c.get(2).map_or("", |m| m.as_str()).trim().to_string(),
            )
        };
        if let Some(i) = value.find(" #") {
            if !value.starts_with('"') && !value.starts_with('\'') {
                value.truncate(i);
            }
        }
        let value = value
            .trim()
            .trim_matches(|c| c == '"' || c == '\'')
            .to_string();
        if name.is_empty() || value.is_empty() {
            continue;
        }
        let name = name.to_string();
        out.push(Pair {
            name,
            value,
            source: source.to_string(),
        });
    }
    out
}

/// A name that says it holds a secret.
pub fn secret_name(name: &str) -> bool {
    let n = name.to_ascii_uppercase();
    [
        "KEY",
        "TOKEN",
        "SECRET",
        "PASSWORD",
        "PASSWD",
        "PASS",
        "PWD",
        "AUTH",
        "CREDENTIAL",
        "PRIVATE",
        "DSN",
        "SIGNATURE",
        "SALT",
        "COOKIE",
        "SESSION",
        "WEBHOOK",
    ]
    .iter()
    .any(|w| n.contains(w))
}

/// Values that are never worth hiding: they are too common to be a secret
/// and hiding them would blank out ordinary words in progress lines.
fn ordinary(value: &str) -> bool {
    let v = value.to_ascii_lowercase();
    v.len() < 6
        || v.chars()
            .all(|c| c.is_ascii_digit() || c == '.' || c == ':')
        || matches!(
            v.as_str(),
            "true"
                | "false"
                | "development"
                | "production"
                | "staging"
                | "localhost"
                | "postgres"
                | "password"
                | "changeme"
                | "example"
                | "default"
                | "undefined"
        )
        || v.starts_with("http://localhost")
        || v.starts_with("https://localhost")
        || v.starts_with("http://127.0.0.1")
        || v.starts_with('/')
        || v.starts_with("./")
        || v.starts_with("~/")
        || runner_api::scan::placeholder(value)
}

/// The values of one pair worth hiding: the whole value when its name says
/// secret or it looks random, and a URL's password on its own.
pub fn worth_hiding(p: &Pair) -> Vec<String> {
    let mut out = Vec::new();
    if let Some(pw) = URL_PASS
        .captures(&p.value)
        .and_then(|c| c.get(1))
        .map(|m| m.as_str())
    {
        // A short or stock local password ("postgres") would blank out
        // ordinary words; the whole URL is still hidden.
        let stock = matches!(
            pw.to_ascii_lowercase().as_str(),
            "password" | "postgres" | "changeme" | "secret" | "root" | "admin" | "mysql"
        );
        if pw.len() >= 4 && !stock {
            out.push(pw.to_string());
        }
        out.push(p.value.clone());
        return out;
    }
    if ordinary(&p.value) {
        return out;
    }
    if secret_name(&p.name)
        || (p.value.len() >= 16 && runner_api::scan::entropy(&p.value) >= 3.5)
        || runner_api::scan::text_hit(&p.value).is_some()
    {
        out.push(p.value.clone());
    }
    out
}

/// Whether a file name in the copy is one whose values are read.
fn config_like(path: &str) -> bool {
    let name = path.rsplit('/').next().unwrap_or(path).to_ascii_lowercase();
    name.starts_with(".env")
        || name.ends_with(".env")
        || name.contains(".local.")
        || name.ends_with(".local")
        || matches!(
            name.as_str(),
            ".npmrc" | ".pypirc" | ".yarnrc" | ".yarnrc.yml" | ".netrc" | "credentials"
        )
        || [
            ".properties",
            ".yaml",
            ".yml",
            ".json",
            ".toml",
            ".ini",
            ".cfg",
            ".conf",
            ".config",
        ]
        .iter()
        .any(|e| name.ends_with(e))
}

/// Everything the copy's gitignored config files and `env` hold.
pub fn collect(copy: &Path, env: &[(String, String)]) -> Vec<Pair> {
    let mut out: Vec<Pair> = env
        .iter()
        .map(|(k, v)| Pair {
            name: k.clone(),
            value: v.clone(),
            source: "environment".into(),
        })
        .collect();
    let listed = crate::git::out(
        copy,
        &[
            "ls-files",
            "--others",
            "--ignored",
            "--exclude-standard",
            "-z",
        ],
    )
    .unwrap_or_default();
    let mut read = 0;
    for rel in listed.split('\0').filter(|r| !r.is_empty()) {
        if read >= FILES_MAX {
            break;
        }
        if rel.contains("node_modules/")
            || rel.starts_with("target/")
            || rel.contains("/target/")
            || !config_like(rel)
        {
            continue;
        }
        let p = copy.join(rel);
        let Ok(meta) = std::fs::symlink_metadata(&p) else {
            continue;
        };
        if !meta.is_file() || meta.len() > FILE_MAX_BYTES {
            continue;
        }
        let Ok(text) = std::fs::read_to_string(&p) else {
            continue;
        };
        read += 1;
        out.extend(pairs_of(&text, rel));
    }
    out
}

/// The values to hide, longest first so a longer value is replaced before
/// a value it contains.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Vault {
    values: Vec<String>,
}

impl Vault {
    pub fn new(pairs: &[Pair]) -> Vault {
        let mut values: Vec<String> = pairs.iter().flat_map(worth_hiding).collect();
        values.sort_by(|a, b| b.len().cmp(&a.len()).then(a.cmp(b)));
        values.dedup();
        Vault { values }
    }

    pub fn len(&self) -> usize {
        self.values.len()
    }

    pub fn is_empty(&self) -> bool {
        self.values.is_empty()
    }

    /// `text` with every value replaced; `None` when nothing was.
    pub fn scrub(&self, text: &str) -> Option<String> {
        let mut out: Option<String> = None;
        for v in &self.values {
            let cur = out.as_deref().unwrap_or(text);
            if cur.contains(v.as_str()) {
                out = Some(cur.replace(v.as_str(), HIDDEN));
            }
        }
        out
    }

    /// Whether `text` holds a value.
    pub fn found_in(&self, text: &str) -> bool {
        self.values.iter().any(|v| text.contains(v.as_str()))
    }

    /// Replaces values in every string (keys too) of `v`; answers how many
    /// strings changed.
    pub fn scrub_json(&self, v: &mut Value) -> usize {
        match v {
            Value::String(s) => match self.scrub(s) {
                Some(n) => {
                    *s = n;
                    1
                }
                None => 0,
            },
            Value::Array(a) => a.iter_mut().map(|x| self.scrub_json(x)).sum(),
            Value::Object(m) => {
                let mut n = 0;
                let keys: Vec<String> = m.keys().cloned().collect();
                for k in keys {
                    let mut val = m.remove(&k).unwrap_or(Value::Null);
                    n += self.scrub_json(&mut val);
                    let key = match self.scrub(&k) {
                        Some(s) => {
                            n += 1;
                            s
                        }
                        None => k,
                    };
                    m.insert(key, val);
                }
                n
            }
            _ => 0,
        }
    }
}

/// The vaults of the rounds running now, by run id.
static LIVE: LazyLock<Mutex<BTreeMap<String, Vault>>> =
    LazyLock::new(|| Mutex::new(BTreeMap::new()));

/// Keeps a round's values hidden from everything sent until [`release`].
pub fn hold(run_id: &str, pairs: Vec<Pair>) -> usize {
    let v = Vault::new(&pairs);
    let n = v.len();
    LIVE.lock()
        .unwrap_or_else(|e| e.into_inner())
        .insert(run_id.to_string(), v);
    n
}

/// A round's values held until this is dropped.
pub struct Held(String);

impl Held {
    pub fn new(run_id: &str, pairs: Vec<Pair>) -> Held {
        hold(run_id, pairs);
        Held(run_id.to_string())
    }
}

impl Drop for Held {
    fn drop(&mut self) {
        release(&self.0);
    }
}

/// Forgets a round's values (at its end).
pub fn release(run_id: &str) {
    LIVE.lock()
        .unwrap_or_else(|e| e.into_inner())
        .remove(run_id);
}

/// Every held round's values, as one vault.
fn all() -> Vault {
    let g = LIVE.lock().unwrap_or_else(|e| e.into_inner());
    let mut values: Vec<String> = g.values().flat_map(|v| v.values.clone()).collect();
    values.sort_by(|a, b| b.len().cmp(&a.len()).then(a.cmp(b)));
    values.dedup();
    Vault { values }
}

/// A request body with every held value hidden. Bodies that hold none come
/// back unchanged.
pub fn scrub_outgoing(mut body: Value) -> Value {
    let v = all();
    if !v.is_empty() {
        v.scrub_json(&mut body);
    }
    body
}

/// Every value held for the rounds running now, longest first: what a
/// native proof's frames are read for (`crate::native_proof`).
pub fn held_values() -> Vec<String> {
    all().values
}

/// `text` with every held value hidden (local logs).
pub fn scrub_text(text: &str) -> String {
    all().scrub(text).unwrap_or_else(|| text.to_string())
}

/// Where an upload would carry a held value: the file (or `commit
/// message`) and the 1-based line. Never the value.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UploadHit {
    pub path: String,
    pub line: usize,
}

impl UploadHit {
    pub fn said(&self) -> String {
        format!(
            "`{}` line {} holds a value from this machine's local files or environment",
            self.path, self.line
        )
    }
}

/// The first place an upload's commits hold a held value, if any.
pub fn upload_hit(commits: &[runner_api::upload::UploadCommit]) -> Option<UploadHit> {
    let v = all();
    if v.is_empty() {
        return None;
    }
    for c in commits {
        for (i, l) in c.message.lines().enumerate() {
            if v.found_in(l) {
                return Some(UploadHit {
                    path: "commit message".into(),
                    line: i + 1,
                });
            }
        }
        for f in &c.files {
            if v.found_in(&f.path) {
                return Some(UploadHit {
                    path: "a file name".into(),
                    line: 1,
                });
            }
            let Some(bytes) = f.bytes() else { continue };
            let text = String::from_utf8_lossy(&bytes);
            for (i, l) in text.lines().enumerate() {
                if v.found_in(l) {
                    return Some(UploadHit {
                        path: f.path.clone(),
                        line: i + 1,
                    });
                }
            }
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    fn pairs(text: &str) -> Vec<Pair> {
        pairs_of(text, ".env")
    }

    #[test]
    fn url_password_is_found() {
        let p = &pairs("DATABASE_URL=postgres://app:tidal-moss-77@db.larkspur.example/app\n")[0];
        assert_eq!(
            p.value,
            "postgres://app:tidal-moss-77@db.larkspur.example/app"
        );
        assert_eq!(
            worth_hiding(p),
            vec![
                "tidal-moss-77".to_string(),
                "postgres://app:tidal-moss-77@db.larkspur.example/app".to_string()
            ]
        );
    }

    #[test]
    fn env_files_become_pairs() {
        let p = pairs(
            "# comment\nexport API_TOKEN=\"fernway-violet-42\"\nDATABASE_URL=postgres://app:tidal-moss-77@db.larkspur.example:5432/app\nPORT=3000 # local\n\n[section]\n//npm.larkspur.example/:_authToken=npm_tokenvalue123\nname: Larkspur\n",
        );
        let names: Vec<&str> = p.iter().map(|x| x.name.as_str()).collect();
        assert_eq!(
            names,
            vec!["API_TOKEN", "DATABASE_URL", "PORT", "_authToken", "name"]
        );
        assert_eq!(p[0].value, "fernway-violet-42");
        assert_eq!(p[2].value, "3000");
    }

    #[test]
    fn only_values_that_could_be_secrets_are_kept() {
        let v = Vault::new(&pairs(
            "API_TOKEN=fernway-violet-42\nDATABASE_URL=postgres://app:tidal-moss-77@db.larkspur.example/app\nPORT=3000\nNODE_ENV=development\nAPP_NAME=larkspur-web\nSESSION_SECRET=x\nRANDOM_ID=q8Xr2LmZ7vNw4KpT9sYb3HcJ\nLOG_DIR=/var/log/app\n",
        ));
        let s = v
            .scrub("token fernway-violet-42 pw tidal-moss-77 port 3000 app larkspur-web id q8Xr2LmZ7vNw4KpT9sYb3HcJ in /var/log/app")
            .unwrap();
        assert_eq!(
            s,
            "token [hidden] pw [hidden] port 3000 app larkspur-web id [hidden] in /var/log/app"
        );
        // The whole URL is hidden too, not only its password.
        assert_eq!(
            v.scrub("url postgres://app:tidal-moss-77@db.larkspur.example/app")
                .unwrap(),
            "url [hidden]"
        );
        assert!(v.scrub("nothing here").is_none());
    }

    #[test]
    fn json_strings_and_keys_are_scrubbed() {
        let v = Vault::new(&pairs("STRIPE_KEY=whsk-lantern-9931\n"));
        let mut body = serde_json::json!({
            "events": [{"summary": {"note": "used whsk-lantern-9931 here"}}],
            "whsk-lantern-9931": 1,
            "n": 3
        });
        assert_eq!(v.scrub_json(&mut body), 2);
        let wire = body.to_string();
        assert!(!wire.contains("whsk-lantern-9931"), "{wire}");
        assert!(wire.contains("used [hidden] here"));
    }

    #[test]
    fn held_values_reach_outgoing_bodies_and_uploads_until_released() {
        hold("run_secrets_test", pairs("API_TOKEN=fernway-violet-42\n"));
        let out = scrub_outgoing(serde_json::json!({"note": "fernway-violet-42"}));
        assert_eq!(out["note"], HIDDEN);
        let commit = runner_api::upload::UploadCommit {
            message: "Keep the postcode".into(),
            files: vec![runner_api::upload::FileChange {
                path: "src/config.ts".into(),
                mode: runner_api::upload::MODE_FILE.into(),
                content_b64: Some(runner_api::upload::encode(
                    b"export const a = 1;\nexport const t = 'fernway-violet-42';\n",
                )),
            }],
        };
        let hit = upload_hit(std::slice::from_ref(&commit)).unwrap();
        assert_eq!(
            hit,
            UploadHit {
                path: "src/config.ts".into(),
                line: 2
            }
        );
        assert!(!hit.said().contains("fernway"));
        release("run_secrets_test");
        assert!(upload_hit(&[commit]).is_none());
        let out = scrub_outgoing(serde_json::json!({"note": "fernway-violet-42"}));
        assert_eq!(out["note"], "fernway-violet-42");
    }
}
