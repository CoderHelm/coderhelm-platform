//! Secrets the runner keeps: the refresh token and the key of the offline
//! progress buffer. Never in a plain file.
//!
//! - macOS: the login keychain, through the `security` tool, with the
//!   secret passed on its stdin (never on a command line other processes
//!   can read).
//! - Linux: the Secret Service, through `secret-tool`, when present.
//! - `CODERHELM_KEYSTORE=file` (tests, headless machines): one 0600 file per
//!   secret under `state/`, AES-GCM-encrypted with a key derived from
//!   `CODERHELM_KEYSTORE_KEY`. Refused without that key.

use std::io::Write;
use std::process::{Command, Stdio};

use crate::{crypto, home};

/// The keychain service every runner secret is filed under.
pub const SERVICE: &str = "com.coderhelm.runner";

/// The refresh token's name.
pub const REFRESH: &str = "refresh_token";
/// The offline buffer key's name.
pub const BUFFER_KEY: &str = "buffer_key";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Backend {
    MacKeychain,
    SecretTool,
    File,
}

pub fn backend() -> Result<Backend, String> {
    match std::env::var("CODERHELM_KEYSTORE").as_deref() {
        Ok("file") => {
            if std::env::var("CODERHELM_KEYSTORE_KEY").map_or(true, |k| k.is_empty()) {
                return Err("CODERHELM_KEYSTORE=file needs CODERHELM_KEYSTORE_KEY".into());
            }
            Ok(Backend::File)
        }
        _ if cfg!(target_os = "macos") => Ok(Backend::MacKeychain),
        _ => {
            if which("secret-tool").is_some() {
                Ok(Backend::SecretTool)
            } else {
                Err("no keystore: install secret-tool (libsecret), or set CODERHELM_KEYSTORE=file with CODERHELM_KEYSTORE_KEY".into())
            }
        }
    }
}

/// A program on PATH.
pub fn which(name: &str) -> Option<std::path::PathBuf> {
    let path = std::env::var_os("PATH")?;
    std::env::split_paths(&path)
        .map(|d| d.join(name))
        .find(|p| p.is_file())
}

fn file_path(name: &str) -> std::path::PathBuf {
    home::state_dir().join(format!("{name}.sealed"))
}

fn file_key() -> [u8; 32] {
    crypto::key_from(&std::env::var("CODERHELM_KEYSTORE_KEY").unwrap_or_default())
}

fn account(name: &str) -> String {
    // One entry per root, so a test or second install never reads another's.
    let root = home::root();
    let tag = hex::encode(sha2_short(root.to_string_lossy().as_bytes()));
    format!("{name}.{tag}")
}

fn sha2_short(b: &[u8]) -> Vec<u8> {
    use sha2::Digest;
    sha2::Sha256::digest(b)[..6].to_vec()
}

/// Quotes a word for `security -i`'s command line parser.
fn quote(s: &str) -> String {
    format!("\"{}\"", s.replace('\\', "\\\\").replace('"', "\\\""))
}

pub fn set(name: &str, value: &str) -> Result<(), String> {
    match backend()? {
        Backend::File => {
            let sealed = crypto::seal(&file_key(), value.as_bytes());
            home::write_private(&file_path(name), &sealed).map_err(|e| e.to_string())
        }
        Backend::MacKeychain => {
            let line = format!(
                "add-generic-password -U -s {} -a {} -w {}\n",
                quote(SERVICE),
                quote(&account(name)),
                quote(value)
            );
            let mut child = Command::new("/usr/bin/security")
                .arg("-i")
                .stdin(Stdio::piped())
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .spawn()
                .map_err(|e| e.to_string())?;
            child
                .stdin
                .take()
                .ok_or("no stdin")?
                .write_all(line.as_bytes())
                .map_err(|e| e.to_string())?;
            let st = child.wait().map_err(|e| e.to_string())?;
            if st.success() {
                Ok(())
            } else {
                Err("the keychain refused the secret".into())
            }
        }
        Backend::SecretTool => {
            let mut child = Command::new("secret-tool")
                .args([
                    "store",
                    "--label=CoderHelm runner",
                    "service",
                    SERVICE,
                    "account",
                    &account(name),
                ])
                .stdin(Stdio::piped())
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .spawn()
                .map_err(|e| e.to_string())?;
            child
                .stdin
                .take()
                .ok_or("no stdin")?
                .write_all(value.as_bytes())
                .map_err(|e| e.to_string())?;
            let st = child.wait().map_err(|e| e.to_string())?;
            if st.success() {
                Ok(())
            } else {
                Err("the Secret Service refused the secret".into())
            }
        }
    }
}

pub fn get(name: &str) -> Option<String> {
    match backend().ok()? {
        Backend::File => {
            let b = std::fs::read(file_path(name)).ok()?;
            String::from_utf8(crypto::open(&file_key(), &b)?).ok()
        }
        Backend::MacKeychain => {
            let out = Command::new("/usr/bin/security")
                .args([
                    "find-generic-password",
                    "-s",
                    SERVICE,
                    "-a",
                    &account(name),
                    "-w",
                ])
                .stderr(Stdio::null())
                .output()
                .ok()?;
            if !out.status.success() {
                return None;
            }
            let v = String::from_utf8(out.stdout).ok()?;
            Some(v.trim_end_matches('\n').to_string())
        }
        Backend::SecretTool => {
            let out = Command::new("secret-tool")
                .args(["lookup", "service", SERVICE, "account", &account(name)])
                .stderr(Stdio::null())
                .output()
                .ok()?;
            if !out.status.success() || out.stdout.is_empty() {
                return None;
            }
            String::from_utf8(out.stdout).ok()
        }
    }
}

pub fn delete(name: &str) {
    match backend() {
        Ok(Backend::File) => home::remove(&file_path(name)),
        Ok(Backend::MacKeychain) => {
            let _ = Command::new("/usr/bin/security")
                .args([
                    "delete-generic-password",
                    "-s",
                    SERVICE,
                    "-a",
                    &account(name),
                ])
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .status();
        }
        Ok(Backend::SecretTool) => {
            let _ = Command::new("secret-tool")
                .args(["clear", "service", SERVICE, "account", &account(name)])
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .status();
        }
        Err(_) => {}
    }
}

/// The buffer key, made on first use.
pub fn buffer_key() -> Result<[u8; 32], String> {
    if let Some(k) = get(BUFFER_KEY) {
        if let Ok(b) = hex::decode(k.trim()) {
            if let Ok(a) = <[u8; 32]>::try_from(b.as_slice()) {
                return Ok(a);
            }
        }
    }
    let k = crypto::new_key();
    set(BUFFER_KEY, &hex::encode(k))?;
    Ok(k)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_file_store_is_encrypted_and_private() {
        let _h = home::testenv::home("keystore");
        home::ensure().unwrap();
        set(REFRESH, "rt-larkspur-example").unwrap();
        let raw = std::fs::read(file_path(REFRESH)).unwrap();
        assert!(!String::from_utf8_lossy(&raw).contains("rt-larkspur-example"));
        use std::os::unix::fs::PermissionsExt;
        let mode = std::fs::metadata(file_path(REFRESH))
            .unwrap()
            .permissions()
            .mode();
        assert_eq!(mode & 0o777, 0o600);
        assert_eq!(get(REFRESH).as_deref(), Some("rt-larkspur-example"));
        let k1 = buffer_key().unwrap();
        assert_eq!(buffer_key().unwrap(), k1);
        delete(REFRESH);
        assert!(get(REFRESH).is_none());
    }

    #[test]
    fn quoting_for_security() {
        assert_eq!(quote(r#"a"b\c"#), r#""a\"b\\c""#);
    }
}
