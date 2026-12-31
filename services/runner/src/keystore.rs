//! Secrets the runner keeps: the refresh token, the access token and the key
//! of the offline progress buffer. Never in a plain file.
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
use std::time::Duration;

use crate::{crypto, home};

/// The keychain service every runner secret is filed under.
pub const SERVICE: &str = "com.coderhelm.runner";

/// The refresh token's name.
pub const REFRESH: &str = "refresh_token";
/// The short lived access token's name (`crate::renew`).
pub const ACCESS: &str = "access_token";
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

/// The most bytes of a line `security -i` reads as one command. Its buffer
/// holds 4096 with the closing zero (`MAX_LINE_LEN` and `readline` in
/// Apple's SecurityTool), and what is over is read as the next command.
const MAC_LINE: usize = 4095;

/// The line that keeps `value`. One the tool wouldn't read whole is
/// refused: it would keep a part of it over what is there.
fn mac_line(name: &str, value: &str) -> Result<String, String> {
    if value.contains(['\n', '\r', '\0']) {
        return Err("the keychain takes no secret of several lines".into());
    }
    let line = format!(
        "add-generic-password -U -s {} -a {} -w {}\n",
        quote(SERVICE),
        quote(&account(name)),
        quote(value)
    );
    if line.len() > MAC_LINE {
        return Err("the secret is too long for the keychain".into());
    }
    Ok(line)
}

pub fn set(name: &str, value: &str) -> Result<(), String> {
    match backend()? {
        Backend::File => {
            let sealed = crypto::seal(&file_key(), value.as_bytes());
            home::write_private(&file_path(name), &sealed).map_err(|e| e.to_string())
        }
        Backend::MacKeychain => {
            let line = mac_line(name, value)?;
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

/// A secret, or `None` when there is none. A store that couldn't be read
/// is also `None`: where that would read as "not signed in", use
/// [`try_get`].
pub fn get(name: &str) -> Option<String> {
    try_get(name).ok().flatten()
}

/// `security find-generic-password`'s answer: exit 44 is "no such item";
/// any other failure (a locked keychain, 36 or 51, often for a background
/// item after a restart) is "couldn't read", not "none".
pub fn mac_answer(code: Option<i32>, stdout: &[u8]) -> Result<Option<String>, String> {
    match code {
        Some(0) => String::from_utf8(stdout.to_vec())
            .map(|v| Some(v.trim_end_matches('\n').to_string()))
            .map_err(|_| "the keychain item isn't text".into()),
        Some(44) => Ok(None),
        Some(n) => Err(format!(
            "the keychain didn't open (security exited with code {n})"
        )),
        None => Err("the keychain read was stopped".into()),
    }
}

/// A secret: `Ok(None)` when there is none, `Err` when the store couldn't
/// be read (it didn't start, is locked, or the sealed file doesn't open).
pub fn try_get(name: &str) -> Result<Option<String>, String> {
    read(name, None)
}

/// [`try_get`] for at most `limit`: a locked keychain can ask the person
/// first, and nobody may be there.
pub fn try_get_within(name: &str, limit: Duration) -> Result<Option<String>, String> {
    read(name, Some(limit))
}

/// What a store's tool answered: its exit code and its output.
fn asked(mut c: Command, limit: Option<Duration>) -> Result<(Option<i32>, Vec<u8>), String> {
    if let Some(limit) = limit {
        let a = crate::unknown::probe(c, limit)?;
        // The output came as text: what wasn't any doesn't count as a secret.
        if a.stdout.contains(char::REPLACEMENT_CHARACTER) {
            return Err("the secret isn't text".into());
        }
        return Ok((a.code, a.stdout.into_bytes()));
    }
    let name = crate::unknown::name_of(&c);
    let out = c
        .stdin(Stdio::null())
        .stderr(Stdio::null())
        .output()
        .map_err(|e| format!("{name} didn't start ({e})"))?;
    Ok((out.status.code(), out.stdout))
}

fn read(name: &str, limit: Option<Duration>) -> Result<Option<String>, String> {
    match backend()? {
        Backend::File => {
            let b = match std::fs::read(file_path(name)) {
                Ok(b) => b,
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
                Err(e) => return Err(format!("the sealed file can't be read ({e})")),
            };
            let open = crypto::open(&file_key(), &b).ok_or_else(|| {
                "the sealed file doesn't open with this machine's key".to_string()
            })?;
            String::from_utf8(open)
                .map(Some)
                .map_err(|_| "the sealed file isn't text".into())
        }
        Backend::MacKeychain => {
            let mut c = Command::new("/usr/bin/security");
            c.args(["find-generic-password", "-s", SERVICE, "-a"])
                .args([&account(name), "-w"]);
            let (code, stdout) = asked(c, limit)?;
            mac_answer(code, &stdout)
        }
        Backend::SecretTool => {
            let mut c = Command::new("secret-tool");
            c.args(["lookup", "service", SERVICE, "account", &account(name)]);
            let (code, stdout) = asked(c, limit)?;
            // secret-tool says "none" as exit 1 with no output.
            if stdout.is_empty() && matches!(code, Some(0) | Some(1)) {
                return Ok(None);
            }
            if code != Some(0) {
                return Err(format!(
                    "the Secret Service didn't answer (secret-tool exited with code {})",
                    code.unwrap_or_default()
                ));
            }
            String::from_utf8(stdout)
                .map(Some)
                .map_err(|_| "the secret isn't text".into())
        }
    }
}

pub fn delete(name: &str) {
    forget(name, None);
}

/// [`delete`] for at most `limit`, as [`try_get_within`].
pub fn delete_within(name: &str, limit: Duration) {
    forget(name, Some(limit));
}

fn forget(name: &str, limit: Option<Duration>) {
    let mut c = match backend() {
        Ok(Backend::File) => return home::remove(&file_path(name)),
        Ok(Backend::MacKeychain) => {
            let mut c = Command::new("/usr/bin/security");
            c.args(["delete-generic-password", "-s", SERVICE, "-a"]);
            c
        }
        Ok(Backend::SecretTool) => {
            let mut c = Command::new("secret-tool");
            c.args(["clear", "service", SERVICE, "account"]);
            c
        }
        Err(_) => return,
    };
    c.arg(account(name));
    let _ = asked(c, limit);
}

/// The buffer key, made on first use. A store that couldn't be read is an
/// error, never a reason to make a new key (that would leave every buffer
/// the old key sealed unreadable).
pub fn buffer_key() -> Result<[u8; 32], String> {
    if let Some(k) = try_get(BUFFER_KEY)? {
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
    fn a_locked_keychain_is_not_no_secret() {
        assert_eq!(mac_answer(Some(0), b"rt-x\n"), Ok(Some("rt-x".into())));
        assert_eq!(mac_answer(Some(44), b""), Ok(None));
        // "User interaction is not allowed" / a locked keychain.
        assert!(mac_answer(Some(36), b"").is_err());
        assert!(mac_answer(Some(51), b"").is_err());
        assert!(mac_answer(None, b"").is_err());
    }

    #[test]
    fn a_sealed_file_that_wont_open_keeps_its_key() {
        let _h = home::testenv::home("kslock");
        home::ensure().unwrap();
        let k1 = buffer_key().unwrap();
        // The file is there and unreadable (another key, a bad write).
        std::fs::write(file_path(BUFFER_KEY), b"not sealed").unwrap();
        assert!(try_get(BUFFER_KEY).is_err());
        assert!(buffer_key().is_err());
        assert_eq!(std::fs::read(file_path(BUFFER_KEY)).unwrap(), b"not sealed");
        let _ = k1;
    }

    /// Nobody answers the keychain's question: the read ends.
    #[test]
    fn a_store_that_doesnt_answer_is_given_up() {
        let mut slow = Command::new("/bin/sleep");
        slow.arg("30");
        let since = std::time::Instant::now();
        let why = asked(slow, Some(Duration::from_millis(100))).unwrap_err();
        assert!(why.contains("didn't answer"), "{why}");
        assert!(since.elapsed() < Duration::from_secs(20));
        let mut c = Command::new("/bin/echo");
        c.arg("rt");
        let read = asked(c, Some(Duration::from_secs(20)));
        assert_eq!(read, Ok((Some(0), b"rt\n".to_vec())));
    }

    /// A secret the tool would cut is refused before it is started.
    #[test]
    fn a_secret_longer_than_the_tools_line_is_refused() {
        let _h = home::testenv::home("ksline");
        // Far more than a sign-in has, beside a long address.
        let long = format!("1 dev {} {}", "s".repeat(250), "a".repeat(2500));
        for name in [REFRESH, ACCESS] {
            let line = mac_line(name, &long).unwrap();
            assert!(line.contains(&long) && line.ends_with("\"\n"));
            let room = MAC_LINE - mac_line(name, "").unwrap().len();
            assert!(mac_line(name, &"a".repeat(room)).is_ok());
            assert!(mac_line(name, &"a".repeat(room + 1)).is_err());
            // What the quoting adds counts too.
            assert!(mac_line(name, &"\"".repeat(room / 2 + 1)).is_err());
            // The rest would be the tool's next command.
            assert!(mac_line(name, "rt\nhelp").is_err());
        }
    }

    #[test]
    fn quoting_for_security() {
        assert_eq!(quote(r#"a"b\c"#), r#""a\"b\\c""#);
    }
}
